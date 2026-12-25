/-
  H1 streaming-sink head containment contract: the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes contain request-head failures per
  connection while siblings continue, answer malformed heads with one fixed bounded 400 refusal,
  and keep route-level behavior observable. The group route is driven only through its default
  call form; the single route is driven with its required `onBodyFailure` callback.

  Actor: a check-owned loopback HTTP/1.1 client on `127.0.0.1` with an ephemeral port, driving
  the public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes with a check-owned finite
  `PinnedResponsePlanHandler Unit`, the single route's `onBodyFailure` register, and a
  deterministic `LeanIn.Runtime.HarnessClock` wrapped by a recording clock for the head-read
  deadline row.

  Boundary: the public route entries, the announced loopback listener/port, raw HTTP/1.1 wire
  bytes on `127.0.0.1` parsed through the public `Http.Wire` codec, the route outcomes, and the
  single route's required `onBodyFailure` callback. No route helper, connection machine, blocking
  pool or runtime internal state is reached.

  Rows:
    HC1 `malformed-request-heads` — bare-LF and long malformed request lines each read exactly
       the 55-octet fixed `400` refusal and close; a same-run valid sibling serves its exact 200;
       both routes return `.ok ()`; the single route's callback receives no entry for the answered
       refusal; and the handler runs once per valid request.
    HC2 `truncated-head-peer-close` — a partial head followed by a write-half shutdown reads
       zero response bytes and closes; a sibling serves its exact 200; both routes return
       `.ok ()`; and the single route reports the exact peer-close head error once to its
       required callback.
    HC3 `head-read-timeout` — a harness clock advanced only after the observed deadline arm makes
       an idle connection fail its head read with zero response bytes and closes it; a sibling
       serves its exact 200; both routes return `.ok ()`; and the single route reports the exact
       expired head error once to its required callback.
    HC4 `closed-connection-during-head-read` — a peer that sends a partial head then closes its
       connection is contained while a sibling serves its exact 200; both routes return `.ok ()`;
       the handler runs once for the sibling; and the single route reports the exact peer-close
       head error once to its required callback. The fully closed peer is not read, so no wire
       bytes are claimed for it.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-sink-head-containment-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h1-sink-head-containment-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin

namespace H1SinkHeadContainmentContract

/-! ## Reporting -/

private initialize passCountRef : IO.Ref Nat ← IO.mkRef 0
private initialize failCountRef : IO.Ref Nat ← IO.mkRef 0

def reportPass (label : String) : IO Unit := do
  passCountRef.modify fun count => count + 1
  IO.println s!"PASS {label}"

def reportFailure (label detail : String) : IO Unit := do
  failCountRef.modify fun count => count + 1
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, observed {reprStr actual}"
    pure false

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label "the condition did not hold"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    reportPass label
    pure true
  else do
    reportFailure label detail
    pure false

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, observed {describeBytes actual}"
    pure false

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def describeErrors (errors : Array IO.Error) : String :=
  if errors.isEmpty then "none"
  else String.intercalate "; " (errors.toList.map errorTag)

def checkNoFailures (label : String) (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 0 failures.size
  if countOk then
    pure true
  else do
    reportFailure label (describeErrors failures)
    pure false

def checkOneFailure (label : String) (expected : IO.Error)
    (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 1 failures.size
  match failures[0]? with
  | some actual =>
      if sameError expected actual then
        pure countOk
      else do
        reportFailure s!"{label}: exact payload {errorTag expected}"
          (describeErrors failures)
        pure false
  | none => do
      reportFailure s!"{label}: exact payload {errorTag expected}"
        (describeErrors failures)
      pure false

def describePinnedFailure : LeanIn.Runtime.PinnedServeFailure → String
  | .refused refusal =>
      match refusal with
      | .nonOwner => ".refused .nonOwner"
      | .unregisteredThread => ".refused .unregisteredThread"
      | .stoppedLane => ".refused .stoppedLane"
  | .failed cause => s!".failed ({describeErrorText cause})"

def checkRouteOkRecorded (label : String)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
    (outer? : Option IO.Error := none) : IO Bool :=
  match outcome? with
  | some (.ok ()) => do
      reportPass label
      pure true
  | some (.error failure) => do
      reportFailure label s!"observed .error ({describePinnedFailure failure})"
      pure false
  | none => do
      let detail :=
        match outer? with
        | some error => s!"no route outcome was recorded; outer error {errorTag error}"
        | none => "no route outcome was recorded"
      reportFailure label detail
      pure false

def checkGroupRouteOk (label : String) (routeResult : Except IO.Error Unit) : IO Bool :=
  match routeResult with
  | .ok () => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | .error error => do
      reportFailure s!"{label}: the route returns .ok ()"
        s!"observed error {describeErrorText error}"
      pure false

def checkClientOk {α : Type} (label : String) (result : Except IO.Error α) :
    IO (Option α) :=
  match result with
  | .ok value => pure (some value)
  | .error error => do
      reportFailure label s!"the client failed: {errorTag error}"
      pure none

/-! ## Check-owned mutex registers and pinned crossings -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

structure ArmCounter where
  state : Std.Mutex Nat
  cv : Std.Condvar

def ArmCounter.new : IO ArmCounter := do
  let state ← Std.Mutex.new 0
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def ArmCounter.bump (counter : ArmCounter) : IO Unit :=
  counter.state.atomically do
    set ((← get) + 1)
    counter.cv.notifyAll

def ArmCounter.waitAbove (counter : ArmCounter) (before : Nat) : IO Unit :=
  counter.state.atomicallyOnce counter.cv
    (pred := do return (← get) > before)
    (k := pure ())

def recordingClock (base : LeanIn.Runtime.Clock) (arms : ArmCounter) :
    LeanIn.Runtime.Clock :=
  { base with
    schedule := fun delay cancel fire => do
      base.schedule delay cancel fire
      arms.bump
    scheduleCancel := fun delay cancel fire onCancel => do
      let retire ← base.scheduleCancel delay cancel fire onCancel
      arms.bump
      pure retire }

/-! ## Finite sibling response and raw wire assertions -/

def siblingBody : ByteArray := "H1SinkHead sibling 200".toUTF8

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

def responseWithLength (status : Nat) (body : ByteArray) : IO Http.Server.Response := do
  match Http.Header.of? "Content-Length" (toString body.size) with
  | .ok header =>
      pure { status := { code := status }, headers := #[header], body := some (finiteSource body) }
  | .error error =>
      throw (IO.userError s!"the check's Content-Length header is invalid: {reprStr error}")

def siblingHandler (invocations : IO.Ref Nat) (target : String)
    (response : Http.Server.Response) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    if request.head.target != target then
      throw (.userError
        s!"the H1 sink head containment handler received an unexpected target {request.head.target}")
    pinnedIO (invocations.modify fun count => count + 1)
    let _ ← request.body.next
    pure (.finite response)

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray
  trailers : Array Header

def decodeResponse (wire : ByteArray) (method : Method := .get) :
    Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor method
  match Http.Wire.Decoder.step ({} : Http.Wire.Limits) start wire with
  | .error error =>
      throw s!"the served response does not parse: {reprStr error}"
  | .terminal _ =>
      throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .needMore _ =>
      throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .data body next =>
      match next.head? with
      | none => throw "the served response did not deliver a parsed head"
      | some head =>
          match Http.Wire.Decoder.endOfInput next with
          | .terminal trailers =>
              pure { version := head.version, statusCode := head.status.code,
                     headers := head.headers, body := body, trailers := trailers }
          | .error error =>
              throw s!"the served response body does not complete: {reprStr error}"
          | _ => throw "the served response body did not reach its terminal state"

def headerValues (headers : Array Header) (name : String) : Array String :=
  Http.Wire.headerValues headers name

def checkSibling200 (label : String) (wire : ByteArray) : IO Bool := do
  match decodeResponse wire with
  | .error detail => do
      reportFailure s!"{label}: the sibling response decodes as the exact 200" detail
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq s!"{label}: sibling status is 200" 200 parsed.statusCode) && ok
      ok := (← checkEqBytes s!"{label}: sibling body is the handler's exact body"
        siblingBody parsed.body) && ok
      ok := (← checkEq s!"{label}: sibling declares Content-Length {siblingBody.size}"
        (#[toString siblingBody.size] : Array String) (headerValues parsed.headers "content-length")) && ok
      ok := (← checkEq s!"{label}: sibling carries exactly one Connection: close"
        (#["close"] : Array String) (headerValues parsed.headers "connection")) && ok
      pure ok

/-- The fixed bounded refusal a sink route writes for a malformed request head: HTTP/1.1, status
400 with an empty reason phrase, no body, `Connection: close`. -/
def expectedMalformed400 : ByteArray :=
  "HTTP/1.1 400 \r\nContent-Length: 0\r\nConnection: close\r\n\r\n".toUTF8

def checkMalformed400 (label : String) (wire : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: refused head reads exactly {expectedMalformed400.size} octets"
    expectedMalformed400.size wire.size) && ok
  ok := (← checkEqBytes s!"{label}: the refusal is the fixed bounded 400 bytes"
    expectedMalformed400 wire) && ok
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
      reportFailure s!"{label}: the refusal head parses" (reprStr error)
      ok := false
  | .ok (head, rest) => do
      ok := (← checkEq s!"{label}: parsed refusal status is 400" 400 head.status.code) && ok
      ok := (← checkEqBytes s!"{label}: the refusal carries no body" ByteArray.empty rest) && ok
      ok := (← checkEq s!"{label}: the refusal carries exactly one Connection: close"
        (#["close"] : Array String) (headerValues head.headers "connection")) && ok
      ok := (← checkEq s!"{label}: the refusal declares Content-Length 0"
        (#["0"] : Array String) (headerValues head.headers "content-length")) && ok
  pure ok

/-! ## Request literals and loopback client helpers -/

def malformedBareLf : ByteArray := "GET /http-bad HTTP/1.1\nHost: x\r\n\r\n".toUTF8

def malformedLongLine : ByteArray :=
  ("GET /" ++ String.ofList (List.replicate 256 'a') ++ "\r\n\r\n").toUTF8

def truncatedHead : ByteArray := "GET /truncated HTTP/1.1\r\nHost: x\r\n".toUTF8

def closedPartialHead : ByteArray := "GET /closed HTTP/1.1\r\n".toUTF8

def peerCloseHeadError : IO.Error :=
  IO.userError "the peer closed before a complete request head arrived"

def headExpiredError : IO.Error :=
  IO.userError "the request head read expired"

def h1CloseRequest (target : String) : ByteArray :=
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

partial def readToEnd (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

def withClient {α : Type} (port : Nat)
    (action : LeanIn.Net.Tcp.Client → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let result : Except IO.Error α ← try
      let value ← action client
      pure (.ok value)
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match result with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

def sendRequestReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readToEnd client

def sendCloseRequestReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  sendRequestReadAll client request

def sendPartialShutdownReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← LeanIn.Net.Tcp.shutdown client
  readToEnd client

def sendPartialAndClose (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  LeanIn.Net.Tcp.close client

/-! ## Route startup and runners -/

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

def Announce.watch (announce : Announce) (server : _root_.Task (Except IO.Error Unit)) :
    IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            (IO.userError "the route terminated before publishing its bound address")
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

structure GroupRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit

def withGroupSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {})
    (readControls : ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (GroupRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
            (LeanIn.Runtime.loopback 0) handler
            (requestLimits := requestLimits) (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (readControls := readControls)
        match outcome with
        | .ok () => pure ()
        | .error error => throw error
      catch error =>
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := .error error }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error error => do
          try executor.stop catch _error => pure ()
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          pure { clientResult := .error error, routeResult := served }
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          try executor.stop catch _error => pure ()
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served }

structure SingleSinkRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  outerError? : Option IO.Error
  failures : Array IO.Error

def withSingleSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (readControls : ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none) :
    IO (SingleSinkRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresMutex ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let onBodyFailure : IO.Error → IO Unit := fun error => mutexPush failuresMutex error
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let result ← serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := onBodyFailure)
            (readControls := readControls)
          routeOutcomeRef.set (some result)
      catch error =>
        outerErrorRef.set (some error)
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let outerError? ← outerErrorRef.get
      let failures ← mutexRead failuresMutex
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      let routeOutcome? ← routeOutcomeRef.get
      let outerError? ← outerErrorRef.get
      let failures ← mutexRead failuresMutex
      LeanIn.Runtime.Io.stop
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }

/-! ## HC1: malformed request heads on both routes -/

def hc1Label : String := "HC1 malformed-request-heads"
def hc1Target : String := "/hc1-ok"

def hc1Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) := do
  let bareWire ← withClient port fun client => sendRequestReadAll client malformedBareLf
  let longWire ← withClient port fun client => sendRequestReadAll client malformedLongLine
  let siblingWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest hc1Target)
  pure (bareWire, longWire, siblingWire)

def runHc1 : IO Bool := do
  let label := hc1Label
  -- Group route through its default call form.
  let groupInvocations ← IO.mkRef (0 : Nat)
  let groupResponse ← responseWithLength 200 siblingBody
  let groupHandler := siblingHandler groupInvocations hc1Target groupResponse
  let groupRun ← withGroupSinkRoute 3 groupHandler hc1Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the group handler ran only for the valid sibling"
    1 (← groupInvocations.get)) && ok
  match ← checkClientOk s!"{label}: the group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (bareWire, longWire, siblingWire) => do
      ok := (← checkMalformed400 s!"{label} group bare-LF" bareWire) && ok
      ok := (← checkMalformed400 s!"{label} group long request line" longWire) && ok
      ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleInvocations ← IO.mkRef (0 : Nat)
  let singleResponse ← responseWithLength 200 siblingBody
  let singleHandler := siblingHandler singleInvocations hc1Target singleResponse
  let singleRun ← withSingleSinkRoute 3 singleHandler hc1Client
  ok := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkEq s!"{label}: the single handler ran only for the valid sibling"
    1 (← singleInvocations.get)) && ok
  ok := (← checkNoFailures
    s!"{label}: single onBodyFailure receives no entry for the answered 400s"
    singleRun.failures) && ok
  match ← checkClientOk s!"{label}: the single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (bareWire, longWire, siblingWire) => do
      ok := (← checkMalformed400 s!"{label} single bare-LF" bareWire) && ok
      ok := (← checkMalformed400 s!"{label} single long request line" longWire) && ok
      ok := (← checkSibling200 s!"{label} single sibling" siblingWire) && ok
  pure ok

/-! ## HC2: truncated request head and peer close -/

def hc2Label : String := "HC2 truncated-head-peer-close"
def hc2Target : String := "/hc2-ok"

def hc2Client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let truncatedWire ← withClient port fun client =>
    sendPartialShutdownReadAll client truncatedHead
  let siblingWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest hc2Target)
  pure (truncatedWire, siblingWire)

def runHc2 : IO Bool := do
  let label := hc2Label
  -- Group route through its default call form.
  let groupInvocations ← IO.mkRef (0 : Nat)
  let groupResponse ← responseWithLength 200 siblingBody
  let groupHandler := siblingHandler groupInvocations hc2Target groupResponse
  let groupRun ← withGroupSinkRoute 2 groupHandler hc2Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the group handler ran only for the valid sibling"
    1 (← groupInvocations.get)) && ok
  match ← checkClientOk s!"{label}: the group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (truncatedWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the group truncated head connection reads zero response bytes"
        ByteArray.empty truncatedWire) && ok
      ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleInvocations ← IO.mkRef (0 : Nat)
  let singleResponse ← responseWithLength 200 siblingBody
  let singleHandler := siblingHandler singleInvocations hc2Target singleResponse
  let singleRun ← withSingleSinkRoute 2 singleHandler hc2Client
  ok := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkEq s!"{label}: the single handler ran only for the valid sibling"
    1 (← singleInvocations.get)) && ok
  ok := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact peer-close head error once"
    peerCloseHeadError singleRun.failures) && ok
  match ← checkClientOk s!"{label}: the single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (truncatedWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the single truncated head connection reads zero response bytes"
        ByteArray.empty truncatedWire) && ok
      ok := (← checkSibling200 s!"{label} single sibling" siblingWire) && ok
  pure ok

/-! ## HC3: head-read timeout under a deterministic harness clock -/

def hc3Label : String := "HC3 head-read-timeout"
def hc3Target : String := "/hc3-ok"

structure TimeoutSetup where
  hc : LeanIn.Runtime.HarnessClock
  executor : LeanIn.Runtime.Executor 256
  arms : ArmCounter
  readControls : ReadControls

def newTimeoutSetup : IO TimeoutSetup := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clockExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let baseClock :=
    LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush clockExecutor)
  let arms ← ArmCounter.new
  let clock := recordingClock baseClock arms
  let bound : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 50
  let readControls : ReadControls :=
    { clock? := some clock, readDeadline? := some bound }
  pure { hc := hc, executor := clockExecutor, arms := arms, readControls := readControls }

def hc3Client (setup : TimeoutSetup) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let timedWire ← withClient port fun client => do
    monadLift (setup.arms.waitAbove 0 : IO Unit)
    monadLift ((do let _ ← LeanIn.Runtime.HarnessClock.advance setup.hc; pure ()) : IO Unit)
    readToEnd client
  let siblingWire ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest hc3Target)
  pure (timedWire, siblingWire)

def runHc3 : IO Bool := do
  let label := hc3Label
  -- Group route through its default call form.
  let groupOk ← do
    let setup ← newTimeoutSetup
    let invocations ← IO.mkRef (0 : Nat)
    let response ← responseWithLength 200 siblingBody
    let handler := siblingHandler invocations hc3Target response
    let run ← withGroupSinkRoute 2 handler (hc3Client setup)
      (readControls := setup.readControls)
      (executor? := some setup.executor)
    let mut ok := true
    ok := (← checkGroupRouteOk (label ++ " group") run.routeResult) && ok
    ok := (← checkEq s!"{label}: the group handler ran only for the valid sibling"
      1 (← invocations.get)) && ok
    match ← checkClientOk s!"{label}: the group client exchanges complete" run.clientResult with
    | none => ok := false
    | some (timedWire, siblingWire) => do
        ok := (← checkEqBytes
          s!"{label}: the group timed-out head connection reads zero response bytes"
          ByteArray.empty timedWire) && ok
        ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
    pure ok
  -- Single route with its required onBodyFailure register.
  let setup ← newTimeoutSetup
  let invocations ← IO.mkRef (0 : Nat)
  let response ← responseWithLength 200 siblingBody
  let handler := siblingHandler invocations hc3Target response
  let run ← withSingleSinkRoute 2 handler (hc3Client setup)
    (readControls := setup.readControls)
    (executor? := some setup.executor)
  let mut singleOk := true
  singleOk := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    run.routeOutcome? run.outerError?) && singleOk
  singleOk := (← checkEq s!"{label}: the single handler ran only for the valid sibling"
    1 (← invocations.get)) && singleOk
  singleOk := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact expired head error once"
    headExpiredError run.failures) && singleOk
  match ← checkClientOk s!"{label}: the single client exchanges complete" run.clientResult with
  | none => singleOk := false
  | some (timedWire, siblingWire) => do
      singleOk := (← checkEqBytes
        s!"{label}: the single timed-out head connection reads zero response bytes"
        ByteArray.empty timedWire) && singleOk
      singleOk := (← checkSibling200 s!"{label} single sibling" siblingWire) && singleOk
  pure (groupOk && singleOk)

/-! ## HC4: closed connection during head read -/

def hc4Label : String := "HC4 closed-connection-during-head-read"
def hc4Target : String := "/hc4-ok"

def hc4Client (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray := do
  sendPartialAndClose port closedPartialHead
  withClient port fun client => sendCloseRequestReadAll client (h1CloseRequest hc4Target)

def runHc4 : IO Bool := do
  let label := hc4Label
  -- Group route through its default call form.
  let groupInvocations ← IO.mkRef (0 : Nat)
  let groupResponse ← responseWithLength 200 siblingBody
  let groupHandler := siblingHandler groupInvocations hc4Target groupResponse
  let groupRun ← withGroupSinkRoute 2 groupHandler hc4Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the group handler ran only for the valid sibling"
    1 (← groupInvocations.get)) && ok
  match ← checkClientOk s!"{label}: the group sibling exchange completes"
      groupRun.clientResult with
  | none => ok := false
  | some siblingWire => do
      ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleInvocations ← IO.mkRef (0 : Nat)
  let singleResponse ← responseWithLength 200 siblingBody
  let singleHandler := siblingHandler singleInvocations hc4Target singleResponse
  let singleRun ← withSingleSinkRoute 2 singleHandler hc4Client
  ok := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkEq s!"{label}: the single handler ran only for the valid sibling"
    1 (← singleInvocations.get)) && ok
  ok := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact peer-close head error once"
    peerCloseHeadError singleRun.failures) && ok
  match ← checkClientOk s!"{label}: the single sibling exchange completes"
      singleRun.clientResult with
  | none => ok := false
  | some siblingWire => do
      ok := (← checkSibling200 s!"{label} single sibling" siblingWire) && ok
  pure ok

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def runAll : IO UInt32 := do
  let hc1 ← runSafe hc1Label runHc1
  let hc2 ← runSafe hc2Label runHc2
  let hc3 ← runSafe hc3Label runHc3
  let hc4 ← runSafe hc4Label runHc4
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"H1 sink head containment contract: {passes} PASS, {failures} FAIL"
  if hc1 && hc2 && hc3 && hc4 && failures == 0 then do
    IO.println "H1 sink head containment contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 sink head containment contract: at least one assertion failed"
    pure 1

end H1SinkHeadContainmentContract

def main : IO UInt32 := H1SinkHeadContainmentContract.runAll

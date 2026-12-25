/-
  H1 streaming-sink producer containment contract: the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes contain pre-head handler and
  response-plan failures and post-head streaming producer failures per connection while siblings
  continue, return route `.ok ()`, and keep group-level startup refusals fatal. The group route is
  driven only through its default call form; the single route is driven with its required
  `onBodyFailure` callback.

  Actor: a check-owned loopback HTTP/1.1 client on `127.0.0.1` with an ephemeral port, driving
  the public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes with check-owned finite and streaming
  `PinnedResponsePlanHandler Unit` handlers, handler-invocation and producer-write registers, and
  the single route's `onBodyFailure` register.

  Boundary: the public route entries, the announced loopback listener/port, raw HTTP/1.1 wire
  bytes on `127.0.0.1` parsed through the public `Http.Wire` codec, the route outcomes, the
  handler and producer observations, and the single route's required `onBodyFailure` callback. No
  route helper, connection machine, blocking pool or runtime internal state is reached.

  Rows:
    PC1 `pre-head-handler-failure` — a handler that throws before returning a plan leaves its
       connection with zero response bytes, a same-run valid sibling serves its exact 200, both
       routes return `.ok ()`, and the single route reports the exact handler error once to its
       required callback.
    PC2 `pre-head-response-plan-failure` — a streaming plan declaring the informational status 101
       is refused before any response byte without running its producer; a same-run valid sibling
       serves its exact 200, both routes return `.ok ()`, and the single route reports the exact
       informational-status error once to its required callback.
    PC3 `post-head-producer-failure` — a producer that writes one piece and then throws leaves its
       connection with the committed 200 chunked head and only that one chunk frame, with no
       terminal chunk or complete response; a same-run valid sibling serves its exact 200, both
       routes return `.ok ()`, the producer writes once, and the single route reports the exact
       producer error once to its required callback.
    PC4 `group-fatal-startup-control` — the group route refuses `p := 0` and `p := 2` on a
       one-worker executor with their exact startup errors while running no handler and
       announcing nothing; a bundled valid `p := 1` group route contains a handler throw while a
       sibling serves its exact 200 and the route returns `.ok ()`; and a valid `p := 1` control
       route serves its exact 200 and returns `.ok ()`.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-sink-producer-containment-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h1-sink-producer-containment-contract'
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

namespace H1SinkProducerContainmentContract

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

/-! ## Finite sibling response, chunk framing and raw wire assertions -/

def siblingBody : ByteArray := "H1SinkProducer sibling 200".toUTF8

def s2ProducerPiece : ByteArray := "H1SinkProducer piece".toUTF8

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

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def hexDigits (n : Nat) : String :=
  let rec go (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigit n :: acc
    else go (n / 16) (hexDigit (n % 16) :: acc)
  String.ofList (go n [])

def chunkFrame (piece : ByteArray) : ByteArray :=
  (hexDigits piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8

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

/-- The committed chunked response head for a streaming plan with no response headers on a
`Connection: close` request. -/
def expectedStreamingHead : ByteArray :=
  "HTTP/1.1 200 \r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".toUTF8

/-- A failed streaming response commits its 200 chunked head, writes only the already-written
piece chunk, and closes without a terminal chunk or complete response. -/
def checkStreamingFailureWire (label : String) (piece : ByteArray)
    (wire : ByteArray) : IO Bool := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
      reportFailure s!"{label}: the failed streaming response head parses" (reprStr error)
      pure false
  | .ok (head, rest) => do
      let mut ok := true
      ok := (← checkEq s!"{label}: committed head status is 200" 200 head.status.code) && ok
      ok := (← checkEq s!"{label}: committed head declares chunked Transfer-Encoding"
        (#["chunked"] : Array String) (headerValues head.headers "transfer-encoding")) && ok
      ok := (← checkEq s!"{label}: committed head carries exactly one Connection: close"
        (#["close"] : Array String) (headerValues head.headers "connection")) && ok
      ok := (← checkEqBytes s!"{label}: only the one already-written piece chunk follows the head"
        (chunkFrame piece) rest) && ok
      ok := (← checkThat
        s!"{label}: the failed streaming response is not a complete response"
        "the failed streaming wire decoded as a complete response"
        (match decodeResponse wire with
         | .ok _ => false
         | .error _ => true)) && ok
      pure ok

/-! ## Request literal and loopback client helpers -/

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

def sendCloseRequestReadAll (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readToEnd client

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
    (requestLimits : RequestLimits := {}) :
    IO (GroupRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
            (LeanIn.Runtime.loopback 0) handler
            (requestLimits := requestLimits) (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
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
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (SingleSinkRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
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

/-! ## PC1: pre-head handler failure -/

def pc1Label : String := "PC1 pre-head-handler-failure"
def pc1ThrowTarget : String := "/s2/pc1-throw"
def pc1OkTarget : String := "/s2/ok"
def pc1HandlerError : IO.Error := IO.userError "H1SinkProducer handler boom"

def pc1Handler (response : Http.Server.Response)
    (targets : IO.Ref (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    let target := request.head.target
    pinnedIO (targets.modify fun seen => seen.push target)
    let _ ← request.body.next
    if target == pc1ThrowTarget then
      throw pc1HandlerError
    else if target == pc1OkTarget then
      pure (.finite response)
    else
      throw (.userError s!"the PC1 handler received an unexpected target {target}")

def pc1Client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let failing ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc1ThrowTarget)
  let sibling ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc1OkTarget)
  pure (failing, sibling)

def runPc1 : IO Bool := do
  let label := pc1Label
  let expectedTargets : Array String := #[pc1ThrowTarget, pc1OkTarget]
  -- Group route through its default call form.
  let groupResponse ← responseWithLength 200 siblingBody
  let groupTargets ← IO.mkRef (#[] : Array String)
  let groupRun ← withGroupSinkRoute 2 (pc1Handler groupResponse groupTargets) pc1Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the group handler saw the throw then the valid sibling"
    expectedTargets (← groupTargets.get)) && ok
  match ← checkClientOk s!"{label}: the group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the group failing connection reads zero response bytes"
        ByteArray.empty failingWire) && ok
      ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleResponse ← responseWithLength 200 siblingBody
  let singleTargets ← IO.mkRef (#[] : Array String)
  let singleRun ← withSingleSinkRoute 2 (pc1Handler singleResponse singleTargets) pc1Client
  ok := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact handler error once"
    pc1HandlerError singleRun.failures) && ok
  ok := (← checkEq s!"{label}: the single handler saw the throw then the valid sibling"
    expectedTargets (← singleTargets.get)) && ok
  match ← checkClientOk s!"{label}: the single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the single failing connection reads zero response bytes"
        ByteArray.empty failingWire) && ok
      ok := (← checkSibling200 s!"{label} single sibling" siblingWire) && ok
  pure ok

/-! ## PC2: pre-head response-plan failure -/

def pc2Label : String := "PC2 pre-head-response-plan-failure"
def pc2RefuseTarget : String := "/s2/pc2-refuse"
def pc2OkTarget : String := "/s2/ok"
def pc2PlanError : IO.Error :=
  IO.userError "the response status 101 is informational; this route writes one final response"

def pc2Handler (response : Http.Server.Response)
    (targets : IO.Ref (Array String))
    (producerRuns : IO.Ref Nat) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    let target := request.head.target
    pinnedIO (targets.modify fun seen => seen.push target)
    let _ ← request.body.next
    if target == pc2RefuseTarget then
      let refuseHead : StreamingResponseHead :=
        { version := Version.http11, status := { code := 101 }, headers := #[] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun _ => do
        pinnedIO (producerRuns.modify fun count => count + 1)
      pure (.streaming refuseHead { trailers := #[], produce := producer })
    else if target == pc2OkTarget then
      pure (.finite response)
    else
      throw (.userError s!"the PC2 handler received an unexpected target {target}")

def pc2Client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let failing ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc2RefuseTarget)
  let sibling ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc2OkTarget)
  pure (failing, sibling)

def runPc2 : IO Bool := do
  let label := pc2Label
  let expectedTargets : Array String := #[pc2RefuseTarget, pc2OkTarget]
  -- Group route through its default call form.
  let groupResponse ← responseWithLength 200 siblingBody
  let groupTargets ← IO.mkRef (#[] : Array String)
  let groupProducerRuns ← IO.mkRef (0 : Nat)
  let groupHandler := pc2Handler groupResponse groupTargets groupProducerRuns
  let groupRun ← withGroupSinkRoute 2 groupHandler pc2Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the group handler saw the refusal then the valid sibling"
    expectedTargets (← groupTargets.get)) && ok
  ok := (← checkEq s!"{label}: the group pre-head refusal never runs the producer"
    0 (← groupProducerRuns.get)) && ok
  match ← checkClientOk s!"{label}: the group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the group refused connection reads zero response bytes"
        ByteArray.empty failingWire) && ok
      ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleResponse ← responseWithLength 200 siblingBody
  let singleTargets ← IO.mkRef (#[] : Array String)
  let singleProducerRuns ← IO.mkRef (0 : Nat)
  let singleHandler := pc2Handler singleResponse singleTargets singleProducerRuns
  let singleRun ← withSingleSinkRoute 2 singleHandler pc2Client
  ok := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact informational-status error once"
    pc2PlanError singleRun.failures) && ok
  ok := (← checkEq s!"{label}: the single handler saw the refusal then the valid sibling"
    expectedTargets (← singleTargets.get)) && ok
  ok := (← checkEq s!"{label}: the single pre-head refusal never runs the producer"
    0 (← singleProducerRuns.get)) && ok
  match ← checkClientOk s!"{label}: the single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the single refused connection reads zero response bytes"
        ByteArray.empty failingWire) && ok
      ok := (← checkSibling200 s!"{label} single sibling" siblingWire) && ok
  pure ok

/-! ## PC3: post-head streaming producer failure -/

def pc3Label : String := "PC3 post-head-producer-failure"
def pc3StreamTarget : String := "/s2/pc3-stream"
def pc3OkTarget : String := "/s2/ok"
def pc3ProducerError : IO.Error := IO.userError "H1SinkProducer stream boom"

def pc3Handler (response : Http.Server.Response)
    (writes : IO.Ref Nat) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    let _ ← request.body.next
    if request.head.target == pc3StreamTarget then
      let streamHead : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink s2ProducerPiece
        pinnedIO (writes.modify fun count => count + 1)
        throw pc3ProducerError
      pure (.streaming streamHead { trailers := #[], produce := producer })
    else if request.head.target == pc3OkTarget then
      pure (.finite response)
    else
      throw (.userError
        s!"the PC3 handler received an unexpected target {request.head.target}")

def pc3Client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let failing ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc3StreamTarget)
  let sibling ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc3OkTarget)
  pure (failing, sibling)

def runPc3 : IO Bool := do
  let label := pc3Label
  -- Group route through its default call form.
  let groupResponse ← responseWithLength 200 siblingBody
  let groupWrites ← IO.mkRef (0 : Nat)
  let groupRun ← withGroupSinkRoute 2 (pc3Handler groupResponse groupWrites) pc3Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the group producer wrote once before throwing"
    1 (← groupWrites.get)) && ok
  match ← checkClientOk s!"{label}: the group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkStreamingFailureWire
        s!"{label} group failing connection" s2ProducerPiece failingWire) && ok
      ok := (← checkSibling200 s!"{label} group sibling" siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleResponse ← responseWithLength 200 siblingBody
  let singleWrites ← IO.mkRef (0 : Nat)
  let singleRun ← withSingleSinkRoute 2 (pc3Handler singleResponse singleWrites) pc3Client
  ok := (← checkRouteOkRecorded
    s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact producer error once"
    pc3ProducerError singleRun.failures) && ok
  ok := (← checkEq s!"{label}: the single producer wrote once before throwing"
    1 (← singleWrites.get)) && ok
  match ← checkClientOk s!"{label}: the single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkStreamingFailureWire
        s!"{label} single failing connection" s2ProducerPiece failingWire) && ok
      ok := (← checkSibling200 s!"{label} single sibling" siblingWire) && ok
  pure ok

/-! ## PC4: group-fatal startup controls and bundled contained failure -/

structure StartupOutcome where
  announceCount : Nat
  handlerCount : Nat
  innerResult? : Option (Except IO.Error Unit)
  outerError? : Option IO.Error

def runGroupStartup (p : Nat) (connections : Nat) : IO StartupOutcome := do
  let executor : LeanIn.Runtime.Executor 256 ←
    LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announceCount ← IO.mkRef (0 : Nat)
  let handlerCount ← IO.mkRef (0 : Nat)
  let handler : PinnedResponsePlanHandler Unit := fun () _ => do
    pinnedIO (handlerCount.modify fun count => count + 1)
    throw (.userError "the PC4 startup refusal handler must not run")
  let mut innerResult? : Option (Except IO.Error Unit) := none
  let mut outerError? : Option IO.Error := none
  try
    let (_carriers, outcome) ←
      HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () p
        (LeanIn.Runtime.loopback 0) handler
        (count? := some connections)
        (announce := fun _ _ => announceCount.modify fun count => count + 1)
    innerResult? := some outcome
  catch error =>
    outerError? := some error
  try executor.stop catch _error => pure ()
  LeanIn.Runtime.Io.stop
  pure { announceCount := ← announceCount.get, handlerCount := ← handlerCount.get,
         innerResult? := innerResult?, outerError? := outerError? }

def pc4Label : String := "PC4 group-fatal-startup-control"
def pc4ThrowTarget : String := "/s2/pc4-throw"
def pc4OkTarget : String := "/s2/ok"
def pc4HandlerError : IO.Error := IO.userError "H1SinkProducer pc4 boom"
def pc4NoCarrierError : IO.Error :=
  IO.userError "Runtime.serveGroupCarriers: at least one carrier is required, so the group was not started; pass p >= 1"
def pc4ExcessCarrierError : IO.Error :=
  IO.userError "Runtime.serveGroupCarriers: 2 carriers exceed the executor's 1 workers; pass p at most the executor's worker count or use an executor with 2 workers"

def pc4Handler (response : Http.Server.Response)
    (targets : IO.Ref (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    let target := request.head.target
    pinnedIO (targets.modify fun seen => seen.push target)
    let _ ← request.body.next
    if target == pc4ThrowTarget then
      throw pc4HandlerError
    else if target == pc4OkTarget then
      pure (.finite response)
    else
      throw (.userError s!"the PC4 handler received an unexpected target {target}")

def pc4Client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let failing ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc4ThrowTarget)
  let sibling ← withClient port fun client =>
    sendCloseRequestReadAll client (h1CloseRequest pc4OkTarget)
  pure (failing, sibling)

def checkStartupRefusal (label : String) (expected : IO.Error)
    (outcome : StartupOutcome) : IO Bool := do
  let mut ok := true
  let observed :=
    match outcome.outerError? with
    | some error => errorTag error
    | none => "no outer error"
  ok := (← checkThat s!"{label}: the route throws the exact startup error"
    s!"expected {errorTag expected}, observed {observed}"
    (match outcome.outerError? with
     | some error => sameError expected error
     | none => false)) && ok
  ok := (← checkThat s!"{label}: the route records no inner result"
    "the route returned an inner result instead of throwing"
    outcome.innerResult?.isNone) && ok
  ok := (← checkEq s!"{label}: the announce callback never runs" 0 outcome.announceCount) && ok
  ok := (← checkEq s!"{label}: the handler never runs" 0 outcome.handlerCount) && ok
  pure ok

def runPc4 : IO Bool := do
  let label := pc4Label
  let mut ok := true
  let p0 ← runGroupStartup 0 1
  ok := (← checkStartupRefusal s!"{label} p=0" pc4NoCarrierError p0) && ok
  let p2 ← runGroupStartup 2 1
  ok := (← checkStartupRefusal s!"{label} p=2 on one worker" pc4ExcessCarrierError p2) && ok
  -- Bundled contained handler failure on a valid p := 1 group route.
  let containedResponse ← responseWithLength 200 siblingBody
  let containedTargets ← IO.mkRef (#[] : Array String)
  let containedRun ← withGroupSinkRoute 2 (pc4Handler containedResponse containedTargets) pc4Client
  ok := (← checkGroupRouteOk s!"{label}: the valid p=1 contained run" containedRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the valid p=1 handler saw the throw then the valid sibling"
    (#[pc4ThrowTarget, pc4OkTarget] : Array String) (← containedTargets.get)) && ok
  match ← checkClientOk s!"{label}: the valid p=1 client exchanges complete"
      containedRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) => do
      ok := (← checkEqBytes
        s!"{label}: the valid p=1 failing connection reads zero response bytes"
        ByteArray.empty failingWire) && ok
      ok := (← checkSibling200 s!"{label} valid p=1 sibling" siblingWire) && ok
  -- Same-run valid p := 1 group control route.
  let controlResponse ← responseWithLength 200 siblingBody
  let controlTargets ← IO.mkRef (#[] : Array String)
  let controlHandler : PinnedResponsePlanHandler Unit := fun () request => do
    let target := request.head.target
    pinnedIO (controlTargets.modify fun seen => seen.push target)
    let _ ← request.body.next
    if target == pc4OkTarget then
      pure (.finite controlResponse)
    else
      throw (.userError s!"the PC4 control handler received an unexpected target {target}")
  let controlRun ← withGroupSinkRoute 1 controlHandler
    (fun port => withClient port fun client =>
      sendCloseRequestReadAll client (h1CloseRequest pc4OkTarget))
  ok := (← checkGroupRouteOk s!"{label}: the valid p=1 control" controlRun.routeResult) && ok
  ok := (← checkEq s!"{label}: the valid p=1 control handler ran once"
    (#[pc4OkTarget] : Array String) (← controlTargets.get)) && ok
  match ← checkClientOk s!"{label}: the valid p=1 control client completes"
      controlRun.clientResult with
  | none => ok := false
  | some wire => do
      ok := (← checkSibling200 s!"{label} valid p=1 control sibling" wire) && ok
  pure ok

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def runAll : IO UInt32 := do
  let pc1 ← runSafe pc1Label runPc1
  let pc2 ← runSafe pc2Label runPc2
  let pc3 ← runSafe pc3Label runPc3
  let pc4 ← runSafe pc4Label runPc4
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"H1 sink producer containment contract: {passes} PASS, {failures} FAIL"
  if pc1 && pc2 && pc3 && pc4 && failures == 0 then do
    IO.println "H1 sink producer containment contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 sink producer containment contract: at least one assertion failed"
    pure 1

end H1SinkProducerContainmentContract

def main : IO UInt32 := H1SinkProducerContainmentContract.runAll

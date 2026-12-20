/-
  C2: the group-carrier `serveH1CarrierGroupPinnedStreamingUpgrade` route hands one connection's post-head bytes to a
  consumer-owned `PinnedStreamingUpgradeHandler` continuation, refuses a non-101 handover with the typed
  value, and keeps serving ordinary requests on the same listener.

  Actor: a package consumer that supplies its own application context and a
  `PinnedStreamingUpgradeHandler`, and a local loopback HTTP client.

  Boundary: the public group-carrier `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` route plus the parsed TCP
  response the client reads.

  Given: one executor and the route's own carrier group bound on `127.0.0.1` at an ephemeral
  port, with four accepts allowed and a callback that records every typed refusal. The handler
  context is a value of the consumer's own type, not a `ServerContext`. Every scenario target's
  response and the expected refusal are built from the same values the handler returns.

  When: the check-owned loopback client opens four connections on that one listener, in order:
  `/c2-handover-ctl` sends a bodyless 101 request head immediately followed by the shared
  nonempty `c2Tail`; `/c2-handover-refuse` asks to hand over under a 409; `/c2-handover-ordinary`
  asks for an ordinary response with a finite body; and `/c2-handover-cut` sends the same 101
  handover with the same `c2Tail` on a distinct target.

  Then: the control and the distinct 101 target each parse as a `101` head and the raw bytes after
  that head are exactly `c2Tail`, and each carries response bytes under the wire-presence detector;
  the refused connection carries no response byte under the same `ByteArray.isEmpty` detector, and
  the callback holds exactly one value, `.statusNotSwitching` bound to the status the handler
  returned, both immediately after that exchange and after all four; the ordinary response parses
  with the status and body bytes the handler returned, so the route kept serving after the refusal;
  and the route's outer task completes, with `serveH1CarrierGroupPinnedStreamingUpgrade` returning `Except.ok ()`.

  Why: C2 pins that a group-carrier handover leaves HTTP dispatch with the exact bytes already
  read as protocol input, that its continuation reaches the same connection only through the
  public `UpgradeChannel`, and that a refused handover is delivered as the typed value before any
  response byte while the route keeps serving other connections.

  Run from the package directory:
    lake build http-server-leanin-c2-pinned-upgrade-contract
    lake exe http-server-leanin-c2-pinned-upgrade-contract
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Async.TCP
import Std.Sync.Mutex

open Http
open Http.Server

namespace C2PinnedUpgradeContract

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

/-- A readable rendering of body bytes for failure messages. -/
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

/-- A readable rendering of the typed refusals a run recorded, for failure messages. -/
def describeRefusals (seen : Array HttpServerLeanin.HandoverRefusal) : String :=
  "[" ++ String.intercalate ", " (seen.toList.map reprStr) ++ "]"

/-! ## In-memory bodies -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-! ## The wire response -/

/-- The status code and body bytes the wire carries, parsed by the shared response decoder
rather than by reading substrings of the raw bytes. -/
structure ParsedResponse where
  statusCode : Nat
  body : ByteArray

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
      | .terminal _ => pure { statusCode := head.status.code, body := body }
      | .error error =>
        throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

/-- Whether an exchange carried response bytes. The positive handovers and the refused connection
are judged by this one `ByteArray.isEmpty` test. -/
def wirePresent (wire : ByteArray) : Bool := !wire.isEmpty

def checkWirePresent (label : String) (wire : ByteArray) : IO Bool :=
  if wirePresent wire then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "no response bytes arrived"
    pure false

def checkWireAbsent (label : String) (wire : ByteArray) : IO Bool :=
  if wire.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"{wire.size} response bytes arrived: {describeBytes (wire.extract 0 (min wire.size 160))}"
    pure false

/-! ## The pinned upgrade handler

The handler returns the route's `PinnedHandlerResult`: a handover whose continuation echoes the
exact bytes the route hands it through the public channel, a handover the route must refuse, or an
ordinary response. -/

/-- The consumer's own handler context: a value the route carries to the handler instead of a
`ServerContext`. Its type is the application's, so the route's context parameter is exercised
with a separate value. -/
structure AppContext where
  /-- A value that identifies this consumer's context. -/
  owner : String

/-- The status a valid handover declares; both the handler and the assertion use this value. -/
def c2SwitchingStatus : Http.Status := { code := 101 }

/-- The status the refused handover declares; the expected refusal is built from this same
value, so the assertion binds the callback's payload to the handler's own status. -/
def c2RefusalStatus : Http.Status := { code := 409 }

/-- The ordinary response's status; both the handler and the assertion use this value. -/
def c2OrdinaryStatus : Http.Status := { code := 200 }

/-- The ordinary response's finite body bytes, which the parsed response must carry. -/
def c2OrdinaryBody : ByteArray := "C2-ordinary-body".toUTF8

def c2CtlTarget : String := "/c2-handover-ctl"
def c2RefuseTarget : String := "/c2-handover-refuse"
def c2OrdinaryTarget : String := "/c2-handover-ordinary"
def c2CutTarget : String := "/c2-handover-cut"

/-- The bytes the client sends immediately after a handover request head. They are shared by the
two valid-handover targets, are nonempty, and are not an HTTP request, so a route that reparsed
them would not dispatch them as a request head. -/
def c2Tail : ByteArray := "C2-PINNED-AFTER-HEAD".toUTF8

/-- A valid bodyless handover: a `101` head and a continuation that sends exactly the bytes the
route handed over, through the public channel operation. -/
def echoHandover {cap : Nat} :
    HttpServerLeanin.PinnedHandover (HttpServerLeanin.UpgradeChannel cap) :=
  { response := { status := c2SwitchingStatus }
    continuation := fun initial channel => HttpServerLeanin.UpgradeChannel.send channel initial }

/-- Every target's result. The two 101 targets hand over and echo; the refuse target hands over
under a non-101 status, which the route must refuse before any response byte; the ordinary target
answers with the finite body the client parses. -/
def c2Handler {cap : Nat} :
    HttpServerLeanin.PinnedStreamingUpgradeHandler AppContext (HttpServerLeanin.UpgradeChannel cap) :=
  fun _context request =>
    let target := request.head.target
    if target == c2CtlTarget || target == c2CutTarget then
      pure (.handover echoHandover)
    else if target == c2RefuseTarget then
      pure (.handover
        { response := { status := c2RefusalStatus }
          continuation := fun _ _ => pure () })
    else if target == c2OrdinaryTarget then
      pure (.response
        { status := c2OrdinaryStatus, body := some (finiteSource c2OrdinaryBody) })
    else
      pure (.response { status := { code := 404 } })

/-! ## The loopback client -/

/-- A request head that announces no entity octets: the continuation reads everything after it as
protocol data, which is exactly what the shared tail is. -/
def handoverHead (target : String) : ByteArray :=
  ("GET " ++ target
      ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: c2-test\r\n\r\n").toUTF8

/-- The control exchange's request: its head immediately followed by the shared tail in one send. -/
def c2CtlRequest : ByteArray := handoverHead c2CtlTarget ++ c2Tail

/-- The refused exchange's request: no tail, because no continuation runs for it. -/
def c2RefuseRequest : ByteArray := handoverHead c2RefuseTarget

/-- The distinct 101 target's request: the same shared tail after a bodyless handover head. -/
def c2CutRequest : ByteArray := handoverHead c2CutTarget ++ c2Tail

/-- The ordinary exchange's request: it asks this route to close, so the exchange ends at that
connection's end rather than waiting for a further request. -/
def c2OrdinaryRequest : ByteArray :=
  ("GET " ++ c2OrdinaryTarget
      ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- The bound address the route publishes, handed to the check's client once the group listens. -/
structure Announce where
  state : Std.Mutex (Option Std.Net.SocketAddress)
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit :=
  announce.state.atomically do
    set (some address)
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO Std.Net.SocketAddress :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some address => return address
      | none =>
        throw (IO.userError "C2: the route woke without publishing its bound address"))

/-- Send one request on a fresh connection and read every response byte through that connection's
end. -/
def exchange (address : Std.Net.SocketAddress) (request : ByteArray) : IO ByteArray := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client request)
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 65536) with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- The four exchanges and the recorder's contents after the refusal and after the last exchange,
so a refusal is attributed to the request that added it and a later request that added another is
visible. -/
structure C2Run where
  ctlWire : ByteArray
  refuseWire : ByteArray
  refusalsAfterRefuse : Array HttpServerLeanin.HandoverRefusal
  ordinaryWire : ByteArray
  cutWire : ByteArray
  refusalsAfterCut : Array HttpServerLeanin.HandoverRefusal

def c2Client (recorded : IO.Ref (Array HttpServerLeanin.HandoverRefusal))
    (address : Std.Net.SocketAddress) : IO C2Run := do
  let ctlWire ← exchange address c2CtlRequest
  let refuseWire ← exchange address c2RefuseRequest
  let refusalsAfterRefuse ← recorded.get
  let ordinaryWire ← exchange address c2OrdinaryRequest
  let cutWire ← exchange address c2CutRequest
  let refusalsAfterCut ← recorded.get
  pure
    { ctlWire := ctlWire
      refuseWire := refuseWire, refusalsAfterRefuse := refusalsAfterRefuse
      ordinaryWire := ordinaryWire
      cutWire := cutWire, refusalsAfterCut := refusalsAfterCut }

/-! ## Assertions -/

/-- Whether `wire` parses as the declared 101 head and the raw bytes after that head are exactly
`tail`. The suffix is the raw decoder remainder, never a substring search. -/
def checkHandoverEcho (label : String) (wire tail : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
    reportFailure label s!"the response head does not parse: {reprStr error}"
    pure false
  | .ok (head, rest) => do
    let statusOk ← checkEq
      s!"{label}: the handover commits the 101 response head the handler declared"
      c2SwitchingStatus.code head.status.code
    let restOk ← checkEqBytes
      s!"{label}: the bytes after the parsed head are exactly the shared tail the client sent"
      tail rest
    pure (statusOk && restOk)

/-- Whether the recorder holds exactly the one refusal the refused handover must produce, built
from the same status the handler returned. -/
def checkSingleRefusal (label : String)
    (seen : Array HttpServerLeanin.HandoverRefusal) : IO Bool :=
  let expected : HttpServerLeanin.HandoverRefusal := .statusNotSwitching c2RefusalStatus
  if seen == #[expected] then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"recorded {describeRefusals seen}; expected exactly {describeRefusals #[expected]}"
    pure false

/-! ## The scenario -/

/-- One group-carrier `serveH1CarrierGroupPinnedStreamingUpgrade` on a consumer-owned context and executor, four accepted
loopback connections, and every outcome of the run observed. -/
def runCheck : IO Bool := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let recorded ← IO.mkRef (#[] : Array HttpServerLeanin.HandoverRefusal)
  let context : AppContext := { owner := "c2-pinned-upgrade" }
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => recorded.modify fun seen => seen.push refusal
  -- The public group-carrier route starts its own carriers and binds the caller's address; it
  -- runs to completion when its four accepted connections have drained.
  let server ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor context 1 (LeanIn.Runtime.loopback 0)
          c2Handler onRefusal (forceHandoff := true) (count? := some 4)
          (announce := fun address _ => Announce.publish announce address)
      pure outcome)
    _root_.Task.Priority.dedicated
  let address ← Announce.wait announce
  let run ← c2Client recorded address
  let served ← match ← IO.wait server with
    | .error error => do
      reportFailure "C2: the route's outer task completes and returns Except.ok ()"
        s!"the route task failed: {error}"
      pure false
    | .ok outcome =>
      match outcome with
      | .ok () => do
        IO.println "PASS C2: the route's outer task completes and returns Except.ok ()"
        pure true
      | .error error => do
        reportFailure "C2: the route's outer task completes and returns Except.ok ()"
          s!"the route returned the error {error}"
        pure false
  LeanIn.Runtime.Io.stop
  let ctlPresentOk ← checkWirePresent
    "C2: the control handover carries response bytes under the wire-presence detector"
    run.ctlWire
  let ctlEchoOk ← checkHandoverEcho
    "C2: the control handover" run.ctlWire c2Tail
  let refuseAbsentOk ← checkWireAbsent
    "C2: the refused connection commits no response bytes under the same ByteArray.isEmpty detector"
    run.refuseWire
  let refuseCallbackOk ← checkSingleRefusal
    "C2: the callback holds exactly .statusNotSwitching for the handler's status after the refusal"
    run.refusalsAfterRefuse
  let ordinaryOk ← match parseWireResponse run.ordinaryWire with
    | .error detail => do
      reportFailure "C2: the ordinary response parses after the refusal" detail
      pure false
    | .ok parsed => do
      let statusOk ← checkEq
        "C2: the ordinary response status is the status the handler returned"
        c2OrdinaryStatus.code parsed.statusCode
      let bodyOk ← checkEqBytes
        "C2: the ordinary response body is exactly the bytes the handler's source yields"
        c2OrdinaryBody parsed.body
      pure (statusOk && bodyOk)
  let cutEchoOk ← checkHandoverEcho
    "C2: the distinct 101 target handover" run.cutWire c2Tail
  let refusalOnceOk ← checkSingleRefusal
    "C2: the callback still holds only the one refusal after all four connections"
    run.refusalsAfterCut
  pure
    (served && ctlPresentOk && ctlEchoOk && refuseAbsentOk && refuseCallbackOk
      && ordinaryOk && cutEchoOk && refusalOnceOk)

end C2PinnedUpgradeContract

open C2PinnedUpgradeContract

def main : IO UInt32 := do
  let passed ← runCheck
  if passed then do
    IO.println "C2 pinned upgrade contract: all assertions passed"
    pure 0
  else do
    IO.println "C2 pinned upgrade contract: at least one assertion failed"
    pure 1

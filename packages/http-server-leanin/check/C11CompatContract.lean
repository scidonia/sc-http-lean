/-
  C11: the buffered `Compat` route serves a stock `Std.Http.Server.Handler`.

  Actor: a consumer of `http-server-leanin` that owns an executor, a `ServerContext`, a
  `LeanIn.Runtime.Listener` bound on `127.0.0.1`, the caller thread's runtime loop continuation,
  and one stock `Std.Http.Server.Handler` value for its own state.

  Boundary: the public `HttpServerLeanin.Compat.serveH1SinglePinnedBuffered` route, started with
  `LeanIn.Runtime.runOn` on the caller-owned loop and executor and serving the caller's
  already-bound listener. The exchange is a real loopback TCP exchange between the check-owned
  client and that listener; no internal adapter call is asserted, and no external network,
  model, file, or host wall clock supplies a value the assertions read.

  Given: one stock `Std.Http.Server.Handler` value whose `onContinue` returns false and whose
  `onFailure` bumps a failure counter, while `onRequest` bumps a dispatch counter at entry,
  before reading its `Std.Http.Body.Stream` to completion, records the bytes, and returns a
  response with status `.created`, its own distinct named field, and exactly the bytes it read
  as its body. A separate probe counter is bumped exactly once by the check itself before the
  exchanges, through the same helper the hook counters use, so every run shows the counter
  detector observes an increment. The route's configuration is the default one, and the
  client's request body is known in advance.

  When: one client performs two exchanges in sequence on the same served route and handler
  state. In the complete exchange it sends `POST /c11/echo HTTP/1.1` with `Host`,
  `Expect: 100-continue`, a positive `Content-Length`, and `Connection: close`, reads the
  complete interim 100 head, sends the body in two separate `send` calls, and reads the rest
  of the connection to end of file. In the truncated exchange that follows it sends the same
  head, reads the complete interim 100, sends no body byte, half-closes the write side with
  `LeanIn.Net.Tcp.shutdown`, and reads the connection to end of file without asserting what
  its final wire carries.

  Then:
    C11 — the complete exchange's interim head is status 100 `Continue`; the handler is
          dispatched exactly once by that exchange and its recorded request body is exactly
          the sent body; the probe counter reads exactly one, so this run's detector is shown
          to observe an increment; the parsed final status code, raw reason phrase, named
          field, and framed body bind to the response the handler returned for that request,
          and that body is exactly the sent body; the returned status is `.created` and the
          field value is the one the handler supplied; the handler's `onContinue` and
          `onFailure` callbacks are never invoked. The truncated exchange leaves the handler's
          dispatch count at the first exchange's one, the recorded-bodies array size at one,
          and the recorded returned-response marker at the first exchange's response, because
          a route that dispatched before buffering would have entered `onRequest` for the body
          the client never sent.

  The route generates no `Date`, so no assertion reads one and no host-clock value is fixed
  here.

  Why: the package's buffered route is the supported way to serve a stock
  `Std.Http.Server.Handler` over LeanIn, and these assertions pin what a consumer observes
  about its request-body delivery, dispatch count, response conversion, and its documented
  policy of not consulting the stock `onContinue` and `onFailure` hooks.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c11-check && lake exe http-server-leanin-c11-check'
-/
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Http.Server
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open LeanIn.Runtime

namespace C11CompatContract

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

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def checkTrue (label : String) (proposition : Bool) (detail : String) : IO Bool :=
  if proposition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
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

/-! ## The wire response head

  The contract reads the first status line and head of a raw wire reply itself, because the
  incremental response decoder treats 100–199 as interim heads and skips them; the interim 100
  is the head this scenario must observe as it was written. -/

/-- The offset of the CRLFCRLF that ends a response head, or `none` before a complete one. -/
partial def findHeadEnd (bytes : ByteArray) : Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i + 3 < bytes.size then
      if bytes.get! i == 0x0D && bytes.get! (i + 1) == 0x0A
          && bytes.get! (i + 2) == 0x0D && bytes.get! (i + 3) == 0x0A then
        some i
      else go (i + 1)
    else none
  go 0

/-- A response head as the wire spells it. -/
structure RawHead where
  version : String
  code : Nat
  reason : String
  fields : Array (String × String)
deriving Repr

def parseStatusLine (line : String) : Except String (String × Nat × String) := do
  match line.splitOn " " with
  | version :: code :: rest =>
      match code.toNat? with
      | some n => pure (version, n, String.intercalate " " rest)
      | none => throw s!"the status line code {reprStr code} is not decimal"
  | _ => throw s!"the status line {reprStr line} is missing a field"

def parseFieldLine (line : String) : Except String (String × String) := do
  match line.splitOn ":" with
  | name :: rest =>
      pure (name.trimAscii.toString.toLower, (String.intercalate ":" rest).trimAscii.toString)
  | _ => throw s!"the field line {reprStr line} has no colon"

def parseHeadBlock (block : ByteArray) : Except String RawHead := do
  let text ← match String.fromUTF8? block with
    | some text => pure text
    | none => throw "the response head is not UTF-8"
  match text.splitOn "\r\n" with
  | [] => throw "the response head has no status line"
  | line :: fieldLines =>
      let (version, code, reason) ← parseStatusLine line
      let parsed ← fieldLines.mapM parseFieldLine
      pure { version, code, reason, fields := parsed.toArray }

/-- Split the first head from its bytes and return the bytes after it. -/
def takeHead (bytes : ByteArray) : Except String (RawHead × ByteArray) := do
  let stop ← match findHeadEnd bytes with
    | some stop => pure stop
    | none => throw s!"no complete response head in {bytes.size} bytes: {describeBytes (bytes.extract 0 (min bytes.size 160))}"
  let head ← parseHeadBlock (bytes.extract 0 stop)
  pure (head, bytes.extract (stop + 4) bytes.size)

def fieldValues (head : RawHead) (name : String) : Array String :=
  head.fields.filterMap fun (field, value) => if field == name.toLower then some value else none

def fieldValue? (head : RawHead) (name : String) : Option String :=
  (fieldValues head name)[0]?

/-! ## The incremental response decoder

  The final response is parsed by the shared decoder so the body is read through its own
  framing rather than by slicing the raw bytes. -/

structure ParsedResponse where
  statusCode : Nat
  headers : Array Http.Header
  body : ByteArray
  next : Http.Wire.DecoderState

def decodeResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ =>
    throw s!"the served response did not deliver a complete response ({wire.size} bytes arrived)"
  | .terminal _ =>
    throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      pure { statusCode := head.status.code, headers := head.headers, body, next }

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let decoded ← decodeResponse wire
  match Http.Wire.Decoder.endOfInput decoded.next with
  | .terminal _ => pure decoded
  | .error error => throw s!"the served response body does not complete: {repr error}"
  | _ => throw "the served response body did not reach its terminal state"

/-! ## The loopback client -/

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

def connect (port : Nat) : LeanIn.Task.EAsync IO.Error (LeanIn.Net.Tcp.Client) :=
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Read until a complete response head has arrived, returning the head's bytes and the
bytes that followed it in the same reads. -/
partial def readHead (client : LeanIn.Net.Tcp.Client) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  match findHeadEnd buf with
  | some stop => pure (buf.extract 0 (stop + 4), buf.extract (stop + 4) buf.size)
  | none =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => throw (IO.userError "the connection ended before a complete response head")
      | some bytes => readHead client (buf ++ bytes)

/-! ## One served `Compat` route on a caller-owned loop -/

/-- Bind a listener on `127.0.0.1` and serve `state` through the public
`HttpServerLeanin.Compat.serveH1SinglePinnedBuffered` route on the caller-owned loop and executor, run the client
program against that listener, then stop the executor and drain the serve task. -/
def withServedCompatRoute {σ : Type} [Std.Http.Server.Handler σ] (state : σ)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let program : LeanIn.Task.EAsync IO.Error α := do
      let serveHandle ← LeanIn.Task.MonadAsync.spawn
        (HttpServerLeanin.Compat.serveH1SinglePinnedBuffered context listener state)
      let outcome : Except IO.Error α ← try
          let value ← client port
          pure (.ok value)
        catch error =>
          pure (.error error)
      monadLift executor.stop
      let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
      match outcome with
      | .ok value => pure value
      | .error error => throw error
    LeanIn.Runtime.runOn loop executor program

/-! ## The stock handler value -/

def stdHeader (name value : String) : IO (Std.Http.Header.Name × Std.Http.Header.Value) := do
  let name ← match Std.Http.Header.Name.ofString? name with
    | some name => pure name
    | none => throw (IO.userError s!"the check's header name {reprStr name} is invalid")
  let value ← match Std.Http.Header.Value.ofString? value with
    | some value => pure value
    | none => throw (IO.userError s!"the check's header value {reprStr value} is invalid")
  pure (name, value)

/-- The observable head and body of the response a handler invocation returns. -/
structure ReturnedResponse where
  statusCode : Nat
  reason : String
  fieldValue : String
  body : ByteArray

/-- The stock handler's own state: the wire-level facts the check compares with, and the
records of what the handler was asked to do. -/
structure EchoState where
  fieldName : Std.Http.Header.Name
  fieldValue : Std.Http.Header.Value
  records : IO.Ref (Array ByteArray)
  dispatches : IO.Ref Nat
  continues : IO.Ref Nat
  failures : IO.Ref Nat
  probe : IO.Ref Nat
  returned : IO.Ref (Option ReturnedResponse)

/-- Bump one `Nat` counter held by an `IO.Ref`. -/
def bumpCounter (counter : IO.Ref Nat) : IO Unit :=
  counter.modify (fun count => count + 1)

/-- Read a stock body to its end, returning every byte it supplies. -/
partial def drainStockBody (body : Std.Http.Body.Stream) : Std.Async.Async ByteArray := do
  let mut received := ByteArray.empty
  let mut reading := true
  while reading do
    match ← Std.Http.Body.recv body with
    | some chunk => received := received ++ chunk.data
    | none => reading := false
  pure received

instance : Std.Http.Server.Handler EchoState where
  ResponseBody := Std.Http.Body.Stream
  responseBodyInstance := Std.Http.Body.instStream
  onRequest := fun state request => do
    (monadLift (bumpCounter state.dispatches) : Std.Async.ContextAsync Unit)
    let received ← drainStockBody request.body
    (monadLift (state.records.modify (fun seen => seen.push received) : IO Unit) :
      Std.Async.ContextAsync Unit)
    let line : Std.Http.Response.Head :=
      { status := .created
        headers := Std.Http.Headers.empty.insert state.fieldName state.fieldValue }
    let body ← (monadLift (show Std.Async.Async Std.Http.Body.Stream from
      Std.Http.Body.stream fun stream => do
        unless received.isEmpty do stream.send ⟨received, #[]⟩
        stream.close) : Std.Async.ContextAsync Std.Http.Body.Stream)
    let response : Std.Http.Response Std.Http.Body.Stream := { line, body }
    (monadLift (state.returned.set (some {
        statusCode := line.status.toCode.toNat
        reason := line.status.reasonPhrase
        fieldValue := state.fieldValue.value
        body := received }) : IO Unit) : Std.Async.ContextAsync Unit)
    pure response
  onFailure := fun state _error => do
    (monadLift (bumpCounter state.failures) : Std.Async.Async Unit)
  onContinue := fun state _head => do
    (monadLift (bumpCounter state.continues) : Std.Async.Async Unit)
    pure false

/-! ## The exchange -/

/-- The request head the client sends before the route's interim answer. -/
def requestHead (target : String) (body : ByteArray) : ByteArray :=
  ("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n"
    ++ "Expect: 100-continue\r\nContent-Length: " ++ toString body.size
    ++ "\r\nConnection: close\r\n\r\n").toUTF8

structure Exchange where
  interim : RawHead
  finalWire : ByteArray

/-- Send the head, read the interim answer, send the body in two separate sends, then read to
end of file. The body is withheld until the interim head has arrived. -/
def echoExchange (port : Nat) (target : String) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error Exchange := do
  let client ← connect port
  LeanIn.Net.Tcp.send client (requestHead target body)
  let (headBytes, rest) ← readHead client ByteArray.empty
  let interim ← match takeHead headBytes with
    | .ok (head, _) => pure head
    | .error detail => throw (IO.userError detail)
  LeanIn.Net.Tcp.send client (body.extract 0 1)
  LeanIn.Net.Tcp.send client (body.extract 1 body.size)
  let eof ← readToEnd client
  pure { interim, finalWire := rest ++ eof }

/-- Send the head, read the interim answer, send no body byte, half-close the write side with
`Tcp.shutdown`, and read the connection to end of file. -/
def truncatedExchange (port : Nat) (target : String) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error Exchange := do
  let client ← connect port
  LeanIn.Net.Tcp.send client (requestHead target body)
  let (headBytes, rest) ← readHead client ByteArray.empty
  let interim ← match takeHead headBytes with
    | .ok (head, _) => pure head
    | .error detail => throw (IO.userError detail)
  LeanIn.Net.Tcp.shutdown client
  let eof ← readToEnd client
  pure { interim, finalWire := rest ++ eof }

/-! ## C11 — the buffered route's observable exchange -/

def c11Target : String := "/c11/echo"

def c11SentBody : ByteArray := "C11-echoed-request-body".toUTF8

def c11FieldName : String := "X-C11-Returned"

def c11FieldValue : String := "c11-returned-head"

/-- The handler state as the first, complete exchange left it, sampled before the truncated
exchange starts. -/
structure FirstObservation where
  dispatches : Nat
  continues : Nat
  failures : Nat
  probe : Nat
  records : Array ByteArray
  returned : Option ReturnedResponse

/-- Both exchanges and the first exchange's observation, as the client returns them. -/
structure ExchangePair where
  complete : Exchange
  truncated : Exchange
  first : FirstObservation

def describeReturned : Option ReturnedResponse → String
  | none => "no returned response"
  | some r =>
    s!"status {r.statusCode} ({reprStr r.reason}), field {reprStr r.fieldValue}, body {describeBytes r.body}"

def checkReturned (first : FirstObservation) (sentBody : ByteArray)
    (exchange : Exchange) : IO Bool := do
  let interimCode ← checkEq
    "C11 [interim]: the interim status is 100" 100 exchange.interim.code
  let interimReason ← checkEqString
    "C11 [interim]: the interim reason is Continue" "Continue" exchange.interim.reason
  let dispatchOk ← checkEq
    "C11 [dispatch]: the handler is dispatched exactly once" 1 first.dispatches
  let bodyOk ←
    match first.records with
    | #[recorded] => do
      checkEqBytes
        "C11 [body]: the handler reads exactly the sent request body" sentBody recorded
    | _ => do
      reportFailure "C11 [body]: the handler reads exactly the sent request body"
        s!"the handler recorded {first.records.size} request bodies"
      pure false
  let probeOk ← checkEq
    "C11 [control]: the probe counter observes exactly one increment in this run" 1 first.probe
  let continuesOk ← checkEq
    "C11 [hooks]: the route never invokes the stock handler's onContinue" 0 first.continues
  let failuresOk ← checkEq
    "C11 [hooks]: the route never invokes the stock handler's onFailure" 0 first.failures
  let base := interimCode && interimReason && dispatchOk && bodyOk
    && probeOk && continuesOk && failuresOk
  let headAndBody ← match takeHead exchange.finalWire with
    | .error detail => do
      reportFailure "C11 [response]: the final response head parses" detail
      pure none
    | .ok (head, _) => do
      let decoded ← match parseWireResponse exchange.finalWire with
        | .ok decoded => pure (some decoded)
        | .error detail => do
          reportFailure "C11 [response]: the final response body completes" detail
          pure none
      match decoded with
      | none => pure none
      | some decoded => pure (some (head, decoded))
  match headAndBody with
  | none => pure false
  | some (head, decoded) => do
    let echoedOk ← checkEqBytes
      "C11 [response]: the parsed final body is exactly the sent request body"
      sentBody decoded.body
    match first.returned with
    | none => do
      reportFailure
        "C11 [response]: the parsed final response binds to the returned response"
        "the handler recorded no returned response"
      pure (base && echoedOk && false)
    | some returned => do
      let codeOk ← checkEq
        "C11 [response]: the parsed final status is the returned response's status"
        returned.statusCode head.code
      let reasonOk ← checkEqString
        "C11 [response]: the parsed final reason is the returned response's reason"
        returned.reason head.reason
      let fieldOk ← checkEqString
        "C11 [response]: the parsed named field is the returned response's field"
        returned.fieldValue (fieldValue? head c11FieldName |>.getD "")
      let sourceOk ← checkEqBytes
        "C11 [response]: the parsed final body is the body the handler returned"
        returned.body decoded.body
      let createdOk ← checkEq
        "C11 [response]: the returned status is the handler's .created status"
        Std.Http.Status.created.toCode.toNat returned.statusCode
      let createdReasonOk ← checkEqString
        "C11 [response]: the returned reason is the .created status's reason"
        Std.Http.Status.created.reasonPhrase returned.reason
      let fieldValueOk ← checkEqString
        "C11 [response]: the returned field value is the handler's own"
        c11FieldValue returned.fieldValue
      pure (base && codeOk && reasonOk && fieldOk && sourceOk && echoedOk && createdOk
        && createdReasonOk && fieldValueOk)

/-- The truncated exchange leaves the first exchange's dispatch count, recorded body, and
returned response in place: a route that dispatched before buffering would have entered
`onRequest` for the body the client never sent. -/
def checkTruncated (state : EchoState) (sentBody : ByteArray) (pair : ExchangePair) :
    IO Bool := do
  let dispatchCount ← state.dispatches.get
  let dispatchOk ← checkEq
    "C11 [truncated]: the truncated exchange leaves the dispatch count at the first exchange's one"
    1 dispatchCount
  let records ← state.records.get
  let recordsOk ← checkEq
    "C11 [truncated]: the truncated exchange leaves exactly one recorded request body"
    1 records.size
  let returned ← state.returned.get
  let markerOk ← checkTrue
    "C11 [truncated]: the recorded returned response is still the first exchange's"
    (match pair.first.returned, returned with
      | some first, some current =>
        current.statusCode == first.statusCode && current.reason == first.reason
          && current.fieldValue == first.fieldValue && current.body == first.body
          && current.body == sentBody
      | _, _ => false)
    s!"the first exchange recorded {describeReturned pair.first.returned}; after the truncated exchange {describeReturned returned}; the intact first response carries {describeBytes sentBody}"
  pure (dispatchOk && recordsOk && markerOk)

def runC11 : IO Bool := do
  let header ← stdHeader c11FieldName c11FieldValue
  let records ← IO.mkRef (#[] : Array ByteArray)
  let dispatches ← IO.mkRef (0 : Nat)
  let continues ← IO.mkRef (0 : Nat)
  let failures ← IO.mkRef (0 : Nat)
  let probe ← IO.mkRef (0 : Nat)
  let returned ← IO.mkRef (none : Option ReturnedResponse)
  let state : EchoState :=
    { fieldName := header.1
      fieldValue := header.2
      records, dispatches, continues, failures, probe, returned }
  bumpCounter probe
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error ExchangePair := do
    let complete ← echoExchange port c11Target c11SentBody
    let firstDispatches ← (monadLift (dispatches.get : IO Nat) :
      LeanIn.Task.EAsync IO.Error Nat)
    let firstContinues ← (monadLift (continues.get : IO Nat) :
      LeanIn.Task.EAsync IO.Error Nat)
    let firstFailures ← (monadLift (failures.get : IO Nat) :
      LeanIn.Task.EAsync IO.Error Nat)
    let firstProbe ← (monadLift (probe.get : IO Nat) :
      LeanIn.Task.EAsync IO.Error Nat)
    let firstRecords ← (monadLift (records.get : IO (Array ByteArray)) :
      LeanIn.Task.EAsync IO.Error (Array ByteArray))
    let firstReturned ← (monadLift (returned.get : IO (Option ReturnedResponse)) :
      LeanIn.Task.EAsync IO.Error (Option ReturnedResponse))
    let first : FirstObservation :=
      { dispatches := firstDispatches
        continues := firstContinues
        failures := firstFailures
        probe := firstProbe
        records := firstRecords
        returned := firstReturned }
    let truncated ← truncatedExchange port c11Target c11SentBody
    pure { complete, truncated, first }
  match ← withServedCompatRoute state client with
  | .error error => do
    reportFailure "C11: the two exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok pair => do
    let completeOk ← checkReturned pair.first c11SentBody pair.complete
    let truncatedOk ← checkTruncated state c11SentBody pair
    pure (completeOk && truncatedOk)

end C11CompatContract

open C11CompatContract

def main : IO UInt32 := do
  let ok ← runC11
  if ok then do
    IO.println "C11 Compat contract: all assertions passed"
    pure 0
  else do
    IO.println "C11 Compat contract: at least one assertion failed"
    pure 1

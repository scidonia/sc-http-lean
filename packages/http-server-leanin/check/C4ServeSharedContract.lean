/-
  C4: the package-local `serveShared` route forwards its handler's response to a real client.

  Actor: a consumer of `http-server-leanin` that owns a `ServerContext`, a bound
  `LeanIn.Runtime.Listener`, and the caller thread's runtime loop.

  Boundary: the public `HttpServerLeanin.serveShared` route, started with `LeanIn.Runtime.runOn`
  on the caller's `Runtime.withCarrierLoop` continuation and serving the consumer's already-bound
  listener; one ordinary exchange crosses that listener over `127.0.0.1`.

  Given: one caller-owned loop, one executor, a listener bound on `127.0.0.1` at an ephemeral
  port, and a `ServerContext` whose loop and executor are that same pair. The context's client
  pool is constructed for the same pair because the public context carries it; the handler never
  uses it. The handler returns a response with status 207 whose body source is a finite,
  in-memory, one-piece source carrying the exact bytes `C4-shared-handler-result`. The consumer
  runs `HttpServerLeanin.serveShared context listener handler` with `LeanIn.Runtime.runOn`.

  When: the consumer's deterministic loopback client sends one `GET /c4` request to the bound
  listener and reads the single response through connection close.

  Then: the actual wire response is parsed, and the parsed status code and parsed body bytes are
  bound to the status of the exact response the handler returned and to the bytes its body source
  yields. Presence of expected text in the raw bytes is not the assertion.

  Status: a 205 result whose source holds a marker emits none of the source's bytes and declares
  `Content-Length: 0` when the handler supplied no length or an explicit zero, while a nonzero
  declared length commits no response bytes; the 200 result carrying the same source in the same
  run is the affirmative control for the same raw-wire marker detector.

  Informational: a handler-produced 100 or 101 result commits no response head or bytes and
  closes the connection; a normal 200 result served in the same run is the positive control for
  the same response-byte detector.

  Why: C4 pins the shared-scheduled route forwarding the handler's result through the
  caller-owned listener and loop. It does not assert a handler-result type or an internal
  scheduling call, and it is not C5 pool evidence: the pool is context data and is never used.
  No keep-alive, streaming, malformed-request or limit behavior is covered.

  Run from the package directory:
    lake build http-server-leanin-c4-check && lake exe http-server-leanin-c4-check
-/
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open Http.Server

namespace C4ServeSharedContract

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

/-! ## The handler's response -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- Drain a body source the way the adapter does, returning exactly the bytes its reader yields.
A reader that reports an error fails here rather than yielding a partial body. -/
partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the handler's body source reported the error {detail}")
  go ByteArray.empty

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

/-! ## The loopback client -/

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- One ordinary request: a fixed target and a request-side close so the connection's end marks
the response's end. -/
def c4Request : ByteArray :=
  "GET /c4 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- The `Runtime.runOn` program: it starts the documented route on the caller's loop and executor
and keeps the serve task active on that loop. That start is the program's setup, not a boundary
action. The sole boundary action is then the check-owned loopback client sending one `GET /c4` to
the bound listener and reading every response byte until the connection closes. Teardown stops the
serving loop, whose accept loop drains and returns, and the wire bytes are returned as a value. -/
def serveAndExchange (context : HttpServerLeanin.ServerContext 256)
    (listener : LeanIn.Runtime.Listener)
    (handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256))
    (executor : LeanIn.Runtime.Executor 256) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let serveHandle ← LeanIn.Task.MonadAsync.spawn
    (HttpServerLeanin.serveShared context listener handler)
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client c4Request
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  monadLift executor.stop
  let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
  pure wire

/-! ## The scenario -/

def runCheck : IO Bool := do
  -- One executor; the listener is bound inside the loop continuation below, so its accept and
  -- every connection operation belong to the loop the context names.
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
    let handlerBody : ByteArray := "C4-shared-handler-result".toUTF8
    let bodySource : BodySource :=
      { length := some handlerBody.size, openReader := onePieceReader handlerBody }
    let handlerResponse : Http.Server.Response :=
      { status := { code := 207 }, body := some bodySource }
    let handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
      fun _context _request => pure handlerResponse
    -- The bytes the handler's own body source yields, not a retyped literal.
    let expectedBody ← drainSource bodySource
    let exchange ← LeanIn.Runtime.runOn loop executor
      (serveAndExchange context listener handler executor port)
    match exchange with
    | .error error => do
      reportFailure "C4: the consumer's one exchange completes" s!"the route failed: {error}"
      pure false
    | .ok wire => do
      IO.println "PASS C4: the serveShared route returns after its one exchange"
      match parseWireResponse wire with
      | .error detail => do
        reportFailure "C4: the served response parses" detail
        pure false
      | .ok parsed => do
        let statusOk ← checkEq
          "C4: the promised status is the status code of the response the handler returned"
          handlerResponse.status.code parsed.statusCode
        let bodyOk ← checkEqBytes
          "C4: the promised body is the bytes the handler's body source yields"
          expectedBody parsed.body
        pure (statusOk && bodyOk)

/-! ## One shared route for the response-status policy

  The status cases below serve several fixed responses through the same public `serveShared`
  route on one caller-owned loop and executor, so each assertive control and each refused result
  is observed under identical conditions. The context's clock is the harness clock and the pool's
  instant is fixed, so no assertion reads a wall clock. -/

/-- Read every byte the server sends until the connection ends. -/
def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- One connection and one request: connect, send the request, and read the response until the
connection ends. Each call is a fresh connection, so no exchange depends on another's state. -/
def exchange (port : Nat) (request : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client request
  readToEnd client

/-- Bind a listener on `127.0.0.1` and serve `handler` through the public `serveShared` route on
the caller-owned loop and executor, run the client program against that listener, then stop the
executor and drain the serve task. The listener, context, pool, and serve task all live inside the
`withCarrierLoop` continuation. The client program is the boundary action. -/
def withServedSharedRoute {α : Type}
    (handler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256))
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
        (HttpServerLeanin.serveShared context listener handler)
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

/-! ## Detectors shared by a control and its refusal -/

/-- Whether a target exchange produced response bytes at all. One detector judges both the
affirmative control and the exchange that must be refused before commitment. -/
def wirePresent (wire : ByteArray) : Bool :=
  wire.size > 0

def checkWirePresent (label : String) (wire : ByteArray) : IO Bool :=
  if wirePresent wire then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "no response bytes arrived"
    pure false

def checkWireAbsent (label : String) (wire : ByteArray) : IO Bool :=
  if wirePresent wire then do
    reportFailure label
      s!"{wire.size} response bytes arrived: {describeBytes (wire.extract 0 (min wire.size 160))}"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- Whether `haystack` contains `needle` as a contiguous byte run. A response head never spells a
body marker, so the marker's presence in the wire is a body byte the source supplied. -/
def bytesContain (needle haystack : ByteArray) : Bool :=
  let expected := needle.toList
  let actual := haystack.toList
  if expected.isEmpty then true
  else
    (List.range (actual.length - expected.length + 1)).any fun start =>
      (actual.drop start).take expected.length == expected

def checkBytesPresent (label : String) (needle haystack : ByteArray) : IO Bool :=
  if bytesContain needle haystack then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the wire does not carry the bytes the source supplies"
    pure false

def checkBytesAbsent (label : String) (needle haystack : ByteArray) : IO Bool :=
  if bytesContain needle haystack then do
    reportFailure label s!"the wire carries the body bytes {describeBytes needle}"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

/-! ## A 205 result emits no handler content -/

/-- The status code and head fields the wire carries, parsed by the shared response decoder
rather than by reading substrings of the raw bytes. -/
structure ParsedResponseHead where
  statusCode : Nat
  headers : Array Http.Header
  body : ByteArray

def parseWireResponseWithHeaders (wire : ByteArray) : Except String ParsedResponseHead := do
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

/-- The distinctive bytes a 205 result's source supplies and a 200 response must actually carry,
so one marker proves both that a body is emitted when it should be and that none is emitted when
it must not be. -/
def bodylessMarker : ByteArray := "c13-status-body-marker".toUTF8

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- The one source every result in this scenario returns: the 200 control must emit exactly the
bytes it yields, and each 205 result must emit none of them. -/
def markerSource : BodySource := finiteSource bodylessMarker

/-- The four targets this route answers: the affirmative control, the 205 whose length is absent,
the 205 whose zero length is explicit, and the 205 whose declared length is nonzero. -/
def bodylessControlTarget : String := "/c13-control"
def bodylessAbsentTarget : String := "/c13-205-absent-length"
def bodylessZeroTarget : String := "/c13-205-zero-length"
def bodylessNonzeroTarget : String := "/c13-205-nonzero-length"

/-- One request for a target on this route; the connection close ends the client's read. -/
def statusRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- A declared `Content-Length` field carrying the given count. -/
def declaredLengthHeader (length : Nat) :
    LeanIn.Task.EAsync IO.Error Http.Header :=
  match Http.Header.of? "Content-Length" (toString length) with
  | .ok header => pure header
  | .error error =>
      throw (.userError s!"the scenario's Content-Length field is invalid: {reprStr error}")

/-- The control result carries the marker with the source's computed length; the 205 results
carry the same source under an absent, zero, and nonzero declared length. -/
def bodylessHandler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request =>
    if request.head.target == bodylessControlTarget then
      pure { status := { code := 200 }, body := some markerSource }
    else if request.head.target == bodylessAbsentTarget then
      pure { status := { code := 205 }, body := some markerSource }
    else if request.head.target == bodylessZeroTarget then do
      let zero ← declaredLengthHeader 0
      pure { status := { code := 205 }, headers := #[zero], body := some markerSource }
    else if request.head.target == bodylessNonzeroTarget then do
      let nonzero ← declaredLengthHeader bodylessMarker.size
      pure { status := { code := 205 }, headers := #[nonzero], body := some markerSource }
    else
      pure { status := { code := 404 } }

def bodylessClient (port : Nat) : LeanIn.Task.EAsync IO.Error
    (ByteArray × ByteArray × ByteArray × ByteArray) := do
  let control ← exchange port (statusRequest bodylessControlTarget)
  let absent ← exchange port (statusRequest bodylessAbsentTarget)
  let zero ← exchange port (statusRequest bodylessZeroTarget)
  let nonzero ← exchange port (statusRequest bodylessNonzeroTarget)
  pure (control, absent, zero, nonzero)

/-- A 200 result's marker is the affirmative control for the detector the 205 assertions use: the
route commits the head, the marker's exact length, and the marker bytes themselves. -/
def checkBodylessControl (expectedMarker wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "C13 control: a 200 result is committed with the body marker" wire
  let markerOk ← checkBytesPresent
    "C13 control: the 200 result wire carries the marker its source supplies" expectedMarker wire
  match parseWireResponseWithHeaders wire with
  | .error detail => do
    reportFailure
      "C13 control: the 200 result carries the status and framing the handler returned" detail
    pure false
  | .ok parsed => do
    let statusOk ← checkEq
      "C13 control: the 200 result status is the status the handler returned" 200 parsed.statusCode
    let lengths := parsed.headers.filter fun header => header.nameEq "content-length"
    let countOk ← checkEq
      "C13 control: the 200 result declares exactly one Content-Length field" 1 lengths.size
    let valueOk ←
      match lengths[0]? with
      | some field =>
        checkEqString "C13 control: the 200 result declares the marker's length"
          (toString expectedMarker.size) field.value
      | none => do
        reportFailure "C13 control: the 200 result declares the marker's length"
          "no Content-Length field was served"
        pure false
    let bodyOk ← checkEqBytes
      "C13 control: the 200 result body is the bytes its source yields"
      expectedMarker parsed.body
    pure (presentOk && markerOk && statusOk && countOk && valueOk && bodyOk)

/-- A bodyless status result: the parsed response is the handler's status, carries exactly one
`Content-Length` field whose value is zero, and emits none of the source's bytes. -/
def checkBodylessResponse (expectedMarker : ByteArray) (scenario : String)
    (wire : ByteArray) : IO Bool := do
  match parseWireResponseWithHeaders wire with
  | .error detail => do
    reportFailure
      s!"{scenario}: the response is a complete status 205 with zero-length framing" detail
    pure false
  | .ok parsed => do
    let statusOk ← checkEq
      s!"{scenario}: the status is the status the handler returned" 205 parsed.statusCode
    let lengths := parsed.headers.filter fun header => header.nameEq "content-length"
    let countOk ← checkEq
      s!"{scenario}: the response declares exactly one Content-Length field" 1 lengths.size
    let valueOk ←
      match lengths[0]? with
      | some field =>
        checkEqString s!"{scenario}: the framing is zero length" "0" field.value
      | none => do
        reportFailure s!"{scenario}: the framing is zero length"
          "no Content-Length field was served"
        pure false
    let bodyOk ← checkEqBytes
      s!"{scenario}: the handler body source contributes no response bytes"
      ByteArray.empty parsed.body
    let markerOk ← checkBytesAbsent
      s!"{scenario}: the handler body source's marker never reaches the wire"
      expectedMarker wire
    pure (statusOk && countOk && valueOk && bodyOk && markerOk)

def runBodylessStatus : IO Bool := do
  let expectedMarker ← drainSource markerSource
  match ← withServedSharedRoute bodylessHandler bodylessClient with
  | .error error => do
    reportFailure "C13: the four status exchanges complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok (controlWire, absentWire, zeroWire, nonzeroWire) => do
    let controlOk ← checkBodylessControl expectedMarker controlWire
    let absentOk ← checkBodylessResponse expectedMarker "C13 205 with an absent length" absentWire
    let zeroOk ← checkBodylessResponse expectedMarker "C13 205 with an explicit zero length" zeroWire
    let nonzeroOk ← checkWireAbsent
      "C13: a nonzero declared Content-Length is refused before the response is committed"
      nonzeroWire
    pure (controlOk && absentOk && zeroOk && nonzeroOk)

/-! ## Informational handler results are refused before commitment -/

/-- The normal result that proves the route commits a response for the control exchange. -/
def informationalControlTarget : String := "/c14-control"
def informationalHundredTarget : String := "/c14-100"
def informationalSwitchingTarget : String := "/c14-101"

/-- The control response's finite body. -/
def informationalControlBody : ByteArray := "c14-informational-control-body".toUTF8

def informationalSource : BodySource := finiteSource informationalControlBody

/-- The core handler returns one final response: the control is a normal 200, and the two
informational results are the statuses whose heads the route must never commit. -/
def informationalHandler : HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request =>
    if request.head.target == informationalControlTarget then
      pure { status := { code := 200 }, body := some informationalSource }
    else if request.head.target == informationalHundredTarget then
      pure { status := { code := 100 } }
    else if request.head.target == informationalSwitchingTarget then
      pure { status := { code := 101 } }
    else
      pure { status := { code := 404 } }

def informationalClient (port : Nat) : LeanIn.Task.EAsync IO.Error
    (ByteArray × ByteArray × ByteArray) := do
  let control ← exchange port (statusRequest informationalControlTarget)
  let hundred ← exchange port (statusRequest informationalHundredTarget)
  let switching ← exchange port (statusRequest informationalSwitchingTarget)
  pure (control, hundred, switching)

/-- The 200 control confirms the route commits an ordinary response in the same run and through
the same detector the two informational exchanges are judged by. -/
def checkInformationalControl (expectedBody wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "C14 control: a normal 200 result is committed with response bytes" wire
  match parseWireResponseWithHeaders wire with
  | .error detail => do
    reportFailure "C14 control: the normal 200 result carries the status the handler returned" detail
    pure false
  | .ok parsed => do
    let statusOk ← checkEq
      "C14 control: the normal 200 result carries the status the handler returned" 200
      parsed.statusCode
    let bodyOk ← checkEqBytes
      "C14 control: the normal 200 result body is the bytes its source yields"
      expectedBody parsed.body
    pure (presentOk && statusOk && bodyOk)

def runInformationalRefusal : IO Bool := do
  let expectedBody ← drainSource informationalSource
  match ← withServedSharedRoute informationalHandler informationalClient with
  | .error error => do
    reportFailure "C14: the control and refusal exchanges complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok (controlWire, hundredWire, switchingWire) => do
    let controlOk ← checkInformationalControl expectedBody controlWire
    let hundredOk ← checkWireAbsent
      "C14: a 100 result commits no response head or bytes" hundredWire
    let switchingOk ← checkWireAbsent
      "C14: a 101 result commits no response head or bytes" switchingWire
    pure (controlOk && hundredOk && switchingOk)

end C4ServeSharedContract

open C4ServeSharedContract

def main : IO UInt32 := do
  let c4 ← runCheck
  let bodyless ← runBodylessStatus
  let informational ← runInformationalRefusal
  if c4 && bodyless && informational then do
    IO.println "C4 serveShared contract: all assertions passed"
    pure 0
  else do
    IO.println "C4 serveShared contract: at least one assertion failed"
    pure 1

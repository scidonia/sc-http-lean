/-
  C6: the executor-local `serve` route streams live request and response bodies.

  Actor: a consumer of `http-server-leanin` that owns an executor, a `ServerContext`, and a
  `LeanIn.Runtime.Listener` bound on `127.0.0.1` inside the caller's `Runtime.withCarrierLoop`
  continuation.

  Boundary: the public `HttpServerLeanin.serve` route, started with `LeanIn.Runtime.runOn` on the
  caller-owned loop and executor and serving the caller's already-bound listener. Every exchange
  is a real loopback TCP exchange; no internal adapter call is asserted and no external network,
  model, clock, or file is used.

  Given: every scenario builds its own executor, loop, listener, context, and pool; the handler's
  in-memory readers and sources are the only doubles. A scenario that expects its connection to
  end carries an explicit request that requires or forces that end: C6c sends the close directive
  the response must repeat, and the remaining cases end on a truncated request, a failed
  response source, or invalid response framing. Successful connection reuse is not this
  contract's subject.

  When: the check-owned loopback client sends its request and reads the response until the
  connection ends; C6a additionally shuts down only the client's write side after sending a
  truncated `Content-Length` body.

  Then:
    C6a — the request reader delivers the bytes already present before the typed truncation
          error, and only the error branch produces status 422 with the received prefix plus
          `|truncated`.
    C6b — an unknown-length response sends its head and its piece before the source failure, so
          the parsed response is chunked, carries exactly `stream`, and ends without a terminal
          chunk; a complete response parsed by the same decoder is the completion control.
    C6c — the response carries exactly one `Connection` field, whose value is the same named
          close directive the client sent, while the handler supplies `keep-alive`; the parsed
          status and body stay bound to the handler's result.
    C6d — the same `wirePresent` detector finds the valid control's response bytes and finds no
          response bytes for a handler response carrying two identical `Content-Length` fields.
    Status — a 205 result with a supplied body source emits no handler bytes and zero-length
          framing, whether the length is absent or explicitly zero, and a nonzero declared length
          is refused before the head is committed; a 200 result with the same source is the
          affirmative control for the same detector.
    Informational — a handler-produced 100 or 101 result commits no response head or bytes,
          while a normal 200 result on the same route is the positive control.

  Why: the package route is the supported way to serve an HTTP handler over LeanIn, and these
  assertions pin what a consumer observes about live request and response bodies, response
  framing, and the response-status policy the adapter applies before it commits a head.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c6-check && lake exe http-server-leanin-c6-check'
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

namespace C6StreamingContract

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

/-- The response fields, status, and body bytes the wire carries, parsed by the shared response
decoder rather than by reading substrings of the raw bytes. -/
structure ParsedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- One pass of the public response decoder: the parsed head fields, the emitted body bytes, and
the decoder's successor state, so a caller can ask for completion separately. -/
structure DecodedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray
  next : Http.Wire.DecoderState

def decodeResponse (wire : ByteArray) : Except String DecodedResponse := do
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
      pure { statusCode := head.status.code, headers := head.headers, body := body, next := next }

/-- The response parsed and completed: the wire body ended exactly where its framing says. -/
def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let decoded ← decodeResponse wire
  match Http.Wire.Decoder.endOfInput decoded.next with
  | .terminal _ => pure { statusCode := decoded.statusCode, headers := decoded.headers, body := decoded.body }
  | .error error => throw s!"the served response body does not complete: {repr error}"
  | _ => throw "the served response body did not reach its terminal state"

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
connection ends. Each call is a fresh connection. -/
def exchange (port : Nat) (request : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client request
  readToEnd client

/-! ## One served route on a caller-owned loop -/

/-- Bind a listener on `127.0.0.1` and serve `handler` through the public `serve` route on the
caller-owned loop and executor, run the client program against that listener, then stop the
executor and drain the serve task. The listener, context, pool, and serve task all live inside
the `withCarrierLoop` continuation. The client program is the boundary action. -/
def withServedRoute {α : Type} (handler : Http.Server.Handler (HttpServerLeanin.ServerContext 256))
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
    -- A harness clock reads no wall clock; with the fixed pool instant below and no deadline in
    -- these exchanges, every run observes only its own inputs.
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let program : LeanIn.Task.EAsync IO.Error α := do
      let serveHandle ← LeanIn.Task.MonadAsync.spawn
        (HttpServerLeanin.serve context listener handler)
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

/-! ## C6a — the live request reader exposes available bytes before a truncated-body error -/

/-- The four bytes the client actually sends of its declared eight-byte body. -/
def c6aPrefix : ByteArray := "part".toUTF8

/-- The marker the handler adds only on the request body's typed error. -/
def c6aMarker : ByteArray := "|truncated".toUTF8

/-- The body the handler promises for a truncated request: the bytes it actually received plus
the truncation marker, not a retyped literal. -/
def c6aExpectedBody : ByteArray := c6aPrefix ++ c6aMarker

/-- Eight bytes declared, four supplied: the remainder the connection never delivers. -/
def c6aDeclaredLength : Nat := c6aPrefix.size + 4

def c6aRequest : ByteArray :=
  ("POST /c6a HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
      ++ toString c6aDeclaredLength ++ "\r\n\r\n").toUTF8 ++ c6aPrefix

/-- Pull the live request body, accumulating the pieces the connection actually supplied. Only a
typed body error selects the 422 branch; a completed body must not. -/
def c6aHandler : Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    let mut received := ByteArray.empty
    let mut truncated := false
    let mut reading := true
    while reading do
      match ← request.body.next with
      | .piece piece => received := received ++ piece
      | .end => reading := false
      | .error _ =>
        truncated := true
        reading := false
    if truncated then
      pure { status := { code := 422 }, body := some (finiteSource (received ++ c6aMarker)) }
    else
      pure { status := { code := 200 }, body := some (finiteSource "C6a-body-ended".toUTF8) }

/-- Send the truncated body, shut down only the write side, then read the response. -/
def c6aClient (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client c6aRequest
  LeanIn.Net.Tcp.shutdown client
  readToEnd client

def runC6a : IO Bool := do
  match ← withServedRoute c6aHandler c6aClient with
  | .error error => do
    reportFailure "C6a: the truncated request body is answered with status 422"
      s!"the route failed: {error}"
    pure false
  | .ok wire =>
    match parseWireResponse wire with
    | .error detail => do
      reportFailure "C6a: the truncated request body is answered with status 422" detail
      pure false
    | .ok parsed => do
      let statusOk ← checkEq
        "C6a: the truncated request body is answered with status 422" 422 parsed.statusCode
      let bodyOk ← checkEqBytes
        "C6a: the response body is the received prefix plus the truncation marker"
        c6aExpectedBody parsed.body
      pure (statusOk && bodyOk)

/-! ## C6b — the head and a piece precede the response source's failure -/

/-- The one piece the response source emits before it fails. -/
def c6bStreamPiece : ByteArray := "stream".toUTF8

/-- The complete control response's body, from a finite source. -/
def c6bControlBody : ByteArray := "C6b-complete-body".toUTF8

/-- The streaming source's reader: an empty piece, then the real piece, then an error. -/
def failingStreamReader : IO BodyReader := do
  let step ← IO.mkRef (0 : Nat)
  pure { next := do
    let n ← step.modifyGet fun n => (n, n + 1)
    if n == 0 then pure (.piece ByteArray.empty)
    else if n == 1 then pure (.piece c6bStreamPiece)
    else pure (.error "the response source failed after its one piece") }

/-- An unknown-length response body source: the route chooses its framing. -/
def failingStreamSource : BodySource :=
  { length := none, openReader := failingStreamReader }

def c6bStreamRequest : ByteArray :=
  "GET /c6b-stream HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def c6bControlRequest : ByteArray :=
  "GET /c6b-complete HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- The streaming response under test: the exact handler result whose status the assertion reads.
Its unknown-length source delivers one piece and then fails. -/
def c6bStreamResponse : Http.Server.Response :=
  { status := { code := 200 }, body := some failingStreamSource }

/-- The complete response used as the decoder's positive control: the exact handler result whose
status and body the assertion reads. -/
def c6bControlResponse : Http.Server.Response :=
  { status := { code := 200 }, body := some (finiteSource c6bControlBody) }

/-- Both named responses are handler results on the same route and run. -/
def c6bHandler : Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request =>
    if request.head.target == "/c6b-stream" then
      pure c6bStreamResponse
    else if request.head.target == "/c6b-complete" then
      pure c6bControlResponse
    else
      pure { status := { code := 404 } }

def c6bClient (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let streamed ← exchange port c6bStreamRequest
  let complete ← exchange port c6bControlRequest
  pure (streamed, complete)

def checkStreamedBeforeSourceError (wire : ByteArray) : IO Bool := do
  match decodeResponse wire with
  | .error detail => do
    reportFailure "C6b: the source failure follows a served head and piece" detail
    pure false
  | .ok decoded => do
    let statusOk ← checkEq
      "C6b: the streamed response status is the status the handler returned"
      c6bStreamResponse.status.code decoded.statusCode
    let encodings := decoded.headers.filter fun header => header.nameEq "transfer-encoding"
    let encodingCountOk ← checkEq
      "C6b: the streamed response carries exactly one Transfer-Encoding field"
      1 encodings.size
    let encodingValueOk ←
      match encodings[0]? with
      | some field =>
        checkEqString "C6b: the Transfer-Encoding field is chunked" "chunked" field.value
      | none => do
        reportFailure "C6b: the Transfer-Encoding field is chunked" "no Transfer-Encoding field was served"
        pure false
    let bodyOk ← checkEqBytes
      "C6b: the streamed body is exactly the piece the source emitted"
      c6bStreamPiece decoded.body
    let terminationOk ←
      match Http.Wire.Decoder.endOfInput decoded.next with
      | .error .chunkIncomplete => do
        IO.println "PASS C6b: the source failure closes the connection without a terminal chunk"
        pure true
      | .error error => do
        reportFailure "C6b: the source failure closes the connection without a terminal chunk"
          s!"expected the incomplete-chunk refusal, got {repr error}"
        pure false
      | _ => do
        reportFailure "C6b: the source failure closes the connection without a terminal chunk"
          "the decoder did not report an incomplete chunked body"
        pure false
    pure (statusOk && encodingCountOk && encodingValueOk && bodyOk && terminationOk)

/-- The positive control, through the same decoder: a complete response reaches its terminal
state, so the incomplete-chunk observation above is the streaming source's own outcome. -/
def checkCompleteControl (wire : ByteArray) : IO Bool := do
  match decodeResponse wire with
  | .error detail => do
    reportFailure "C6b: the complete control response parses with the same decoder" detail
    pure false
  | .ok decoded => do
    let statusOk ← checkEq
      "C6b: the complete control response status is the status the handler returned"
      c6bControlResponse.status.code decoded.statusCode
    let bodyOk ← checkEqBytes
      "C6b: the complete control response carries the bytes its source yields"
      c6bControlBody decoded.body
    let terminalOk ←
      match Http.Wire.Decoder.endOfInput decoded.next with
      | .terminal _ => do
        IO.println "PASS C6b: the decoder completes the control response at its end"
        pure true
      | .error error => do
        reportFailure "C6b: the decoder completes the control response at its end"
          s!"expected a terminal response, got {repr error}"
        pure false
      | _ => do
        reportFailure "C6b: the decoder completes the control response at its end"
          "the decoder did not report a terminal response"
        pure false
    pure (statusOk && bodyOk && terminalOk)

def runC6b : IO Bool := do
  match ← withServedRoute c6bHandler c6bClient with
  | .error error => do
    reportFailure "C6b: the source failure follows a served head and piece"
      s!"the route failed: {error}"
    pure false
  | .ok (streamedWire, controlWire) => do
    let streamedOk ← checkStreamedBeforeSourceError streamedWire
    let controlOk ← checkCompleteControl controlWire
    pure (streamedOk && controlOk)

/-! ## C6c — an explicit client close request governs the response close field -/

/-- The finite body the handler's source yields. -/
def c6cBody : ByteArray := "C6c-handler-body".toUTF8

def c6cBodySource : BodySource := finiteSource c6cBody

/-- The one handler result C6c serves: it advertises a keep-alive preference, while the client's
explicit close directive governs the connection field this scenario asserts. The assertion reads
this same value's status. -/
def c6cResponse : IO Http.Server.Response := do
  let keepAlive ←
    match Http.Header.of? "Connection" "keep-alive" with
    | .ok header => pure header
    | .error error =>
      throw (IO.userError s!"the scenario's keep-alive field is invalid: {reprStr error}")
  pure { status := { code := 200 }, headers := #[keepAlive], body := some c6cBodySource }

/-- The handler returns exactly the response the scenario builds for it. -/
def c6cHandler (response : Http.Server.Response) :
    Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context _request => pure response

/-- The one close directive this scenario sends and expects: it constructs the request and is the
value the parsed response's sole `Connection` field must equal. -/
def c6cConnectionDirective : String := "close"

def c6cRequest : ByteArray :=
  ("GET /c6c HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: " ++ c6cConnectionDirective
    ++ "\r\n\r\n").toUTF8

def c6cClient (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
  exchange port c6cRequest

def runC6c : IO Bool := do
  let expectedBody ← drainSource c6cBodySource
  let handlerResponse ← c6cResponse
  match ← withServedRoute (c6cHandler handlerResponse) c6cClient with
  | .error error => do
    reportFailure "C6c: the close exchange yields one parsed response"
      s!"the route failed: {error}"
    pure false
  | .ok wire =>
    match parseWireResponse wire with
    | .error detail => do
      reportFailure "C6c: the close exchange yields one parsed response" detail
      pure false
    | .ok parsed => do
      let connections := parsed.headers.filter fun header => header.nameEq "connection"
      let countOk ← checkEq
        "C6c: the response carries exactly one Connection field" 1 connections.size
      let valueOk ←
        match connections[0]? with
        | some field =>
          checkEqString
            "C6c: the connection field repeats the close directive the request carried"
            c6cConnectionDirective field.value
        | none => do
          reportFailure "C6c: the connection field repeats the close directive the request carried"
            "no Connection field was served"
          pure false
      let statusOk ← checkEq
        "C6c: the status is the status the handler returned"
        handlerResponse.status.code parsed.statusCode
      let bodyOk ← checkEqBytes
        "C6c: the body is the bytes the handler's source yields" expectedBody parsed.body
      pure (countOk && valueOk && statusOk && bodyOk)

/-! ## C6d — a duplicate handler Content-Length is refused before commitment -/

/-- The valid control exchange's finite body. -/
def c6dControlBody : ByteArray := "C6d-control-body".toUTF8

/-- The duplicated response's finite body; its declared length is derived from these bytes. -/
def c6dDuplicateBody : ByteArray := "dupl".toUTF8

def c6dControlRequest : ByteArray :=
  "GET /c6d-control HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

def c6dDuplicateRequest : ByteArray :=
  "GET /c6d-duplicate HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".toUTF8

/-- The control handler result, and a result carrying two identical `Content-Length` fields whose
value matches the finite source's byte count. -/
def c6dHandler : Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    if request.head.target == "/c6d-control" then
      pure { status := { code := 200 }, body := some (finiteSource c6dControlBody) }
    else if request.head.target == "/c6d-duplicate" then do
      let duplicate ←
        match Http.Header.of? "Content-Length" (toString c6dDuplicateBody.size) with
        | .ok header => pure header
        | .error error =>
          throw (IO.userError s!"the scenario's Content-Length field is invalid: {reprStr error}")
      pure {
        status := { code := 200 },
        headers := #[duplicate, duplicate],
        body := some (finiteSource c6dDuplicateBody) }
    else
      pure { status := { code := 404 } }

def c6dClient (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let control ← exchange port c6dControlRequest
  let duplicate ← exchange port c6dDuplicateRequest
  pure (control, duplicate)

def runC6d : IO Bool := do
  match ← withServedRoute c6dHandler c6dClient with
  | .error error => do
    reportFailure "C6d: the duplicate Content-Length response is refused before commitment"
      s!"the route failed: {error}"
    pure false
  | .ok (controlWire, duplicateWire) => do
    let controlOk ← checkWirePresent
      "C6d: the valid control exchange carries response bytes" controlWire
    let duplicateOk ← checkWireAbsent
      "C6d: the duplicate Content-Length exchange is refused before commitment" duplicateWire
    pure (controlOk && duplicateOk)

/-! ## A 205 response emits no handler content -/

/-- The distinctive bytes a 205 result's source supplies and a 200 response must actually carry,
so one marker proves both that a body is emitted when it should be and that none is emitted when
it must not be. -/
def bodylessMarker : ByteArray := "status-body-marker".toUTF8

/-- The four targets this route answers: the affirmative control, the 205 whose length is absent,
the 205 whose zero length is explicit, and the 205 whose declared length is nonzero. -/
def bodylessControlTarget : String := "/status-control"
def bodylessAbsentTarget : String := "/status-205-absent-length"
def bodylessZeroTarget : String := "/status-205-zero-length"
def bodylessNonzeroTarget : String := "/status-205-nonzero-length"

/-- One request for a target on this route; the connection close ends the client's read. -/
def statusRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

/-- A declared `Content-Length` field carrying the given count. -/
def declaredLengthHeader (length : Nat) : IO Http.Header := do
  match Http.Header.of? "Content-Length" (toString length) with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the scenario's Content-Length field is invalid: {reprStr error}")

/-- The control result carries the marker with its computed length; the 205 results carry the
same marker source under an absent, zero, and nonzero declared length. -/
def bodylessHandler : Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    if request.head.target == bodylessControlTarget then
      pure { status := { code := 200 }, body := some (finiteSource bodylessMarker) }
    else if request.head.target == bodylessAbsentTarget then
      pure { status := { code := 205 }, body := some (finiteSource bodylessMarker) }
    else if request.head.target == bodylessZeroTarget then do
      let zero ← declaredLengthHeader 0
      pure {
        status := { code := 205 },
        headers := #[zero],
        body := some (finiteSource bodylessMarker) }
    else if request.head.target == bodylessNonzeroTarget then do
      let nonzero ← declaredLengthHeader bodylessMarker.size
      pure {
        status := { code := 205 },
        headers := #[nonzero],
        body := some (finiteSource bodylessMarker) }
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
def checkBodylessControl (wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "control: a 200 result is committed with the body marker" wire
  let markerOk ← checkBytesPresent
    "control: the 200 result wire carries the marker its source supplies" bodylessMarker wire
  match parseWireResponse wire with
  | .error detail => do
    reportFailure "control: the 200 result carries the marker its source supplies" detail
    pure false
  | .ok parsed => do
    let statusOk ← checkEq
      "control: the 200 result status is the status the handler returned" 200 parsed.statusCode
    let lengths := parsed.headers.filter fun header => header.nameEq "content-length"
    let countOk ← checkEq
      "control: the 200 result declares exactly one Content-Length field" 1 lengths.size
    let valueOk ←
      match lengths[0]? with
      | some field =>
        checkEqString
          "control: the 200 result declares the marker's length"
          (toString bodylessMarker.size) field.value
      | none => do
        reportFailure "control: the 200 result declares the marker's length"
          "no Content-Length field was served"
        pure false
    let bodyOk ← checkEqBytes
      "control: the 200 result body is the marker its source supplies"
      bodylessMarker parsed.body
    pure (presentOk && markerOk && statusOk && countOk && valueOk && bodyOk)

/-- A bodyless status result: the parsed response is the handler's status, carries exactly one
`Content-Length` field whose value is zero, and emits none of the source's bytes. -/
def checkBodylessResponse (scenario : String) (wire : ByteArray) : IO Bool := do
  match parseWireResponse wire with
  | .error detail => do
    reportFailure s!"{scenario}: the response is a complete status 205 with zero-length framing"
      detail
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
      bodylessMarker wire
    pure (statusOk && countOk && valueOk && bodyOk && markerOk)

def runBodylessStatus : IO Bool := do
  match ← withServedRoute bodylessHandler bodylessClient with
  | .error error => do
    reportFailure "205: the four status exchanges complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok (controlWire, absentWire, zeroWire, nonzeroWire) => do
    let controlOk ← checkBodylessControl controlWire
    let absentOk ← checkBodylessResponse "205 with an absent length" absentWire
    let zeroOk ← checkBodylessResponse "205 with an explicit zero length" zeroWire
    let nonzeroOk ← checkWireAbsent
      "205: a nonzero Content-Length is refused before the response is committed" nonzeroWire
    pure (controlOk && absentOk && zeroOk && nonzeroOk)

/-! ## Informational handler results are refused before commitment -/

/-- The normal result that proves the route commits a response for the control exchange. -/
def informationalControlTarget : String := "/informational-control"
def informationalHundredTarget : String := "/informational-100"
def informationalSwitchingTarget : String := "/informational-101"

/-- The control response's finite body. -/
def informationalControlBody : ByteArray := "informational-control-body".toUTF8

/-- The core handler returns one final response: the control is a normal 200, and the two
informational results are the statuses whose heads the route must never commit. -/
def informationalHandler : Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request =>
    if request.head.target == informationalControlTarget then
      pure { status := { code := 200 }, body := some (finiteSource informationalControlBody) }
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
def checkInformationalControl (wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "control: a normal 200 result is committed with response bytes" wire
  match parseWireResponse wire with
  | .error detail => do
    reportFailure "control: the normal 200 result carries the status the handler returned" detail
    pure false
  | .ok parsed => do
    let statusOk ← checkEq
      "control: the normal 200 result carries the status the handler returned" 200
      parsed.statusCode
    pure (presentOk && statusOk)

def runInformationalRefusal : IO Bool := do
  match ← withServedRoute informationalHandler informationalClient with
  | .error error => do
    reportFailure "informational: the control and refusal exchanges complete on the served route"
      s!"the route failed: {error}"
    pure false
  | .ok (controlWire, hundredWire, switchingWire) => do
    let controlOk ← checkInformationalControl controlWire
    let hundredOk ← checkWireAbsent
      "informational: a 100 result commits no response head or bytes" hundredWire
    let switchingOk ← checkWireAbsent
      "informational: a 101 result commits no response head or bytes" switchingWire
    pure (controlOk && hundredOk && switchingOk)

end C6StreamingContract

open C6StreamingContract

def main : IO UInt32 := do
  let a ← runC6a
  let b ← runC6b
  let c ← runC6c
  let d ← runC6d
  let e ← runBodylessStatus
  let f ← runInformationalRefusal
  if a && b && c && d && e && f then do
    IO.println "C6 streaming contract: all assertions passed"
    pure 0
  else do
    IO.println "C6 streaming contract: at least one assertion failed"
    pure 1

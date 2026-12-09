/-
  C8: both core routes refuse a request whose framing fields are not one they can process, before
  any handler dispatch, and end the connection after the refusal.

  Actor: a package consumer that owns the caller's loop, executor, `ServerContext` created through
  `ServerContext.create`, and bound `LeanIn.Runtime.Listener`, together with a repository-local
  loopback client.

  Boundary: each public `HttpServerLeanin.serve`/`HttpServerLeanin.serveShared` route, invoked
  with `LeanIn.Runtime.runOn` inside the same `Runtime.withCarrierLoop` continuation that created
  the context and listener. Every observation is of a real TCP exchange on `127.0.0.1`; no
  internal adapter call, external network, model, or file is used. A `HarnessClock` supplies the
  pool controls with a fixed instant, so no assertion here observes elapsed time; each route
  still polls for accept with its own production `LeanIn.Runtime.Clock.live`, which these
  exchanges exercise but never measure.

  Given: each route run builds its own loop, executor, listener, context, handler, and handler
  results. The handler records the target of every request it is invoked for, so dispatch is
  observed separately from the wire response, and answers the valid control target with a finite,
  in-memory body. The valid control is one ordinary HTTP/1.1 request on a fresh socket. Each
  malformed request is sent on its own fresh socket; every HTTP/1.1 request carries no
  `Connection: close`, and the HTTP/1.0 case carries a complete valid chunked body. After a
  refusal response the consumer sends a distinct valid follow-up request naming another target on
  that same socket, and closes every client it opens before the executor stops.

  When: send the valid control; conflicting duplicate `Content-Length: 0` and
  `Content-Length: 1` fields; a non-decimal `Content-Length`; a `Content-Length` together with
  `Transfer-Encoding`; the non-final coding list `chunked, gzip`; the unsupported coding `gzip`
  alone; the unsupported coding `gzip` followed by final `chunked`; `identity, chunked`; and an
  HTTP/1.0 request carrying `Transfer-Encoding: chunked` with a complete valid chunked body.

  Then:
    Valid control — the parsed status and body equal the status of the exact handler result built
                    for the control target and the bytes its body source yields, and the handler
                    recorded an invocation for that target.
    Conflicting duplicate Content-Length fields, non-decimal Content-Length, Content-Length with
    Transfer-Encoding, non-final `chunked`, and final non-`chunked` `gzip` — status 400, exactly
    one parsed `Connection: close`, the
    same-socket follow-up observes only end-of-stream, and no handler invocation is recorded for
    the malformed target.
    `gzip, chunked` and `identity, chunked` — status 501 with the same close, follow-up, and
    no-dispatch assertions.
    HTTP/1.0 Transfer-Encoding — no status is asserted; no handler invocation is recorded, the
    same-socket follow-up observes only end-of-stream, and a parsed response, when one was
    written, carries the route's single `Connection: close`.
    Both routes produce the same outcomes. The valid control is the same-run affirmation of the
    route/response detector; the close field is asserted only when a response was written.

  Why: a parsed request head is not a framed request unless its route-relevant framing is valid,
  and a refusal must precede handler dispatch and must not leave a reusable connection.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c8-check && lake exe http-server-leanin-c8-check'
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
import LeanIn.Task.Error
import TransportLeanin.Config
import TransportLeanin.Pool

open Http

namespace C8RequestFramingContract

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

/-- The status, parsed fields, and body bytes one served response carries. -/
structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- One complete response parsed from all of its wire bytes, with its framing ended exactly where
the decoder says it ends. -/
def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ => throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
          pure { version := head.version, statusCode := head.status.code,
                 headers := head.headers, body }
      | .error error => throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

/-! ## Reading one response from an open connection

  A refusal response is followed by the connection's end, but the consumer must not read past a
  response the route kept reusable either: the decoder stops at exactly the framed end, and a
  peer's end-of-stream or a transport failure before a response completes is returned as an
  explicit outcome rather than thrown during setup. Only an observed end-of-stream counts as a
  closed peer, so a transport failure cannot satisfy a closure assertion. -/

/-- What one read of a response from an open connection produced. -/
inductive ReadOutcome where
  /-- A complete response, parsed to its framed end. -/
  | complete (response : ParsedResponse)
  /-- A receive on this connection reported end-of-stream (`none`) before a complete response
  arrived. This is the only observation that makes a connection closed. -/
  | closed (detail : String)
  /-- A transport error, or bytes that are not a response this framing accepts. -/
  | failed (detail : String)

partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (received : Nat) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.closed s!"the peer closed before a complete response ({received} bytes arrived)")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.failed s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.failed "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body (received + bytes.size)
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.failed "the served response did not deliver a parsed head")
            | some head =>
                pure (.complete
                  { version := head.version
                    statusCode := head.status.code
                    headers := head.headers
                    body })
        | _ =>
            readResponseLoop client next body (received + bytes.size)

/-- Read one response from an already-connected client, stopping at its framed end. -/
def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty 0

/-- Read once to establish that the peer ended the stream: only a `Tcp.recv` that returns `none`
is a closed connection. Bytes or an error on that read leave closure unestablished, so they are
reported as a failure rather than as a close. -/
def readClosedConfirmation (client : LeanIn.Net.Tcp.Client) (detail : String) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"{detail}; the confirming receive failed instead of ending: {error}")
  | .ok none => pure (.closed detail)
  | .ok (some bytes) =>
      pure (.failed
        s!"{detail}; the confirming receive returned {bytes.size} bytes instead of ending")

/-- Send one request and read exactly one response. A send the peer refuses does not by itself
establish closure: a subsequent receive must report end-of-stream before the outcome is closed. -/
def sendThenRead (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let sent : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.send client request
      pure (.ok ())
    catch error =>
      pure (.error error)
  match sent with
  | .error error =>
      readClosedConfirmation client s!"the connection refused the request: {error}"
  | .ok () => readOneResponse client

/-! ## The connection fields, parsed once -/

/-- The `Connection` fields of a parsed response, matched case-insensitively by name. -/
def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def describeConnectionFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", " (fields.toList.map fun field => reprStr field.value)

/-- A response that ends its connection carries exactly one `Connection: close`. -/
def checkOneCloseField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.size != 1 then do
    reportFailure label
      s!"expected exactly one Connection field, got {fields.size}: {describeConnectionFields fields}"
    pure false
  else
    match fields[0]? with
    | none => do
      reportFailure label "no Connection field was served"
      pure false
    | some field =>
      if field.value == "close" then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected the close directive \"close\", got {reprStr field.value}"
        pure false

/-! ## One served route on a caller-owned loop -/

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

/-- Bind a listener on `127.0.0.1`, create the context for this loop and executor, and start the
given public route with `Runtime.runOn`. The client program runs against that listener; then the
executor is stopped and the route task drained. The listener, context, pool, and route task all
live inside the `withCarrierLoop` continuation. -/
def withServedRoute {α : Type}
    (route : HttpServerLeanin.ServerContext 256 → LeanIn.Runtime.Listener →
      LeanIn.Task.EAsync IO.Error Unit)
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
    -- A `HarnessClock` gives the pool controls a fixed instant, so pool timing is deterministic;
    -- no assertion in this scenario reads elapsed time. The route polls for accept with its own
    -- production `Clock.live`, as it does outside this check.
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let program : LeanIn.Task.EAsync IO.Error α := do
      let serveHandle ← LeanIn.Task.MonadAsync.spawn (route context listener)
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

/-! ## The framing cases

  Each case names one request target, the bytes a fresh client sends, and the status the route
  must answer with when it promises one. The target is unique per case, so the handler's
  invocation record can tell whether a request crossed the dispatch boundary. -/

structure C8Case where
  /-- The malformed framing this request exercises. -/
  name : String
  /-- The origin-form target the request names. -/
  target : String
  /-- The complete bytes the client sends, head and any body. -/
  request : ByteArray
  /-- The refusal status the route must answer with, or `none` when no status is promised. -/
  expectedStatus : Option Nat

/-- One HTTP/1.1 request carrying only the given framing fields, with no `Connection: close`. -/
def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

/-- The malformed requests one route receives, each on its own fresh connection. One request
carries two conflicting `Content-Length` fields; one `Content-Length` value is not a decimal
count; the `Content-Length` with `Transfer-Encoding` is contradictory; `chunked, gzip` puts
`chunked` before the final coding; `gzip` alone ends the list
with a coding this server does not decode; `gzip, chunked` and `identity, chunked` end with
`chunked` after an unsupported coding; and the HTTP/1.0 request carries `Transfer-Encoding` with a
complete valid chunked body. -/
def c8Cases (routePath : String) : List C8Case :=
  let target := fun slug => routePath ++ "/" ++ slug
  let http10Body := "5\r\nalpha\r\n0\r\n\r\n"
  [
    { name := "conflicting duplicate Content-Length"
      target := target "duplicate-content-length"
      request := h1Request (target "duplicate-content-length")
        "Content-Length: 0\r\nContent-Length: 1\r\n"
      expectedStatus := some 400 },
    { name := "non-decimal Content-Length"
      target := target "non-decimal-content-length"
      request := h1Request (target "non-decimal-content-length") "Content-Length: 5x\r\n"
      expectedStatus := some 400 },
    { name := "Content-Length with Transfer-Encoding"
      target := target "content-length-with-transfer-encoding"
      request := h1Request (target "content-length-with-transfer-encoding")
        "Content-Length: 5\r\nTransfer-Encoding: chunked\r\n"
      expectedStatus := some 400 },
    { name := "non-final chunked coding"
      target := target "non-final-chunked"
      request := h1Request (target "non-final-chunked") "Transfer-Encoding: chunked, gzip\r\n"
      expectedStatus := some 400 },
    { name := "final non-chunked coding"
      target := target "final-non-chunked"
      request := h1Request (target "final-non-chunked") "Transfer-Encoding: gzip\r\n"
      expectedStatus := some 400 },
    { name := "unsupported coding before final chunked"
      target := target "unsupported-before-chunked"
      request := h1Request (target "unsupported-before-chunked")
        "Transfer-Encoding: gzip, chunked\r\n"
      expectedStatus := some 501 },
    { name := "identity before final chunked"
      target := target "identity-before-chunked"
      request := h1Request (target "identity-before-chunked")
        "Transfer-Encoding: identity, chunked\r\n"
      expectedStatus := some 501 },
    { name := "Transfer-Encoding on an HTTP/1.0 request"
      target := target "http10-transfer-encoding"
      request := (("POST " ++ target "http10-transfer-encoding"
        ++ " HTTP/1.0\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n")
        ++ http10Body).toUTF8
      expectedStatus := none }
  ]

/-- The valid control target and its one ordinary HTTP/1.1 request. -/
def c8ValidTarget (routePath : String) : String := routePath ++ "/valid-control"

def c8ValidRequest (routePath : String) : ByteArray :=
  ("GET " ++ c8ValidTarget routePath
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- A distinct valid request naming another target, sent on a socket whose refusal response has
already been read. -/
def followUpRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ "/follow-up HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

/-- The finite body the valid control's handler result carries: the target names the body, so the
assertion binds the parsed bytes to the result built for that same request. -/
def c8ValidBody (target : String) : ByteArray :=
  ("C8-response-body:" ++ target).toUTF8

/-- The one handler result the valid control target receives. -/
def c8ValidResponse (target : String) : Http.Server.Response :=
  { status := { code := 200 }, body := some (finiteSource (c8ValidBody target)) }

/-- Any other target is answered with a distinct unexpected-target result, so a request that
reached the handler is visible in the wire response as well as in the invocation record. -/
def unexpectedResponse (request : Http.Server.Request) : Http.Server.Response :=
  { status := { code := 404 }
    body := some (finiteSource (("C8-unexpected-target:" ++ request.head.target).toUTF8)) }

/-- The executor-local handler: record the target it was invoked for, then answer. -/
def serveHandler (record : IO.Ref (Array String)) (validTarget : String)
    (validResponse : Http.Server.Response) :
    Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    let seen ← record.get
    record.set (seen.push request.head.target)
    if request.head.target == validTarget then pure validResponse
    else pure (unexpectedResponse request)

/-- The shared-scheduled handler's target record, lifted into the handler's task effect. -/
def recordTarget (record : IO.Ref (Array String)) (target : String) :
    LeanIn.Task.EAsync IO.Error Unit :=
  let action : IO Unit := do
    let seen ← record.get
    record.set (seen.push target)
  monadLift action

/-- The shared-scheduled handler: the same record and answer as the executor-local one. -/
def sharedHandler (record : IO.Ref (Array String)) (validTarget : String)
    (validResponse : Http.Server.Response) :
    HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    recordTarget record request.head.target
    if request.head.target == validTarget then pure validResponse
    else pure (unexpectedResponse request)

/-! ## One route's exchanges -/

/-- What one malformed case observed on its own fresh connection. -/
structure CaseOutcome where
  /-- The one response the route wrote for the malformed request, or how the read ended. -/
  response : ReadOutcome
  /-- The distinct valid follow-up request sent on the same socket afterward. -/
  followUp : ReadOutcome

/-- Send one malformed request on a fresh connection, read its response to its framed end, then
send a distinct valid follow-up on that same socket. The consumer owns this client and closes it
before returning. -/
def runFramingCase (c : C8Case) (port : Nat) :
    LeanIn.Task.EAsync IO.Error CaseOutcome := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error CaseOutcome ← try
      let response ← sendThenRead client c.request
      let followUp ← sendThenRead client (followUpRequest c.target)
      pure (.ok { response, followUp })
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match outcome with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

/-- One route run's observations: the valid control and each malformed case in order. -/
structure RouteRun where
  valid : ReadOutcome
  cases : List (C8Case × CaseOutcome)

/-- The client program one route serves: the valid control first, then each malformed case on its
own fresh connection. Every client is closed before the executor stops. -/
def runRouteClient (routePath : String) (port : Nat) :
    LeanIn.Task.EAsync IO.Error RouteRun := do
  let validClient ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let validOutcome : Except IO.Error ReadOutcome ← try
      let response ← sendThenRead validClient (c8ValidRequest routePath)
      pure (.ok response)
    catch error =>
      pure (.error error)
  let validClosed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close validClient
      pure (.ok ())
    catch error =>
      pure (.error error)
  let valid ←
    match validOutcome with
    | .error error => throw error
    | .ok value =>
        match validClosed with
        | .ok () => pure value
        | .error error => throw error
  let mut outcomes : List (C8Case × CaseOutcome) := []
  for c in c8Cases routePath do
    let outcome ← runFramingCase c port
    outcomes := outcomes ++ [(c, outcome)]
  pure { valid, cases := outcomes }

/-! ## Asserting one route's outcomes -/

/-- The valid control: its response parses to its framed end, its parsed status and body are the
exact handler result built for the control target, and the handler recorded an invocation for
that target. -/
def checkValidControl (routeName : String) (validTarget : String)
    (validResponse : Http.Server.Response) (outcome : ReadOutcome)
    (seen : Array String) : IO Bool := do
  let label := s!"{routeName}: the valid control response parses and binds to its handler result"
  match outcome with
  | .closed detail => do
      reportFailure label s!"no response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false
  | .complete parsed => do
      let expectedBody ←
        match validResponse.body with
        | none => pure ByteArray.empty
        | some source => drainSource source
      let statusOk ← checkEq
        s!"{routeName}: the valid control status is the status of its handler result"
        validResponse.status.code parsed.statusCode
      let bodyOk ← checkEqBytes
        s!"{routeName}: the valid control body is the bytes its handler result's source yields"
        expectedBody parsed.body
      let dispatchOk ←
        if seen.contains validTarget then do
          IO.println s!"PASS {routeName}: the handler recorded the valid control request"
          pure true
        else do
          reportFailure label "the handler recorded no invocation for the valid control target"
          pure false
      pure (statusOk && bodyOk && dispatchOk)

/-- A promised refusal status: the response parses and its status equals the promised one. -/
def checkRefusalStatus (routeName caseName : String) (expected : Nat)
    (outcome : ReadOutcome) : IO Bool := do
  let label := s!"{routeName}: the {caseName} request is refused with status {expected}"
  match outcome with
  | .complete parsed => checkEq label expected parsed.statusCode
  | .closed detail => do
      reportFailure label s!"no refusal response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

/-- The refusal response carries exactly one `Connection: close`. -/
def checkCloseAfterRefusal (routeName caseName : String)
    (outcome : ReadOutcome) : IO Bool := do
  let label := s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
  match outcome with
  | .complete parsed => checkOneCloseField label parsed.headers
  | .closed detail => do
      reportFailure label s!"no refusal response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

/-- The route's close indication is asserted only when a response was written: a parsed response
carries exactly one `Connection: close`, and an exchange that wrote no response leaves no close
field to assert. A transport failure is neither. -/
def checkCloseWhenPresent (routeName caseName : String)
    (outcome : ReadOutcome) : IO Bool := do
  let label := s!"{routeName}: the {caseName} response carries the route's close indication"
  match outcome with
  | .complete parsed => checkOneCloseField label parsed.headers
  | .closed _ => do
      IO.println s!"PASS {label} (no response was written, so no close field is asserted)"
      pure true
  | .failed detail => do
      reportFailure label detail
      pure false

/-- A distinct valid follow-up on the refusal's socket observes only end-of-stream. -/
def checkFollowUpClosed (routeName caseName : String) (outcome : ReadOutcome) : IO Bool := do
  let label :=
    s!"{routeName}: the {caseName} refusal closes instead of serving a follow-up on the same socket"
  match outcome with
  | .closed _ => do
      IO.println s!"PASS {label}"
      pure true
  | .failed detail => do
      reportFailure label s!"the follow-up did not observe end-of-stream: {detail}"
      pure false
  | .complete second => do
      reportFailure label s!"the follow-up was served a second response with status {second.statusCode}"
      pure false

/-- The handler recorded no invocation for the refused request's target. -/
def checkNoDispatch (routeName caseName target : String) (seen : Array String) : IO Bool := do
  let label := s!"{routeName}: the {caseName} request never reaches the handler"
  if seen.contains target then do
    reportFailure label "the handler recorded an invocation for the refused request"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- One malformed case's assertions: the promised status when the case has one, the close field,
the closed follow-up, and the absence of any handler invocation for the malformed target. -/
def checkCase (routeName : String) (seen : Array String)
    (c : C8Case) (outcome : CaseOutcome) : IO Bool := do
  let followUpOk ← checkFollowUpClosed routeName c.name outcome.followUp
  let dispatchOk ← checkNoDispatch routeName c.name c.target seen
  match c.expectedStatus with
  | some expected => do
      let statusOk ← checkRefusalStatus routeName c.name expected outcome.response
      let closeOk ← checkCloseAfterRefusal routeName c.name outcome.response
      pure (statusOk && closeOk && followUpOk && dispatchOk)
  | none => do
      let closeOk ← checkCloseWhenPresent routeName c.name outcome.response
      pure (closeOk && followUpOk && dispatchOk)

/-- Assert one route run: the valid control, then every malformed case in the order it ran. -/
def checkRoute (routeName : String) (routePath validTarget : String)
    (validResponse : Http.Server.Response) (seen : Array String) (run : RouteRun) :
    IO Bool := do
  let validOk ← checkValidControl routeName validTarget validResponse run.valid seen
  let mut allOk := validOk
  for (c, outcome) in run.cases do
    let ok ← checkCase routeName seen c outcome
    allOk := allOk && ok
  pure allOk

/-! ## C8a — the executor-local `serve` route refuses the malformed requests -/

def runC8a : IO Bool := do
  let routePath := "/c8a"
  let validTarget := c8ValidTarget routePath
  let validResponse := c8ValidResponse validTarget
  let record ← IO.mkRef (#[] : Array String)
  let handler := serveHandler record validTarget validResponse
  match ← withServedRoute
      (fun context listener => HttpServerLeanin.serve context listener handler)
      (runRouteClient routePath) with
  | .error error => do
      reportFailure "C8a: the serve route completes its framing exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      checkRoute "C8a" routePath validTarget validResponse seen run

/-! ## C8b — the shared-scheduled `serveShared` route refuses the malformed requests -/

def runC8b : IO Bool := do
  let routePath := "/c8b"
  let validTarget := c8ValidTarget routePath
  let validResponse := c8ValidResponse validTarget
  let record ← IO.mkRef (#[] : Array String)
  let handler := sharedHandler record validTarget validResponse
  match ← withServedRoute
      (fun context listener => HttpServerLeanin.serveShared context listener handler)
      (runRouteClient routePath) with
  | .error error => do
      reportFailure "C8b: the serveShared route completes its framing exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      checkRoute "C8b" routePath validTarget validResponse seen run

end C8RequestFramingContract

open C8RequestFramingContract

def main : IO UInt32 := do
  let a ← runC8a
  let b ← runC8b
  if a && b then do
    IO.println "C8 request-framing contract: all assertions passed"
    pure 0
  else do
    IO.println "C8 request-framing contract: at least one assertion failed"
    pure 1

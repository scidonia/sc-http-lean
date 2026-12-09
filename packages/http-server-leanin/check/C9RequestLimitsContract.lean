/-
  C9a-e: both core routes apply the caller's configured request limits and refuse a request that
  exceeds them at the boundary the limit governs.

  Actor: a package consumer that owns the caller's loop, executor, `ServerContext` created through
  `ServerContext.create`, and bound `LeanIn.Runtime.Listener`, together with a repository-local
  loopback client.

  Boundary: each public `HttpServerLeanin.serve`/`HttpServerLeanin.serveShared` route, invoked
  with `LeanIn.Runtime.runOn` inside the same `Runtime.withCarrierLoop` continuation that created
  the context and listener, with the caller's `RequestLimits` passed as the route's optional
  trailing argument. Every observation is of a real TCP exchange on `127.0.0.1`; no internal
  adapter call, external network, model, or file is used. A `HarnessClock` supplies the pool
  controls with a fixed instant, so no assertion here observes elapsed time; each route still
  polls for accept with its own production `LeanIn.Runtime.Clock.live`.

  Given: each route run builds its own loop, executor, listener, context, limits, handler, and
  handler results. The handler records the target of every request it is invoked for and answers
  the in-limit control target with a finite, in-memory body. Each request is sent on its own fresh
  socket and every client is closed before the executor stops. A request the route refuses before
  dispatch is followed by a distinct valid request on the same socket, so the route's closure is
  observed as end-of-stream rather than as a timeout.

  When and Then:
    C9a — with one configured `RequestLimits.maxHeadBytes`, the in-limit head control's parsed
          status and body equal its handler result, and a head one octet over the cap receives
          431, exactly one `Connection: close`, end-of-stream, and no handler invocation.
    C9b — with `maxHeaderFields := 1`, a one-field head control is served from its handler
          result, and a two-field head receives 431, exactly one close, end-of-stream, and no
          handler invocation.
    C9c — with `maxBodyBytes := some 3`, a `Content-Length: 3` control is served from its handler
          result, and a `Content-Length: 4` request receives 413, exactly one close,
          end-of-stream, and no handler invocation.
    C9d — with `maxBodyBytes := some 3`, a chunked three-octet control is served from its handler
          result, and a validly framed four-octet chunked request leaves the streaming handler's
          reader reporting the configured body-cap error after at most three decoded octets; that
          handler's response is suppressed and the socket closes without a status. On the
          buffered route the same request never reaches the handler and no response is written.
    C9e — with `maxHeaderFields := 2` and no body cap, a chunked control with a two-field request
          head and two trailers is served from its handler result. The same head with three
          trailers receives 431, exactly one close, end-of-stream, and no dispatch on the
          buffered route; the streaming route has dispatched already, so its reader reports the
          trailer field-limit error, the body never completes, its response is suppressed, and
          the socket closes without a status.

  Both routes produce the same outcomes where the outcome is defined before dispatch. The in-limit
  control in each run is the same-run affirmation of the route and response detectors.

  Why: a configured request limit is a promise about what the route reads, and a request over it
  must be refused at the boundary it governs rather than served.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c9-check && lake exe http-server-leanin-c9-check'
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

namespace C9RequestLimitsContract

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

/-- An upper bound on a parsed count: the outcome passes when the observed count is at most the
bound. -/
def checkAtMost (label : String) (bound actual : Nat) : IO Bool :=
  if actual <= bound then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected at most {bound}, got {actual}"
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

/-! ## Reading one response from an open connection

  The decoder stops at exactly the framed end of a response. An end-of-stream before a complete
  response is reported with the number of response octets that arrived, so "no response was
  written" can be told apart from a partial response. A transport failure is neither. -/

/-- What one read of a response from an open connection produced. -/
inductive ReadOutcome where
  /-- A complete response, parsed to its framed end. -/
  | complete (response : ParsedResponse)
  /-- A receive on this connection reported end-of-stream (`none`) before a complete response
  arrived, after `received` response octets. Only this observation makes a connection closed. -/
  | closed (received : Nat) (detail : String)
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
      pure (.closed received
        s!"the peer closed before a complete response ({received} bytes arrived)")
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
  | .ok none => pure (.closed 0 s!"{detail}; the stream ended")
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

/-! ## Client exchanges -/

/-- Open one fresh loopback connection, run `k` against it, and close it before returning. -/
def withClient {α : Type} (port : Nat)
    (k : LeanIn.Net.Tcp.Client → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let outcome : Except IO.Error α ← try
      let value ← k client
      pure (.ok value)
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

/-- One request and its response on a fresh connection. -/
def openAndRead (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome :=
  withClient port fun client => sendThenRead client request

/-- One request and its response, then a distinct request on the same socket, on a fresh
connection. -/
def openAndReadWithFollowUp (port : Nat) (request followUp : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ReadOutcome × ReadOutcome) :=
  withClient port fun client => do
    let response ← sendThenRead client request
    let follow ← sendThenRead client followUp
    pure (response, follow)

/-- One route run with a refused request that is followed on its socket. -/
structure RefusalRun where
  control : ReadOutcome
  response : ReadOutcome
  followUp : ReadOutcome

/-- One route run whose over-limit request is expected to produce no response. -/
structure NoResponseRun where
  control : ReadOutcome
  response : ReadOutcome

def refusalClient (port : Nat) (control over followUp : ByteArray) :
    LeanIn.Task.EAsync IO.Error RefusalRun := do
  let controlOutcome ← openAndRead port control
  let (response, follow) ← openAndReadWithFollowUp port over followUp
  pure { control := controlOutcome, response := response, followUp := follow }

def noResponseClient (port : Nat) (control over : ByteArray) :
    LeanIn.Task.EAsync IO.Error NoResponseRun := do
  let controlOutcome ← openAndRead port control
  let response ← openAndRead port over
  pure { control := controlOutcome, response := response }

/-! ## Request bytes -/

/-- A valid HTTP/1.1 origin-form request head with `Host` and the given extra field lines. -/
def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

/-- A POST with a declared `Content-Length` and the body appended. -/
def fixedRequest (target body : String) : ByteArray :=
  let bytes := body.toUTF8
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString bytes.size ++ "\r\n\r\n").toUTF8 ++ bytes)

/-- A POST with a chunked body. The size line is the body's octet count in decimal, which is its
hexadecimal spelling for the single-digit bodies these requests use. -/
def chunkedRequest (target body : String) : ByteArray :=
  let bytes := body.toUTF8
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
    ++ toString bytes.size ++ "\r\n").toUTF8 ++ bytes ++ "\r\n0\r\n\r\n".toUTF8)

/-- A chunked POST with exactly `Host` and `Transfer-Encoding` in the head and the given trailer
field lines, each without its terminating CRLF. -/
def trailerRequest (target : String) (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head ++ "3\r\nabc\r\n0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

/-- A GET head whose total octet count through the terminating CRLFCRLF is `totalBytes`, padded with an
`X-Pad` field line so its terminator does not occur earlier. -/
def paddedRequest (target : String) (totalBytes : Nat) : ByteArray :=
  let paddedPrefix := "GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: "
  let paddedSuffix := "\r\n\r\n"
  let fixed := (paddedPrefix ++ paddedSuffix).toUTF8.size
  let pad := totalBytes - fixed
  (paddedPrefix ++ String.ofList (List.replicate pad 'a') ++ paddedSuffix).toUTF8

/-! ## Handlers -/

/-- The response any target the handler does not know receives, distinct from every in-limit
control response. -/
def unexpectedResponse (request : Http.Server.Request) : Http.Server.Response :=
  { status := { code := 404 }
    body := some (finiteSource (("C9-unexpected-target:" ++ request.head.target).toUTF8)) }

/-- What one handler's pull of a live request body observed. -/
structure BodyObservation where
  target : String
  pieces : Array ByteArray
  sawEnd : Bool
  errorDetail : Option String

def observedBytes (observation : BodyObservation) : ByteArray :=
  observation.pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

/-- The executor-local handler: record the target it was invoked for; answer the control target
with the valid response; drain the body of the drain target and return the candidate response;
answer anything else as unexpected. -/
def serveHandler (record : IO.Ref (Array String))
    (observation : IO.Ref (Option BodyObservation)) (validTarget : String)
    (validResponse : Http.Server.Response) (drainTarget : Option String)
    (candidateResponse : Http.Server.Response) :
    Http.Server.Handler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    let seen ← record.get
    record.set (seen.push request.head.target)
    if request.head.target == validTarget then
      pure validResponse
    else
      match drainTarget with
      | some target =>
          if request.head.target == target then do
            let mut pieces : Array ByteArray := #[]
            let mut sawEnd := false
            let mut errorDetail : Option String := none
            let mut finished := false
            while !finished do
              match ← request.body.next with
              | .piece piece => pieces := pieces.push piece
              | .end =>
                  sawEnd := true
                  finished := true
              | .error detail =>
                  errorDetail := some detail
                  finished := true
            observation.set (some
              { target := request.head.target
                pieces := pieces
                sawEnd := sawEnd
                errorDetail := errorDetail })
            pure candidateResponse
          else pure (unexpectedResponse request)
      | none => pure (unexpectedResponse request)

/-- The shared-scheduled handler's target record, lifted into the handler's task effect. -/
def recordTarget (record : IO.Ref (Array String)) (target : String) :
    LeanIn.Task.EAsync IO.Error Unit :=
  let action : IO Unit := do
    let seen ← record.get
    record.set (seen.push target)
  monadLift action

/-- The shared-scheduled handler: the same record and answers as the executor-local one. -/
def sharedHandler (record : IO.Ref (Array String)) (validTarget : String)
    (validResponse : Http.Server.Response) :
    HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256) :=
  fun _context request => do
    recordTarget record request.head.target
    if request.head.target == validTarget then pure validResponse
    else pure (unexpectedResponse request)

/-! ## Assertions shared by the limit scenarios -/

/-- The in-limit control: its parsed status and body are the exact handler result built for the
control target, and the handler recorded an invocation for that target. -/
def checkValid (routeName label : String) (validTarget : String)
    (validResponse : Http.Server.Response) (seen : Array String)
    (outcome : ReadOutcome) : IO Bool := do
  let responseOk ←
    match outcome with
    | .complete parsed => do
        let expectedBody ←
          match validResponse.body with
          | none => pure ByteArray.empty
          | some source => drainSource source
        let statusOk ← checkEq
          s!"{routeName}: the {label} control status is its handler result's status"
          validResponse.status.code parsed.statusCode
        let bodyOk ← checkEqBytes
          s!"{routeName}: the {label} control body is the bytes its handler source yields"
          expectedBody parsed.body
        pure (statusOk && bodyOk)
    | .closed received detail => do
        reportFailure s!"{routeName}: the {label} control response parses"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{routeName}: the {label} control response parses" detail
        pure false
  let dispatchOk ←
    if seen.contains validTarget then do
      IO.println s!"PASS {routeName}: the handler recorded the {label} control request"
      pure true
    else do
      reportFailure s!"{routeName}: the handler recorded the {label} control request"
        "the handler recorded no invocation for the control target"
      pure false
  pure (responseOk && dispatchOk)

/-- A promised refusal status, the route's single close field, the closed follow-up, and the
absence of any handler invocation for the refused target. -/
def checkRefused (routeName caseName : String) (expectedStatus : Nat) (target : String)
    (seen : Array String) (run : RefusalRun) : IO Bool := do
  let statusOk ←
    match run.response with
    | .complete parsed =>
        checkEq s!"{routeName}: the {caseName} request is refused with status {expectedStatus}"
          expectedStatus parsed.statusCode
    | .closed received detail => do
        reportFailure s!"{routeName}: the {caseName} request is refused with status {expectedStatus}"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{routeName}: the {caseName} request is refused with status {expectedStatus}"
          detail
        pure false
  let closeOk ←
    match run.response with
    | .complete parsed =>
        checkOneCloseField
          s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
          parsed.headers
    | .closed received detail => do
        reportFailure s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{routeName}: the {caseName} refusal carries exactly one Connection: close"
          detail
        pure false
  let followOk ←
    match run.followUp with
    | .closed _ _ => do
        IO.println
          s!"PASS {routeName}: the {caseName} refusal ends instead of serving the follow-up"
        pure true
    | .failed detail => do
        reportFailure s!"{routeName}: the {caseName} refusal ends instead of serving the follow-up"
          s!"the follow-up did not observe end-of-stream: {detail}"
        pure false
    | .complete second => do
        reportFailure s!"{routeName}: the {caseName} refusal ends instead of serving the follow-up"
          s!"the follow-up was served a second response with status {second.statusCode}"
        pure false
  let dispatchOk ←
    if seen.contains target then do
      reportFailure s!"{routeName}: the {caseName} request never reaches the handler"
        "the handler recorded an invocation for the refused request"
      pure false
    else do
      IO.println s!"PASS {routeName}: the {caseName} request never reaches the handler"
      pure true
  pure (statusOk && closeOk && followOk && dispatchOk)

/-- The over-limit request produced no response at all: the peer ended the stream before any
response octet. -/
def checkNoResponseBytes (routeName caseName : String) (outcome : ReadOutcome) : IO Bool := do
  let label :=
    s!"{routeName}: the {caseName} response is suppressed and the socket closes without a status"
  match outcome with
  | .closed received _ =>
      if received == 0 then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"{received} response octets arrived before the close"
        pure false
  | .complete parsed => do
      reportFailure label s!"a response with status {parsed.statusCode} was written"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

/-- One handler invocation marker for a target. -/
def checkDispatched (label target : String) (seen : Array String) : IO Bool := do
  if seen.contains target then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"the handler recorded no invocation for {reprStr target}"
    pure false

/-! ## Which public route a run exercises -/

inductive RouteKind where
  | serving
  | shared
deriving Repr, BEq

def routeName (kind : RouteKind) (scenario : String) : String :=
  match kind with
  | .serving => s!"{scenario} (serve)"
  | .shared => s!"{scenario} (serveShared)"

def startRoute (kind : RouteKind) (limits : HttpServerLeanin.RequestLimits)
    (servingHandler : Http.Server.Handler (HttpServerLeanin.ServerContext 256))
    (sharedScheduledHandler :
      HttpServerLeanin.SharedHandler (HttpServerLeanin.ServerContext 256)) :
    HttpServerLeanin.ServerContext 256 → LeanIn.Runtime.Listener →
      LeanIn.Task.EAsync IO.Error Unit :=
  match kind with
  | .serving =>
      fun context listener => HttpServerLeanin.serve context listener servingHandler limits
  | .shared =>
      fun context listener =>
        HttpServerLeanin.serveShared context listener sharedScheduledHandler limits

/-! ## C9a — the request-head byte cap -/

def c9aControlTarget (routePath : String) : String := routePath ++ "/control"

def c9aOverTarget (routePath : String) : String := routePath ++ "/over-cap"

def c9aControlRequest (routePath : String) : ByteArray :=
  h1Request (c9aControlTarget routePath) ""

/-- The configured head-byte cap: the control head's own octet count plus room for the over-limit
head's field line, so the control fits and the over-limit head can be exactly one octet over. -/
def c9aMaxHeadBytes (routePath : String) : Nat :=
  (c9aControlRequest routePath).size + 32

/-- A head one octet over the configured cap, whose terminator lies past the cap. -/
def c9aOverRequest (routePath : String) : ByteArray :=
  paddedRequest (c9aOverTarget routePath) (c9aMaxHeadBytes routePath + 1)

def runC9a (kind : RouteKind) : IO Bool := do
  let name := routeName kind "C9a"
  let routePath :=
    match kind with
    | .serving => "/c9a-serve"
    | .shared => "/c9a-shared"
  let controlTarget := c9aControlTarget routePath
  let overTarget := c9aOverTarget routePath
  let controlRequest := c9aControlRequest routePath
  let overRequest := c9aOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxHeadBytes := c9aMaxHeadBytes routePath }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9a-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  let route := startRoute kind limits servingHandler sharedScheduledHandler
  match ← withServedRoute route
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let validOk ← checkValid name "head-byte in-limit" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-cap head" 431 overTarget seen run
      pure (validOk && overOk)

/-! ## C9b — the request-head field-count cap -/

def c9bControlTarget (routePath : String) : String := routePath ++ "/control"

def c9bOverTarget (routePath : String) : String := routePath ++ "/over-fields"

def c9bControlRequest (routePath : String) : ByteArray :=
  h1Request (c9bControlTarget routePath) ""

def c9bOverRequest (routePath : String) : ByteArray :=
  h1Request (c9bOverTarget routePath) "X-Extra: 1\r\n"

def runC9b (kind : RouteKind) : IO Bool := do
  let name := routeName kind "C9b"
  let routePath :=
    match kind with
    | .serving => "/c9b-serve"
    | .shared => "/c9b-shared"
  let controlTarget := c9bControlTarget routePath
  let overTarget := c9bOverTarget routePath
  let controlRequest := c9bControlRequest routePath
  let overRequest := c9bOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxHeaderFields := 1 }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9b-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  let route := startRoute kind limits servingHandler sharedScheduledHandler
  match ← withServedRoute route
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let validOk ←
        checkValid name "field-count in-limit" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-field head" 431 overTarget seen run
      pure (validOk && overOk)

/-! ## C9c — the fixed-length request-body cap -/

def c9cControlTarget (routePath : String) : String := routePath ++ "/control"

def c9cOverTarget (routePath : String) : String := routePath ++ "/over-body"

/-- The configured decoded-body cap these requests are built against. -/
def c9cMaxBodyBytes : Nat := 3

def c9cControlRequest (routePath : String) : ByteArray :=
  fixedRequest (c9cControlTarget routePath)
    (String.ofList (List.replicate c9cMaxBodyBytes 'a'))

def c9cOverRequest (routePath : String) : ByteArray :=
  fixedRequest (c9cOverTarget routePath)
    (String.ofList (List.replicate (c9cMaxBodyBytes + 1) 'a'))

def runC9c (kind : RouteKind) : IO Bool := do
  let name := routeName kind "C9c"
  let routePath :=
    match kind with
    | .serving => "/c9c-serve"
    | .shared => "/c9c-shared"
  let controlTarget := c9cControlTarget routePath
  let overTarget := c9cOverTarget routePath
  let controlRequest := c9cControlRequest routePath
  let overRequest := c9cOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some c9cMaxBodyBytes }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9c-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  let route := startRoute kind limits servingHandler sharedScheduledHandler
  match ← withServedRoute route
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let validOk ←
        checkValid name "in-limit body" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-cap declared body" 413 overTarget seen run
      pure (validOk && overOk)

/-! ## C9d — the chunked decoded-body cap -/

def c9dControlTarget (routePath : String) : String := routePath ++ "/control"

def c9dOverTarget (routePath : String) : String := routePath ++ "/over-chunked"

/-- The configured decoded-body cap these requests are built against. -/
def c9dMaxBodyBytes : Nat := 3

def c9dControlRequest (routePath : String) : ByteArray :=
  chunkedRequest (c9dControlTarget routePath)
    (String.ofList (List.replicate c9dMaxBodyBytes 'a'))

def c9dOverRequest (routePath : String) : ByteArray :=
  chunkedRequest (c9dOverTarget routePath)
    (String.ofList (List.replicate (c9dMaxBodyBytes + 1) 'a'))

def c9dCandidateResponse (overTarget : String) : Http.Server.Response :=
  { status := { code := 200 }
    body := some (finiteSource (("C9d-candidate-response:" ++ overTarget).toUTF8)) }

def runC9dServe : IO Bool := do
  let name := routeName .serving "C9d"
  let routePath := "/c9d-serve"
  let controlTarget := c9dControlTarget routePath
  let overTarget := c9dOverTarget routePath
  let controlRequest := c9dControlRequest routePath
  let overRequest := c9dOverRequest routePath
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some c9dMaxBodyBytes }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9d-response:" ++ controlTarget).toUTF8)) }
  let candidateResponse := c9dCandidateResponse overTarget
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse
      (some overTarget) candidateResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  match ← withServedRoute (startRoute .serving limits servingHandler sharedScheduledHandler)
      (fun port => noResponseClient port controlRequest overRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let observed ← observation.get
      let validOk ← checkValid name "chunked in-limit" controlTarget validResponse seen run.control
      let dispatchedOk ← checkDispatched
        s!"{name}: the over-limit request reaches the streaming handler" overTarget seen
      let errorOk ←
        match observed with
        | none => do
            reportFailure s!"{name}: the streaming reader reports the configured body-cap error"
              "the handler recorded no body observation"
            pure false
        | some observation => do
            let expectedDetail :=
              s!"the request body exceeds the configured limit of {c9dMaxBodyBytes} bytes"
            match observation.errorDetail with
            | some detail =>
                if detail == expectedDetail && !observation.sawEnd then do
                  IO.println
                    s!"PASS {name}: the streaming reader reports the configured body-cap error"
                  pure true
                else do
                  reportFailure
                    s!"{name}: the streaming reader reports the configured body-cap error"
                    s!"got error {reprStr detail} and end {observation.sawEnd}"
                  pure false
            | none => do
                reportFailure
                  s!"{name}: the streaming reader reports the configured body-cap error"
                  "the reader reported no error"
                pure false
      let bytesOk ←
        match observed with
        | none => do
            reportFailure s!"{name}: the streaming reader exposes at most the configured cap"
              "the handler recorded no body observation"
            pure false
        | some observation =>
            checkAtMost
              s!"{name}: the streaming reader exposes at most the configured {c9dMaxBodyBytes} octets"
              c9dMaxBodyBytes (observedBytes observation).size
      let suppressedOk ← checkNoResponseBytes name "over-limit chunked" run.response
      pure (validOk && dispatchedOk && errorOk && bytesOk && suppressedOk)

def runC9dShared : IO Bool := do
  let name := routeName .shared "C9d"
  let routePath := "/c9d-shared"
  let controlTarget := c9dControlTarget routePath
  let overTarget := c9dOverTarget routePath
  let controlRequest := c9dControlRequest routePath
  let overRequest := c9dOverRequest routePath
  let limits : HttpServerLeanin.RequestLimits := { maxBodyBytes := some c9dMaxBodyBytes }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9d-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  match ← withServedRoute (startRoute .shared limits servingHandler sharedScheduledHandler)
      (fun port => noResponseClient port controlRequest overRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let validOk ← checkValid name "chunked in-limit" controlTarget validResponse seen run.control
      let dispatchOk ←
        if seen.contains overTarget then do
          reportFailure s!"{name}: the over-limit request never reaches the buffered handler"
            "the handler recorded an invocation for the over-limit request"
          pure false
        else do
          IO.println s!"PASS {name}: the over-limit request never reaches the buffered handler"
          pure true
      let suppressedOk ← checkNoResponseBytes name "over-limit chunked" run.response
      pure (validOk && dispatchOk && suppressedOk)

/-! ## C9e — the chunked trailer field-count cap -/

def c9eControlTarget (routePath : String) : String := routePath ++ "/control"

def c9eOverTarget (routePath : String) : String := routePath ++ "/over-trailers"

/-- The configured field-count cap these requests are built against. -/
def c9eMaxHeaderFields : Nat := 2

def c9eControlRequest (routePath : String) : ByteArray :=
  trailerRequest (c9eControlTarget routePath)
    (List.range c9eMaxHeaderFields |>.map fun index =>
      s!"X-Trailer-{index}: {index}")

def c9eOverRequest (routePath : String) : ByteArray :=
  trailerRequest (c9eOverTarget routePath)
    (List.range (c9eMaxHeaderFields + 1) |>.map fun index =>
      s!"X-Trailer-{index}: {index}")

def c9eCandidateResponse (overTarget : String) : Http.Server.Response :=
  { status := { code := 200 }
    body := some (finiteSource (("C9e-candidate-response:" ++ overTarget).toUTF8)) }

def runC9eShared : IO Bool := do
  let name := routeName .shared "C9e"
  let routePath := "/c9e-shared"
  let controlTarget := c9eControlTarget routePath
  let overTarget := c9eOverTarget routePath
  let controlRequest := c9eControlRequest routePath
  let overRequest := c9eOverRequest routePath
  let followRequest := h1Request (routePath ++ "/follow-up") ""
  let limits : HttpServerLeanin.RequestLimits := { maxHeaderFields := c9eMaxHeaderFields }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9e-response:" ++ controlTarget).toUTF8)) }
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse none validResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  match ← withServedRoute (startRoute .shared limits servingHandler sharedScheduledHandler)
      (fun port => refusalClient port controlRequest overRequest followRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let validOk ← checkValid name "trailer in-limit" controlTarget validResponse seen run.control
      let overOk ← checkRefused name "over-limit trailer section" 431 overTarget seen run
      pure (validOk && overOk)

def runC9eServe : IO Bool := do
  let name := routeName .serving "C9e"
  let routePath := "/c9e-serve"
  let controlTarget := c9eControlTarget routePath
  let overTarget := c9eOverTarget routePath
  let controlRequest := c9eControlRequest routePath
  let overRequest := c9eOverRequest routePath
  let limits : HttpServerLeanin.RequestLimits := { maxHeaderFields := c9eMaxHeaderFields }
  let validResponse : Http.Server.Response :=
    { status := { code := 200 }
      body := some (finiteSource (("C9e-response:" ++ controlTarget).toUTF8)) }
  let candidateResponse := c9eCandidateResponse overTarget
  let record ← IO.mkRef (#[] : Array String)
  let observation ← IO.mkRef (none : Option BodyObservation)
  let servingHandler :=
    serveHandler record observation controlTarget validResponse
      (some overTarget) candidateResponse
  let sharedScheduledHandler := sharedHandler record controlTarget validResponse
  match ← withServedRoute (startRoute .serving limits servingHandler sharedScheduledHandler)
      (fun port => noResponseClient port controlRequest overRequest) with
  | .error error => do
      reportFailure s!"{name}: the route completes its limit exchanges"
        s!"the route failed: {error}"
      pure false
  | .ok run => do
      let seen ← record.get
      let observed ← observation.get
      let validOk ← checkValid name "trailer in-limit" controlTarget validResponse seen run.control
      let dispatchedOk ← checkDispatched
        s!"{name}: the over-limit request reaches the streaming handler" overTarget seen
      let errorOk ←
        match observed with
        | none => do
            reportFailure s!"{name}: the streaming reader reports the trailer field-limit error"
              "the handler recorded no body observation"
            pure false
        | some observation =>
            match observation.errorDetail with
            | some detail =>
                if detail.contains "trailer" && detail.contains "field limit"
                    && !observation.sawEnd then do
                  IO.println
                    s!"PASS {name}: the streaming reader reports the trailer field-limit error"
                  pure true
                else do
                  reportFailure
                    s!"{name}: the streaming reader reports the trailer field-limit error"
                    s!"got error {reprStr detail} and end {observation.sawEnd}"
                  pure false
            | none => do
                reportFailure
                  s!"{name}: the streaming reader reports the trailer field-limit error"
                  "the reader reported no error"
                pure false
      let suppressedOk ← checkNoResponseBytes name "over-limit trailer section" run.response
      pure (validOk && dispatchedOk && errorOk && suppressedOk)

end C9RequestLimitsContract

open C9RequestLimitsContract

def main : IO UInt32 := do
  let a1 ← runC9a .serving
  let a2 ← runC9a .shared
  let b1 ← runC9b .serving
  let b2 ← runC9b .shared
  let c1 ← runC9c .serving
  let c2 ← runC9c .shared
  let d1 ← runC9dServe
  let d2 ← runC9dShared
  let e1 ← runC9eServe
  let e2 ← runC9eShared
  if a1 && a2 && b1 && b2 && c1 && c2 && d1 && d2 && e1 && e2 then do
    IO.println "C9 request-limits contract: all assertions passed"
    pure 0
  else do
    IO.println "C9 request-limits contract: at least one assertion failed"
    pure 1

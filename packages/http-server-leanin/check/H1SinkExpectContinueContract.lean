/-
  H1 streaming-sink Expect: 100-continue contract: the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes answer a valid bodyful
  `Expect: 100-continue` request with the automatic interim `100 Continue` before dispatch when
  enabled, refuse it with `417` when disabled, keep existing admission refusals, request framing,
  response bytes, keep-alive and containment behavior, and leave HTTP/2 without an interim.

  Actor: a check-owned loopback HTTP/1.1 client on `127.0.0.1` with an ephemeral port, driving
  the public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes with check-owned finite and streaming
  `PinnedResponsePlanHandler Unit` handlers, handler and producer registers, and the single route's
  required `onBodyFailure` register; the HTTP/2 row's actor is a check-owned raw HTTP/2 loopback
  peer using the `H2Peer` frame codec and client pattern.

  Boundary: the public route entries, the announced loopback listener/port, raw HTTP/1.1 wire
  bytes on `127.0.0.1` parsed through the public `Http.Wire` codec (and raw HTTP/2 frames for the
  HTTP/2 row), the route outcomes, the handler and producer observations, and the single route's
  required `onBodyFailure` callback. No route helper, connection machine, blocking pool, runtime
  internal state, model, network service, or real wall clock is reached.

  Rows:
    EC1 `wait-for-100-before-body` — a client sends only a bodyful `Expect: 100-continue` head,
       reads the exact `HttpServerLeanin.H1.continueBytes` interim, then sends the body and reads
       the final 200 response byte-identical to a no-Expect control; the handler read the body to
       `.end`.
    EC2 `interim-before-final-immediate-body` — a client sends the `Expect` head and body in one
       write; the first response bytes are exactly `continueBytes` with status 100 and the
       remaining bytes equal a same-run no-Expect control's exact final response.
    EC3 `no-expect-control` — an ordinary bodyful POST and a bodyless GET without `Expect` each
       read their exact final response with zero interim bytes and one handler invocation.
    EC4 `disabled-417` — calling each route with `autoContinue := false` answers a bodyful
       `Expect: 100-continue` head with the exact 55-octet `417` refusal and close, zero interim
       bytes, zero handler invocations, and zero `onBodyFailure` entries; a default-enabled control
       gets the exact interim and final 200, and a disabled no-Expect control keeps its normal
       response.
    EC5 `over-limit-admission-control` — with `maxBodyBytes := some 3`, an expecting head declaring
       `Content-Length: 4` reads the exact 55-octet `413` refusal and close with zero interim
       bytes and no handler invocation; an in-limit expecting control (head and body together)
       reads the exact interim and final 200.
    EC6 `unknown-and-token-list-expect` — an unknown `Expect` token gets its normal 200 with zero
       interim bytes; a mixed-case comma list containing `100-continue` gets the exact interim
       then the same final 200; a bodyless GET carrying `Expect: 100-continue` gets zero interim
       bytes and its normal response.
    EC7 `streaming-plan-expect-wire` — an expecting request to a streaming plan with chunked pieces
       and a declared trailer reads exactly `continueBytes` followed by the same streaming head,
       chunk frames, terminal chunk and trailers as a no-Expect control; the producer runs once
       per request and the route returns `.ok ()`.
    EC8 `contained-producer-failure-preserved` — an expecting request whose producer writes one
       piece and throws reads exactly `continueBytes`, the committed head and that one chunk frame
       without a terminal chunk; a sibling serves its exact 200; both routes return `.ok ()`; the
       single route reports the exact producer error once through `onBodyFailure`, and the group
       route's default callback stays silent.
    EC9 `keep-alive-after-expect` — an enabled expecting exchange on one connection reads the
       exact interim and final keep-alive 200, a second ordinary request on that connection reads
       its exact 200 with zero interim bytes, and a `Connection: close` expecting exchange closes
       after its interim and final 200 with no trailing bytes.
    EC10 `h2-no-interim-control` — an HTTP/2 request carrying regular header
       `expect: 100-continue` to the public streaming-sink route receives only the final response
       HEADERS and DATA frames with no informational 100 HEADERS frame, runs the handler once, and
       has the same response frame shape as a same-run no-Expect control.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-sink-expect-continue-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h1-sink-expect-continue-contract'
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.H1
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import H2Peer
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin

namespace H1SinkExpectContinueContract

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

/-! ## Bytes, headers, request body observation and response decoding -/

def finiteBody : ByteArray := "H1SinkExpectContinue 200".toUTF8

def bodyHello : ByteArray := "hello".toUTF8

def bodyABC : ByteArray := "abc".toUTF8

def interimBytes : ByteArray := HttpServerLeanin.H1.continueBytes

def refusalBytes (statusCode : Nat) : ByteArray :=
  ("HTTP/1.1 " ++ toString statusCode
    ++ " \r\nContent-Length: 0\r\nConnection: close\r\n\r\n").toUTF8

def expected417 : ByteArray := refusalBytes 417

def expected413 : ByteArray := refusalBytes 413

structure HandlerObservation where
  target : String
  body : ByteArray
  reachedEnd : Bool

def observationTag (observation : HandlerObservation) : String :=
  observation.target ++ "|" ++ describeBytes observation.body ++ "|"
    ++ toString observation.reachedEnd

def checkObservations (label : String) (expected actual : Array HandlerObservation) :
    IO Bool :=
  checkEq label (expected.map observationTag) (actual.map observationTag)

partial def drainPinnedBody (reader : PinnedStreamingBodyReader) (acc : ByteArray) :
    LeanIn.Runtime.Pinned (Except String ByteArray) := do
  match ← reader.next with
  | .piece piece => drainPinnedBody reader (acc ++ piece)
  | .trailers _ => drainPinnedBody reader acc
  | .end => pure (.ok acc)
  | .error detail => pure (.error detail)

def observeRequest (records : IO.Ref (Array HandlerObservation))
    (request : PinnedStreamingRequest) : LeanIn.Runtime.Pinned Unit := do
  let drained ← drainPinnedBody request.body ByteArray.empty
  let observation :=
    match drained with
    | .ok bytes => { target := request.head.target, body := bytes, reachedEnd := true }
    | .error _ =>
        { target := request.head.target, body := ByteArray.empty, reachedEnd := false }
  pinnedIO (records.modify fun seen => seen.push observation)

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

def mkHeader (name value : String) : IO Header := do
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check header {name}: {value} is invalid: {reprStr error}")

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

def firstHeadOf (wire : ByteArray) : Except String (Http.Wire.ResponseHead × ByteArray) :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .ok (head, rest) => .ok (head, rest)
  | .error error => .error s!"the first response head does not parse: {reprStr error}"

/-! ## Wire assertions -/

def checkExactInterim (label : String) (wire : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkEqBytes
    s!"{label}: the response head is exactly HttpServerLeanin.H1.continueBytes"
    interimBytes wire) && ok
  match firstHeadOf wire with
  | .error detail => do
      reportFailure s!"{label}: the interim head parses" detail
      pure false
  | .ok (head, rest) => do
      ok := (← checkEq s!"{label}: parsed interim status is 100" 100 head.status.code) && ok
      ok := (← checkEqBytes s!"{label}: the interim head is followed by no bytes"
        ByteArray.empty rest) && ok
      pure ok

def checkInterimPrefix (label : String) (wire : ByteArray) : IO (Option ByteArray) := do
  let mut ok := true
  ok := (← checkEq s!"{label}: the response is at least {interimBytes.size} octets"
    true (wire.size >= interimBytes.size)) && ok
  let prefixBytes :=
    if wire.size >= interimBytes.size then wire.extract 0 interimBytes.size else wire
  let rest :=
    if wire.size >= interimBytes.size then wire.extract interimBytes.size wire.size
    else ByteArray.empty
  ok := (← checkEqBytes
    s!"{label}: the first response head is exactly HttpServerLeanin.H1.continueBytes"
    interimBytes prefixBytes) && ok
  match firstHeadOf wire with
  | .error detail => do
      reportFailure s!"{label}: the first response head parses" detail
      pure none
  | .ok (head, _) => do
      ok := (← checkEq s!"{label}: the first response status is 100" 100 head.status.code) && ok
      if ok then pure (some rest) else pure none

def checkNoInterimPrefix (label : String) (expectedStatus : Nat) (wire : ByteArray) :
    IO Bool := do
  let mut ok := true
  let startsWithInterim :=
    wire.size >= interimBytes.size && wire.extract 0 interimBytes.size == interimBytes
  ok := (← checkEq s!"{label}: the response carries zero interim bytes"
    false startsWithInterim) && ok
  match firstHeadOf wire with
  | .error detail => do
      reportFailure s!"{label}: the first response head parses" detail
      pure false
  | .ok (head, _) => do
      ok := (← checkEq s!"{label}: the first response status is {expectedStatus}"
        expectedStatus head.status.code) && ok
      pure ok

def checkParsedFinal (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (expectedTrailers : Array Header := #[]) (close : Bool := true) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: response status is {expectedStatus}"
    expectedStatus parsed.statusCode) && ok
  ok := (← checkEqBytes s!"{label}: response body is the handler's exact body"
    expectedBody parsed.body) && ok
  ok := (← checkEq s!"{label}: response declares Content-Length {expectedBody.size}"
    (#[toString expectedBody.size] : Array String)
    (headerValues parsed.headers "content-length")) && ok
  let expectedConnection := if close then (#["close"] : Array String) else (#[] : Array String)
  ok := (← checkEq s!"{label}: response Connection fields are {reprStr expectedConnection}"
    expectedConnection (headerValues parsed.headers "connection")) && ok
  ok := (← checkEq s!"{label}: response trailers equal the declared fields in order"
    expectedTrailers parsed.trailers) && ok
  pure ok

def checkFinalResponse (label : String) (method : Method) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (expectedTrailers : Array Header := #[]) (close : Bool := true) : IO Bool := do
  match decodeResponse wire method with
  | .error detail => do
      reportFailure s!"{label}: the response decodes to exactly one complete response" detail
      pure false
  | .ok parsed =>
      checkParsedFinal label parsed expectedStatus expectedBody expectedTrailers close

def checkExactRefusal (label : String) (status : Nat) (expected : ByteArray)
    (wire : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: the refusal is {expected.size} octets"
    expected.size wire.size) && ok
  ok := (← checkEqBytes s!"{label}: the refusal is the exact HTTP/1.1 {status} refusal"
    expected wire) && ok
  match firstHeadOf wire with
  | .error detail => do
      reportFailure s!"{label}: the refusal head parses" detail
      pure false
  | .ok (head, rest) => do
      ok := (← checkEq s!"{label}: parsed refusal status is {status}"
        status head.status.code) && ok
      ok := (← checkEqBytes s!"{label}: the refusal carries no body"
        ByteArray.empty rest) && ok
      ok := (← checkEq s!"{label}: the refusal carries exactly one Connection: close"
        (#["close"] : Array String) (headerValues head.headers "connection")) && ok
      ok := (← checkEq s!"{label}: the refusal declares Content-Length 0"
        (#["0"] : Array String) (headerValues head.headers "content-length")) && ok
      pure ok

def checkStreamingTrailerResponse (label : String) (method : Method) (wire : ByteArray)
    (expectedBody : ByteArray) (expectedTrailers : Array Header) : IO Bool := do
  match decodeResponse wire method with
  | .error detail => do
      reportFailure s!"{label}: the streaming response decodes to one complete response" detail
      pure false
  | .ok parsed => do
      let mut ok := true
      ok := (← checkEq s!"{label}: streaming status is 200" 200 parsed.statusCode) && ok
      ok := (← checkEqBytes s!"{label}: streaming body is the producer's exact pieces"
        expectedBody parsed.body) && ok
      ok := (← checkEq s!"{label}: streaming response declares chunked Transfer-Encoding"
        (#["chunked"] : Array String)
        (headerValues parsed.headers "transfer-encoding")) && ok
      ok := (← checkEq s!"{label}: streaming response carries exactly one Connection: close"
        (#["close"] : Array String) (headerValues parsed.headers "connection")) && ok
      ok := (← checkEq s!"{label}: streaming trailers equal the declared fields in order"
        expectedTrailers parsed.trailers) && ok
      pure ok

def checkStreamingFailureWire (label : String) (piece : ByteArray)
    (wire : ByteArray) : IO Bool := do
  match firstHeadOf wire with
  | .error detail => do
      reportFailure s!"{label}: the failed streaming response head parses" detail
      pure false
  | .ok (head, rest) => do
      let mut ok := true
      ok := (← checkEq s!"{label}: committed head status is 200" 200 head.status.code) && ok
      ok := (← checkEq s!"{label}: committed head declares chunked Transfer-Encoding"
        (#["chunked"] : Array String) (headerValues head.headers "transfer-encoding")) && ok
      ok := (← checkEq s!"{label}: committed head carries exactly one Connection: close"
        (#["close"] : Array String) (headerValues head.headers "connection")) && ok
      ok := (← checkEqBytes
        s!"{label}: only the one already-written piece chunk follows the head"
        (chunkFrame piece) rest) && ok
      ok := (← checkThat
        s!"{label}: the failed streaming response is not a complete response"
        "the failed streaming wire decoded as a complete response"
        (match decodeResponse wire .post with
         | .ok _ => false
         | .error _ => true)) && ok
      pure ok

/-! ## Request literals and loopback client helpers -/

def postHeadWith (target : String) (expect : Option String) (contentLength : Nat)
    (connectionClose : Bool := true) : ByteArray :=
  let expectLine :=
    match expect with
    | some value => "Expect: " ++ value ++ "\r\n"
    | none => ""
  let connectionLine := if connectionClose then "Connection: close\r\n" else ""
  ("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ expectLine
    ++ "Content-Length: " ++ toString contentLength ++ "\r\n"
    ++ connectionLine ++ "\r\n").toUTF8

def getRequestWith (target : String) (expect : Option String)
    (connectionClose : Bool := true) : ByteArray :=
  let expectLine :=
    match expect with
    | some value => "Expect: " ++ value ++ "\r\n"
    | none => ""
  let connectionLine := if connectionClose then "Connection: close\r\n" else ""
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ expectLine
    ++ connectionLine ++ "\r\n").toUTF8

def expectBodyRequest (target : String) (body : ByteArray) : ByteArray :=
  postHeadWith target (some "100-continue") body.size ++ body

def noExpectBodyRequest (target : String) (body : ByteArray) : ByteArray :=
  postHeadWith target none body.size ++ body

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

partial def readAtLeastBytes (client : LeanIn.Net.Tcp.Client) (needed : Nat)
    (acc : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  if acc.size >= needed then
    pure acc
  else
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none =>
        throw (.userError
          s!"the peer closed after {acc.size} of {needed} required response bytes")
    | some bytes => readAtLeastBytes client needed (acc ++ bytes)

/-- Read one complete HTTP/1.1 response from a reused connection while retaining its exact wire
bytes (including any informational interim head the decoder discards). -/
partial def readRawResponseFrom (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (head? : Option Http.Wire.ResponseHead)
    (body : ByteArray) (wire : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ParsedResponse) := do
  match ← LeanIn.Net.Tcp.recv client 65536 with
  | none =>
      match Http.Wire.Decoder.endOfInput state with
      | .terminal trailers =>
          match head? with
          | some head =>
              pure (wire, { version := head.version, statusCode := head.status.code,
                            headers := head.headers, body := body, trailers := trailers })
          | none =>
              throw (.userError "the peer closed after a headless response ended")
      | .error error =>
          throw (.userError s!"the served response body does not complete: {reprStr error}")
      | _ => throw (.userError "the served response body did not reach its terminal state")
  | some bytes =>
      let wire' := wire ++ bytes
      match Http.Wire.Decoder.step ({} : Http.Wire.Limits) state bytes with
      | .error error =>
          throw (.userError s!"the served response does not parse: {reprStr error}")
      | .terminal trailers =>
          match head? with
          | some head =>
              pure (wire', { version := head.version, statusCode := head.status.code,
                             headers := head.headers, body := body, trailers := trailers })
          | none => throw (.userError "the served response ended before a status line")
      | .needMore next =>
          let head?' :=
            match next.head? with
            | some head => some head
            | none => head?
          readRawResponseFrom client next head?' body wire'
      | .data chunk next =>
          let head?' :=
            match next.head? with
            | some head => some head
            | none => head?
          let body' := body ++ chunk
          match next.phase with
          | .complete =>
              match Http.Wire.Decoder.endOfInput next with
              | .terminal trailers =>
                  match head?' with
                  | some head =>
                      pure (wire', { version := head.version, statusCode := head.status.code,
                                     headers := head.headers, body := body',
                                     trailers := trailers })
                  | none => throw (.userError "the served response ended before a status line")
              | .error error =>
                  throw (.userError s!"the served response body does not complete: {reprStr error}")
              | _ => throw (.userError "the served response body did not reach its terminal state")
          | _ => readRawResponseFrom client next head?' body' wire'

def readRawResponse (client : LeanIn.Net.Tcp.Client) (method : Method) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ParsedResponse) := do
  let start := Http.Wire.DecoderState.initialFor method
  match ← LeanIn.Net.Tcp.recv client 65536 with
  | none => throw (.userError "the peer closed before a complete response arrived")
  | some bytes =>
      match Http.Wire.Decoder.step ({} : Http.Wire.Limits) start bytes with
      | .error error =>
          throw (.userError s!"the served response does not parse: {reprStr error}")
      | .terminal _ =>
          throw (.userError "the served response ended before a status line")
      | .needMore next =>
          let head?' :=
            match next.head? with
            | some head => some head
            | none => none
          readRawResponseFrom client next head?' ByteArray.empty bytes
      | .data chunk next =>
          let head? := next.head?
          match next.phase with
          | .complete =>
              match Http.Wire.Decoder.endOfInput next with
              | .terminal trailers =>
                  match head? with
                  | some head =>
                      pure (bytes, { version := head.version, statusCode := head.status.code,
                                     headers := head.headers, body := chunk,
                                     trailers := trailers })
                  | none => throw (.userError "the served response ended before a status line")
              | .error error =>
                  throw (.userError s!"the served response body does not complete: {reprStr error}")
              | _ => throw (.userError "the served response body did not reach its terminal state")
          | _ =>
              readRawResponseFrom client next head? chunk bytes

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
    (executor? : Option (LeanIn.Runtime.Executor 256) := none)
    (onBodyFailure? : Option (IO.Error → IO Unit) := none)
    (autoContinue? : Option Bool := none) :
    IO (GroupRun α) := do
  let executor : LeanIn.Runtime.Executor 256 ←
    match executor? with
    | some existing => pure existing
    | none => LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let (_carriers, outcome) ←
          match autoContinue? with
          | some autoContinue =>
              match onBodyFailure? with
              | some onBodyFailure =>
                  HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
                    (LeanIn.Runtime.loopback 0) handler
                    (requestLimits := requestLimits) (count? := some connections)
                    (announce := fun address _ => Announce.publish announce address)
                    (readControls := readControls)
                    (onBodyFailure := onBodyFailure)
                    (autoContinue := autoContinue)
              | none =>
                  HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
                    (LeanIn.Runtime.loopback 0) handler
                    (requestLimits := requestLimits) (count? := some connections)
                    (announce := fun address _ => Announce.publish announce address)
                    (readControls := readControls)
                    (autoContinue := autoContinue)
          | none =>
              match onBodyFailure? with
              | some onBodyFailure =>
                  HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
                    (LeanIn.Runtime.loopback 0) handler
                    (requestLimits := requestLimits) (count? := some connections)
                    (announce := fun address _ => Announce.publish announce address)
                    (readControls := readControls)
                    (onBodyFailure := onBodyFailure)
              | none =>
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
    (requestLimits : RequestLimits := {})
    (readControls : ReadControls := {})
    (executor? : Option (LeanIn.Runtime.Executor 256) := none)
    (autoContinue? : Option Bool := none) :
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
          let result ←
            match autoContinue? with
            | some autoContinue =>
                serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
                  handler
                  (requestLimits := requestLimits)
                  (count? := some connections)
                  (announce := fun address _ => Announce.publish announce address)
                  (onBodyFailure := onBodyFailure)
                  (readControls := readControls)
                  (autoContinue := autoContinue)
            | none =>
                serveH1SinglePinnedStreamingSink loop executor () (LeanIn.Runtime.loopback 0)
                  handler
                  (requestLimits := requestLimits)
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

/-! ## Shared finite handler -/

def finiteHandler (responseFor : String → Http.Server.Response)
    (records : IO.Ref (Array HandlerObservation)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    observeRequest records request
    pure (.finite (responseFor request.head.target))

/-! ## EC1: wait-for-100-before-body -/

def ec1Label : String := "EC1 wait-for-100-before-body"
def ec1ExpectTarget : String := "/ec1/expect"
def ec1ControlTarget : String := "/ec1/control"

structure Ec1Exchange where
  interim : ByteArray
  finalWire : ByteArray

def ec1Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Ec1Exchange × ByteArray) := do
  let exchange ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client
      (postHeadWith ec1ExpectTarget (some "100-continue") bodyHello.size) :
        LeanIn.Task.EAsync IO.Error Unit)
    let interim ← readAtLeastBytes client interimBytes.size ByteArray.empty
    let _ ← (LeanIn.Net.Tcp.send client bodyHello : LeanIn.Task.EAsync IO.Error Unit)
    let finalWire ← readToEnd client
    pure { interim := interim, finalWire := finalWire }
  let controlWire ← withClient port fun client =>
    sendRequestReadAll client (noExpectBodyRequest ec1ControlTarget bodyHello)
  pure (exchange, controlWire)

def runEc1 : IO Bool := do
  let label := ec1Label
  let response ← responseWithLength 200 finiteBody
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec1ExpectTarget, body := bodyHello, reachedEnd := true },
      { target := ec1ControlTarget, body := bodyHello, reachedEnd := true }]
  let expectExchange (port : Nat) := ec1Client port
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRun ← withGroupSinkRoute 2 (finiteHandler (fun _ => response) groupRecords)
    expectExchange
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (exchange, controlWire) => do
      ok := (← checkExactInterim s!"{label} group" exchange.interim) && ok
      ok := (← checkNoInterimPrefix s!"{label} group control" 200 controlWire) && ok
      ok := (← checkFinalResponse s!"{label} group control" .post controlWire 200 finiteBody) && ok
      ok := (← checkEqBytes s!"{label}: group final bytes after the interim equal the no-Expect control"
        controlWire exchange.finalWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRun ← withSingleSinkRoute 2 (finiteHandler (fun _ => response) singleRecords)
    expectExchange
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (exchange, controlWire) => do
      ok := (← checkExactInterim s!"{label} single" exchange.interim) && ok
      ok := (← checkNoInterimPrefix s!"{label} single control" 200 controlWire) && ok
      ok := (← checkFinalResponse s!"{label} single control" .post controlWire 200 finiteBody) && ok
      ok := (← checkEqBytes s!"{label}: single final bytes after the interim equal the no-Expect control"
        controlWire exchange.finalWire) && ok
  pure ok

/-! ## EC2: interim-before-final-immediate-body -/

def ec2Label : String := "EC2 interim-before-final-immediate-body"
def ec2ExpectTarget : String := "/ec2/expect"
def ec2ControlTarget : String := "/ec2/control"

def ec2Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let expectWire ← withClient port fun client =>
    sendRequestReadAll client (expectBodyRequest ec2ExpectTarget bodyHello)
  let controlWire ← withClient port fun client =>
    sendRequestReadAll client (noExpectBodyRequest ec2ControlTarget bodyHello)
  pure (expectWire, controlWire)

def runEc2 : IO Bool := do
  let label := ec2Label
  let response ← responseWithLength 200 finiteBody
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec2ExpectTarget, body := bodyHello, reachedEnd := true },
      { target := ec2ControlTarget, body := bodyHello, reachedEnd := true }]
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRun ← withGroupSinkRoute 2 (finiteHandler (fun _ => response) groupRecords) ec2Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (expectWire, controlWire) => do
      ok := (← checkNoInterimPrefix s!"{label} group control" 200 controlWire) && ok
      ok := (← checkFinalResponse s!"{label} group control" .post controlWire 200 finiteBody) && ok
      match ← checkInterimPrefix s!"{label} group" expectWire with
      | none => ok := false
      | some rest => do
          ok := (← checkEqBytes
            s!"{label}: group final bytes after the interim equal the no-Expect control"
            controlWire rest) && ok
          ok := (← checkFinalResponse s!"{label} group final" .post rest 200 finiteBody) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRun ← withSingleSinkRoute 2 (finiteHandler (fun _ => response) singleRecords)
    ec2Client
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (expectWire, controlWire) => do
      ok := (← checkNoInterimPrefix s!"{label} single control" 200 controlWire) && ok
      ok := (← checkFinalResponse s!"{label} single control" .post controlWire 200 finiteBody) && ok
      match ← checkInterimPrefix s!"{label} single" expectWire with
      | none => ok := false
      | some rest => do
          ok := (← checkEqBytes
            s!"{label}: single final bytes after the interim equal the no-Expect control"
            controlWire rest) && ok
          ok := (← checkFinalResponse s!"{label} single final" .post rest 200 finiteBody) && ok
  pure ok

/-! ## EC3: no-expect-control -/

def ec3Label : String := "EC3 no-expect-control"
def ec3BodyTarget : String := "/ec3/body"
def ec3BodylessTarget : String := "/ec3/bodyless"

def ec3Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let bodyWire ← withClient port fun client =>
    sendRequestReadAll client (noExpectBodyRequest ec3BodyTarget bodyHello)
  let bodylessWire ← withClient port fun client =>
    sendRequestReadAll client (getRequestWith ec3BodylessTarget none true)
  pure (bodyWire, bodylessWire)

def runEc3 : IO Bool := do
  let label := ec3Label
  let response ← responseWithLength 200 finiteBody
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec3BodyTarget, body := bodyHello, reachedEnd := true },
      { target := ec3BodylessTarget, body := ByteArray.empty, reachedEnd := true }]
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRun ← withGroupSinkRoute 2 (finiteHandler (fun _ => response) groupRecords) ec3Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (bodyWire, bodylessWire) => do
      ok := (← checkNoInterimPrefix s!"{label} group bodyful" 200 bodyWire) && ok
      ok := (← checkNoInterimPrefix s!"{label} group bodyless" 200 bodylessWire) && ok
      ok := (← checkFinalResponse s!"{label} group bodyful" .post bodyWire 200 finiteBody) && ok
      ok := (← checkFinalResponse s!"{label} group bodyless" .get bodylessWire 200 finiteBody) && ok
      ok := (← checkEqBytes
        s!"{label}: group bodyful and bodyless exchanges return the exact same final response bytes"
        bodyWire bodylessWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRun ← withSingleSinkRoute 2 (finiteHandler (fun _ => response) singleRecords)
    ec3Client
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (bodyWire, bodylessWire) => do
      ok := (← checkNoInterimPrefix s!"{label} single bodyful" 200 bodyWire) && ok
      ok := (← checkNoInterimPrefix s!"{label} single bodyless" 200 bodylessWire) && ok
      ok := (← checkFinalResponse s!"{label} single bodyful" .post bodyWire 200 finiteBody) && ok
      ok := (← checkFinalResponse s!"{label} single bodyless" .get bodylessWire 200 finiteBody) && ok
      ok := (← checkEqBytes
        s!"{label}: single bodyful and bodyless exchanges return the exact same final response bytes"
        bodyWire bodylessWire) && ok
  pure ok

/-! ## EC4: disabled-417 -/

def ec4Label : String := "EC4 disabled-417"
def ec4ExpectTarget : String := "/ec4/expect"
def ec4NoExpectTarget : String := "/ec4/noexpect"
def ec4EnabledTarget : String := "/ec4/enabled"

def ec4DisabledClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let refusedWire ← withClient port fun client =>
    sendRequestReadAll client
      (postHeadWith ec4ExpectTarget (some "100-continue") bodyHello.size)
  let noExpectWire ← withClient port fun client =>
    sendRequestReadAll client (noExpectBodyRequest ec4NoExpectTarget bodyHello)
  pure (refusedWire, noExpectWire)

def ec4EnabledClient (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray := do
  withClient port fun client =>
    sendRequestReadAll client (expectBodyRequest ec4EnabledTarget bodyHello)

def runEc4 : IO Bool := do
  let label := ec4Label
  let response ← responseWithLength 200 finiteBody
  let mut ok := true
  -- Group route with autoContinue := false.
  let groupDisabledRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupFailures ← Std.Mutex.new (#[] : Array IO.Error)
  let groupDisabledRun ← withGroupSinkRoute 2
    (finiteHandler (fun _ => response) groupDisabledRecords) ec4DisabledClient
    (onBodyFailure? := some (fun error => mutexPush groupFailures error))
    (autoContinue? := some false)
  ok := (← checkGroupRouteOk s!"{label}: group disabled route returns .ok ()"
    groupDisabledRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group disabled handler observations"
    #[{ target := ec4NoExpectTarget, body := bodyHello, reachedEnd := true }]
    (← groupDisabledRecords.get)) && ok
  ok := (← checkNoFailures s!"{label}: group disabled onBodyFailure receives no entry"
    (← mutexRead groupFailures)) && ok
  match ← checkClientOk s!"{label}: group disabled client exchanges complete"
      groupDisabledRun.clientResult with
  | none => ok := false
  | some (refusedWire, noExpectWire) => do
      ok := (← checkExactRefusal s!"{label} group disabled expectation" 417 expected417
        refusedWire) && ok
      ok := (← checkNoInterimPrefix s!"{label} group disabled no-Expect" 200 noExpectWire) && ok
      ok := (← checkFinalResponse s!"{label} group disabled no-Expect" .post noExpectWire
        200 finiteBody) && ok
  -- Group route with the default enabled policy.
  let groupEnabledRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupEnabledFailures ← Std.Mutex.new (#[] : Array IO.Error)
  let groupEnabledRun ← withGroupSinkRoute 1
    (finiteHandler (fun _ => response) groupEnabledRecords) ec4EnabledClient
    (onBodyFailure? := some (fun error => mutexPush groupEnabledFailures error))
  ok := (← checkGroupRouteOk s!"{label}: group enabled control returns .ok ()"
    groupEnabledRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group enabled control handler observations"
    #[{ target := ec4EnabledTarget, body := bodyHello, reachedEnd := true }]
    (← groupEnabledRecords.get)) && ok
  ok := (← checkNoFailures s!"{label}: group enabled control onBodyFailure receives no entry"
    (← mutexRead groupEnabledFailures)) && ok
  match ← checkClientOk s!"{label}: group enabled control client completes"
      groupEnabledRun.clientResult with
  | none => ok := false
  | some expectWire => do
      match ← checkInterimPrefix s!"{label} group enabled control" expectWire with
      | none => ok := false
      | some rest => do
          ok := (← checkFinalResponse s!"{label} group enabled control final" .post rest
            200 finiteBody) && ok
  -- Single route with autoContinue := false.
  let singleDisabledRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleDisabledRun ← withSingleSinkRoute 2
    (finiteHandler (fun _ => response) singleDisabledRecords) ec4DisabledClient
    (autoContinue? := some false)
  ok := (← checkRouteOkRecorded s!"{label}: single disabled route returns .ok ()"
    singleDisabledRun.routeOutcome? singleDisabledRun.outerError?) && ok
  ok := (← checkObservations s!"{label}: single disabled handler observations"
    #[{ target := ec4NoExpectTarget, body := bodyHello, reachedEnd := true }]
    (← singleDisabledRecords.get)) && ok
  ok := (← checkNoFailures s!"{label}: single disabled onBodyFailure receives no entry"
    singleDisabledRun.failures) && ok
  match ← checkClientOk s!"{label}: single disabled client exchanges complete"
      singleDisabledRun.clientResult with
  | none => ok := false
  | some (refusedWire, noExpectWire) => do
      ok := (← checkExactRefusal s!"{label} single disabled expectation" 417 expected417
        refusedWire) && ok
      ok := (← checkNoInterimPrefix s!"{label} single disabled no-Expect" 200 noExpectWire) && ok
      ok := (← checkFinalResponse s!"{label} single disabled no-Expect" .post noExpectWire
        200 finiteBody) && ok
  -- Single route with the default enabled policy.
  let singleEnabledRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleEnabledRun ← withSingleSinkRoute 1
    (finiteHandler (fun _ => response) singleEnabledRecords) ec4EnabledClient
  ok := (← checkRouteOkRecorded s!"{label}: single enabled control returns .ok ()"
    singleEnabledRun.routeOutcome? singleEnabledRun.outerError?) && ok
  ok := (← checkObservations s!"{label}: single enabled control handler observations"
    #[{ target := ec4EnabledTarget, body := bodyHello, reachedEnd := true }]
    (← singleEnabledRecords.get)) && ok
  ok := (← checkNoFailures s!"{label}: single enabled control onBodyFailure receives no entry"
    singleEnabledRun.failures) && ok
  match ← checkClientOk s!"{label}: single enabled control client completes"
      singleEnabledRun.clientResult with
  | none => ok := false
  | some expectWire => do
      match ← checkInterimPrefix s!"{label} single enabled control" expectWire with
      | none => ok := false
      | some rest => do
          ok := (← checkFinalResponse s!"{label} single enabled control final" .post rest
            200 finiteBody) && ok
  pure ok

/-! ## EC5: over-limit-admission-control -/

def ec5Label : String := "EC5 over-limit-admission-control"
def ec5OverTarget : String := "/ec5/over"
def ec5LimitTarget : String := "/ec5/limit"

def ec5Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let overWire ← withClient port fun client =>
    sendRequestReadAll client (postHeadWith ec5OverTarget (some "100-continue") 4)
  let limitWire ← withClient port fun client =>
    sendRequestReadAll client (expectBodyRequest ec5LimitTarget bodyABC)
  pure (overWire, limitWire)

def runEc5 : IO Bool := do
  let label := ec5Label
  let response ← responseWithLength 200 finiteBody
  let limits : RequestLimits := { maxBodyBytes := some 3 }
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec5LimitTarget, body := bodyABC, reachedEnd := true }]
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRun ← withGroupSinkRoute 2 (finiteHandler (fun _ => response) groupRecords) ec5Client
    (requestLimits := limits)
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (overWire, limitWire) => do
      ok := (← checkExactRefusal s!"{label} group over-limit" 413 expected413 overWire) && ok
      match ← checkInterimPrefix s!"{label} group in-limit" limitWire with
      | none => ok := false
      | some rest => do
          ok := (← checkFinalResponse s!"{label} group in-limit final" .post rest
            200 finiteBody) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRun ← withSingleSinkRoute 2 (finiteHandler (fun _ => response) singleRecords)
    ec5Client (requestLimits := limits)
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (overWire, limitWire) => do
      ok := (← checkExactRefusal s!"{label} single over-limit" 413 expected413 overWire) && ok
      match ← checkInterimPrefix s!"{label} single in-limit" limitWire with
      | none => ok := false
      | some rest => do
          ok := (← checkFinalResponse s!"{label} single in-limit final" .post rest
            200 finiteBody) && ok
  pure ok

/-! ## EC6: unknown-and-token-list-expect -/

def ec6Label : String := "EC6 unknown-and-token-list-expect"
def ec6UnknownTarget : String := "/ec6/unknown"
def ec6BodyControlTarget : String := "/ec6/body-control"
def ec6TokenTarget : String := "/ec6/token"
def ec6BodylessExpectTarget : String := "/ec6/bodyless-expect"
def ec6BodylessControlTarget : String := "/ec6/bodyless-control"

structure Ec6Exchange where
  unknownWire : ByteArray
  bodyControlWire : ByteArray
  tokenWire : ByteArray
  bodylessExpectWire : ByteArray
  bodylessControlWire : ByteArray

def ec6Client (port : Nat) : LeanIn.Task.EAsync IO.Error Ec6Exchange := do
  let unknownWire ← withClient port fun client =>
    sendRequestReadAll client
      (postHeadWith ec6UnknownTarget (some "something-else") bodyHello.size ++ bodyHello)
  let bodyControlWire ← withClient port fun client =>
    sendRequestReadAll client (noExpectBodyRequest ec6BodyControlTarget bodyHello)
  let tokenWire ← withClient port fun client =>
    sendRequestReadAll client
      (postHeadWith ec6TokenTarget (some "100-Continue, foo") bodyHello.size ++ bodyHello)
  let bodylessExpectWire ← withClient port fun client =>
    sendRequestReadAll client
      (getRequestWith ec6BodylessExpectTarget (some "100-continue") true)
  let bodylessControlWire ← withClient port fun client =>
    sendRequestReadAll client (getRequestWith ec6BodylessControlTarget none true)
  pure
    { unknownWire := unknownWire, bodyControlWire := bodyControlWire,
      tokenWire := tokenWire, bodylessExpectWire := bodylessExpectWire,
      bodylessControlWire := bodylessControlWire }

def checkEc6Exchange (label : String) (exchange : Ec6Exchange) : IO Bool := do
  let mut ok := true
  ok := (← checkNoInterimPrefix s!"{label}: unknown Expect" 200 exchange.unknownWire) && ok
  ok := (← checkNoInterimPrefix s!"{label}: bodyful control" 200 exchange.bodyControlWire) && ok
  ok := (← checkFinalResponse s!"{label}: bodyful control" .post exchange.bodyControlWire
    200 finiteBody) && ok
  ok := (← checkEqBytes
    s!"{label}: unknown Expect returns the exact bodyful control response"
    exchange.bodyControlWire exchange.unknownWire) && ok
  match ← checkInterimPrefix s!"{label}: mixed-case comma-list Expect" exchange.tokenWire with
  | none => ok := false
  | some rest => do
      ok := (← checkEqBytes
        s!"{label}: mixed-case comma-list final bytes equal the bodyful control"
        exchange.bodyControlWire rest) && ok
      ok := (← checkFinalResponse s!"{label}: mixed-case comma-list final" .post rest
        200 finiteBody) && ok
  ok := (← checkNoInterimPrefix s!"{label}: bodyless Expect" 200
    exchange.bodylessExpectWire) && ok
  ok := (← checkNoInterimPrefix s!"{label}: bodyless control" 200
    exchange.bodylessControlWire) && ok
  ok := (← checkFinalResponse s!"{label}: bodyless control" .get
    exchange.bodylessControlWire 200 finiteBody) && ok
  ok := (← checkEqBytes
    s!"{label}: bodyless Expect returns the exact bodyless control response"
    exchange.bodylessControlWire exchange.bodylessExpectWire) && ok
  pure ok

def runEc6 : IO Bool := do
  let label := ec6Label
  let response ← responseWithLength 200 finiteBody
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec6UnknownTarget, body := bodyHello, reachedEnd := true },
      { target := ec6BodyControlTarget, body := bodyHello, reachedEnd := true },
      { target := ec6TokenTarget, body := bodyHello, reachedEnd := true },
      { target := ec6BodylessExpectTarget, body := ByteArray.empty, reachedEnd := true },
      { target := ec6BodylessControlTarget, body := ByteArray.empty, reachedEnd := true }]
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRun ← withGroupSinkRoute 5 (finiteHandler (fun _ => response) groupRecords) ec6Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some exchange =>
      ok := (← checkEc6Exchange s!"{label} group" exchange) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRun ← withSingleSinkRoute 5 (finiteHandler (fun _ => response) singleRecords)
    ec6Client
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some exchange =>
      ok := (← checkEc6Exchange s!"{label} single" exchange) && ok
  pure ok

/-! ## EC7: streaming-plan-expect-wire -/

def ec7Label : String := "EC7 streaming-plan-expect-wire"
def ec7ExpectTarget : String := "/ec7/expect"
def ec7ControlTarget : String := "/ec7/control"
def ec7Piece1 : ByteArray := "ec7-piece-one|".toUTF8
def ec7Piece2 : ByteArray := "ec7-piece-two".toUTF8
def ec7TrailerName : String := "x-ec7"
def ec7TrailerValue : String := "done"

def ec7Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let expectWire ← withClient port fun client =>
    sendRequestReadAll client (expectBodyRequest ec7ExpectTarget bodyHello)
  let controlWire ← withClient port fun client =>
    sendRequestReadAll client (noExpectBodyRequest ec7ControlTarget bodyHello)
  pure (expectWire, controlWire)

def ec7Handler (trailer : Header) (records : IO.Ref (Array HandlerObservation))
    (producerRuns : IO.Ref (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    observeRequest records request
    let target := request.head.target
    let head : StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
      let _ ← ResponseSink.write sink ec7Piece1
      let _ ← ResponseSink.write sink ec7Piece2
      let _ ← ResponseSink.end sink
      pinnedIO (producerRuns.modify fun seen => seen.push target)
    pure (.streaming head { trailers := #[trailer], produce := producer })

def checkEc7Exchange (label : String) (expectWire controlWire : ByteArray)
    (expectedTrailer : Header) : IO Bool := do
  let mut ok := true
  ok := (← checkNoInterimPrefix s!"{label}: control" 200 controlWire) && ok
  ok := (← checkStreamingTrailerResponse s!"{label}: control" .post controlWire
    (ec7Piece1 ++ ec7Piece2) #[expectedTrailer]) && ok
  match ← checkInterimPrefix s!"{label}: Expect" expectWire with
  | none => ok := false
  | some rest => do
      ok := (← checkEqBytes
        s!"{label}: streaming bytes after the interim equal the no-Expect control exactly"
        controlWire rest) && ok
      ok := (← checkStreamingTrailerResponse s!"{label}: Expect final" .post rest
        (ec7Piece1 ++ ec7Piece2) #[expectedTrailer]) && ok
  pure ok

def runEc7 : IO Bool := do
  let label := ec7Label
  let trailer ← mkHeader ec7TrailerName ec7TrailerValue
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec7ExpectTarget, body := bodyHello, reachedEnd := true },
      { target := ec7ControlTarget, body := bodyHello, reachedEnd := true }]
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRuns ← IO.mkRef (#[] : Array String)
  let groupRun ← withGroupSinkRoute 2 (ec7Handler trailer groupRecords groupRuns) ec7Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  ok := (← checkEq s!"{label}: group producer runs once per request"
    (#[ec7ExpectTarget, ec7ControlTarget] : Array String) (← groupRuns.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (expectWire, controlWire) =>
      ok := (← checkEc7Exchange s!"{label} group" expectWire controlWire trailer) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRuns ← IO.mkRef (#[] : Array String)
  let singleRun ← withSingleSinkRoute 2 (ec7Handler trailer singleRecords singleRuns) ec7Client
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  ok := (← checkEq s!"{label}: single producer runs once per request"
    (#[ec7ExpectTarget, ec7ControlTarget] : Array String) (← singleRuns.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (expectWire, controlWire) =>
      ok := (← checkEc7Exchange s!"{label} single" expectWire controlWire trailer) && ok
  pure ok

/-! ## EC8: contained-producer-failure-preserved -/

def ec8Label : String := "EC8 contained-producer-failure-preserved"
def ec8FailTarget : String := "/ec8/fail"
def ec8OkTarget : String := "/ec8/ok"
def ec8Piece : ByteArray := "ec8-failed-piece".toUTF8
def ec8ProducerError : IO.Error := IO.userError "H1SinkExpectContinue producer boom"

def ec8Client (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let failingWire ← withClient port fun client =>
    sendRequestReadAll client (expectBodyRequest ec8FailTarget bodyHello)
  let siblingWire ← withClient port fun client =>
    sendRequestReadAll client (getRequestWith ec8OkTarget none true)
  pure (failingWire, siblingWire)

def ec8Handler (siblingResponse : Http.Server.Response)
    (records : IO.Ref (Array HandlerObservation))
    (producerWrites : IO.Ref (Array String)) : PinnedResponsePlanHandler Unit :=
  fun () request => do
    observeRequest records request
    let target := request.head.target
    if target == ec8FailTarget then do
      let head : StreamingResponseHead :=
        { version := Version.http11, status := { code := 200 }, headers := #[] }
      let producer : ResponseSink → LeanIn.Runtime.Pinned Unit := fun sink => do
        let _ ← ResponseSink.write sink ec8Piece
        pinnedIO (producerWrites.modify fun seen => seen.push target)
        throw ec8ProducerError
      pure (.streaming head { trailers := #[], produce := producer })
    else if target == ec8OkTarget then
      pure (.finite siblingResponse)
    else
      throw (.userError s!"the EC8 handler received an unexpected target {target}")

def checkEc8Exchange (label : String) (failingWire siblingWire : ByteArray) : IO Bool := do
  let mut ok := true
  match ← checkInterimPrefix s!"{label}: failing Expect" failingWire with
  | none => ok := false
  | some rest =>
      ok := (← checkStreamingFailureWire s!"{label}: failing Expect" ec8Piece rest) && ok
  ok := (← checkNoInterimPrefix s!"{label}: valid sibling" 200 siblingWire) && ok
  ok := (← checkFinalResponse s!"{label}: valid sibling" .get siblingWire 200 finiteBody) && ok
  pure ok

def runEc8 : IO Bool := do
  let label := ec8Label
  let siblingResponse ← responseWithLength 200 finiteBody
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec8FailTarget, body := bodyHello, reachedEnd := true },
      { target := ec8OkTarget, body := ByteArray.empty, reachedEnd := true }]
  -- Group route through its default call form (default no-op callback stays silent).
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupWrites ← IO.mkRef (#[] : Array String)
  let groupRun ← withGroupSinkRoute 2
    (ec8Handler siblingResponse groupRecords groupWrites) ec8Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  ok := (← checkEq s!"{label}: group producer wrote once before throwing"
    (#[ec8FailTarget] : Array String) (← groupWrites.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) =>
      ok := (← checkEc8Exchange s!"{label} group" failingWire siblingWire) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleWrites ← IO.mkRef (#[] : Array String)
  let singleRun ← withSingleSinkRoute 2
    (ec8Handler siblingResponse singleRecords singleWrites) ec8Client
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkOneFailure
    s!"{label}: single onBodyFailure receives the exact producer error once"
    ec8ProducerError singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  ok := (← checkEq s!"{label}: single producer wrote once before throwing"
    (#[ec8FailTarget] : Array String) (← singleWrites.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some (failingWire, siblingWire) =>
      ok := (← checkEc8Exchange s!"{label} single" failingWire siblingWire) && ok
  pure ok

/-! ## EC9: keep-alive-after-expect -/

def ec9Label : String := "EC9 keep-alive-after-expect"
def ec9KeepExpectTarget : String := "/ec9/keep-expect"
def ec9KeepPlainTarget : String := "/ec9/keep-plain"
def ec9CloseExpectTarget : String := "/ec9/close-expect"
def ec9FirstBody : ByteArray := "ec9-first".toUTF8
def ec9SecondBody : ByteArray := "ec9-second".toUTF8
def ec9CloseBody : ByteArray := "ec9-close".toUTF8

structure Ec9Exchange where
  firstRawWire : ByteArray
  first : ParsedResponse
  secondWire : ByteArray
  closeWire : ByteArray

def ec9Client (port : Nat) : LeanIn.Task.EAsync IO.Error Ec9Exchange := do
  let (firstRawWire, first, secondWire) ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client
      (postHeadWith ec9KeepExpectTarget (some "100-continue") bodyHello.size
        false ++ bodyHello) : LeanIn.Task.EAsync IO.Error Unit)
    let (rawWire, parsed) ← readRawResponse client .post
    let secondWire ← sendRequestReadAll client (getRequestWith ec9KeepPlainTarget none true)
    pure (rawWire, parsed, secondWire)
  let closeWire ← withClient port fun client =>
    sendRequestReadAll client
      (postHeadWith ec9CloseExpectTarget (some "100-continue") bodyHello.size true
        ++ bodyHello)
  pure { firstRawWire := firstRawWire, first := first, secondWire := secondWire,
         closeWire := closeWire }

def checkEc9Exchange (label : String) (exchange : Ec9Exchange) : IO Bool := do
  let mut ok := true
  match ← checkInterimPrefix s!"{label}: first keep-alive Expect" exchange.firstRawWire with
  | none => ok := false
  | some rest => do
      ok := (← checkNoInterimPrefix s!"{label}: first final response" 200 rest) && ok
      ok := (← checkParsedFinal s!"{label}: first final response" exchange.first
        200 ec9FirstBody (close := false)) && ok
  ok := (← checkNoInterimPrefix s!"{label}: second ordinary request" 200
    exchange.secondWire) && ok
  ok := (← checkFinalResponse s!"{label}: second ordinary request" .get
    exchange.secondWire 200 ec9SecondBody) && ok
  match ← checkInterimPrefix s!"{label}: close Expect" exchange.closeWire with
  | none => ok := false
  | some rest => do
      ok := (← checkFinalResponse s!"{label}: close Expect final" .post rest
        200 ec9CloseBody) && ok
  pure ok

def runEc9 : IO Bool := do
  let label := ec9Label
  let firstResponse ← responseWithLength 200 ec9FirstBody
  let secondResponse ← responseWithLength 200 ec9SecondBody
  let closeResponse ← responseWithLength 200 ec9CloseBody
  let responseFor : String → Http.Server.Response := fun target =>
    if target == ec9KeepExpectTarget then firstResponse
    else if target == ec9KeepPlainTarget then secondResponse
    else if target == ec9CloseExpectTarget then closeResponse
    else closeResponse
  let expectedObservations : Array HandlerObservation :=
    #[{ target := ec9KeepExpectTarget, body := bodyHello, reachedEnd := true },
      { target := ec9KeepPlainTarget, body := ByteArray.empty, reachedEnd := true },
      { target := ec9CloseExpectTarget, body := bodyHello, reachedEnd := true }]
  -- Group route through its default call form.
  let groupRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let groupRun ← withGroupSinkRoute 2 (finiteHandler responseFor groupRecords) ec9Client
  let mut ok := true
  ok := (← checkGroupRouteOk label groupRun.routeResult) && ok
  ok := (← checkObservations s!"{label}: group handler observations"
    expectedObservations (← groupRecords.get)) && ok
  match ← checkClientOk s!"{label}: group client exchanges complete" groupRun.clientResult with
  | none => ok := false
  | some exchange =>
      ok := (← checkEc9Exchange s!"{label} group" exchange) && ok
  -- Single route with its required onBodyFailure register.
  let singleRecords ← IO.mkRef (#[] : Array HandlerObservation)
  let singleRun ← withSingleSinkRoute 2 (finiteHandler responseFor singleRecords) ec9Client
  ok := (← checkRouteOkRecorded s!"{label}: the single route returns .ok ()"
    singleRun.routeOutcome? singleRun.outerError?) && ok
  ok := (← checkNoFailures s!"{label}: single onBodyFailure receives no entry"
    singleRun.failures) && ok
  ok := (← checkObservations s!"{label}: single handler observations"
    expectedObservations (← singleRecords.get)) && ok
  match ← checkClientOk s!"{label}: single client exchanges complete" singleRun.clientResult with
  | none => ok := false
  | some exchange =>
      ok := (← checkEc9Exchange s!"{label} single" exchange) && ok
  pure ok

/-! ## EC10: h2-no-interim-control -/

def withH2SinkRoute {α : Type}
    (handler : HttpServerLeanin.H2ResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink executor () 1
          (LeanIn.Runtime.loopback 0) handler (fun _ => pure ())
          (count? := some 1)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (Except.error error)
  | .ok address => do
    let port := portOfAddress address
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error =>
          pure (.error error)
      clientExecutor.stop
      pure result
    match outcome with
    | .error error =>
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (Except.error error)
        else
          pure (Except.error
            (.userError "the H2 route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (Except.ok value)
        | .error error => pure (Except.error error)

def ec10Label : String := "EC10 h2-no-interim-control"
def ec10ExpectPath : String := "/ec10/expect"
def ec10ControlPath : String := "/ec10/control"
def ec10Body : ByteArray := "H1SinkExpectContinue h2 200".toUTF8

structure H2StartRecord where
  streamId : UInt32
  methodText : String
  path : String
  headers : Array (String × String)

structure H2Register where
  starts : Array H2StartRecord := #[]

def h2RecordStart (register : Std.Mutex H2Register)
    (request : HttpServerLeanin.H2Request) : IO Unit :=
  register.atomically do
    let before ← get
    set { before with
      starts := before.starts.push
        { streamId := request.streamId
          methodText := request.head.method.toString
          path := request.head.path
          headers := request.head.headers.map fun (header : Http.Header) =>
            (header.name, header.value) } }

def h2Snapshot (register : Std.Mutex H2Register) : IO H2Register :=
  register.atomically do pure (← get)

def ec10RequestSpec (streamId : UInt32) (path : String)
    (regular : Array (String × String)) : H2Peer.RequestSpec :=
  { streamId := streamId, method := "GET", scheme := "http", authority := "h2.test",
    path := path, regular := regular }

structure Ec10Observed where
  expectBuild : H2Peer.ResponseBuild
  controlBuild : H2Peer.ResponseBuild
  expectFrames : Array H2Peer.Frame
  controlFrames : Array H2Peer.Frame
  statusFrames : Array (UInt32 × Option Nat)
  starts : H2Register

def ec10FrameStatus (frame : H2Peer.Frame) : Option Nat :=
  match Http.H2.Codec.applicationPayload? frame with
  | .ok block =>
      match H2Peer.decodeHeaderBlock block with
      | .ok fields => H2Peer.parseStatus fields
      | .error _ => none
  | .error _ => none

def ec10HeadStatuses (frames : Array H2Peer.Frame) : Array (UInt32 × Option Nat) :=
  (frames.filter fun frame => frame.frameType == .headers).map fun frame =>
    (frame.streamId, ec10FrameStatus frame)

def ec10ResponseFrames (frames : Array H2Peer.Frame) (streamId : UInt32) :
    Array H2Peer.Frame :=
  frames.filter fun frame => frame.streamId == streamId

def ec10FrameShape (frames : Array H2Peer.Frame) : Array String :=
  frames.map fun frame =>
    reprStr frame.frameType ++ ":" ++ toString frame.flags.raw

def ec10Client (register : Std.Mutex H2Register) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Ec10Observed := do
  let peer ← H2Peer.PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let _ ← peer.nextFrame
  let _ ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let expectRequest := ec10RequestSpec 1 ec10ExpectPath #[("expect", "100-continue")]
  let controlRequest := ec10RequestSpec 3 ec10ControlPath #[]
  peer.sendFrames #[expectRequest.frame true, controlRequest.frame true]
  let _ ← H2Peer.readResponses peer #[1, 3]
  let frames ← H2Peer.eio peer.log.get
  let starts ← H2Peer.eio (h2Snapshot register)
  peer.close
  -- Decode each stream's response separately from its own frames via the existing response builder.
  let expectFrames := ec10ResponseFrames frames 1
  let controlFrames := ec10ResponseFrames frames 3
  let buildFrom := fun (streamFrames : Array H2Peer.Frame) =>
    streamFrames.foldl (fun (build : H2Peer.ResponseBuild) frame =>
      match H2Peer.feedFrameToResponse build frame with
      | .ok next => next
      | .error _ => build) ({} : H2Peer.ResponseBuild)
  let statusFrames := ec10HeadStatuses frames
  pure
    { expectBuild := buildFrom expectFrames, controlBuild := buildFrom controlFrames,
      expectFrames := expectFrames, controlFrames := controlFrames,
      statusFrames := statusFrames, starts := starts }

def checkEc10Starts (label : String) (starts : H2Register) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: handler ran once per request" 2 starts.starts.size) && ok
  let expectStarts := starts.starts.filter fun start => start.streamId == 1
  let controlStarts := starts.starts.filter fun start => start.streamId == 3
  ok := (← checkEq s!"{label}: handler ran once for the expecting stream" 1
    expectStarts.size) && ok
  ok := (← checkEq s!"{label}: handler ran once for the control stream" 1
    controlStarts.size) && ok
  match expectStarts[0]? with
  | some start => do
      ok := (← checkEq s!"{label}: expecting stream path" ec10ExpectPath start.path) && ok
      ok := (← checkEq s!"{label}: expecting stream method" "GET" start.methodText) && ok
      ok := (← checkEq s!"{label}: expecting stream carries the expect header"
        (#[("expect", "100-continue")] : Array (String × String)) start.headers) && ok
  | none => ok := false
  match controlStarts[0]? with
  | some start => do
      ok := (← checkEq s!"{label}: control stream path" ec10ControlPath start.path) && ok
      ok := (← checkEq s!"{label}: control stream carries no regular fields"
        (#[] : Array (String × String)) start.headers) && ok
  | none => ok := false
  pure ok

def runEc10 : IO Bool := do
  let label := ec10Label
  let register ← Std.Mutex.new ({} : H2Register)
  let handler : HttpServerLeanin.H2ResponsePlanHandler Unit :=
    fun () request => do
      H2Peer.eio (h2RecordStart register request)
      pure (.finite { head := H2Peer.responseOf 200 ec10Body })
  match ← withH2SinkRoute handler (ec10Client register) with
  | .error error => do
      reportFailure s!"{label}: the route serves the loopback peer"
        s!"the route or client failed: {describeErrorText error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkEc10Starts label observed.starts) && ok
      -- No informational 100 HEADERS frame: every response HEADERS frame on streams 1 and 3
      -- decodes to a final status and none decodes to 100.
      let responseStatusFrames :=
        observed.statusFrames.filter fun entry => entry.1 == 1 || entry.1 == 3
      ok := (← checkThat
        s!"{label}: no informational 100 HEADERS frame is sent"
        s!"observed HEADERS statuses {reprStr responseStatusFrames}"
        (responseStatusFrames.all fun entry =>
          match entry.2 with
          | some 100 => false
          | some _ => true
          | none => false)) && ok
      ok := (← checkEq s!"{label}: each stream carries exactly one response HEADERS frame"
        2 responseStatusFrames.size) && ok
      -- Final response status, fields and body for both streams.
      let expectStatus := observed.expectBuild.status
      let controlStatus := observed.controlBuild.status
      ok := (← checkEq s!"{label}: expecting response status is 200"
        (some 200) expectStatus) && ok
      ok := (← checkEq s!"{label}: control response status is 200"
        (some 200) controlStatus) && ok
      ok := (← checkEqBytes s!"{label}: expecting response body"
        ec10Body observed.expectBuild.body) && ok
      ok := (← checkEqBytes s!"{label}: control response body"
        ec10Body observed.controlBuild.body) && ok
      ok := (← checkTrue s!"{label}: both responses are complete"
        (observed.expectBuild.complete && observed.controlBuild.complete)) && ok
      ok := (← checkEq s!"{label}: expecting and control response frame shapes are identical"
        (ec10FrameShape observed.controlFrames)
        (ec10FrameShape observed.expectFrames)) && ok
      ok := (← checkEq s!"{label}: expecting response fields equal the control response fields"
        observed.controlBuild.fields observed.expectBuild.fields) && ok
      pure ok

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def runAll : IO UInt32 := do
  let ec1 ← runSafe ec1Label runEc1
  let ec2 ← runSafe ec2Label runEc2
  let ec3 ← runSafe ec3Label runEc3
  let ec4 ← runSafe ec4Label runEc4
  let ec5 ← runSafe ec5Label runEc5
  let ec6 ← runSafe ec6Label runEc6
  let ec7 ← runSafe ec7Label runEc7
  let ec8 ← runSafe ec8Label runEc8
  let ec9 ← runSafe ec9Label runEc9
  let ec10 ← runSafe ec10Label runEc10
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"H1 sink expect-continue contract: {passes} PASS, {failures} FAIL"
  if ec1 && ec2 && ec3 && ec4 && ec5 && ec6 && ec7 && ec8 && ec9 && ec10
      && failures == 0 then do
    IO.println "H1 sink expect-continue contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 sink expect-continue contract: at least one assertion failed"
    pure 1

end H1SinkExpectContinueContract

def main : IO UInt32 := H1SinkExpectContinueContract.runAll

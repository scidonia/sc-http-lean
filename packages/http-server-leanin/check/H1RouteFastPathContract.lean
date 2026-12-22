/-
  H1 route fast-path contract: the public pinned streaming routes serve attested eager fixed response
  sources without opening their readers, keep the generic source path intact, and preserve bodyless
  and bodyful request-cursor, fallback, trailer, error, and upgrade-handover behavior.

  Actor: a loopback HTTP/1.1 client driving the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`, `HttpServerLeanin.serveH1SinglePinnedStreaming`,
  and `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` routes over `127.0.0.1`.

  Boundary: the public route entries, their announced loopback listeners, the raw wire bytes, the
  handler-supplied `PinnedRequest` body observations, the response `BodySource` callbacks, the
  `onBodyFailure` and `onRefusal` callbacks, the handover `PinnedHandover` continuation bytes and
  channel, and the returned route outcomes. No internal route helper or runtime state is reached.

  R3 actor: loopback HTTP/1.1 clients driving the public buffered
  `HttpServerLeanin.serveH1SinglePinnedBuffered`, `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered`,
  `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered`, and
  `HttpServerLeanin.serveH1SingleQueuedBuffered` routes over `127.0.0.1`.

  R3 boundary: those public buffered route entries, their announced loopback listeners, raw
  HTTP/1.1 wire bytes, the handler-observed `Http.Server.Request` head and body-reader pulls, the
  response `BodySource.openReader`/`next` callbacks, the `onBodyFailure` callbacks, and the
  returned route outcomes. No internal route helper or runtime state is reached.

  Rows:
    R1 `group-pinned-streaming fast-path and body/cursor parity` — bodyless keep-alive GET and
       `Content-Length: 0` POST eager responses match their generic `onePieceReader` controls in raw
       wire and parsed status/headers/body, with eager source open counts 0 and generic counts 1/1;
       a throwing eager source still yields the exact complete response with 0 opens; two-request
       GET and bodyless-POST pipelines serve both responses in order with bodyless reader `.end`
       observations; a bodyful fixed-length POST pipelined ahead of a GET drains its exact bytes
       while serving the eager response with 0 opens and the follow-up response exactly; controls
       cover declared-length mismatch, moved-attestation fallback, a failing generic reader, a gated
       generic source whose sibling request completes while it is parked, and chunked trailer
       sections at and over `RequestLimits.maxHeaderFields`.
    R2 `single-pinned-streaming and upgrade fast-path with fallback/handover controls` — the
       single-acceptor route serves exact eager bodyless and bodyful responses with 0 opens beside
       generic controls, throwing eager responses, pipelined follow-ups, and bodyless `.end`
       observations; fallback controls cover a gated unknown-length source with a sibling response
       while parked, a throwing generic `openReader` contained to its connection and reported once
       to `onBodyFailure`, and a pre-fired `ReadControls.stop?`; the upgrade route's ordinary
       responses match generic controls and throwing eager sources; its handover controls bind the
       continuation's exact `afterHead` bytes and channel marker for fixed-length-zero and bodyless
       requests, and a non-101 handover's typed refusal with the route still serving.
    R3 `buffered route eager body parity with fallback and containment controls` — the public
       buffered routes serve exact eager fixed response sources with 0 opens beside same-run
       generic `onePieceReader` controls (eager open 0 vs generic open/pull 1/1) and keep-alive
       bodyless GET and bodyful POST parity in raw wire and parsed fields; throwing eager sources
       still yield the exact complete response with 0 opens and no body failure; moved-attestation
       fallback opens the generic reader once for the exact fixed bytes; a declared
       `Content-Length` mismatch is refused before the head with the exact error once; and a
       generic erroring-next source is contained to its connection with the exact wrapped error
       once via `onBodyFailure` beside a following exact control response.

  R4 actor: loopback HTTP/1.1 client(s) driving the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` route with `DispatchSelection.inline` over
  `127.0.0.1`; the report-bearing control uses the public report sibling
  `HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport` with the same inline selection.

  R4 boundary: those public dispatched route entries, their announced loopback listeners, raw
  HTTP/1.1 wire bytes, handler-observed `DispatchRequest` heads and `DispatchBody.live` body-reader
  pulls, response `BodySource.openReader`/`next` callbacks, the returned route outcome and the
  returned `DispatchReport` where a report row names it.

  R5 actor: loopback HTTP/1.1 client(s) driving the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` route with `DispatchSelection.mailbox` over
  `127.0.0.1`; the withheld, report, admission, stop, and cancellation controls use the public
  report sibling `HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport` with the same
  mailbox selection.

  R5 boundary: those public dispatched route entries, their announced loopback listeners, raw
  HTTP/1.1 wire bytes, handler-observed `BufferedRequest` heads and buffered body bytes, response
  `BodySource.openReader`/`next` callbacks, the required `onHandlerFailure` callback, and the
  returned route outcome and `DispatchReport` fields where asserted.

  Rows:
    R4 `dispatch inline eager response and request-cursor parity` — bodyless GET and
       `Content-Length: 0` POST responses from an exact eager fixed source match same-run generic
       `onePieceReader` controls in raw wire and parsed fields with eager open count 0 and generic
       open/pull counts 1/1; the inline handler observes `.live` bodies ending `.end` on the first
       pull without consuming pipelined follow-up bytes, two-request bodyless pipelines serve both
       responses in order, and a throwing eager source completes with 0 opens and route `.ok ()`;
       bodyful POST, bodyful-POST pipeline followed by GET, and keep-alive POST then GET preserve
       exact request bytes, cursor drain, and wires; fallback controls cover moved-attestation
       mismatch, generic erroring-next and throwing-openReader containment with a served eager
       control, and a gated unknown-length chunked source whose sibling completes while parked.
    R4-e `inline admission and stop/report controls` — under `admission? := some 1` a gated
       connection holds the bound, a refused connection reads to EOF empty with no handler start,
       release completes its exact eager response and EOF, and a following connection is admitted;
       a stop-token report route serves one exact eager response, refuses the next connection with
       zero response bytes and no handler start, and reports closed with one completed outcome,
       zero refused handler outcomes, one refused connection, clean steps with `closeMailboxes`
       `notNeeded`, equal group accepted/settled, and no mailbox report.
    R5 `dispatch mailbox eager response and buffered-body parity` — bodyless GET and
       `Content-Length: 0` POST eager fixed responses match same-run generic controls in raw wire
       and parsed fields with eager open count 0 and generic 1/1 while the mailbox handler observes
       empty buffered bodies; two-request bodyless pipelines serve both responses in order; a
       throwing eager source completes with 0 opens, empty `onHandlerFailure`, and route `.ok ()`;
       bodyful POST and pipeline/keep-alive exchanges observe the exact buffered request bytes with
       eager open count 0 beside generic controls; a throwing mailbox handler closes its connection
       with zero response bytes and calls `onHandlerFailure` once with the exact error before a
       following eager control serves; fallback controls cover moved-attestation mismatch, generic
       erroring-next and throwing-openReader containment with empty `onHandlerFailure`, and a gated
       unknown-length chunked source whose sibling completes while parked.
    R5-f `mailbox capacity-1 withheld and report control` — on p = 1 with one capacity-1 mailbox,
       three connections send A then B then C behind a gated handler A; public `Mailbox.waitFor`
       observes admitted 2, running 1, withheld 1, completed 0, the gate snapshot shows only A
       started, and release completes all three in drain order A, B, C with exact eager responses
       and 0 opens each; the report records closed, three completed outcomes, equal group
       accepted/settled, clean steps, a one-loop mailbox report with one withheld job drained, and
       pre-stop mailbox counts with zero withheld and three completed.
    R5-g `mailbox admission, stop, and cancellation controls` — under `admission? := some 1` a
       gated connection holds the bound, a refused connection reads empty with no handler start,
       release completes its exact eager response and EOF, and a following connection is admitted;
       a stop-token report route serves one exact eager response, refuses the next connection with
       zero response bytes, and reports closed with one refused connection and clean steps; a
       request cancellation row records the handler's `BufferedRequest.cancel?` token, cancels it,
       releases the parked handler, reads zero response bytes to EOF, and reports one
       `cancelledRunning` outcome with empty `onHandlerFailure` and no failed or completed count.
    R6 `group-pinned-streaming-sink finite fast-path parity` — the new group streaming-sink route
       serves `.finite` plans with an attested eager fixed source, opens zero readers, and emits
       exact wire bytes equal to the existing group streaming route's same-run controls for GET,
       HEAD and bodyless 204 responses; bodyless and HEAD responses open no reader.

  Run from the package directory:
    lake build http-server-leanin-h1-route-fastpath-contract &&
    timeout --kill-after=1s 120s lake exe http-server-leanin-h1-route-fastpath-contract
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
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace H1RouteFastPathContract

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

def checkEqString (label expected actual : String) : IO Bool :=
  checkEq label expected actual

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

def checkNoFailures (label : String) (failures : Array IO.Error) : IO Bool :=
  if failures.isEmpty then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected no failures, observed {describeErrors failures}"
    pure false

def checkOneExactFailure (label : String) (expected : IO.Error)
    (failures : Array IO.Error) : IO Bool :=
  if failures.size != 1 then do
    reportFailure label
      s!"expected exactly one failure {errorTag expected}, observed {describeErrors failures}"
    pure false
  else
    match failures[0]? with
    | some actual =>
        if sameError expected actual then do
          reportPass label
          pure true
        else do
          reportFailure label
            s!"expected {errorTag expected}, observed {errorTag actual}"
          pure false
    | none => do
        reportFailure label s!"expected {errorTag expected}, observed no failure"
        pure false

/-! ## Mutex-backed registers and check-owned gates -/

def mutexPush {α : Type} (m : Std.Mutex (Array α)) (value : α) : IO Unit :=
  m.atomically do
    set ((← get).push value)

def mutexRead {α : Type} (m : Std.Mutex α) : IO α :=
  m.atomically do
    pure (← get)

structure Gate where
  state : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  let state ← Std.Mutex.new false
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Gate.release (gate : Gate) : IO Unit :=
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def Gate.wait (gate : Gate) : IO Unit :=
  gate.state.atomicallyOnce gate.cv (pred := do return (← get)) (k := pure ())

def Gate.isSet (gate : Gate) : IO Bool :=
  gate.state.atomically do pure (← get)

/-! ## In-memory body fixtures and pinned crossings -/

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- A finite one-piece reader: one `.piece` for the nonempty body, then `.end`. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- A generic source that records its opens and its nonempty piece deliveries. -/
def countingGenericSource (bytes : ByteArray) (opens pulls : IO.Ref Nat) : BodySource :=
  { length := some bytes.size
    openReader := do
      opens.modify fun count => count + 1
      let consumed ← IO.mkRef false
      pure { next := do
        let already ← consumed.modifyGet fun done => (done, true)
        if already || bytes.isEmpty then pure .end
        else do
          pulls.modify fun count => count + 1
          pure (.piece bytes) } }

/-- An attested eager source whose public `openReader` records opens if the generic path calls it. -/
def instrumentedEagerSource (bytes : ByteArray) (opens : IO.Ref Nat) : BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        opens.modify fun count => count + 1
        onePieceReader bytes }

/-- An attested eager source whose `openReader` records the open and throws. -/
def throwingEagerSource (bytes : ByteArray) (opens : IO.Ref Nat) (error : IO.Error) :
    BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        opens.modify fun count => count + 1
        throw error }

/-- A generic fixed source whose `openReader` records the open and throws. -/
def throwingGenericSource (length : Nat) (opens : IO.Ref Nat) (error : IO.Error) :
    BodySource :=
  { length := some length
    openReader := do
      opens.modify fun count => count + 1
      throw error }

/-- A generic fixed source whose reader reports an error on its first pull. -/
def erroringNextSource (length : Nat) (opens pulls : IO.Ref Nat) (detail : String) :
    BodySource :=
  { length := some length
    openReader := do
      opens.modify fun count => count + 1
      pure { next := do
        pulls.modify fun count => count + 1
        pure (.error detail) } }

/-- An attested eager source whose `length` was moved to a different count. -/
def movedAttestationSource (bytes : ByteArray) (opens : IO.Ref Nat) : BodySource :=
  { Http.BodySource.ofBytes bytes with
      length := some (bytes.size + 1)
      openReader := do
        opens.modify fun count => count + 1
        onePieceReader bytes }

/-- A generic fixed source whose `openReader` parks after the head is sent. -/
def gatedGenericSource (bytes : ByteArray) (parked release : Gate) : BodySource :=
  { length := some bytes.size
    openReader := do
      parked.release
      release.wait
      onePieceReader bytes }

/-- An unknown-length chunked source that yields its first piece, parks before its second pull, and
yields its second piece after release. -/
def gatedUnknownSource (firstPiece secondPiece : ByteArray) (parked release : Gate) :
    BodySource :=
  { length := none
    openReader := do
      let pulls ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← pulls.modifyGet fun n => (n, n + 1)
        if index == 0 then pure (.piece firstPiece)
        else if index == 1 then do
          parked.release
          release.wait
          pure (.piece secondPiece)
        else pure .end } }

/-! ## Header, response, and wire helpers -/

def contentLengthHeader (value : String) : IO Header := do
  match Http.Header.of? "Content-Length" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Content-Length field is invalid: {reprStr error}")

def transferEncodingHeader (value : String) : IO Header := do
  match Http.Header.of? "Transfer-Encoding" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Transfer-Encoding field is invalid: {reprStr error}")

def connectionHeader (value : String) : IO Header := do
  match Http.Header.of? "Connection" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Connection field is invalid: {reprStr error}")

def encodeExpectedHead (status : Http.Status) (headers : Array Header) : IO ByteArray := do
  match Http.H1.encodeResponseHead status headers Version.http11 "" with
  | .ok bytes => pure bytes
  | .error error =>
      throw (IO.userError s!"the check's expected head does not encode: {reprStr error}")

def contentLengthFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "content-length"

def transferEncodingFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "transfer-encoding"

def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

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

def parseWireResponse (wire : ByteArray) (method : Method := .get) :
    Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor method
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ =>
      throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ =>
      throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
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

def checkNoConnectionField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  checkThat label
    s!"{connectionFields headers |>.size} Connection field(s) were served"
    fields.isEmpty

def checkOneCloseField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.size != 1 then do
    reportFailure label s!"expected exactly one Connection field, got {fields.size}"
    pure false
  else
    match fields[0]? with
    | some field => checkEqString label "close" field.value
    | none => do
        reportFailure label "no Connection field was served"
        pure false

def checkOneContentLengthValue (label : String) (expected : Nat)
    (headers : Array Header) : IO Bool := do
  let fields := contentLengthFields headers
  let countOk ← checkEq s!"{label}: carries exactly one Content-Length field" 1 fields.size
  let valueOk ←
    match fields[0]? with
    | some field =>
        checkEqString s!"{label}: declares Content-Length {expected}"
          (toString expected) field.value
    | none => do
        reportFailure s!"{label}: declares Content-Length {expected}"
          "no Content-Length field was served"
        pure false
  pure (countOk && valueOk)

def checkFixedParsed (label : String) (parsed : ParsedResponse)
    (expectedStatus : Nat) (expectedBody : ByteArray) (keepAlive? : Option Bool) : IO Bool := do
  let statusOk ← checkEq
    s!"{label}: status is the status the handler returned" expectedStatus parsed.statusCode
  let bodyOk ← checkEqBytes
    s!"{label}: body is the exact source bytes" expectedBody parsed.body
  let lengthOk ← checkOneContentLengthValue label expectedBody.size parsed.headers
  let connectionOk ←
    match keepAlive? with
    | none => pure true
    | some true =>
        checkNoConnectionField
          s!"{label}: reusable response carries no Connection field" parsed.headers
    | some false =>
        checkOneCloseField
          s!"{label}: closing response carries one Connection: close" parsed.headers
  pure (statusOk && bodyOk && lengthOk && connectionOk)

def checkFixedResponse (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (keepAlive? : Option Bool := none) (method : Method := .get) : IO Bool :=
  match parseWireResponse wire method with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => checkFixedParsed label parsed expectedStatus expectedBody keepAlive?

inductive ReadOutcome where
  | complete (response : ParsedResponse)
  | closed (received : Nat) (detail : String)
  | failed (detail : String)

def checkFixedOutcome (label : String) (outcome : ReadOutcome)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (keepAlive? : Option Bool := none) (method : Method := .get) : IO Bool :=
  match outcome with
  | .complete parsed => checkFixedParsed label parsed expectedStatus expectedBody keepAlive?
  | .closed received detail => do
      reportFailure label s!"no complete response: closed after {received} bytes: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

def checkChunkedResponse (label : String) (wire : ByteArray)
    (expectedStatus : Nat) (expectedBody : ByteArray)
    (keepAlive? : Option Bool := none) : IO Bool :=
  match parseWireResponse wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => do
      let statusOk ← checkEq
        s!"{label}: status is the status the handler returned" expectedStatus parsed.statusCode
      let bodyOk ← checkEqBytes
        s!"{label}: body is the concatenated source pieces" expectedBody parsed.body
      let encodings := transferEncodingFields parsed.headers
      let encodingCountOk ← checkEq
        s!"{label}: carries exactly one Transfer-Encoding field" 1 encodings.size
      let encodingValueOk ←
        match encodings[0]? with
        | some field => checkEqString s!"{label}: Transfer-Encoding is chunked" "chunked" field.value
        | none => do
            reportFailure s!"{label}: Transfer-Encoding is chunked" "no field was served"
            pure false
      let noLengthOk ← checkEq
        s!"{label}: carries no Content-Length field" 0
        (contentLengthFields parsed.headers).size
      let connectionOk ←
        match keepAlive? with
        | none => pure true
        | some true =>
            checkNoConnectionField
              s!"{label}: reusable response carries no Connection field" parsed.headers
        | some false =>
            checkOneCloseField
              s!"{label}: closing response carries one Connection: close" parsed.headers
      pure (statusOk && bodyOk && encodingCountOk && encodingValueOk && noLengthOk && connectionOk)

partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (received : Nat)
    (pending : Option ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ←
    match pending with
    | some bytes => pure (.ok (some bytes))
    | none => try
        let bytes? ← LeanIn.Net.Tcp.recv client 65536
        pure (.ok bytes?)
      catch error =>
        pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.closed received s!"the peer closed before a complete response ({received} bytes arrived)")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.failed s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.failed "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body (received + bytes.size) none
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
            readResponseLoop client next body (received + bytes.size) none

def readOneResponse (client : LeanIn.Net.Tcp.Client) (method : Method := .get) :
    LeanIn.Task.EAsync IO.Error ReadOutcome :=
  readResponseLoop client (Http.Wire.DecoderState.initialFor method) ByteArray.empty 0 none

/-! ## Loopback client helpers -/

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

def readToEnd (client : LeanIn.Net.Tcp.Client) :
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

def sendReadToEnd (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readToEnd client

def sendThenRead (client : LeanIn.Net.Tcp.Client) (request : ByteArray)
    (method : Method := .get) : LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
  readOneResponse client method

def exchangeClose (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => sendReadToEnd client request

partial def readAtLeast (client : LeanIn.Net.Tcp.Client) (needed : Nat)
    (acc : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  if acc.size >= needed then
    pure acc
  else
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none =>
        throw (IO.userError
          s!"the peer closed after {acc.size} of {needed} required response bytes")
    | some bytes => readAtLeast client needed (acc ++ bytes)

partial def readUntilHeadBytes (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × Http.Wire.ResponseHead) := do
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) acc with
  | .ok (head, _) => pure (acc, head)
  | .error .headIncomplete =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => throw (IO.userError "the peer closed before a complete response head arrived")
      | some bytes => readUntilHeadBytes client (acc ++ bytes)
  | .error error =>
      throw (IO.userError s!"the served response head does not parse: {reprStr error}")

def getRequest (target : String) (close : Bool) : ByteArray :=
  (("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n"
    ++ (if close then "Connection: close\r\n" else "") ++ "\r\n")).toUTF8

def zeroPostRequest (target : String) (close : Bool) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n"
    ++ (if close then "Connection: close\r\n" else "") ++ "\r\n")).toUTF8

def fixedPostRequest (target : String) (body : ByteArray) (close : Bool) : ByteArray :=
  ((("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\n"
    ++ (if close then "Connection: close\r\n" else "") ++ "\r\n")).toUTF8) ++ body

def chunkedTrailerRequest (target : String) (body : ByteArray) (trailers : List String)
    (close : Bool) : ByteArray :=
  let head := "POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n"
    ++ (if close then "Connection: close\r\n" else "") ++ "\r\n"
  let bodyChunk := (hexDigits body.size ++ "\r\n").toUTF8 ++ body ++ "\r\n".toUTF8
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head.toUTF8 ++ bodyChunk) ++ ("0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

/-- Split a wire carrying exactly two fixed-length responses, returning each response's bytes. -/
def splitFixedResponse (wire : ByteArray) : Except String (ByteArray × ByteArray) := do
  let headEnd ←
    match Http.Wire.findHeadEnd wire with
    | some index => pure index
    | none => throw s!"the first response has no complete head in {wire.size} bytes"
  let headEnd := headEnd + 4
  let headBytes := wire.extract 0 headEnd
  let rest := wire.extract headEnd wire.size
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) headBytes with
  | .error error => throw s!"the first response head does not parse: {reprStr error}"
  | .ok (head, _) =>
      let values := Http.Wire.headerValues head.headers "content-length"
      if values.size != 1 then
        throw s!"the first response carries {values.size} Content-Length fields"
      else
        match values[0]? with
        | some value =>
            match value.toNat? with
            | some length =>
                if rest.size < length then
                  throw s!"the first response body declares {length} bytes but only {rest.size} follow"
                else
                  pure (wire.extract 0 (headEnd + length), wire.extract (headEnd + length) wire.size)
            | none => throw s!"the first response Content-Length is not a number: {reprStr value}"
        | none => throw "the first response carries no Content-Length field"

/-- One response head and the bytes after it. -/
def checkHeadAndRest (label : String) (wire : ByteArray) (expectedStatus : Nat)
    (expectedRest : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
      reportFailure label s!"the response head does not parse: {reprStr error}"
      pure false
  | .ok (head, rest) => do
      let statusOk ← checkEq
        s!"{label}: status is the status the handler returned" expectedStatus head.status.code
      let restOk ← checkEqBytes s!"{label}: bytes after the head match" expectedRest rest
      pure (statusOk && restOk)

def checkAbsent (label : String) (wire : ByteArray) : IO Bool := do
  if wire.isEmpty then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"{wire.size} response bytes arrived: {describeBytes (wire.extract 0 (min wire.size 160))}"
    pure false

def checkPresent (label : String) (wire : ByteArray) : IO Bool :=
  if wire.size > 0 then do
    reportPass label
    pure true
  else do
    reportFailure label "no response bytes arrived"
    pure false

def checkNoRefusals (label : String)
    (seen : Array HttpServerLeanin.HandoverRefusal) : IO Bool :=
  if seen.isEmpty then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected no refusals, observed [{String.intercalate ", " (seen.toList.map reprStr)}]"
    pure false

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

/-! ## Handler script and body observations -/

structure BodyDigest where
  reads : Array String := #[]
  body : ByteArray := ByteArray.empty
  ended : Bool := false
  error? : Option String := none

partial def pinnedReadAll (reader : PinnedBodyReader) (digest : BodyDigest := {}) :
    LeanIn.Runtime.Pinned BodyDigest := do
  match ← reader.next with
  | .piece piece =>
      pinnedReadAll reader
        { digest with
            reads := digest.reads.push s!"piece:{piece.size}"
            body := digest.body ++ piece }
  | .end =>
      pure { digest with reads := digest.reads.push "end", ended := true }
  | .error detail =>
      pure { digest with reads := digest.reads.push s!"error:{detail}", error? := some detail }

structure RequestRecord where
  target : String
  digest : BodyDigest

structure RequestScript where
  records : Std.Mutex (Array RequestRecord)
  handovers : Std.Mutex (Array (String × ByteArray))

def RequestScript.new : IO RequestScript := do
  let records ← Std.Mutex.new (#[] : Array RequestRecord)
  let handovers ← Std.Mutex.new (#[] : Array (String × ByteArray))
  pure { records := records, handovers := handovers }

def checkBodylessRecord (label : String) (records : Array RequestRecord)
    (target : String) : IO Bool :=
  match records.find? (fun record => record.target == target) with
  | none => do
      reportFailure label s!"the handler observed no request for {target}"
      pure false
  | some record =>
      let readsOk := record.digest.ended && record.digest.error?.isNone
        && record.digest.body.isEmpty && record.digest.reads == #["end"]
      checkThat label
        s!"expected .end on the bodyless reader, observed reads {reprStr record.digest.reads} and body {describeBytes record.digest.body}"
        readsOk

def checkBodyRecord (label : String) (records : Array RequestRecord)
    (target : String) (expectedBody : ByteArray) : IO Bool :=
  match records.find? (fun record => record.target == target) with
  | none => do
      reportFailure label s!"the handler observed no request for {target}"
      pure false
  | some record =>
      let bodyOk := record.digest.ended && record.digest.error?.isNone
        && record.digest.body == expectedBody
      let readsOk := record.digest.reads.contains "end"
      checkThat label
        s!"expected the exact body bytes and a terminal end pull, observed reads {reprStr record.digest.reads} and body {describeBytes record.digest.body}"
        (bodyOk && readsOk)

/-! ## Announce and route runners -/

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

def withGroupRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {}) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor () 1
          (LeanIn.Runtime.loopback 0) handler
          (requestLimits := requestLimits) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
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
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served }

structure UpgradeRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit

def withUpgradeRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingUpgradeHandler Unit (HttpServerLeanin.UpgradeChannel 256))
    (onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {}) : IO (UpgradeRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor () 1
          (LeanIn.Runtime.loopback 0) handler onRefusal
          (requestLimits := requestLimits) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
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
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served }

structure SingleRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  outerError? : Option IO.Error
  failures : Array IO.Error

def withSingleRoute {α : Type} (connections : Nat)
    (handler : PinnedStreamingHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (readControls : ReadControls := {}) : IO (SingleRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        LeanIn.Runtime.withCarrierLoop fun loop => do
          let result ← serveH1SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0)
            handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := fun error => mutexPush failuresM error)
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
      let failures ← mutexRead failuresM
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
      let failures ← mutexRead failuresM
      LeanIn.Runtime.Io.stop
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             outerError? := outerError?, failures := failures }

def checkGroupRouteOk (label : String) (routeResult : Except IO.Error Unit) : IO Bool :=
  match routeResult with
  | .ok () => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | .error error => do
      reportFailure s!"{label}: the route returns .ok ()"
        s!"observed error {describeErrorText error}"
      pure false

def checkGroupRouteStopped (label : String) (routeResult : Except IO.Error Unit) : IO Bool :=
  match routeResult with
  | .error _ => do
      reportPass s!"{label}: the route reports the refused exchange error"
      pure true
  | .ok () => do
      reportFailure s!"{label}: the route reports the refused exchange error"
        "the route completed without reporting an error"
      pure false

def checkUpgradeRouteOk (label : String) (routeResult : Except IO.Error Unit) : IO Bool :=
  checkGroupRouteOk label routeResult

def checkSingleRouteOk {α : Type} (label : String) (run : SingleRun α) : IO Bool :=
  match run.routeOutcome? with
  | some (.ok ()) => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | some (.error failure) => do
      reportFailure s!"{label}: the route returns .ok ()"
        s!"observed .error {reprStr failure}"
      pure false
  | none => do
      let detail :=
        match run.outerError? with
        | some error => s!"no route outcome was recorded; outer error {errorTag error}"
        | none => "no route outcome was recorded"
      reportFailure s!"{label}: the route returns .ok ()" detail
      pure false

def checkClientOk {α : Type} (label : String) (result : Except IO.Error α) :
    IO (Option α) :=
  match result with
  | .ok value => pure (some value)
  | .error error => do
      reportFailure label s!"the client failed: {errorTag error}"
      pure none

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

/-! ## R1: group-pinned-streaming fast path and body/cursor parity -/

def r1Label : String := "R1 group-pinned-streaming fast-path and body/cursor parity"

def runR1Singles : IO Bool := do
  let label := r1Label
  let script ← RequestScript.new
  let getEagerTarget := "/r1/get-eager"
  let getGenericTarget := "/r1/get-generic"
  let postEagerTarget := "/r1/post-eager"
  let postGenericTarget := "/r1/post-generic"
  let getBody : ByteArray := "H1RouteFastPath-R1-get-body".toUTF8
  let postBody : ByteArray := "H1RouteFastPath-R1-post-body".toUTF8
  let eagerGetOpens ← IO.mkRef (0 : Nat)
  let genericGetOpens ← IO.mkRef (0 : Nat)
  let genericGetPulls ← IO.mkRef (0 : Nat)
  let eagerPostOpens ← IO.mkRef (0 : Nat)
  let genericPostOpens ← IO.mkRef (0 : Nat)
  let genericPostPulls ← IO.mkRef (0 : Nat)
  let eagerGetSource := instrumentedEagerSource getBody eagerGetOpens
  let genericGetSource := countingGenericSource getBody genericGetOpens genericGetPulls
  let eagerPostSource := instrumentedEagerSource postBody eagerPostOpens
  let genericPostSource := countingGenericSource postBody genericPostOpens genericPostPulls
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let response : Http.Server.Response :=
      if request.head.target == getEagerTarget then
        { status := { code := 200 }, body := some eagerGetSource }
      else if request.head.target == getGenericTarget then
        { status := { code := 200 }, body := some genericGetSource }
      else if request.head.target == postEagerTarget then
        { status := { code := 201 }, body := some eagerPostSource }
      else if request.head.target == postGenericTarget then
        { status := { code := 201 }, body := some genericPostSource }
      else
        { status := { code := 404 } }
    pure response
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let eagerGetWire ← withClient port fun client =>
      sendReadToEnd client (getRequest getEagerTarget true)
    let genericGetWire ← withClient port fun client =>
      sendReadToEnd client (getRequest getGenericTarget true)
    let eagerPostWire ← withClient port fun client =>
      sendReadToEnd client (zeroPostRequest postEagerTarget true)
    let genericPostWire ← withClient port fun client =>
      sendReadToEnd client (zeroPostRequest postGenericTarget true)
    pure (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire)
  let run ← withGroupRoute 4 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: four bodyless exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyless GET wire equals the generic control wire"
        genericGetWire eagerGetWire) && ok
      ok := (← checkFixedResponse s!"{label} bodyless GET" eagerGetWire 200 getBody
        (some false)) && ok
      ok := (← checkFixedResponse s!"{label} generic GET control" genericGetWire 200 getBody
        (some false)) && ok
      ok := (← checkEqBytes
        s!"{label}: eager Content-Length: 0 POST wire equals the generic control wire"
        genericPostWire eagerPostWire) && ok
      ok := (← checkFixedResponse s!"{label} bodyless POST" eagerPostWire 201 postBody
        (some false)) && ok
      ok := (← checkFixedResponse s!"{label} generic POST control" genericPostWire 201 postBody
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager GET source open count" 0 (← eagerGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: eager POST source open count" 0 (← eagerPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control open count" 1
        (← genericGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
        (← genericGetPulls.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control open count" 1
        (← genericPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
        (← genericPostPulls.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed four bodyless exchanges" 4
        records.size) && ok
      for target in [getEagerTarget, getGenericTarget, postEagerTarget, postGenericTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records target) && ok
      pure ok

def runR1Throw : IO Bool := do
  let label := r1Label
  let script ← RequestScript.new
  let controlTarget := "/r1/throw-control"
  let throwTarget := "/r1/throw-eager"
  let body : ByteArray := "H1RouteFastPath-R1-throw-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r1-eager-open-boom"
  let source := throwingEagerSource body opens error
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let throwResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some source }
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    pure (if request.head.target == throwTarget then throwResponse else controlResponse)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (controlWire, throwWire)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: throwing eager control and exchange complete"
      run.clientResult with
  | none => pure false
  | some (controlWire, throwWire) =>
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: throwing eager source open count" 0 (← opens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: throwing eager source still yields the exact complete response" controlWire
        throwWire) && ok
      ok := (← checkFixedResponse s!"{label} throwing eager response" throwWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, throwTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records target) && ok
      pure ok

def runR1Pipeline : IO Bool := do
  let label := r1Label
  let script ← RequestScript.new
  let pipeATarget := "/r1/pipe-a"
  let pipeBTarget := "/r1/pipe-b"
  let pipePostTarget := "/r1/pipe-post"
  let pipeAfterTarget := "/r1/pipe-after"
  let pipeABody : ByteArray := "H1RouteFastPath-R1-pipe-a".toUTF8
  let pipeBBody : ByteArray := "H1RouteFastPath-R1-pipe-b".toUTF8
  let pipePostBody : ByteArray := "H1RouteFastPath-R1-pipe-post".toUTF8
  let pipeAfterBody : ByteArray := "H1RouteFastPath-R1-pipe-after".toUTF8
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let body :=
      if request.head.target == pipeATarget then pipeABody
      else if request.head.target == pipeBTarget then pipeBBody
      else if request.head.target == pipePostTarget then pipePostBody
      else pipeAfterBody
    pure { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let getPipeline ← withClient port fun client =>
      sendReadToEnd client (getRequest pipeATarget false ++ getRequest pipeBTarget true)
    let postPipeline ← withClient port fun client =>
      sendReadToEnd client
        (zeroPostRequest pipePostTarget false ++ getRequest pipeAfterTarget true)
    pure (getPipeline, postPipeline)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: both pipelined connections complete" run.clientResult with
  | none => pure false
  | some (getPipeline, postPipeline) =>
      match splitFixedResponse getPipeline with
      | .error detail => do
          reportFailure s!"{label}: the two GET pipeline responses split" detail
          ok := false
      | .ok (firstWire, secondWire) => do
          ok := (← checkFixedResponse s!"{label} GET pipeline first response" firstWire 200
            pipeABody (some true)) && ok
          ok := (← checkFixedResponse s!"{label} GET pipeline second response" secondWire 200
            pipeBBody (some false)) && ok
          ok := (← checkPresent
            s!"{label}: the second GET response head is parsed from bytes after the first head"
            secondWire) && ok
      match splitFixedResponse postPipeline with
      | .error detail => do
          reportFailure s!"{label}: the bodyless POST pipeline responses split" detail
          ok := false
      | .ok (firstWire, secondWire) => do
          ok := (← checkFixedResponse s!"{label} POST pipeline first response" firstWire 200
            pipePostBody (some true)) && ok
          ok := (← checkFixedResponse s!"{label} POST pipeline second response" secondWire 200
            pipeAfterBody (some false)) && ok
      let records ← mutexRead script.records
      for target in [pipeATarget, pipeBTarget, pipePostTarget, pipeAfterTarget] do
        ok := (← checkBodylessRecord s!"{label} pipelined bodyless reader for {target}"
          records target) && ok
      pure ok

def runR1BodyfulPipeline : IO Bool := do
  let label := r1Label
  let script ← RequestScript.new
  let postEagerTarget := "/r1/c-post-eager"
  let followEagerTarget := "/r1/c-follow-eager"
  let postGenericTarget := "/r1/c-post-generic"
  let followGenericTarget := "/r1/c-follow-generic"
  let requestBody : ByteArray := "H1RouteFastPath-R1-bodyful-request".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R1-bodyful-post-response".toUTF8
  let followResponseBody : ByteArray := "H1RouteFastPath-R1-bodyful-follow-response".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let eagerSource := instrumentedEagerSource postResponseBody eagerOpens
  let genericSource := countingGenericSource postResponseBody genericOpens genericPulls
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let response : Http.Server.Response :=
      if request.head.target == postEagerTarget then
        { status := { code := 200 }, body := some eagerSource }
      else if request.head.target == postGenericTarget then
        { status := { code := 200 }, body := some genericSource }
      else if request.head.target == followEagerTarget ||
          request.head.target == followGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes followResponseBody) }
      else
        { status := { code := 404 } }
    pure response
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let eagerWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postEagerTarget requestBody false
          ++ getRequest followEagerTarget true)
    let genericWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postGenericTarget requestBody false
          ++ getRequest followGenericTarget true)
    pure (eagerWire, genericWire)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: both bodyful pipeline connections complete"
      run.clientResult with
  | none => pure false
  | some (eagerWire, genericWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyful pipeline wire equals the generic control wire"
        genericWire eagerWire) && ok
      match splitFixedResponse eagerWire with
      | .error detail => do
          reportFailure s!"{label}: the eager bodyful pipeline responses split" detail
          ok := false
      | .ok (postWire, followWire) => do
          ok := (← checkFixedResponse s!"{label} bodyful POST response" postWire 200
            postResponseBody (some true)) && ok
          ok := (← checkFixedResponse s!"{label} bodyful POST follow-up response" followWire 200
            followResponseBody (some false)) && ok
      ok := (← checkEq s!"{label}: eager bodyful POST source open count" 0
        (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic bodyful POST control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic bodyful POST control piece pull count" 1
        (← genericPulls.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodyRecord s!"{label} eager POST request body" records postEagerTarget
        requestBody) && ok
      ok := (← checkBodyRecord s!"{label} generic POST request body" records postGenericTarget
        requestBody) && ok
      for target in [followEagerTarget, followGenericTarget] do
        ok := (← checkBodylessRecord s!"{label} follow-up bodyless reader for {target}"
          records target) && ok
      pure ok

def runR1Mismatch (label detail : String) (eager : Bool) : IO Bool := do
  let script ← RequestScript.new
  let controlTarget := if eager then "/r1d/mismatch-eager-control"
    else "/r1d/mismatch-generic-control"
  let mismatchTarget := if eager then "/r1d/mismatch-eager" else "/r1d/mismatch-generic"
  let body : ByteArray := "H1RouteFastPath-R1-mismatch-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let header ← contentLengthHeader (toString (body.size + 1))
  let mismatchSource : BodySource :=
    if eager then instrumentedEagerSource body opens
    else countingGenericSource body opens pulls
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let mismatchResponse : Http.Server.Response :=
    { status := { code := 200 }, headers := #[header], body := some mismatchSource }
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    pure (if request.head.target == mismatchTarget then mismatchResponse else controlResponse)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let mismatchWire ← withClient port fun client =>
      sendReadToEnd client (getRequest mismatchTarget true)
    pure (controlWire, mismatchWire)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteStopped label run.routeResult) && ok
  match ← checkClientOk s!"{label}: {detail} control and exchange complete" run.clientResult with
  | none => pure false
  | some (controlWire, mismatchWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkAbsent
        s!"{label}: {detail} closes with zero response bytes" mismatchWire) && ok
      ok := (← checkEq s!"{label}: {detail} source open count" 0 (← opens.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} control reader" records
        controlTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} exchange reader" records
        mismatchTarget) && ok
      pure ok

def runR1MovedAttestation : IO Bool := do
  let label := r1Label
  let detail := "moved-attestation fallback"
  let script ← RequestScript.new
  let controlTarget := "/r1d/moved-control"
  let movedTarget := "/r1d/moved-attestation"
  let body : ByteArray := "H1RouteFastPath-R1-moved-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let source := movedAttestationSource body opens
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let movedResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some source }
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    pure (if request.head.target == movedTarget then movedResponse else controlResponse)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let movedWire ← withClient port fun client =>
      sendReadToEnd client (getRequest movedTarget true)
    pure (controlWire, movedWire)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteStopped label run.routeResult) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, movedWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: {detail} instrumented openReader count" 1
        (← opens.get)) && ok
      ok := (← checkHeadAndRest
        s!"{label}: {detail} streams its attested bytes under the mismatched declared length"
        movedWire 200 body) && ok
      ok := (← checkThat
        s!"{label}: {detail} response is not a complete fixed-length response"
        "a complete fixed-length response parsed for the mismatched length"
        (match parseWireResponse movedWire with
         | .ok _ => false
         | .error _ => true)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} control reader" records
        controlTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} exchange reader" records
        movedTarget) && ok
      pure ok

def runR1NextError : IO Bool := do
  let label := r1Label
  let detail := "generic reader error"
  let script ← RequestScript.new
  let controlTarget := "/r1d/next-error-control"
  let errorTarget := "/r1d/next-error"
  let body : ByteArray := "H1RouteFastPath-R1-next-error-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let source := erroringNextSource body.size opens pulls "check-r1-source-next-boom"
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let errorResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some source }
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    pure (if request.head.target == errorTarget then errorResponse else controlResponse)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let errorWire ← withClient port fun client =>
      sendReadToEnd client (getRequest errorTarget true)
    pure (controlWire, errorWire)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteStopped label run.routeResult) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, errorWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: {detail} source openReader count" 1 (← opens.get)) && ok
      ok := (← checkEq s!"{label}: {detail} source pull count" 1 (← pulls.get)) && ok
      ok := (← checkHeadAndRest
        s!"{label}: {detail} yields only the response head before the close" errorWire 200
        ByteArray.empty) && ok
      ok := (← checkThat
        s!"{label}: {detail} response does not complete its declared body"
        "a complete response parsed despite the reader error"
        (match parseWireResponse errorWire with
         | .ok _ => false
         | .error _ => true)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} control reader" records
        controlTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} exchange reader" records
        errorTarget) && ok
      pure ok

def runR1GatedFallback : IO Bool := do
  let label := r1Label
  let detail := "gated generic fixed source"
  let script ← RequestScript.new
  let gatedTarget := "/r1d/gated"
  let controlTarget := "/r1d/gated-control"
  let gatedBody : ByteArray := "H1RouteFastPath-R1-gated-body".toUTF8
  let controlBody : ByteArray := "H1RouteFastPath-R1-gated-control-body".toUTF8
  let parked ← Gate.new
  let release ← Gate.new
  let source := gatedGenericSource gatedBody parked release
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let response : Http.Server.Response :=
      if request.head.target == gatedTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes controlBody) }
    pure response
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × Bool) := do
    withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getRequest gatedTarget true) :
        LeanIn.Task.EAsync IO.Error Unit)
      monadLift (parked.wait : IO Unit)
      let (headBytes, _head) ← readUntilHeadBytes client ByteArray.empty
      let siblingWire ← withClient port fun sibling =>
        sendReadToEnd sibling (getRequest controlTarget true)
      let releaseWasClosed ← monadLift (release.isSet : IO Bool)
      monadLift (release.release : IO Unit)
      let remaining ← readToEnd client
      pure (headBytes, siblingWire, remaining, releaseWasClosed)
  let run ← withGroupRoute 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (headBytes, siblingWire, remaining, releaseWasClosed) =>
      ok := (← checkThat
        s!"{label}: {detail} sibling completed while the source gate was closed"
        "the release gate was already set when the sibling response completed"
        (!releaseWasClosed)) && ok
      ok := (← checkFixedResponse s!"{label} {detail} sibling control" siblingWire 200
        controlBody (some false)) && ok
      ok := (← checkHeadAndRest
        s!"{label}: {detail} sends its head before parking" headBytes 200 ByteArray.empty) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} completes after release"
        (headBytes ++ remaining) 200 gatedBody (some false)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} sibling reader" records
        controlTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} parked reader" records gatedTarget) && ok
      pure ok

def runR1Trailer : IO Bool := do
  let label := r1Label
  let detail := "chunked trailer field cap"
  let script ← RequestScript.new
  let controlTarget := "/r1d/trailer-control"
  let overTarget := "/r1d/trailer-over"
  let requestBody : ByteArray := "abc".toUTF8
  let responseBody : ByteArray := "H1RouteFastPath-R1-trailer-response".toUTF8
  let maxHeaderFields := 3
  let limits : RequestLimits := { maxHeaderFields := maxHeaderFields }
  let controlTrailers := (List.range maxHeaderFields).map fun index =>
    s!"X-Trailer-{index}: {index}"
  let overTrailers := (List.range (maxHeaderFields + 1)).map fun index =>
    s!"X-Trailer-{index}: {index}"
  let controlRequest := chunkedTrailerRequest controlTarget requestBody controlTrailers true
  let overRequest := chunkedTrailerRequest overTarget requestBody overTrailers true
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    pure { status := { code := 200 }, body := some (Http.BodySource.ofBytes responseBody) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client => sendReadToEnd client controlRequest
    let overWire ← withClient port fun client => sendReadToEnd client overRequest
    pure (controlWire, overWire)
  let run ← withGroupRoute 2 handler client limits
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, overWire) =>
      ok := (← checkFixedResponse s!"{label}: {detail} in-limit control"
        controlWire 200 responseBody (some false)) && ok
      ok := (← checkAbsent
        s!"{label}: {detail} over-limit trailer suppresses the response and closes"
        overWire) && ok
      let records ← mutexRead script.records
      ok := (← checkBodyRecord s!"{label}: {detail} in-limit handler body"
        records controlTarget requestBody) && ok
      match records.find? (fun record => record.target == overTarget) with
      | none => do
          reportFailure s!"{label}: {detail} over-limit request reaches the handler" "no record"
          ok := false
      | some record =>
          let sawError := match record.digest.error? with
            | some detail =>
                detail.contains "trailer" && detail.contains "field limit"
                && !record.digest.ended
            | none => false
          ok := (← checkThat
            s!"{label}: {detail} over-limit reader reports the trailer field-limit error"
            s!"observed reads {reprStr record.digest.reads} and error {reprStr record.digest.error?}"
            sawError) && ok
      pure ok

def runR1 : IO Bool := do
  let label := r1Label
  let aSingles ← runSafe s!"{label}: singles" runR1Singles
  let aThrow ← runSafe s!"{label}: throwing eager" runR1Throw
  let bPipeline ← runSafe s!"{label}: GET and POST pipeline" runR1Pipeline
  let cBodyful ← runSafe s!"{label}: bodyful POST pipeline" runR1BodyfulPipeline
  let mismatchEager ← runSafe s!"{label}: eager Content-Length mismatch"
    (runR1Mismatch label "eager Content-Length mismatch" true)
  let mismatchGeneric ← runSafe s!"{label}: generic Content-Length mismatch"
    (runR1Mismatch label "generic Content-Length mismatch" false)
  let moved ← runSafe s!"{label}: moved-attestation fallback" runR1MovedAttestation
  let nextError ← runSafe s!"{label}: generic reader error" runR1NextError
  let gated ← runSafe s!"{label}: gated generic fixed source" runR1GatedFallback
  let trailer ← runSafe s!"{label}: chunked trailer cap" runR1Trailer
  pure (aSingles && aThrow && bPipeline && cBodyful && mismatchEager && mismatchGeneric
    && moved && nextError && gated && trailer)

/-! ## R2: single-pinned-streaming and upgrade fast path with fallback/handover controls -/

def r2Label : String :=
  "R2 single-pinned-streaming and upgrade fast-path with fallback/handover controls"

def runR2Singles : IO Bool := do
  let label := r2Label
  let detail := "single-pinned streaming fast path"
  let script ← RequestScript.new
  let getEagerTarget := "/r2/get-eager"
  let getGenericTarget := "/r2/get-generic"
  let pipeATarget := "/r2/pipe-a"
  let pipeBTarget := "/r2/pipe-b"
  let throwTarget := "/r2/throw-eager"
  let getBody : ByteArray := "H1RouteFastPath-R2-get-body".toUTF8
  let pipeABody : ByteArray := "H1RouteFastPath-R2-pipe-a".toUTF8
  let pipeBBody : ByteArray := "H1RouteFastPath-R2-pipe-b".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let throwOpens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r2-eager-open-boom"
  let eagerSource := instrumentedEagerSource getBody eagerOpens
  let genericSource := countingGenericSource getBody genericOpens genericPulls
  let throwSource := throwingEagerSource getBody throwOpens error
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let response : Http.Server.Response :=
      if request.head.target == getEagerTarget then
        { status := { code := 200 }, body := some eagerSource }
      else if request.head.target == getGenericTarget then
        { status := { code := 200 }, body := some genericSource }
      else if request.head.target == pipeATarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes pipeABody) }
      else if request.head.target == pipeBTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes pipeBBody) }
      else if request.head.target == throwTarget then
        { status := { code := 200 }, body := some throwSource }
      else
        { status := { code := 404 } }
    pure response
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let eagerWire ← withClient port fun client =>
      sendReadToEnd client (getRequest getEagerTarget true)
    let genericWire ← withClient port fun client =>
      sendReadToEnd client (getRequest getGenericTarget true)
    let pipelineWire ← withClient port fun client =>
      sendReadToEnd client (getRequest pipeATarget false ++ getRequest pipeBTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (eagerWire, genericWire, pipelineWire, throwWire)
  let run ← withSingleRoute 4 handler client
  let mut ok := true
  ok := (← checkSingleRouteOk label run) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerWire, genericWire, pipelineWire, throwWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyless GET wire equals the generic control wire"
        genericWire eagerWire) && ok
      ok := (← checkFixedResponse s!"{label} eager GET" eagerWire 200 getBody
        (some false)) && ok
      ok := (← checkFixedResponse s!"{label} generic GET control" genericWire 200 getBody
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager GET source open count" 0 (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
        (← genericPulls.get)) && ok
      match splitFixedResponse pipelineWire with
      | .error error => do
          reportFailure s!"{label}: the pipelined follow-up responses split" error
          ok := false
      | .ok (firstWire, secondWire) => do
          ok := (← checkFixedResponse s!"{label} pipelined first response" firstWire 200
            pipeABody (some true)) && ok
          ok := (← checkFixedResponse s!"{label} pipelined follow-up response" secondWire 200
            pipeBBody (some false)) && ok
      ok := (← checkEq s!"{label}: throwing eager source open count" 0
        (← throwOpens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: throwing eager source still yields the exact complete response" eagerWire
        throwWire) && ok
      ok := (← checkFixedResponse s!"{label} throwing eager response" throwWire 200 getBody
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [getEagerTarget, getGenericTarget, pipeATarget, pipeBTarget, throwTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records target) && ok
      pure ok

def runR2Bodyful : IO Bool := do
  let label := r2Label
  let detail := "single-pinned streaming bodyful parity"
  let script ← RequestScript.new
  let eagerTarget := "/r2b/eager"
  let genericTarget := "/r2b/generic"
  let requestBody : ByteArray := "H1RouteFastPath-R2-bodyful-request".toUTF8
  let responseBody : ByteArray := "H1RouteFastPath-R2-bodyful-response".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let eagerSource := instrumentedEagerSource responseBody eagerOpens
  let genericSource := countingGenericSource responseBody genericOpens genericPulls
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let response : Http.Server.Response :=
      if request.head.target == eagerTarget then
        { status := { code := 200 }, body := some eagerSource }
      else if request.head.target == genericTarget then
        { status := { code := 200 }, body := some genericSource }
      else
        { status := { code := 404 } }
    pure response
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let eagerWire ← withClient port fun client =>
      sendReadToEnd client (fixedPostRequest eagerTarget requestBody true)
    let genericWire ← withClient port fun client =>
      sendReadToEnd client (fixedPostRequest genericTarget requestBody true)
    pure (eagerWire, genericWire)
  let run ← withSingleRoute 2 handler client
  let mut ok := true
  ok := (← checkSingleRouteOk label run) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerWire, genericWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyful POST wire equals the generic control wire"
        genericWire eagerWire) && ok
      ok := (← checkFixedResponse s!"{label} eager bodyful POST" eagerWire 200 responseBody
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager bodyful POST source open count" 0
        (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic bodyful POST control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic bodyful POST piece pull count" 1
        (← genericPulls.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodyRecord s!"{label}: eager POST request body" records eagerTarget
        requestBody) && ok
      ok := (← checkBodyRecord s!"{label}: generic POST request body" records genericTarget
        requestBody) && ok
      pure ok

def runR2GatedUnknown : IO Bool := do
  let label := r2Label
  let detail := "gated unknown-length fallback"
  let script ← RequestScript.new
  let gatedTarget := "/r2c/gated"
  let controlTarget := "/r2c/gated-control"
  let firstPiece : ByteArray := "H1RouteFastPath-R2-first-piece".toUTF8
  let secondPiece : ByteArray := "H1RouteFastPath-R2-second-piece".toUTF8
  let controlBody : ByteArray := "H1RouteFastPath-R2-gated-control".toUTF8
  let parked ← Gate.new
  let release ← Gate.new
  let source := gatedUnknownSource firstPiece secondPiece parked release
  let teHeader ← transferEncodingHeader "chunked"
  let closeHeader ← connectionHeader "close"
  let expectedHead ← encodeExpectedHead { code := 200 } #[teHeader, closeHeader]
  let expectedPrefix := expectedHead ++ chunkFrame firstPiece
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    let response : Http.Server.Response :=
      if request.head.target == gatedTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes controlBody) }
    pure response
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ReadOutcome × ByteArray × Bool) := do
    withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getRequest gatedTarget true) :
        LeanIn.Task.EAsync IO.Error Unit)
      monadLift (parked.wait : IO Unit)
      let firstPrefix ← readAtLeast client expectedPrefix.size ByteArray.empty
      let siblingOutcome ← withClient port fun sibling =>
        sendThenRead sibling (getRequest controlTarget true)
      let releaseWasClosed ← monadLift (release.isSet : IO Bool)
      monadLift (release.release : IO Unit)
      let remaining ← readToEnd client
      pure (firstPrefix, siblingOutcome, remaining, releaseWasClosed)
  let run ← withSingleRoute 2 handler client
  let mut ok := true
  ok := (← checkSingleRouteOk label run) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (firstPrefix, siblingOutcome, remaining, releaseWasClosed) =>
      ok := (← checkThat
        s!"{label}: {detail} sibling completed while the source gate was closed"
        "the release gate was already set when the sibling response completed"
        (!releaseWasClosed)) && ok
      ok := (← checkFixedOutcome s!"{label} {detail} sibling control" siblingOutcome 200
        controlBody (some false)) && ok
      ok := (← checkEqBytes
        s!"{label}: {detail} client reads the chunked head and first piece while parked"
        expectedPrefix firstPrefix) && ok
      ok := (← checkChunkedResponse
        s!"{label}: {detail} completes after release with the combined body"
        (firstPrefix ++ remaining) 200 (firstPiece ++ secondPiece) (some false)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} sibling reader" records
        controlTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} gated reader" records gatedTarget) && ok
      pure ok

def runR2Containment : IO Bool := do
  let label := r2Label
  let detail := "single-route containment"
  let script ← RequestScript.new
  let errorTarget := "/r2c/open-error"
  let controlTarget := "/r2c/open-control"
  let body : ByteArray := "H1RouteFastPath-R2-containment-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r2-generic-open-boom"
  let errorSource := throwingGenericSource body.size opens error
  let errorResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some errorSource }
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let handler : PinnedStreamingHandler Unit := fun () request => do
    let digest ← pinnedReadAll request.body
    pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
    pure (if request.head.target == errorTarget then errorResponse else controlResponse)
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let errorWire ← withClient port fun client =>
      sendReadToEnd client (getRequest errorTarget true)
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    pure (errorWire, controlWire)
  let run ← withSingleRoute 2 handler client
  let mut ok := true
  ok := (← checkSingleRouteOk label run) && ok
  ok := (← checkOneExactFailure s!"{label}: {detail} reports the exact error once"
    error run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (errorWire, controlWire) =>
      ok := (← checkEq s!"{label}: {detail} generic source openReader count" 1
        (← opens.get)) && ok
      ok := (← checkHeadAndRest
        s!"{label}: {detail} failing connection carries only its head prefix" errorWire 200
        ByteArray.empty) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} following eager control"
        controlWire 200 body (some false)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} error reader" records errorTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} control reader" records controlTarget) && ok
      pure ok

def runR2StopControl : IO Bool := do
  let label := r2Label
  let detail := "pre-fired read stop"
  let stopTarget := "/r2c/stopped"
  let controlTarget := "/r2c/stop-control"
  let body : ByteArray := "H1RouteFastPath-R2-stop-control".toUTF8
  let stop ← newStop
  LeanIn.Task.Cancel.cancel stop.token
  let stopInvocationsRef ← IO.mkRef (0 : Nat)
  let stopHandler : PinnedStreamingHandler Unit := fun () _ => do
    pinnedIO (stopInvocationsRef.modify fun count => count + 1)
    pure { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let stopClient (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray :=
    withClient port fun client => readToEnd client
  let stopRun ← withSingleRoute 1 stopHandler stopClient
    (readControls := { stop? := some stop })
  let mut ok := true
  ok := (← checkSingleRouteOk label stopRun) && ok
  ok := (← checkOneExactFailure
    s!"{label}: {detail} reports the exact stopped head-read error once"
    (IO.userError "the request head read was stopped") stopRun.failures) && ok
  ok := (← checkEq s!"{label}: {detail} invokes no handler" 0
    (← stopInvocationsRef.get)) && ok
  match ← checkClientOk s!"{label}: {detail} client completes" stopRun.clientResult with
  | none => ok := false
  | some wire =>
      ok := (← checkAbsent
        s!"{label}: {detail} connection produces zero response bytes" wire) && ok
  let controlHandler : PinnedStreamingHandler Unit := fun () _ =>
    pure { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let controlRun ← withSingleRoute 1 controlHandler
    (fun port => exchangeClose port (getRequest controlTarget true))
  ok := (← checkSingleRouteOk s!"{label}: default control after stop" controlRun) && ok
  ok := (← checkNoFailures
    s!"{label}: default control after stop reports no body failure" controlRun.failures) && ok
  match ← checkClientOk s!"{label}: default control after stop client completes"
      controlRun.clientResult with
  | none => pure false
  | some wire =>
      ok := (← checkFixedResponse s!"{label}: default control after stop"
        wire 200 body (some false)) && ok
      pure ok

def runR2C : IO Bool := do
  let label := r2Label
  let gated ← runSafe s!"{label}: gated unknown-length fallback" runR2GatedUnknown
  let containment ← runSafe s!"{label}: single-route containment" runR2Containment
  let stop ← runSafe s!"{label}: pre-fired read stop" runR2StopControl
  pure (gated && containment && stop)

def runR2UpgradeOrdinary : IO Bool := do
  let label := r2Label
  let detail := "upgrade route ordinary responses"
  let script ← RequestScript.new
  let eagerSingleTarget := "/r2d/eager-single"
  let genericSingleTarget := "/r2d/generic-single"
  let pipeATarget := "/r2d/pipe-a"
  let pipeBTarget := "/r2d/pipe-b"
  let postTarget := "/r2d/post"
  let followTarget := "/r2d/follow"
  let getBody : ByteArray := "H1RouteFastPath-R2D-get-body".toUTF8
  let pipeABody : ByteArray := "H1RouteFastPath-R2D-pipe-a".toUTF8
  let pipeBBody : ByteArray := "H1RouteFastPath-R2D-pipe-b".toUTF8
  let postRequestBody : ByteArray := "H1RouteFastPath-R2D-post-request".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R2D-post-response".toUTF8
  let followBody : ByteArray := "H1RouteFastPath-R2D-follow-body".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let eagerSingleSource := instrumentedEagerSource getBody eagerOpens
  let genericSingleSource := countingGenericSource getBody genericOpens genericPulls
  let pipeASource := instrumentedEagerSource pipeABody eagerOpens
  let pipeBSource := instrumentedEagerSource pipeBBody eagerOpens
  let postSource := instrumentedEagerSource postResponseBody eagerOpens
  let followSource := instrumentedEagerSource followBody eagerOpens
  let refusals ← Std.Mutex.new (#[] : Array HttpServerLeanin.HandoverRefusal)
  let handler : PinnedStreamingUpgradeHandler Unit (HttpServerLeanin.UpgradeChannel 256) :=
    fun () request => do
      let digest ← pinnedReadAll request.body
      pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
      let response : Http.Server.Response :=
        if request.head.target == eagerSingleTarget then
          { status := { code := 200 }, body := some eagerSingleSource }
        else if request.head.target == genericSingleTarget then
          { status := { code := 200 }, body := some genericSingleSource }
        else if request.head.target == pipeATarget then
          { status := { code := 200 }, body := some pipeASource }
        else if request.head.target == pipeBTarget then
          { status := { code := 200 }, body := some pipeBSource }
        else if request.head.target == postTarget then
          { status := { code := 200 }, body := some postSource }
        else if request.head.target == followTarget then
          { status := { code := 200 }, body := some followSource }
        else
          { status := { code := 404 } }
      pure (.response response)
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => mutexPush refusals refusal
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error
        (ByteArray × ByteArray × ByteArray × ReadOutcome × ReadOutcome) := do
    let eagerWire ← withClient port fun client =>
      sendReadToEnd client (getRequest eagerSingleTarget true)
    let genericWire ← withClient port fun client =>
      sendReadToEnd client (getRequest genericSingleTarget true)
    let pipelineWire ← withClient port fun client =>
      sendReadToEnd client (getRequest pipeATarget false ++ getRequest pipeBTarget true)
    let (postOutcome, followOutcome) ← withClient port fun client => do
      let postOutcome ← sendThenRead client (fixedPostRequest postTarget postRequestBody false)
        .post
      let followOutcome ← sendThenRead client (getRequest followTarget true)
      pure (postOutcome, followOutcome)
    pure (eagerWire, genericWire, pipelineWire, postOutcome, followOutcome)
  let run ← withUpgradeRoute 4 handler onRefusal client
  let mut ok := true
  ok := (← checkUpgradeRouteOk label run.routeResult) && ok
  ok := (← checkNoRefusals s!"{label}: {detail} records no refusal"
    (← mutexRead refusals)) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerWire, genericWire, pipelineWire, postOutcome, followOutcome) =>
      ok := (← checkEqBytes
        s!"{label}: eager single GET wire equals the generic control wire"
        genericWire eagerWire) && ok
      ok := (← checkFixedResponse s!"{label} eager single GET" eagerWire 200 getBody
        (some false)) && ok
      ok := (← checkFixedResponse s!"{label} generic single GET control" genericWire 200 getBody
        (some false)) && ok
      match splitFixedResponse pipelineWire with
      | .error error => do
          reportFailure s!"{label}: the upgrade pipeline responses split" error
          ok := false
      | .ok (firstWire, secondWire) => do
          ok := (← checkFixedResponse s!"{label} upgrade pipeline first response" firstWire 200
            pipeABody (some true)) && ok
          ok := (← checkFixedResponse s!"{label} upgrade pipeline follow-up response" secondWire
            200 pipeBBody (some false)) && ok
      ok := (← checkFixedOutcome s!"{label} keep-alive bodyful POST response" postOutcome 200
        postResponseBody (some true) .post) && ok
      ok := (← checkFixedOutcome s!"{label} keep-alive follow-up response" followOutcome 200
        followBody (some false)) && ok
      ok := (← checkEq s!"{label}: eager ordinary source open count" 0 (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic single GET control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic single GET control piece pull count" 1
        (← genericPulls.get)) && ok
      let records ← mutexRead script.records
      for target in [eagerSingleTarget, genericSingleTarget, pipeATarget, pipeBTarget,
          followTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records target) && ok
      ok := (← checkBodyRecord s!"{label}: keep-alive POST request body" records postTarget
        postRequestBody) && ok
      pure ok

def runR2UpgradeThrow : IO Bool := do
  let label := r2Label
  let detail := "upgrade throwing eager source"
  let script ← RequestScript.new
  let controlTarget := "/r2d/throw-control"
  let throwTarget := "/r2d/throw-eager"
  let body : ByteArray := "H1RouteFastPath-R2D-throw-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r2d-eager-open-boom"
  let source := throwingEagerSource body opens error
  let controlResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let throwResponse : Http.Server.Response :=
    { status := { code := 200 }, body := some source }
  let refusals ← Std.Mutex.new (#[] : Array HttpServerLeanin.HandoverRefusal)
  let handler : PinnedStreamingUpgradeHandler Unit (HttpServerLeanin.UpgradeChannel 256) :=
    fun () request => do
      let digest ← pinnedReadAll request.body
      pinnedIO (mutexPush script.records { target := request.head.target, digest := digest })
      pure (.response (if request.head.target == throwTarget then throwResponse else controlResponse))
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => mutexPush refusals refusal
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (controlWire, throwWire)
  let run ← withUpgradeRoute 2 handler onRefusal client
  let mut ok := true
  ok := (← checkUpgradeRouteOk label run.routeResult) && ok
  ok := (← checkNoRefusals s!"{label}: {detail} records no refusal"
    (← mutexRead refusals)) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, throwWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: {detail} openReader count" 0 (← opens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: {detail} still yields the exact complete response" controlWire throwWire) && ok
      ok := (← checkFixedResponse s!"{label} {detail} response" throwWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodylessRecord s!"{label} {detail} control reader" records
        controlTarget) && ok
      ok := (← checkBodylessRecord s!"{label} {detail} exchange reader" records throwTarget) && ok
      pure ok

def checkHandoverEcho (label : String) (wire marker : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
      reportFailure label s!"the handover response head does not parse: {reprStr error}"
      pure false
  | .ok (head, rest) => do
      let statusOk ← checkEq
        s!"{label}: commits the 101 response head the handler declared" 101 head.status.code
      let restOk ← checkEqBytes
        s!"{label}: bytes after the head are the continuation's marker" marker rest
      pure (statusOk && restOk)

def checkRefusalOnce (label : String) (expected : HttpServerLeanin.HandoverRefusal)
    (seen : Array HttpServerLeanin.HandoverRefusal) : IO Bool :=
  if seen == #[expected] then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected exactly [{reprStr expected}], observed [{String.intercalate ", " (seen.toList.map reprStr)}]"
    pure false

def runR2Handover : IO Bool := do
  let label := r2Label
  let detail := "upgrade handover controls"
  let script ← RequestScript.new
  let fixed0Target := "/r2e/handover-fixed0"
  let getTarget := "/r2e/handover-get"
  let refuseTarget := "/r2e/handover-refuse"
  let followTarget := "/r2e/handover-follow"
  let tail : ByteArray := "H1RouteFastPath-R2E-AFTER-HEAD".toUTF8
  let marker : ByteArray := "H1RouteFastPath-R2E-MARKER".toUTF8
  let followBody : ByteArray := "H1RouteFastPath-R2E-follow-body".toUTF8
  let refusalStatus : Http.Status := { code := 409 }
  let expectedRefusal : HttpServerLeanin.HandoverRefusal :=
    .statusNotSwitching refusalStatus
  let refusals ← Std.Mutex.new (#[] : Array HttpServerLeanin.HandoverRefusal)
  let onRefusal : HttpServerLeanin.HandoverRefusal → IO Unit :=
    fun refusal => mutexPush refusals refusal
  let handler : PinnedStreamingUpgradeHandler Unit (HttpServerLeanin.UpgradeChannel 256) :=
    fun () request => do
      let target := request.head.target
      if target == fixed0Target || target == getTarget then do
        let digest ← pinnedReadAll request.body
        pinnedIO (mutexPush script.records { target := target, digest := digest })
        pure (.handover
          { response := { status := { code := 101 } }
            continuation := fun initial channel => do
              pinnedIO (mutexPush script.handovers (target, initial))
              HttpServerLeanin.UpgradeChannel.send channel marker })
      else if target == refuseTarget then
        pure (.handover
          { response := { status := refusalStatus }
            continuation := fun _ _ => pure () })
      else if target == followTarget then do
        let digest ← pinnedReadAll request.body
        pinnedIO (mutexPush script.records { target := target, digest := digest })
        pure (.response
          { status := { code := 200 }, body := some (Http.BodySource.ofBytes followBody) })
      else
        pure (.response { status := { code := 404 } })
  let fixed0Request :=
    ((("POST " ++ fixed0Target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n\r\n")).toUTF8)
      ++ tail
  let getRequestBytes :=
    (("GET " ++ getTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")).toUTF8 ++ tail
  let refuseRequest := getRequest refuseTarget true
  let followRequest := getRequest followTarget true
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error
        (ByteArray × ByteArray × ByteArray × ByteArray ×
          Array HttpServerLeanin.HandoverRefusal × Array HttpServerLeanin.HandoverRefusal) := do
    let fixed0Wire ← withClient port fun client => sendReadToEnd client fixed0Request
    let getWire ← withClient port fun client => sendReadToEnd client getRequestBytes
    let refuseWire ← withClient port fun client => sendReadToEnd client refuseRequest
    let refusalsAfterRefuse ← monadLift (mutexRead refusals : IO (Array HttpServerLeanin.HandoverRefusal))
    let followWire ← withClient port fun client => sendReadToEnd client followRequest
    let refusalsAfterFollow ← monadLift (mutexRead refusals : IO (Array HttpServerLeanin.HandoverRefusal))
    pure (fixed0Wire, getWire, refuseWire, followWire,
      refusalsAfterRefuse, refusalsAfterFollow)
  let run ← withUpgradeRoute 4 handler onRefusal client
  let mut ok := true
  ok := (← checkUpgradeRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (fixed0Wire, getWire, refuseWire, followWire, refusalsAfterRefuse,
      refusalsAfterFollow) =>
      ok := (← checkHandoverEcho s!"{label}: fixed-length-zero handover"
        fixed0Wire marker) && ok
      ok := (← checkHandoverEcho s!"{label}: bodyless GET handover" getWire marker) && ok
      ok := (← checkAbsent
        s!"{label}: non-101 handover closes with zero response bytes" refuseWire) && ok
      ok := (← checkRefusalOnce s!"{label}: non-101 handover refusal after the exchange"
        expectedRefusal refusalsAfterRefuse) && ok
      ok := (← checkRefusalOnce s!"{label}: non-101 handover refusal remains exactly once"
        expectedRefusal refusalsAfterFollow) && ok
      ok := (← checkFixedResponse s!"{label}: ordinary follow-up after the refusal"
        followWire 200 followBody (some false)) && ok
      let handovers ← mutexRead script.handovers
      let fixed0Initial := handovers.findSome? fun entry =>
        if entry.1 == fixed0Target then some entry.2 else none
      let getInitial := handovers.findSome? fun entry =>
        if entry.1 == getTarget then some entry.2 else none
      ok := (← checkThat
        s!"{label}: fixed-length-zero continuation receives the exact post-head bytes"
        s!"observed {reprStr (fixed0Initial.map describeBytes)}"
        (fixed0Initial == some tail)) && ok
      ok := (← checkThat
        s!"{label}: bodyless GET continuation receives the exact post-head bytes"
        s!"observed {reprStr (getInitial.map describeBytes)}"
        (getInitial == some tail)) && ok
      let records ← mutexRead script.records
      ok := (← checkBodyRecord s!"{label}: follow-up handler observed the bodyless reader"
        records followTarget ByteArray.empty) && ok
      pure ok

def runR2 : IO Bool := do
  let label := r2Label
  let singles ← runSafe s!"{label}: single-route fast path" runR2Singles
  let bodyful ← runSafe s!"{label}: single-route bodyful parity" runR2Bodyful
  let cControls ← runSafe s!"{label}: single-route fallback controls" runR2C
  let upgradeOrdinary ← runSafe s!"{label}: upgrade ordinary responses"
    runR2UpgradeOrdinary
  let upgradeThrow ← runSafe s!"{label}: upgrade throwing eager source" runR2UpgradeThrow
  let handover ← runSafe s!"{label}: upgrade handover controls" runR2Handover
  pure (singles && bodyful && cControls && upgradeOrdinary && upgradeThrow && handover)

/-! ## R3: buffered route eager body parity with fallback and containment controls -/

def r3Label : String :=
  "R3 buffered route eager body parity with fallback and containment controls"

def r3aLabel : String := r3Label ++ " R3-a single-pinned-buffered"
def r3bLabel : String := r3Label ++ " R3-b carrier-group-pinned-buffered"
def r3cLabel : String := r3Label ++ " R3-c carrier-group-queued-buffered"
def r3dLabel : String := r3Label ++ " R3-d single-queued-buffered"

partial def bufferedReadAll (reader : Http.BodyReader) (digest : BodyDigest := {}) :
    LeanIn.Task.EAsync IO.Error BodyDigest := do
  let read ← (monadLift reader.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
  match read with
  | .piece piece =>
      bufferedReadAll reader
        { digest with
            reads := digest.reads.push s!"piece:{piece.size}"
            body := digest.body ++ piece }
  | .end =>
      pure { digest with reads := digest.reads.push "end", ended := true }
  | .error detail =>
      pure { digest with reads := digest.reads.push s!"error:{detail}", error? := some detail }

def bufferedHandlerFor {Context : Type} (script : RequestScript)
    (choose : String → Http.Server.Response) : HttpServerLeanin.BufferedHandler Context :=
  fun _ request => do
    let digest ← bufferedReadAll request.body
    monadLift (mutexPush script.records { target := request.head.target, digest := digest } :
      IO Unit)
    pure (choose request.head.target)

def checkKeepAlivePair (label : String) (wire : ByteArray)
    (firstStatus : Nat) (firstBody : ByteArray) (firstMethod : Method)
    (secondBody : ByteArray) : IO Bool := do
  match splitFixedResponse wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok (firstWire, secondWire) => do
      let firstOk ← checkFixedResponse s!"{label} first response" firstWire firstStatus
        firstBody (some true) firstMethod
      let secondOk ← checkFixedResponse s!"{label} follow-up response" secondWire 200
        secondBody (some false)
      pure (firstOk && secondOk)

structure BufferedGroupRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit
  failures : Array IO.Error

structure BufferedSingleRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit
  failures : Array IO.Error

def checkBufferedSingleRouteOk {α : Type} (label : String)
    (run : BufferedSingleRun α) : IO Bool :=
  match run.routeResult with
  | .ok () => do
      reportPass s!"{label}: the route returns .ok ()"
      pure true
  | .error error => do
      reportFailure s!"{label}: the route returns .ok ()"
        s!"observed error {describeErrorText error}"
      pure false

def withBufferedGroupRoute {α : Type} (queued : Bool) (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (BufferedGroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        if queued then
          HttpServerLeanin.serveH1CarrierGroupQueuedBuffered executor () 1
            (LeanIn.Runtime.loopback 0) handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := fun error => mutexPush failuresM error)
        else
          HttpServerLeanin.serveH1CarrierGroupPinnedBuffered executor () 1
            (LeanIn.Runtime.loopback 0) handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := fun error => mutexPush failuresM error)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let failures ← mutexRead failuresM
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := .error error, failures := failures }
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
          let failures ← mutexRead failuresM
          LeanIn.Runtime.Io.stop
          pure { clientResult := .error error, routeResult := served, failures := failures }
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          try executor.stop catch _error => pure ()
          let failures ← mutexRead failuresM
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served, failures := failures }

def withBufferedSingleRouteCore {α : Type} (connections : Nat)
    (executor : LeanIn.Runtime.Executor 256)
    (runRoute : Announce → Std.Mutex (Array IO.Error) → IO (Except IO.Error Unit))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (BufferedSingleRun α) := do
  let announce ← Announce.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let outerErrorRef ← IO.mkRef (none : Option IO.Error)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let outcome ← runRoute announce failuresM
        routeOutcomeRef.set (some outcome)
      catch error =>
        outerErrorRef.set (some error)
        routeOutcomeRef.set (some (.error error))
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← routeOutcomeRef.get
      let routeResult := match routeOutcome? with
        | some outcome => outcome
        | none => .error error
      let failures ← mutexRead failuresM
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := routeResult, failures := failures }
  | .ok address => do
      let port := portOfAddress address
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun clientLoop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn clientLoop clientExecutor (client port)
          catch error => pure (.error error)
        match result with
        | .ok value => do
            clientExecutor.stop
            pure (.ok value)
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
                  catch _error => pure (.error (.userError "retire probe failed"))
                pure ()
            try
              let _ ← LeanIn.Runtime.runOn clientLoop clientExecutor retire
              pure ()
            catch _error => pure ()
            clientExecutor.stop
            throw error
      let served : Except IO.Error Unit ← match ← IO.wait server with
        | .ok () => pure (.ok ())
        | .error error => pure (.error error)
      let routeOutcome? ← routeOutcomeRef.get
      let routeResult := match routeOutcome? with
        | some outcome => outcome
        | none =>
            match served with
            | .ok () => .ok ()
            | .error error => .error error
      try executor.stop catch _error => pure ()
      let failures ← mutexRead failuresM
      LeanIn.Runtime.Io.stop
      pure { clientResult := outcome, routeResult := routeResult, failures := failures }

def withBufferedSinglePinnedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler (ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (BufferedSingleRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  withBufferedSingleRouteCore connections executor (fun announce failuresM => do
      LeanIn.Runtime.withCarrierLoop fun loop => do
        let hooks ← LeanIn.Runtime.Hooks.new
        let hc ← LeanIn.Runtime.HarnessClock.new
        let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
          (LeanIn.Runtime.sharedPush executor)
        let controls ← TransportLeanin.Controls.withoutStop hooks clock
        let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
          { maxIdlePerOrigin := 0, now := pure 0 }
        let context ←
          HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0)
          (some connections)
          (fun address _ => Announce.publish announce address)
          handler {}
          (fun error => mutexPush failuresM error)) client

def withBufferedSingleQueuedRoute {α : Type} (n connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (BufferedSingleRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 n
  withBufferedSingleRouteCore connections executor (fun announce failuresM => do
      LeanIn.Runtime.withCarrierLoop fun loop => do
        let (_carriers, outcome) ←
          HttpServerLeanin.serveH1SingleQueuedBuffered loop executor () n
            (LeanIn.Runtime.loopback 0) handler
            (count? := some connections)
            (announce := fun address _ => Announce.publish announce address)
            (onBodyFailure := fun error => mutexPush failuresM error)
        pure outcome) client

/-! ### R3-a: serveH1SinglePinnedBuffered -/

def runR3ASingleParity : IO Bool := do
  let label := r3aLabel
  let detail := "eager keep-alive GET and bodyful POST parity"
  let script ← RequestScript.new
  let getEagerTarget := "/r3a/get-eager"
  let getGenericTarget := "/r3a/get-generic"
  let getFollowEagerTarget := "/r3a/get-follow-eager"
  let getFollowGenericTarget := "/r3a/get-follow-generic"
  let postEagerTarget := "/r3a/post-eager"
  let postGenericTarget := "/r3a/post-generic"
  let postFollowEagerTarget := "/r3a/post-follow-eager"
  let postFollowGenericTarget := "/r3a/post-follow-generic"
  let getBody : ByteArray := "H1RouteFastPath-R3-a-get-body".toUTF8
  let getFollowBody : ByteArray := "H1RouteFastPath-R3-a-get-follow-body".toUTF8
  let postRequestBody : ByteArray := "H1RouteFastPath-R3-a-post-request".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R3-a-post-response".toUTF8
  let postFollowBody : ByteArray := "H1RouteFastPath-R3-a-post-follow-body".toUTF8
  let eagerGetOpens ← IO.mkRef (0 : Nat)
  let genericGetOpens ← IO.mkRef (0 : Nat)
  let genericGetPulls ← IO.mkRef (0 : Nat)
  let eagerPostOpens ← IO.mkRef (0 : Nat)
  let genericPostOpens ← IO.mkRef (0 : Nat)
  let genericPostPulls ← IO.mkRef (0 : Nat)
  let eagerGetSource := instrumentedEagerSource getBody eagerGetOpens
  let genericGetSource := countingGenericSource getBody genericGetOpens genericGetPulls
  let eagerPostSource := instrumentedEagerSource postResponseBody eagerPostOpens
  let genericPostSource :=
    countingGenericSource postResponseBody genericPostOpens genericPostPulls
  let handler : HttpServerLeanin.BufferedHandler (ServerContext 256) :=
    bufferedHandlerFor script fun target =>
      if target == getEagerTarget then
        { status := { code := 200 }, body := some eagerGetSource }
      else if target == getGenericTarget then
        { status := { code := 200 }, body := some genericGetSource }
      else if target == getFollowEagerTarget || target == getFollowGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes getFollowBody) }
      else if target == postEagerTarget then
        { status := { code := 201 }, body := some eagerPostSource }
      else if target == postGenericTarget then
        { status := { code := 201 }, body := some genericPostSource }
      else if target == postFollowEagerTarget || target == postFollowGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes postFollowBody) }
      else
        { status := { code := 404 } }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let eagerGetWire ← withClient port fun client =>
      sendReadToEnd client
        (getRequest getEagerTarget false ++ getRequest getFollowEagerTarget true)
    let genericGetWire ← withClient port fun client =>
      sendReadToEnd client
        (getRequest getGenericTarget false ++ getRequest getFollowGenericTarget true)
    let eagerPostWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postEagerTarget postRequestBody false
          ++ getRequest postFollowEagerTarget true)
    let genericPostWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postGenericTarget postRequestBody false
          ++ getRequest postFollowGenericTarget true)
    pure (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire)
  let run ← withBufferedSinglePinnedRoute 4 handler client
  let mut ok := true
  ok := (← checkBufferedSingleRouteOk label run) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyless GET wire equals the generic control wire"
        genericGetWire eagerGetWire) && ok
      ok := (← checkKeepAlivePair s!"{label} eager GET" eagerGetWire 200 getBody .get
        getFollowBody) && ok
      ok := (← checkKeepAlivePair s!"{label} generic GET control" genericGetWire 200 getBody
        .get getFollowBody) && ok
      ok := (← checkEq s!"{label}: eager GET source open count" 0
        (← eagerGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control open count" 1
        (← genericGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
        (← genericGetPulls.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: eager bodyful POST wire equals the generic control wire"
        genericPostWire eagerPostWire) && ok
      ok := (← checkKeepAlivePair s!"{label} eager POST" eagerPostWire 201 postResponseBody
        .post postFollowBody) && ok
      ok := (← checkKeepAlivePair s!"{label} generic POST control" genericPostWire 201
        postResponseBody .post postFollowBody) && ok
      ok := (← checkEq s!"{label}: eager POST source open count" 0
        (← eagerPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control open count" 1
        (← genericPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
        (← genericPostPulls.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed eight exchanges" 8 records.size) && ok
      for target in [getEagerTarget, getGenericTarget, getFollowEagerTarget,
          getFollowGenericTarget, postFollowEagerTarget, postFollowGenericTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records
          target) && ok
      for target in [postEagerTarget, postGenericTarget] do
        ok := (← checkBodyRecord s!"{label} bodyful request reader for {target}" records
          target postRequestBody) && ok
      pure ok

def runR3AThrow : IO Bool := do
  let label := r3aLabel
  let detail := "throwing eager source"
  let script ← RequestScript.new
  let controlTarget := "/r3a/throw-control"
  let throwTarget := "/r3a/throw-eager"
  let body : ByteArray := "H1RouteFastPath-R3-a-throw-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r3a-eager-open-boom"
  let source := throwingEagerSource body opens error
  let handler : HttpServerLeanin.BufferedHandler (ServerContext 256) :=
    bufferedHandlerFor script fun target =>
      if target == throwTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (controlWire, throwWire)
  let run ← withBufferedSinglePinnedRoute 2 handler client
  let mut ok := true
  ok := (← checkBufferedSingleRouteOk label run) && ok
  ok := (← checkNoFailures
    s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, throwWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: {detail} open count" 0 (← opens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: {detail} still yields the exact complete response" controlWire
        throwWire) && ok
      ok := (← checkFixedResponse s!"{label} {detail} response" throwWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, throwTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

def runR3AMismatch : IO Bool := do
  let label := r3aLabel
  let detail := "declared Content-Length mismatch"
  let script ← RequestScript.new
  let mismatchTarget := "/r3a/mismatch"
  let controlTarget := "/r3a/mismatch-control"
  let body : ByteArray := "H1RouteFastPath-R3-a-mismatch-body".toUTF8
  let declared := body.size + 1
  let header ← contentLengthHeader (toString declared)
  let expectedError : IO.Error :=
    IO.userError s!"the response declares Content-Length {declared}, but its body supplies {body.size} bytes"
  let handler : HttpServerLeanin.BufferedHandler (ServerContext 256) :=
    bufferedHandlerFor script fun target =>
      if target == mismatchTarget then
        { status := { code := 200 }, headers := #[header],
          body := some (Http.BodySource.ofBytes body) }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let mismatchWire ← withClient port fun client =>
      sendReadToEnd client (getRequest mismatchTarget true)
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    pure (mismatchWire, controlWire)
  let run ← withBufferedSinglePinnedRoute 2 handler client
  let mut ok := true
  ok := (← checkBufferedSingleRouteOk label run) && ok
  ok := (← checkOneExactFailure
    s!"{label}: {detail} reports the exact error once" expectedError run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (mismatchWire, controlWire) =>
      ok := (← checkAbsent
        s!"{label}: {detail} closes with zero response bytes" mismatchWire) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} following control serves exactly"
        controlWire 200 body (some false)) && ok
      let records ← mutexRead script.records
      for target in [mismatchTarget, controlTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

def runR3ANextError : IO Bool := do
  let label := r3aLabel
  let detail := "generic erroring source containment"
  let script ← RequestScript.new
  let errorTarget := "/r3a/next-error"
  let controlTarget := "/r3a/next-control"
  let body : ByteArray := "H1RouteFastPath-R3-a-next-body".toUTF8
  let sourceDetail := "check-r3a-source-next-boom"
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let source := erroringNextSource body.size opens pulls sourceDetail
  let expectedError : IO.Error :=
    IO.userError s!"the response body source failed: {sourceDetail}"
  let handler : HttpServerLeanin.BufferedHandler (ServerContext 256) :=
    bufferedHandlerFor script fun target =>
      if target == errorTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let errorWire ← withClient port fun client =>
      sendReadToEnd client (getRequest errorTarget true)
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    pure (errorWire, controlWire)
  let run ← withBufferedSinglePinnedRoute 2 handler client
  let mut ok := true
  ok := (← checkBufferedSingleRouteOk label run) && ok
  ok := (← checkOneExactFailure
    s!"{label}: {detail} reports the exact error once" expectedError run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (errorWire, controlWire) =>
      ok := (← checkEq s!"{label}: {detail} source open count" 1
        (← opens.get)) && ok
      ok := (← checkEq s!"{label}: {detail} source pull count" 1
        (← pulls.get)) && ok
      ok := (← checkAbsent
        s!"{label}: {detail} closes with zero response bytes" errorWire) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} following control serves exactly"
        controlWire 200 body (some false)) && ok
      let records ← mutexRead script.records
      for target in [errorTarget, controlTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

/-! ### R3-b: serveH1CarrierGroupPinnedBuffered -/

def runR3BPinnedParity : IO Bool := do
  let label := r3bLabel
  let detail := "eager keep-alive GET and bodyful POST parity"
  let script ← RequestScript.new
  let getEagerTarget := "/r3b/get-eager"
  let getGenericTarget := "/r3b/get-generic"
  let getFollowEagerTarget := "/r3b/get-follow-eager"
  let getFollowGenericTarget := "/r3b/get-follow-generic"
  let postEagerTarget := "/r3b/post-eager"
  let postGenericTarget := "/r3b/post-generic"
  let postFollowEagerTarget := "/r3b/post-follow-eager"
  let postFollowGenericTarget := "/r3b/post-follow-generic"
  let getBody : ByteArray := "H1RouteFastPath-R3-b-get-body".toUTF8
  let getFollowBody : ByteArray := "H1RouteFastPath-R3-b-get-follow-body".toUTF8
  let postRequestBody : ByteArray := "H1RouteFastPath-R3-b-post-request".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R3-b-post-response".toUTF8
  let postFollowBody : ByteArray := "H1RouteFastPath-R3-b-post-follow-body".toUTF8
  let eagerGetOpens ← IO.mkRef (0 : Nat)
  let genericGetOpens ← IO.mkRef (0 : Nat)
  let genericGetPulls ← IO.mkRef (0 : Nat)
  let eagerPostOpens ← IO.mkRef (0 : Nat)
  let genericPostOpens ← IO.mkRef (0 : Nat)
  let genericPostPulls ← IO.mkRef (0 : Nat)
  let eagerGetSource := instrumentedEagerSource getBody eagerGetOpens
  let genericGetSource := countingGenericSource getBody genericGetOpens genericGetPulls
  let eagerPostSource := instrumentedEagerSource postResponseBody eagerPostOpens
  let genericPostSource :=
    countingGenericSource postResponseBody genericPostOpens genericPostPulls
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == getEagerTarget then
        { status := { code := 200 }, body := some eagerGetSource }
      else if target == getGenericTarget then
        { status := { code := 200 }, body := some genericGetSource }
      else if target == getFollowEagerTarget || target == getFollowGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes getFollowBody) }
      else if target == postEagerTarget then
        { status := { code := 201 }, body := some eagerPostSource }
      else if target == postGenericTarget then
        { status := { code := 201 }, body := some genericPostSource }
      else if target == postFollowEagerTarget || target == postFollowGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes postFollowBody) }
      else
        { status := { code := 404 } }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let eagerGetWire ← withClient port fun client =>
      sendReadToEnd client
        (getRequest getEagerTarget false ++ getRequest getFollowEagerTarget true)
    let genericGetWire ← withClient port fun client =>
      sendReadToEnd client
        (getRequest getGenericTarget false ++ getRequest getFollowGenericTarget true)
    let eagerPostWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postEagerTarget postRequestBody false
          ++ getRequest postFollowEagerTarget true)
    let genericPostWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postGenericTarget postRequestBody false
          ++ getRequest postFollowGenericTarget true)
    pure (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire)
  let run ← withBufferedGroupRoute false 4 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyless GET wire equals the generic control wire"
        genericGetWire eagerGetWire) && ok
      ok := (← checkKeepAlivePair s!"{label} eager GET" eagerGetWire 200 getBody .get
        getFollowBody) && ok
      ok := (← checkKeepAlivePair s!"{label} generic GET control" genericGetWire 200 getBody
        .get getFollowBody) && ok
      ok := (← checkEq s!"{label}: eager GET source open count" 0
        (← eagerGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control open count" 1
        (← genericGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
        (← genericGetPulls.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: eager bodyful POST wire equals the generic control wire"
        genericPostWire eagerPostWire) && ok
      ok := (← checkKeepAlivePair s!"{label} eager POST" eagerPostWire 201 postResponseBody
        .post postFollowBody) && ok
      ok := (← checkKeepAlivePair s!"{label} generic POST control" genericPostWire 201
        postResponseBody .post postFollowBody) && ok
      ok := (← checkEq s!"{label}: eager POST source open count" 0
        (← eagerPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control open count" 1
        (← genericPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
        (← genericPostPulls.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed eight exchanges" 8 records.size) && ok
      for target in [getEagerTarget, getGenericTarget, getFollowEagerTarget,
          getFollowGenericTarget, postFollowEagerTarget, postFollowGenericTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records
          target) && ok
      for target in [postEagerTarget, postGenericTarget] do
        ok := (← checkBodyRecord s!"{label} bodyful request reader for {target}" records
          target postRequestBody) && ok
      pure ok

def runR3BPinnedThrow : IO Bool := do
  let label := r3bLabel
  let detail := "throwing eager source"
  let script ← RequestScript.new
  let controlTarget := "/r3b/throw-control"
  let throwTarget := "/r3b/throw-eager"
  let body : ByteArray := "H1RouteFastPath-R3-b-throw-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r3b-eager-open-boom"
  let source := throwingEagerSource body opens error
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == throwTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (controlWire, throwWire)
  let run ← withBufferedGroupRoute false 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures
    s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, throwWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: {detail} open count" 0 (← opens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: {detail} still yields the exact complete response" controlWire
        throwWire) && ok
      ok := (← checkFixedResponse s!"{label} {detail} response" throwWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, throwTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

def runR3BPinnedMoved : IO Bool := do
  let label := r3bLabel
  let detail := "moved-attestation fallback"
  let script ← RequestScript.new
  let controlTarget := "/r3b/moved-control"
  let movedTarget := "/r3b/moved-attestation"
  let body : ByteArray := "H1RouteFastPath-R3-b-moved-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let source := movedAttestationSource body opens
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == movedTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let movedWire ← withClient port fun client =>
      sendReadToEnd client (getRequest movedTarget true)
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    pure (movedWire, controlWire)
  let run ← withBufferedGroupRoute false 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures
    s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (movedWire, controlWire) =>
      ok := (← checkEq s!"{label}: {detail} instrumented openReader count" 1
        (← opens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: {detail} serves the exact fixed bytes of the control" controlWire
        movedWire) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} response" movedWire 200 body
        (some false)) && ok
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [movedTarget, controlTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

def runR3BPinnedMismatch : IO Bool := do
  let label := r3bLabel
  let detail := "declared Content-Length mismatch"
  let script ← RequestScript.new
  let mismatchTarget := "/r3b/mismatch"
  let controlTarget := "/r3b/mismatch-control"
  let body : ByteArray := "H1RouteFastPath-R3-b-mismatch-body".toUTF8
  let declared := body.size + 1
  let header ← contentLengthHeader (toString declared)
  let expectedError : IO.Error :=
    IO.userError s!"the response declares Content-Length {declared}, but its body supplies {body.size} bytes"
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == mismatchTarget then
        { status := { code := 200 }, headers := #[header],
          body := some (Http.BodySource.ofBytes body) }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let mismatchWire ← withClient port fun client =>
      sendReadToEnd client (getRequest mismatchTarget true)
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    pure (mismatchWire, controlWire)
  let run ← withBufferedGroupRoute false 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkOneExactFailure
    s!"{label}: {detail} reports the exact error once" expectedError run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (mismatchWire, controlWire) =>
      ok := (← checkAbsent
        s!"{label}: {detail} closes with zero response bytes" mismatchWire) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} following control serves exactly"
        controlWire 200 body (some false)) && ok
      let records ← mutexRead script.records
      for target in [mismatchTarget, controlTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

/-! ### R3-c: serveH1CarrierGroupQueuedBuffered -/

def runR3CQueuedParity : IO Bool := do
  let label := r3cLabel
  let detail := "eager keep-alive GET and bodyful POST parity"
  let script ← RequestScript.new
  let getEagerTarget := "/r3c/get-eager"
  let getGenericTarget := "/r3c/get-generic"
  let getFollowEagerTarget := "/r3c/get-follow-eager"
  let getFollowGenericTarget := "/r3c/get-follow-generic"
  let postEagerTarget := "/r3c/post-eager"
  let postGenericTarget := "/r3c/post-generic"
  let postFollowEagerTarget := "/r3c/post-follow-eager"
  let postFollowGenericTarget := "/r3c/post-follow-generic"
  let getBody : ByteArray := "H1RouteFastPath-R3-c-get-body".toUTF8
  let getFollowBody : ByteArray := "H1RouteFastPath-R3-c-get-follow-body".toUTF8
  let postRequestBody : ByteArray := "H1RouteFastPath-R3-c-post-request".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R3-c-post-response".toUTF8
  let postFollowBody : ByteArray := "H1RouteFastPath-R3-c-post-follow-body".toUTF8
  let eagerGetOpens ← IO.mkRef (0 : Nat)
  let genericGetOpens ← IO.mkRef (0 : Nat)
  let genericGetPulls ← IO.mkRef (0 : Nat)
  let eagerPostOpens ← IO.mkRef (0 : Nat)
  let genericPostOpens ← IO.mkRef (0 : Nat)
  let genericPostPulls ← IO.mkRef (0 : Nat)
  let eagerGetSource := instrumentedEagerSource getBody eagerGetOpens
  let genericGetSource := countingGenericSource getBody genericGetOpens genericGetPulls
  let eagerPostSource := instrumentedEagerSource postResponseBody eagerPostOpens
  let genericPostSource :=
    countingGenericSource postResponseBody genericPostOpens genericPostPulls
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == getEagerTarget then
        { status := { code := 200 }, body := some eagerGetSource }
      else if target == getGenericTarget then
        { status := { code := 200 }, body := some genericGetSource }
      else if target == getFollowEagerTarget || target == getFollowGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes getFollowBody) }
      else if target == postEagerTarget then
        { status := { code := 201 }, body := some eagerPostSource }
      else if target == postGenericTarget then
        { status := { code := 201 }, body := some genericPostSource }
      else if target == postFollowEagerTarget || target == postFollowGenericTarget then
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes postFollowBody) }
      else
        { status := { code := 404 } }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × ByteArray) := do
    let eagerGetWire ← withClient port fun client =>
      sendReadToEnd client
        (getRequest getEagerTarget false ++ getRequest getFollowEagerTarget true)
    let genericGetWire ← withClient port fun client =>
      sendReadToEnd client
        (getRequest getGenericTarget false ++ getRequest getFollowGenericTarget true)
    let eagerPostWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postEagerTarget postRequestBody false
          ++ getRequest postFollowEagerTarget true)
    let genericPostWire ← withClient port fun client =>
      sendReadToEnd client
        (fixedPostRequest postGenericTarget postRequestBody false
          ++ getRequest postFollowGenericTarget true)
    pure (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire)
  let run ← withBufferedGroupRoute true 4 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerGetWire, genericGetWire, eagerPostWire, genericPostWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyless GET wire equals the generic control wire"
        genericGetWire eagerGetWire) && ok
      ok := (← checkKeepAlivePair s!"{label} eager GET" eagerGetWire 200 getBody .get
        getFollowBody) && ok
      ok := (← checkKeepAlivePair s!"{label} generic GET control" genericGetWire 200 getBody
        .get getFollowBody) && ok
      ok := (← checkEq s!"{label}: eager GET source open count" 0
        (← eagerGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control open count" 1
        (← genericGetOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
        (← genericGetPulls.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: eager bodyful POST wire equals the generic control wire"
        genericPostWire eagerPostWire) && ok
      ok := (← checkKeepAlivePair s!"{label} eager POST" eagerPostWire 201 postResponseBody
        .post postFollowBody) && ok
      ok := (← checkKeepAlivePair s!"{label} generic POST control" genericPostWire 201
        postResponseBody .post postFollowBody) && ok
      ok := (← checkEq s!"{label}: eager POST source open count" 0
        (← eagerPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control open count" 1
        (← genericPostOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
        (← genericPostPulls.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed eight exchanges" 8 records.size) && ok
      for target in [getEagerTarget, getGenericTarget, getFollowEagerTarget,
          getFollowGenericTarget, postFollowEagerTarget, postFollowGenericTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records
          target) && ok
      for target in [postEagerTarget, postGenericTarget] do
        ok := (← checkBodyRecord s!"{label} bodyful request reader for {target}" records
          target postRequestBody) && ok
      pure ok

def runR3CQueuedThrow : IO Bool := do
  let label := r3cLabel
  let detail := "throwing eager source"
  let script ← RequestScript.new
  let controlTarget := "/r3c/throw-control"
  let throwTarget := "/r3c/throw-eager"
  let body : ByteArray := "H1RouteFastPath-R3-c-throw-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r3c-eager-open-boom"
  let source := throwingEagerSource body opens error
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == throwTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (controlWire, throwWire)
  let run ← withBufferedGroupRoute true 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures
    s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (controlWire, throwWire) =>
      ok := (← checkFixedResponse s!"{label} {detail} control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: {detail} open count" 0 (← opens.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: {detail} still yields the exact complete response" controlWire
        throwWire) && ok
      ok := (← checkFixedResponse s!"{label} {detail} response" throwWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, throwTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

def runR3CQueuedNextError : IO Bool := do
  let label := r3cLabel
  let detail := "generic erroring source containment"
  let script ← RequestScript.new
  let errorTarget := "/r3c/next-error"
  let controlTarget := "/r3c/next-control"
  let body : ByteArray := "H1RouteFastPath-R3-c-next-body".toUTF8
  let sourceDetail := "check-r3c-source-next-boom"
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let source := erroringNextSource body.size opens pulls sourceDetail
  let expectedError : IO.Error :=
    IO.userError s!"the response body source failed: {sourceDetail}"
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == errorTarget then
        { status := { code := 200 }, body := some source }
      else
        { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let errorWire ← withClient port fun client =>
      sendReadToEnd client (getRequest errorTarget true)
    let controlWire ← withClient port fun client =>
      sendReadToEnd client (getRequest controlTarget true)
    pure (errorWire, controlWire)
  let run ← withBufferedGroupRoute true 2 handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkOneExactFailure
    s!"{label}: {detail} reports the exact error once" expectedError run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (errorWire, controlWire) =>
      ok := (← checkEq s!"{label}: {detail} source open count" 1
        (← opens.get)) && ok
      ok := (← checkEq s!"{label}: {detail} source pull count" 1
        (← pulls.get)) && ok
      ok := (← checkAbsent
        s!"{label}: {detail} closes with zero response bytes" errorWire) && ok
      ok := (← checkFixedResponse s!"{label}: {detail} following eager control serves exactly"
        controlWire 200 body (some false)) && ok
      let records ← mutexRead script.records
      for target in [errorTarget, controlTarget] do
        ok := (← checkBodylessRecord s!"{label} {detail} reader for {target}" records
          target) && ok
      pure ok

/-! ### R3-d: bounded serveH1SingleQueuedBuffered -/

def runR3D : IO Bool := do
  let label := r3dLabel
  let detail := "bounded single-queued eager parity"
  let script ← RequestScript.new
  let eagerTarget := "/r3d/eager"
  let genericTarget := "/r3d/generic"
  let throwTarget := "/r3d/throw-eager"
  let body : ByteArray := "H1RouteFastPath-R3-d-body".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let throwOpens ← IO.mkRef (0 : Nat)
  let error : IO.Error := IO.userError "check-r3d-eager-open-boom"
  let eagerSource := instrumentedEagerSource body eagerOpens
  let genericSource := countingGenericSource body genericOpens genericPulls
  let throwSource := throwingEagerSource body throwOpens error
  let handler : HttpServerLeanin.BufferedHandler Unit :=
    bufferedHandlerFor script fun target =>
      if target == eagerTarget then
        { status := { code := 200 }, body := some eagerSource }
      else if target == genericTarget then
        { status := { code := 200 }, body := some genericSource }
      else if target == throwTarget then
        { status := { code := 200 }, body := some throwSource }
      else
        { status := { code := 404 } }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) := do
    let eagerWire ← withClient port fun client =>
      sendReadToEnd client (getRequest eagerTarget true)
    let genericWire ← withClient port fun client =>
      sendReadToEnd client (getRequest genericTarget true)
    let throwWire ← withClient port fun client =>
      sendReadToEnd client (getRequest throwTarget true)
    pure (eagerWire, genericWire, throwWire)
  let run ← withBufferedSingleQueuedRoute 1 3 handler client
  let mut ok := true
  ok := (← checkBufferedSingleRouteOk label run) && ok
  ok := (← checkNoFailures s!"{label}: {detail} reports no body failure" run.failures) && ok
  match ← checkClientOk s!"{label}: {detail} exchanges complete" run.clientResult with
  | none => pure false
  | some (eagerWire, genericWire, throwWire) =>
      ok := (← checkEqBytes
        s!"{label}: eager bodyless GET wire equals the generic control wire"
        genericWire eagerWire) && ok
      ok := (← checkFixedResponse s!"{label} eager GET" eagerWire 200 body (some false)) && ok
      ok := (← checkFixedResponse s!"{label} generic GET control" genericWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager GET source open count" 0 (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
        (← genericPulls.get)) && ok
      ok := (← checkEqBytes
        s!"{label}: throwing eager source still yields the exact complete response"
        genericWire throwWire) && ok
      ok := (← checkEq s!"{label}: throwing eager source open count" 0
        (← throwOpens.get)) && ok
      ok := (← checkFixedResponse s!"{label} throwing eager response" throwWire 200 body
        (some false)) && ok
      let records ← mutexRead script.records
      for target in [eagerTarget, genericTarget, throwTarget] do
        ok := (← checkBodylessRecord s!"{label} bodyless reader for {target}" records
          target) && ok
      pure ok

def runR3 : IO Bool := do
  let label := r3Label
  let aParity ← runSafe s!"{label}: R3-a parity" runR3ASingleParity
  let aThrow ← runSafe s!"{label}: R3-a throwing eager" runR3AThrow
  let aMismatch ← runSafe s!"{label}: R3-a mismatch" runR3AMismatch
  let aNext ← runSafe s!"{label}: R3-a next error" runR3ANextError
  let bParity ← runSafe s!"{label}: R3-b parity" runR3BPinnedParity
  let bThrow ← runSafe s!"{label}: R3-b throwing eager" runR3BPinnedThrow
  let bMoved ← runSafe s!"{label}: R3-b moved attestation" runR3BPinnedMoved
  let bMismatch ← runSafe s!"{label}: R3-b mismatch" runR3BPinnedMismatch
  let cParity ← runSafe s!"{label}: R3-c parity" runR3CQueuedParity
  let cThrow ← runSafe s!"{label}: R3-c throwing eager" runR3CQueuedThrow
  let cNext ← runSafe s!"{label}: R3-c next error" runR3CQueuedNextError
  let dRow ← runSafe s!"{label}: R3-d bounded single-queued" runR3D
  pure (aParity && aThrow && aMismatch && aNext && bParity && bThrow && bMoved && bMismatch
    && cParity && cThrow && cNext && dRow)

/-! ## R4: dispatch inline eager response and request-cursor parity -/

def r4Label : String := "R4 dispatch inline eager response and request-cursor parity"

structure DispatchRun (α : Type) where
  clientResult : Except IO.Error α
  routeResult : Except IO.Error Unit
  report? : Option DispatchReport

def withDispatchRouteCore {α : Type} (executor : LeanIn.Runtime.Executor 256)
    (p connections : Nat) (selection : DispatchSelection Unit)
    (options : DispatchOptions) (withReport : Bool)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (DispatchRun α) := do
  let announce ← Announce.new
  let servedRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let reportRef ← IO.mkRef (none : Option DispatchReport)
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        if withReport then do
          let (_carriers, outcome, report) ←
            HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport executor () p
              (LeanIn.Runtime.loopback 0) selection options
              (count? := some connections)
              (announce := fun address _ => Announce.publish announce address)
          reportRef.set (some report)
          servedRef.set (some outcome)
          match outcome with
          | .ok () => pure ()
          | .error error => throw error
        else do
          let (_carriers, outcome) ←
            HttpServerLeanin.serveH1CarrierGroupPinnedDispatch executor () p
              (LeanIn.Runtime.loopback 0) selection options
              (count? := some connections)
              (announce := fun address _ => Announce.publish announce address)
          servedRef.set (some outcome)
          match outcome with
          | .ok () => pure ()
          | .error error => throw error
      catch error =>
        match ← servedRef.get with
        | some _ => pure ()
        | none => servedRef.set (some (.error error))
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure { clientResult := .error error, routeResult := .error error, report? := none }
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
          let _ ← IO.wait server
          let served ← match ← servedRef.get with
            | some outcome => pure outcome
            | none => pure (.error error)
          let report? ← reportRef.get
          LeanIn.Runtime.Io.stop
          pure { clientResult := .error error, routeResult := served, report? := report? }
      | .ok value => do
          let _ ← IO.wait server
          let served ← match ← servedRef.get with
            | some outcome => pure outcome
            | none => pure (.error (.userError "the dispatch route returned no serving result"))
          let report? ← reportRef.get
          try executor.stop catch _error => pure ()
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served, report? := report? }

def withInlineDispatchRoute {α : Type} (p connections : Nat)
    (options : DispatchOptions) (withReport : Bool)
    (handler : DispatchHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (DispatchRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  withDispatchRouteCore executor p connections (.inline handler) options withReport client

def withMailboxDispatchRoute {α : Type} (p connections mailboxes capacity : Nat)
    (options : DispatchOptions) (withReport : Bool)
    (handler : MailboxHandler Unit) (onHandlerFailure : IO.Error → IO Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (DispatchRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let mailbox ←
    RequestMailbox.new Unit executor handler onHandlerFailure mailboxes capacity
  withDispatchRouteCore executor p connections (.mailbox mailbox) options withReport client

def connectPort (port : Nat) : LeanIn.Task.EAsync IO.Error LeanIn.Net.Tcp.Client :=
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

def closeClient (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit :=
  LeanIn.Net.Tcp.close client

def closeClientQuietly (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    closeClient client
  catch _error => pure ()

def pinnedAwaitE {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync action)

partial def pinnedNextAll (next : LeanIn.Runtime.Pinned Http.BodyRead)
    (digest : BodyDigest := {}) : LeanIn.Runtime.Pinned BodyDigest := do
  match ← next with
  | .piece piece =>
      pinnedNextAll next
        { digest with
            reads := digest.reads.push s!"piece:{piece.size}"
            body := digest.body ++ piece }
  | .end =>
      pure { digest with reads := digest.reads.push "end", ended := true }
  | .error detail =>
      pure { digest with reads := digest.reads.push s!"error:{detail}", error? := some detail }

structure InlineRecord where
  target : String
  live : Bool
  digest : BodyDigest

structure InlineScript where
  records : Std.Mutex (Array InlineRecord)

def InlineScript.new : IO InlineScript := do
  let records ← Std.Mutex.new (#[] : Array InlineRecord)
  pure { records := records }

def inlineObserve (script : InlineScript) (request : DispatchRequest) :
    LeanIn.Runtime.Pinned Unit := do
  let (live, digest) ← match request.body with
    | .live next => do
        let digest ← pinnedNextAll next
        pure (true, digest)
    | .buffered _bytes => pure (false, {})
  pinnedIO (mutexPush script.records
    { target := request.head.target, live := live, digest := digest })

def inlineHandlerFor (script : InlineScript)
    (choose : String → Http.Server.Response) : DispatchHandler Unit :=
  fun _ request => do
    inlineObserve script request
    pure (choose request.head.target)

def checkInlineBodyless (label : String) (records : Array InlineRecord)
    (target : String) : IO Bool :=
  match records.find? (fun record => record.target == target) with
  | none => do
      reportFailure label s!"the handler observed no request for {target}"
      pure false
  | some record =>
      let readsOk := record.live && record.digest.ended && record.digest.error?.isNone
        && record.digest.body.isEmpty && record.digest.reads == #["end"]
      checkThat label
        s!"expected a live body reader yielding .end with empty bytes, observed live {record.live}, reads {reprStr record.digest.reads}, body {describeBytes record.digest.body}"
        readsOk

def checkInlineBody (label : String) (records : Array InlineRecord)
    (target : String) (expectedBody : ByteArray) : IO Bool :=
  match records.find? (fun record => record.target == target) with
  | none => do
      reportFailure label s!"the handler observed no request for {target}"
      pure false
  | some record =>
      let bodyOk := record.live && record.digest.ended && record.digest.error?.isNone
        && record.digest.body == expectedBody && record.digest.reads.contains "end"
      checkThat label
        s!"expected live body bytes {describeBytes expectedBody} and a terminal end pull, observed live {record.live}, reads {reprStr record.digest.reads}, body {describeBytes record.digest.body}"
        bodyOk

structure DispatchGateState where
  gateOpen : Bool := false
  starts : Array String := #[]
  completions : Array String := #[]
  deriving Repr

structure DispatchGate where
  state : Std.Mutex DispatchGateState
  cv : Std.Condvar
  release : LeanIn.Task.Sync.Channel Unit

def DispatchGate.new : IO DispatchGate := do
  let state ← Std.Mutex.new ({} : DispatchGateState)
  let cv ← Std.Condvar.new
  let release ← LeanIn.Task.Sync.Channel.new Unit 1
  pure { state := state, cv := cv, release := release }

def DispatchGate.recordStart (gate : DispatchGate) (target : String) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with starts := before.starts.push target }
    gate.cv.notifyAll

def DispatchGate.recordCompleted (gate : DispatchGate) (target : String) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with completions := before.completions.push target }
    gate.cv.notifyAll

def DispatchGate.waitUntil (gate : DispatchGate)
    (predicate : DispatchGateState → Bool) : IO Unit :=
  gate.state.atomicallyOnce gate.cv
    (pred := do pure (predicate (← get)))
    (k := pure ())

def DispatchGate.waitStarted (gate : DispatchGate) (target : String) : IO Unit :=
  gate.waitUntil fun state => state.starts.contains target

def DispatchGate.snapshot (gate : DispatchGate) : IO DispatchGateState :=
  gate.state.atomically do pure (← get)

def DispatchGate.open (gate : DispatchGate)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  gate.state.atomically do
    let before ← get
    set { before with gateOpen := true }
    gate.cv.notifyAll
  match ← LeanIn.Task.Sync.Channel.trySend gate.release () push with
  | .sent => pure ()
  | .full => throw (IO.userError "the release gate channel was already full")
  | .closed => throw (IO.userError "the release gate channel was closed")

def gatedInlineHandler (gate : DispatchGate) (script : InlineScript)
    (gatedTarget : String) (choose : String → Http.Server.Response) :
    DispatchHandler Unit :=
  fun _ request => do
    let target := request.head.target
    inlineObserve script request
    pinnedIO (gate.recordStart target)
    if target == gatedTarget then
      let received ← pinnedAwaitE
        (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv gate.release))
      match received with
      | .value _ => pure ()
      | .closed =>
          throw (.userError "the admission gate release channel closed before the gate opened")
      | .empty =>
          throw (.userError "the admission gate release channel reported empty on a blocking receive")
    pinnedIO (gate.recordCompleted target)
    pure (choose target)

def stepMatches (actual expected : TeardownStep) : Bool :=
  match actual, expected with
  | .stopAccepting, .stopAccepting => true
  | .drainHandlers, .drainHandlers => true
  | .closeMailboxes, .closeMailboxes => true
  | .closeBlockingPool, .closeBlockingPool => true
  | .waitConnections, .waitConnections => true
  | _, _ => false

def statusClean : StepStatus → Bool
  | .clean => true
  | _ => false

def statusNotNeeded : StepStatus → Bool
  | .notNeeded => true
  | _ => false

def dispatchStepsShape (steps : List StepRecord) (inline : Bool) : Bool :=
  match steps with
  | [stop, drain, mailboxes, pool, wait] =>
      stepMatches stop.step .stopAccepting && statusClean stop.status
        && stepMatches drain.step .drainHandlers && statusClean drain.status
        && stepMatches mailboxes.step .closeMailboxes
             && (if inline then statusNotNeeded mailboxes.status
                 else statusClean mailboxes.status)
        && stepMatches pool.step .closeBlockingPool && statusClean pool.status
        && stepMatches wait.step .waitConnections && statusClean wait.status
  | _ => false

def outcomeClosed : CloseOutcome → Bool
  | .closed => true
  | _ => false

def handlerCountsAre (counts : HandlerCounts) (completed failed cancelledBeforeStart
    cancelledRunning refused : Nat) : Bool :=
  counts.completed == completed && counts.failed == failed
    && counts.cancelledBeforeStart == cancelledBeforeStart
    && counts.cancelledRunning == cancelledRunning && counts.refused == refused

def mailboxReportAbsent (report : DispatchReport) : Bool :=
  match report.mailbox? with
  | none => true
  | some _ => false

def mailboxReportIs (report : DispatchReport) (loopsStopped withheldDrained : Nat) : Bool :=
  match report.mailbox? with
  | none => false
  | some closeReport =>
      closeReport.loopsStopped == loopsStopped
        && closeReport.withheldDrained == withheldDrained

def checkIncompleteWire (label : String) (wire : ByteArray) (expectedStatus : Nat)
    (expectedRest : ByteArray) : IO Bool := do
  let headOk ← checkHeadAndRest label wire expectedStatus expectedRest
  let notComplete ← checkThat
    s!"{label}: no complete fixed-length response parses"
    "a complete fixed-length response parsed despite the source failure"
    (match parseWireResponse wire with
     | .ok _ => false
     | .error _ => true)
  pure (headOk && notComplete)

def checkChunkedHeadPrefix (label : String) (wire : ByteArray) : IO Bool :=
  match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) wire with
  | .error error => do
      reportFailure label s!"the response head does not parse: {reprStr error}"
      pure false
  | .ok (head, _rest) => do
      let statusOk ← checkEq s!"{label}: status is 200" 200 head.status.code
      let encodings := transferEncodingFields head.headers
      let encodingOk ← checkEq s!"{label}: carries one chunked Transfer-Encoding" #["chunked"]
        (encodings.map (·.value))
      let lengthOk ← checkEq s!"{label}: carries no Content-Length" 0
        (contentLengthFields head.headers).size
      pure (statusOk && encodingOk && lengthOk)

/-! ### R4-a: inline bodyless request cursor and eager response parity -/

def runR4ABodyless : IO Bool := do
  let label := r4Label ++ " R4-a inline bodyless request cursor and eager response parity"
  let script ← InlineScript.new
  let getEagerTarget := "/r4a/get-eager"
  let getGenericTarget := "/r4a/get-generic"
  let postEagerTarget := "/r4a/post-eager"
  let postGenericTarget := "/r4a/post-generic"
  let pipeGetFirstTarget := "/r4a/pipe-get-first"
  let pipeGetSecondTarget := "/r4a/pipe-get-second"
  let pipePostFirstTarget := "/r4a/pipe-post-first"
  let pipePostSecondTarget := "/r4a/pipe-post-second"
  let throwTarget := "/r4a/throw-eager"
  let getBody : ByteArray := "H1RouteFastPath-R4-a-get-body".toUTF8
  let postBody : ByteArray := "H1RouteFastPath-R4-a-post-body".toUTF8
  let getFollowBody : ByteArray := "H1RouteFastPath-R4-a-get-follow-body".toUTF8
  let postFollowBody : ByteArray := "H1RouteFastPath-R4-a-post-follow-body".toUTF8
  let throwBody : ByteArray := "H1RouteFastPath-R4-a-throw-body".toUTF8
  let eagerGetOpens ← IO.mkRef (0 : Nat)
  let genericGetOpens ← IO.mkRef (0 : Nat)
  let genericGetPulls ← IO.mkRef (0 : Nat)
  let eagerPostOpens ← IO.mkRef (0 : Nat)
  let genericPostOpens ← IO.mkRef (0 : Nat)
  let genericPostPulls ← IO.mkRef (0 : Nat)
  let followGetOpens ← IO.mkRef (0 : Nat)
  let followPostOpens ← IO.mkRef (0 : Nat)
  let throwOpens ← IO.mkRef (0 : Nat)
  let eagerGetSource := instrumentedEagerSource getBody eagerGetOpens
  let genericGetSource := countingGenericSource getBody genericGetOpens genericGetPulls
  let eagerPostSource := instrumentedEagerSource postBody eagerPostOpens
  let genericPostSource := countingGenericSource postBody genericPostOpens genericPostPulls
  let followGetSource := instrumentedEagerSource getFollowBody followGetOpens
  let followPostSource := instrumentedEagerSource postFollowBody followPostOpens
  let throwSource := throwingEagerSource throwBody throwOpens
    (IO.userError "check-r4-eager-open-boom")
  let handler : DispatchHandler Unit :=
    inlineHandlerFor script fun target =>
      if target == getEagerTarget then
        { status := { code := 200 }, body := some eagerGetSource }
      else if target == getGenericTarget then
        { status := { code := 200 }, body := some genericGetSource }
      else if target == postEagerTarget then
        { status := { code := 201 }, body := some eagerPostSource }
      else if target == postGenericTarget then
        { status := { code := 201 }, body := some genericPostSource }
      else if target == pipeGetFirstTarget then
        { status := { code := 200 }, body := some eagerGetSource }
      else if target == pipeGetSecondTarget then
        { status := { code := 200 }, body := some followGetSource }
      else if target == pipePostFirstTarget then
        { status := { code := 201 }, body := some eagerPostSource }
      else if target == pipePostSecondTarget then
        { status := { code := 200 }, body := some followPostSource }
      else if target == throwTarget then
        { status := { code := 200 }, body := some throwSource }
      else
        { status := { code := 404 } }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (List ByteArray) := do
    let getEagerWire ← exchangeClose port (getRequest getEagerTarget true)
    let getGenericWire ← exchangeClose port (getRequest getGenericTarget true)
    let postEagerWire ← exchangeClose port (zeroPostRequest postEagerTarget true)
    let postGenericWire ← exchangeClose port (zeroPostRequest postGenericTarget true)
    let pipeGetWire ← exchangeClose port
      (getRequest pipeGetFirstTarget false ++ getRequest pipeGetSecondTarget true)
    let pipePostWire ← exchangeClose port
      (zeroPostRequest pipePostFirstTarget false
        ++ zeroPostRequest pipePostSecondTarget true)
    let throwWire ← exchangeClose port (getRequest throwTarget true)
    pure [getEagerWire, getGenericWire, postEagerWire, postGenericWire,
      pipeGetWire, pipePostWire, throwWire]
  let run ← withInlineDispatchRoute 1 7 {} false handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: seven bodyless exchanges complete" run.clientResult with
  | none => pure false
  | some wires =>
      match wires with
      | [getEagerWire, getGenericWire, postEagerWire, postGenericWire,
          pipeGetWire, pipePostWire, throwWire] => do
          ok := (← checkEqBytes
            s!"{label}: eager bodyless GET wire equals the generic control wire"
            getGenericWire getEagerWire) && ok
          ok := (← checkFixedResponse s!"{label} eager bodyless GET" getEagerWire 200 getBody
            (some false)) && ok
          ok := (← checkFixedResponse s!"{label} generic bodyless GET control" getGenericWire
            200 getBody (some false)) && ok
          ok := (← checkEqBytes
            s!"{label}: eager Content-Length: 0 POST wire equals the generic control wire"
            postGenericWire postEagerWire) && ok
          ok := (← checkFixedResponse s!"{label} eager Content-Length: 0 POST" postEagerWire
            201 postBody (some false) .post) && ok
          ok := (← checkFixedResponse s!"{label} generic Content-Length: 0 POST control"
            postGenericWire 201 postBody (some false) .post) && ok
          ok := (← checkKeepAlivePair s!"{label} two-request GET pipeline" pipeGetWire 200
            getBody .get getFollowBody) && ok
          ok := (← checkKeepAlivePair s!"{label} two-request POST pipeline" pipePostWire 201
            postBody .post postFollowBody) && ok
          ok := (← checkEq s!"{label}: eager GET source open count" 0
            (← eagerGetOpens.get)) && ok
          ok := (← checkEq s!"{label}: eager POST source open count" 0
            (← eagerPostOpens.get)) && ok
          ok := (← checkEq s!"{label}: generic GET control open count" 1
            (← genericGetOpens.get)) && ok
          ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
            (← genericGetPulls.get)) && ok
          ok := (← checkEq s!"{label}: generic POST control open count" 1
            (← genericPostOpens.get)) && ok
          ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
            (← genericPostPulls.get)) && ok
          ok := (← checkEq s!"{label}: throwing eager source open count" 0
            (← throwOpens.get)) && ok
          ok := (← checkFixedResponse s!"{label} throwing eager response" throwWire 200
            throwBody (some false)) && ok
          let records ← mutexRead script.records
          ok := (← checkEq s!"{label}: handler observed nine bodyless exchanges" 9
            records.size) && ok
          for target in [getEagerTarget, getGenericTarget, postEagerTarget,
              postGenericTarget, pipeGetFirstTarget, pipeGetSecondTarget,
              pipePostFirstTarget, pipePostSecondTarget, throwTarget] do
            ok := (← checkInlineBodyless s!"{label} bodyless reader for {target}" records
              target) && ok
          pure ok
      | _ => do
          reportFailure s!"{label}: the client returned seven exchanges" "unexpected count"
          pure false

/-! ### R4-b: inline bodyful POST parity and cursor drain -/

structure R4BObservation where
  postEagerWire : ByteArray
  postGenericWire : ByteArray
  pipeWire : ByteArray
  keepPostOutcome : ReadOutcome
  keepGetOutcome : ReadOutcome

def runR4BBodyful : IO Bool := do
  let label := r4Label ++ " R4-b inline bodyful POST parity and cursor drain"
  let script ← InlineScript.new
  let postEagerTarget := "/r4b/post-eager"
  let postGenericTarget := "/r4b/post-generic"
  let pipePostTarget := "/r4b/pipe-post"
  let pipeGetTarget := "/r4b/pipe-get"
  let keepPostTarget := "/r4b/keep-post"
  let keepGetTarget := "/r4b/keep-get"
  let requestBody : ByteArray := "H1RouteFastPath-R4-b-request-body".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R4-b-post-response".toUTF8
  let followBody : ByteArray := "H1RouteFastPath-R4-b-follow-body".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let followOpens ← IO.mkRef (0 : Nat)
  let eagerSource := instrumentedEagerSource postResponseBody eagerOpens
  let genericSource := countingGenericSource postResponseBody genericOpens genericPulls
  let followSource := instrumentedEagerSource followBody followOpens
  let handler : DispatchHandler Unit :=
    inlineHandlerFor script fun target =>
      if target == postEagerTarget || target == pipePostTarget || target == keepPostTarget then
        { status := { code := 201 }, body := some eagerSource }
      else if target == postGenericTarget then
        { status := { code := 201 }, body := some genericSource }
      else if target == pipeGetTarget || target == keepGetTarget then
        { status := { code := 200 }, body := some followSource }
      else
        { status := { code := 404 } }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R4BObservation := do
    let postEagerWire ← exchangeClose port
      (fixedPostRequest postEagerTarget requestBody true)
    let postGenericWire ← exchangeClose port
      (fixedPostRequest postGenericTarget requestBody true)
    let pipeWire ← exchangeClose port
      (fixedPostRequest pipePostTarget requestBody false ++ getRequest pipeGetTarget true)
    let (keepPostOutcome, keepGetOutcome) ← withClient port fun client => do
      let first ← sendThenRead client (fixedPostRequest keepPostTarget requestBody false) .post
      let second ← sendThenRead client (getRequest keepGetTarget true) .get
      pure (first, second)
    pure { postEagerWire := postEagerWire, postGenericWire := postGenericWire,
           pipeWire := pipeWire, keepPostOutcome := keepPostOutcome,
           keepGetOutcome := keepGetOutcome }
  let run ← withInlineDispatchRoute 1 4 {} false handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: four bodyful exchanges complete" run.clientResult with
  | none => pure false
  | some observation => do
      ok := (← checkEqBytes
        s!"{label}: eager bodyful POST wire equals the generic control wire"
        observation.postGenericWire observation.postEagerWire) && ok
      ok := (← checkFixedResponse s!"{label} eager bodyful POST" observation.postEagerWire
        201 postResponseBody (some false) .post) && ok
      ok := (← checkFixedResponse s!"{label} generic bodyful POST control"
        observation.postGenericWire 201 postResponseBody (some false) .post) && ok
      match splitFixedResponse observation.pipeWire with
      | .error detail => do
          reportFailure s!"{label}: the bodyful POST pipeline responses split" detail
          ok := false
      | .ok (postWire, followWire) => do
          ok := (← checkFixedResponse s!"{label} pipelined bodyful POST response" postWire 201
            postResponseBody (some true) .post) && ok
          ok := (← checkFixedResponse s!"{label} pipelined follow-up GET response" followWire 200
            followBody (some false) .get) && ok
      ok := (← checkFixedOutcome s!"{label} keep-alive bodyful POST response"
        observation.keepPostOutcome 201 postResponseBody (some true) .post) && ok
      ok := (← checkFixedOutcome s!"{label} keep-alive follow-up GET response"
        observation.keepGetOutcome 200 followBody (some false) .get) && ok
      ok := (← checkEq s!"{label}: eager POST source open count" 0
        (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
        (← genericPulls.get)) && ok
      ok := (← checkEq s!"{label}: eager follow-up GET source open count" 0
        (← followOpens.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed six exchanges" 6 records.size) && ok
      for target in [postEagerTarget, postGenericTarget, pipePostTarget, keepPostTarget] do
        ok := (← checkInlineBody s!"{label} bodyful reader for {target}" records target
          requestBody) && ok
      for target in [pipeGetTarget, keepGetTarget] do
        ok := (← checkInlineBodyless s!"{label} follow-up bodyless reader for {target}"
          records target) && ok
      pure ok

/-! ### R4-c: inline fallback controls -/

def checkInlineFallbackFailed (label : String) (run : DispatchRun (ByteArray × ByteArray)) :
    IO (Option (ByteArray × ByteArray) × Bool) := do
  let mut ok := true
  ok := (← checkGroupRouteStopped label run.routeResult) && ok
  match run.report? with
  | some report => do
      ok := (← checkEq s!"{label}: reports one failed handler outcome" 1
        report.handlerOutcomes.failed) && ok
      ok := (← checkThat s!"{label}: the route report is not closed"
        "the report outcome is closed despite the response-write failure"
        (!outcomeClosed report.outcome)) && ok
  | none => do
      reportFailure s!"{label}: the route returns a report" "no report was recorded"
      ok := false
  match ← checkClientOk s!"{label}: control and fallback exchanges complete"
      run.clientResult with
  | none => pure (none, false)
  | some observation => pure (some observation, ok)

def runR4CMoved : IO Bool := do
  let label := r4Label ++ " R4-c moved-attestation fallback"
  let script ← InlineScript.new
  let controlTarget := "/r4c/moved-control"
  let movedTarget := "/r4c/moved-attestation"
  let controlBody : ByteArray := "H1RouteFastPath-R4-c-moved-control".toUTF8
  let movedBody : ByteArray := "H1RouteFastPath-R4-c-moved-body".toUTF8
  let controlOpens ← IO.mkRef (0 : Nat)
  let movedOpens ← IO.mkRef (0 : Nat)
  let controlSource := instrumentedEagerSource controlBody controlOpens
  let movedSource := movedAttestationSource movedBody movedOpens
  let handler : DispatchHandler Unit :=
    inlineHandlerFor script fun target =>
      if target == movedTarget then
        { status := { code := 200 }, body := some movedSource }
      else
        { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← exchangeClose port (getRequest controlTarget true)
    let movedWire ← exchangeClose port (getRequest movedTarget true)
    pure (controlWire, movedWire)
  let run ← withInlineDispatchRoute 1 2 {} true handler client
  match ← checkInlineFallbackFailed label run with
  | (none, _) => pure false
  | (some (controlWire, movedWire), ok0) => do
      let mut ok := ok0
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 controlBody
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: moved-attestation source open count" 1
        (← movedOpens.get)) && ok
      ok := (← checkIncompleteWire
        s!"{label}: streams its attested bytes under the mismatched declared length"
        movedWire 200 movedBody) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, movedTarget] do
        ok := (← checkInlineBodyless s!"{label} bodyless reader for {target}" records
          target) && ok
      pure ok

def runR4CNextError : IO Bool := do
  let label := r4Label ++ " R4-c generic erroring-next containment"
  let script ← InlineScript.new
  let controlTarget := "/r4c/next-control"
  let errorTarget := "/r4c/next-error"
  let body : ByteArray := "H1RouteFastPath-R4-c-next-body".toUTF8
  let controlOpens ← IO.mkRef (0 : Nat)
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let controlSource := instrumentedEagerSource body controlOpens
  let errorSource := erroringNextSource body.size opens pulls "check-r4c-source-next-boom"
  let handler : DispatchHandler Unit :=
    inlineHandlerFor script fun target =>
      if target == errorTarget then
        { status := { code := 200 }, body := some errorSource }
      else
        { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← exchangeClose port (getRequest controlTarget true)
    let errorWire ← exchangeClose port (getRequest errorTarget true)
    pure (controlWire, errorWire)
  let run ← withInlineDispatchRoute 1 2 {} true handler client
  match ← checkInlineFallbackFailed label run with
  | (none, _) => pure false
  | (some (controlWire, errorWire), ok0) => do
      let mut ok := ok0
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic error source open count" 1
        (← opens.get)) && ok
      ok := (← checkEq s!"{label}: generic error source pull count" 1
        (← pulls.get)) && ok
      ok := (← checkIncompleteWire
        s!"{label}: sends the head first and closes without a complete response"
        errorWire 200 ByteArray.empty) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, errorTarget] do
        ok := (← checkInlineBodyless s!"{label} bodyless reader for {target}" records
          target) && ok
      pure ok

def runR4CThrow : IO Bool := do
  let label := r4Label ++ " R4-c generic throwing-openReader containment"
  let script ← InlineScript.new
  let controlTarget := "/r4c/throw-control"
  let errorTarget := "/r4c/throw-error"
  let body : ByteArray := "H1RouteFastPath-R4-c-throw-body".toUTF8
  let controlOpens ← IO.mkRef (0 : Nat)
  let opens ← IO.mkRef (0 : Nat)
  let controlSource := instrumentedEagerSource body controlOpens
  let errorSource := throwingGenericSource body.size opens
    (IO.userError "check-r4c-open-reader-boom")
  let handler : DispatchHandler Unit :=
    inlineHandlerFor script fun target =>
      if target == errorTarget then
        { status := { code := 200 }, body := some errorSource }
      else
        { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← exchangeClose port (getRequest controlTarget true)
    let errorWire ← exchangeClose port (getRequest errorTarget true)
    pure (controlWire, errorWire)
  let run ← withInlineDispatchRoute 1 2 {} true handler client
  match ← checkInlineFallbackFailed label run with
  | (none, _) => pure false
  | (some (controlWire, errorWire), ok0) => do
      let mut ok := ok0
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: throwing openReader source open count" 1
        (← opens.get)) && ok
      ok := (← checkIncompleteWire
        s!"{label}: sends the head first and closes without a complete response"
        errorWire 200 ByteArray.empty) && ok
      let records ← mutexRead script.records
      for target in [controlTarget, errorTarget] do
        ok := (← checkInlineBodyless s!"{label} bodyless reader for {target}" records
          target) && ok
      pure ok

/-! ### R4-d: inline gated unknown-length fallback -/

def runR4DGatedUnknown : IO Bool := do
  let label := r4Label ++ " R4-d inline gated unknown-length fallback"
  let script ← InlineScript.new
  let gatedTarget := "/r4d/gated"
  let controlTarget := "/r4d/control"
  let firstPiece : ByteArray := "H1RouteFastPath-R4-d-first-piece".toUTF8
  let secondPiece : ByteArray := "H1RouteFastPath-R4-d-second-piece".toUTF8
  let controlBody : ByteArray := "H1RouteFastPath-R4-d-control-body".toUTF8
  let parked ← Gate.new
  let release ← Gate.new
  let controlOpens ← IO.mkRef (0 : Nat)
  let gatedSource := gatedUnknownSource firstPiece secondPiece parked release
  let controlSource := instrumentedEagerSource controlBody controlOpens
  let handler : DispatchHandler Unit :=
    inlineHandlerFor script fun target =>
      if target == gatedTarget then
        { status := { code := 200 }, body := some gatedSource }
      else
        { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × Bool) := do
    withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getRequest gatedTarget true) :
        LeanIn.Task.EAsync IO.Error Unit)
      monadLift (parked.wait : IO Unit)
      let (headBytes, _head) ← readUntilHeadBytes client ByteArray.empty
      let siblingWire ← withClient port fun sibling =>
        sendReadToEnd sibling (getRequest controlTarget true)
      let releaseWasClosed ← monadLift (release.isSet : IO Bool)
      monadLift (release.release : IO Unit)
      let remaining ← readToEnd client
      pure (headBytes, siblingWire, remaining, releaseWasClosed)
  let run ← withInlineDispatchRoute 1 2 {} false handler client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: gated and sibling exchanges complete"
      run.clientResult with
  | none => pure false
  | some (headBytes, siblingWire, remaining, releaseWasClosed) => do
      ok := (← checkThat
        s!"{label}: sibling completed while the source gate was closed"
        "the release gate was already set when the sibling response completed"
        (!releaseWasClosed)) && ok
      ok := (← checkFixedResponse s!"{label} sibling eager control" siblingWire 200
        controlBody (some false)) && ok
      ok := (← checkEq s!"{label}: sibling eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkChunkedHeadPrefix
        s!"{label}: gated source reads a chunked head before parking" headBytes) && ok
      ok := (← checkChunkedResponse s!"{label}: gated source completes after release"
        (headBytes ++ remaining) 200 (firstPiece ++ secondPiece) (some false)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed two bodyless requests" 2
        records.size) && ok
      for target in [gatedTarget, controlTarget] do
        ok := (← checkInlineBodyless s!"{label} bodyless reader for {target}" records
          target) && ok
      pure ok

/-! ### R4-e: inline admission and stop/report controls -/

structure R4EAdmissionObservation where
  beforeB : DispatchGateState
  afterB : DispatchGateState
  bEnd : ByteArray
  aOutcome : ReadOutcome
  aEnd : ByteArray
  cOutcome : ReadOutcome

def runR4EAdmission : IO Bool := do
  let label := r4Label ++ " R4-e inline admission control"
  let script ← InlineScript.new
  let firstTarget := "/r4e/admission-first"
  let refusedTarget := "/r4e/admission-refused"
  let thirdTarget := "/r4e/admission-third"
  let firstBody : ByteArray := "H1RouteFastPath-R4-e-first-body".toUTF8
  let thirdBody : ByteArray := "H1RouteFastPath-R4-e-third-body".toUTF8
  let firstOpens ← IO.mkRef (0 : Nat)
  let thirdOpens ← IO.mkRef (0 : Nat)
  let firstSource := instrumentedEagerSource firstBody firstOpens
  let thirdSource := instrumentedEagerSource thirdBody thirdOpens
  let gate ← DispatchGate.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let push := LeanIn.Runtime.sharedPush executor
  let handler := gatedInlineHandler gate script firstTarget fun target =>
    if target == firstTarget then
      { status := { code := 200 }, body := some firstSource }
    else if target == thirdTarget then
      { status := { code := 200 }, body := some thirdSource }
    else
      { status := { code := 404 } }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R4EAdmissionObservation := do
    let clientA ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientA (getRequest firstTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    monadLift (gate.waitStarted firstTarget : IO Unit)
    let beforeB ← monadLift (gate.snapshot : IO DispatchGateState)
    let clientB ← connectPort port
    let bEnd ← readToEnd clientB
    let afterB ← monadLift (gate.snapshot : IO DispatchGateState)
    closeClientQuietly clientB
    monadLift (gate.open push : IO Unit)
    let aOutcome ← readOneResponse clientA .get
    let aEnd ← readToEnd clientA
    closeClientQuietly clientA
    let clientC ← connectPort port
    let cOutcome ← sendThenRead clientC (getRequest thirdTarget true) .get
    closeClientQuietly clientC
    pure { beforeB := beforeB, afterB := afterB, bEnd := bEnd,
           aOutcome := aOutcome, aEnd := aEnd, cOutcome := cOutcome }
  let run ← withDispatchRouteCore executor 1 3 (.inline handler)
    { admission? := some 1 } false client
  let finalState ← gate.snapshot
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match ← checkClientOk s!"{label}: admission exchanges complete" run.clientResult with
  | none => pure false
  | some observation => do
      ok := (← checkAbsent s!"{label}: refused connection reads to EOF empty"
        observation.bEnd) && ok
      ok := (← checkEq s!"{label}: only A started before release" #[firstTarget]
        observation.beforeB.starts) && ok
      ok := (← checkEq s!"{label}: no handler completed before release" (#[] : Array String)
        observation.beforeB.completions) && ok
      ok := (← checkEq s!"{label}: refused connection B triggers no handler start"
        #[firstTarget] observation.afterB.starts) && ok
      ok := (← checkFixedOutcome s!"{label} gated A eager response"
        observation.aOutcome 200 firstBody (some false)) && ok
      ok := (← checkAbsent s!"{label}: gated A connection reaches EOF" observation.aEnd) && ok
      ok := (← checkFixedOutcome s!"{label} admitted C eager response"
        observation.cOutcome 200 thirdBody (some false)) && ok
      ok := (← checkEq s!"{label}: starts are A then C" #[firstTarget, thirdTarget]
        finalState.starts) && ok
      ok := (← checkEq s!"{label}: completions are A then C" #[firstTarget, thirdTarget]
        finalState.completions) && ok
      ok := (← checkEq s!"{label}: A eager source open count" 0
        (← firstOpens.get)) && ok
      ok := (← checkEq s!"{label}: C eager source open count" 0
        (← thirdOpens.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed A and C only" 2 records.size) && ok
      for target in [firstTarget, thirdTarget] do
        ok := (← checkInlineBodyless s!"{label} bodyless reader for {target}" records
          target) && ok
      pure ok

structure R4EStopObservation where
  responseOutcome : ReadOutcome
  aEnd : ByteArray
  bEnd : ByteArray

def runR4EStop : IO Bool := do
  let label := r4Label ++ " R4-e inline stop/report control"
  let script ← InlineScript.new
  let servedTarget := "/r4e/stop-served"
  let refusedTarget := "/r4e/stop-refused"
  let body : ByteArray := "H1RouteFastPath-R4-e-stop-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let source := instrumentedEagerSource body opens
  let gate ← DispatchGate.new
  let stopToken ← LeanIn.Task.Cancel.new
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let handler := gatedInlineHandler gate script "" fun target =>
    if target == servedTarget then
      { status := { code := 200 }, body := some source }
    else
      { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R4EStopObservation := do
    let clientA ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientA (getRequest servedTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    let responseOutcome ← readOneResponse clientA .get
    let aEnd ← readToEnd clientA
    closeClientQuietly clientA
    monadLift (gate.waitUntil fun state => state.completions.contains servedTarget :
      IO Unit)
    monadLift (LeanIn.Task.Cancel.cancel stopToken : IO Unit)
    let clientB ← connectPort port
    let bEnd ← readToEnd clientB
    closeClientQuietly clientB
    pure { responseOutcome := responseOutcome, aEnd := aEnd, bEnd := bEnd }
  let run ← withDispatchRouteCore executor 1 2 (.inline handler)
    { stop? := some stopToken } true client
  let finalState ← gate.snapshot
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  match run.report?, ← checkClientOk s!"{label}: stop exchanges complete" run.clientResult with
  | some report, some observation => do
      ok := (← checkThat s!"{label}: report outcome is closed"
        "the report outcome was not closed" (outcomeClosed report.outcome)) && ok
      ok := (← checkTrue s!"{label}: handler outcomes are one completed only"
        (handlerCountsAre report.handlerOutcomes 1 0 0 0 0)) && ok
      ok := (← checkEq s!"{label}: refused connections" 1 report.refusedConnections) && ok
      ok := (← checkTrue s!"{label}: teardown steps have the inline shape"
        (dispatchStepsShape report.steps true)) && ok
      ok := (← checkTrue s!"{label}: inline report has no mailbox report"
        (mailboxReportAbsent report)) && ok
      ok := (← checkTrue s!"{label}: group accepted equals settled"
        (report.group.accepted == report.group.settled)) && ok
      ok := (← checkFixedOutcome s!"{label} served eager response"
        observation.responseOutcome 200 body (some false)) && ok
      ok := (← checkAbsent s!"{label}: served connection reaches EOF"
        observation.aEnd) && ok
      ok := (← checkAbsent s!"{label}: refused connection reads to EOF empty"
        observation.bEnd) && ok
      ok := (← checkEq s!"{label}: eager source open count" 0 (← opens.get)) && ok
      ok := (← checkEq s!"{label}: only the served target ran" #[servedTarget]
        finalState.starts) && ok
      ok := (← checkTrue s!"{label}: no refused connection handler ran"
        (!finalState.starts.contains refusedTarget)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed one request" 1 records.size) && ok
      ok := (← checkInlineBodyless s!"{label} bodyless reader" records servedTarget) && ok
      pure ok
  | _, _ => do
      reportFailure s!"{label}: report and client observation are present"
        "the route returned no report or the client failed"
      pure false

def runR4 : IO Bool := do
  let label := r4Label
  let aRow ← runSafe s!"{label}: R4-a bodyless parity" runR4ABodyless
  let bRow ← runSafe s!"{label}: R4-b bodyful parity" runR4BBodyful
  let cMoved ← runSafe s!"{label}: R4-c moved attestation" runR4CMoved
  let cNext ← runSafe s!"{label}: R4-c next error" runR4CNextError
  let cThrow ← runSafe s!"{label}: R4-c throwing openReader" runR4CThrow
  let dRow ← runSafe s!"{label}: R4-d gated unknown-length" runR4DGatedUnknown
  let eAdmission ← runSafe s!"{label}: R4-e admission" runR4EAdmission
  let eStop ← runSafe s!"{label}: R4-e stop/report" runR4EStop
  pure (aRow && bRow && cMoved && cNext && cThrow && dRow && eAdmission && eStop)

/-! ## R5: dispatch mailbox eager response and buffered-body parity -/

def r5Label : String :=
  "R5 dispatch mailbox eager response and buffered-body parity"

structure MailboxRecord where
  target : String
  body : ByteArray

structure MailboxScript where
  records : Std.Mutex (Array MailboxRecord)

def MailboxScript.new : IO MailboxScript := do
  let records ← Std.Mutex.new (#[] : Array MailboxRecord)
  pure { records := records }

def mailboxObserve (script : MailboxScript)
    (request : HttpServerLeanin.Dispatch.BufferedRequest) :
    LeanIn.Task.EAsync IO.Error Unit := do
  monadLift (mutexPush script.records { target := request.head.target, body := request.body } :
    IO Unit)

def mailboxHandlerFor (script : MailboxScript)
    (choose : String → Http.Server.Response) : MailboxHandler Unit :=
  fun _ request => do
    mailboxObserve script request
    pure (choose request.head.target)

def checkMailboxBody (label : String) (records : Array MailboxRecord)
    (target : String) (expectedBody : ByteArray) : IO Bool :=
  match records.find? (fun record => record.target == target) with
  | none => do
      reportFailure label s!"the handler observed no request for {target}"
      pure false
  | some record =>
      checkEqBytes label expectedBody record.body

def gatedMailboxHandler (gate : DispatchGate) (script : MailboxScript)
    (gatedTarget : String) (choose : String → Http.Server.Response) :
    MailboxHandler Unit :=
  fun _ request => do
    let target := request.head.target
    mailboxObserve script request
    monadLift (gate.recordStart target : IO Unit)
    if target == gatedTarget then
      let received ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Channel.recv gate.release)
      match received with
      | .value _ => pure ()
      | .closed =>
          throw (.userError "the gate release channel closed before the gate opened")
      | .empty =>
          throw (.userError "the gate release channel reported empty on a blocking receive")
    monadLift (gate.recordCompleted target : IO Unit)
    pure (choose target)

/-! ### R5-a: mailbox bodyless parity with eager response -/

def runR5ABodyless : IO Bool := do
  let label := r5Label ++ " R5-a mailbox bodyless parity with eager response"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let getEagerTarget := "/r5a/get-eager"
  let getGenericTarget := "/r5a/get-generic"
  let postEagerTarget := "/r5a/post-eager"
  let postGenericTarget := "/r5a/post-generic"
  let pipeGetFirstTarget := "/r5a/pipe-get-first"
  let pipeGetSecondTarget := "/r5a/pipe-get-second"
  let pipePostFirstTarget := "/r5a/pipe-post-first"
  let pipePostSecondTarget := "/r5a/pipe-post-second"
  let throwTarget := "/r5a/throw-eager"
  let getBody : ByteArray := "H1RouteFastPath-R5-a-get-body".toUTF8
  let postBody : ByteArray := "H1RouteFastPath-R5-a-post-body".toUTF8
  let getFollowBody : ByteArray := "H1RouteFastPath-R5-a-get-follow-body".toUTF8
  let postFollowBody : ByteArray := "H1RouteFastPath-R5-a-post-follow-body".toUTF8
  let throwBody : ByteArray := "H1RouteFastPath-R5-a-throw-body".toUTF8
  let eagerGetOpens ← IO.mkRef (0 : Nat)
  let genericGetOpens ← IO.mkRef (0 : Nat)
  let genericGetPulls ← IO.mkRef (0 : Nat)
  let eagerPostOpens ← IO.mkRef (0 : Nat)
  let genericPostOpens ← IO.mkRef (0 : Nat)
  let genericPostPulls ← IO.mkRef (0 : Nat)
  let followGetOpens ← IO.mkRef (0 : Nat)
  let followPostOpens ← IO.mkRef (0 : Nat)
  let throwOpens ← IO.mkRef (0 : Nat)
  let eagerGetSource := instrumentedEagerSource getBody eagerGetOpens
  let genericGetSource := countingGenericSource getBody genericGetOpens genericGetPulls
  let eagerPostSource := instrumentedEagerSource postBody eagerPostOpens
  let genericPostSource := countingGenericSource postBody genericPostOpens genericPostPulls
  let followGetSource := instrumentedEagerSource getFollowBody followGetOpens
  let followPostSource := instrumentedEagerSource postFollowBody followPostOpens
  let throwSource := throwingEagerSource throwBody throwOpens
    (IO.userError "check-r5-eager-open-boom")
  let handler := mailboxHandlerFor script fun target =>
    if target == getEagerTarget then
      { status := { code := 200 }, body := some eagerGetSource }
    else if target == getGenericTarget then
      { status := { code := 200 }, body := some genericGetSource }
    else if target == postEagerTarget then
      { status := { code := 201 }, body := some eagerPostSource }
    else if target == postGenericTarget then
      { status := { code := 201 }, body := some genericPostSource }
    else if target == pipeGetFirstTarget then
      { status := { code := 200 }, body := some eagerGetSource }
    else if target == pipeGetSecondTarget then
      { status := { code := 200 }, body := some followGetSource }
    else if target == pipePostFirstTarget then
      { status := { code := 201 }, body := some eagerPostSource }
    else if target == pipePostSecondTarget then
      { status := { code := 200 }, body := some followPostSource }
    else if target == throwTarget then
      { status := { code := 200 }, body := some throwSource }
    else
      { status := { code := 404 } }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (List ByteArray) := do
    let getEagerWire ← exchangeClose port (getRequest getEagerTarget true)
    let getGenericWire ← exchangeClose port (getRequest getGenericTarget true)
    let postEagerWire ← exchangeClose port (zeroPostRequest postEagerTarget true)
    let postGenericWire ← exchangeClose port (zeroPostRequest postGenericTarget true)
    let pipeGetWire ← exchangeClose port
      (getRequest pipeGetFirstTarget false ++ getRequest pipeGetSecondTarget true)
    let pipePostWire ← exchangeClose port
      (zeroPostRequest pipePostFirstTarget false
        ++ zeroPostRequest pipePostSecondTarget true)
    let throwWire ← exchangeClose port (getRequest throwTarget true)
    pure [getEagerWire, getGenericWire, postEagerWire, postGenericWire,
      pipeGetWire, pipePostWire, throwWire]
  let run ← withMailboxDispatchRoute 1 7 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: seven bodyless exchanges complete" run.clientResult with
  | none => pure false
  | some wires =>
      match wires with
      | [getEagerWire, getGenericWire, postEagerWire, postGenericWire,
          pipeGetWire, pipePostWire, throwWire] => do
          ok := (← checkEqBytes
            s!"{label}: eager bodyless GET wire equals the generic control wire"
            getGenericWire getEagerWire) && ok
          ok := (← checkFixedResponse s!"{label} eager bodyless GET" getEagerWire 200 getBody
            (some false)) && ok
          ok := (← checkFixedResponse s!"{label} generic bodyless GET control" getGenericWire
            200 getBody (some false)) && ok
          ok := (← checkEqBytes
            s!"{label}: eager Content-Length: 0 POST wire equals the generic control wire"
            postGenericWire postEagerWire) && ok
          ok := (← checkFixedResponse s!"{label} eager Content-Length: 0 POST" postEagerWire
            201 postBody (some false) .post) && ok
          ok := (← checkFixedResponse s!"{label} generic Content-Length: 0 POST control"
            postGenericWire 201 postBody (some false) .post) && ok
          ok := (← checkKeepAlivePair s!"{label} two-request GET pipeline" pipeGetWire 200
            getBody .get getFollowBody) && ok
          ok := (← checkKeepAlivePair s!"{label} two-request POST pipeline" pipePostWire 201
            postBody .post postFollowBody) && ok
          ok := (← checkEq s!"{label}: eager GET source open count" 0
            (← eagerGetOpens.get)) && ok
          ok := (← checkEq s!"{label}: eager POST source open count" 0
            (← eagerPostOpens.get)) && ok
          ok := (← checkEq s!"{label}: generic GET control open count" 1
            (← genericGetOpens.get)) && ok
          ok := (← checkEq s!"{label}: generic GET control piece pull count" 1
            (← genericGetPulls.get)) && ok
          ok := (← checkEq s!"{label}: generic POST control open count" 1
            (← genericPostOpens.get)) && ok
          ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
            (← genericPostPulls.get)) && ok
          ok := (← checkEq s!"{label}: throwing eager source open count" 0
            (← throwOpens.get)) && ok
          ok := (← checkFixedResponse s!"{label} throwing eager response" throwWire 200
            throwBody (some false)) && ok
          let records ← mutexRead script.records
          ok := (← checkEq s!"{label}: handler observed nine exchanges" 9
            records.size) && ok
          for target in [getEagerTarget, getGenericTarget, postEagerTarget,
              postGenericTarget, pipeGetFirstTarget, pipeGetSecondTarget,
              pipePostFirstTarget, pipePostSecondTarget, throwTarget] do
            ok := (← checkMailboxBody s!"{label} empty buffered body for {target}" records
              target ByteArray.empty) && ok
          pure ok
      | _ => do
          reportFailure s!"{label}: the client returned seven exchanges" "unexpected count"
          pure false

/-! ### R5-b: mailbox bodyful POST parity -/

structure R5BObservation where
  postEagerWire : ByteArray
  postGenericWire : ByteArray
  pipeWire : ByteArray
  keepPostOutcome : ReadOutcome
  keepGetOutcome : ReadOutcome

def runR5BBodyful : IO Bool := do
  let label := r5Label ++ " R5-b mailbox bodyful POST parity"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let postEagerTarget := "/r5b/post-eager"
  let postGenericTarget := "/r5b/post-generic"
  let pipePostTarget := "/r5b/pipe-post"
  let pipeGetTarget := "/r5b/pipe-get"
  let keepPostTarget := "/r5b/keep-post"
  let keepGetTarget := "/r5b/keep-get"
  let requestBody : ByteArray := "H1RouteFastPath-R5-b-request-body".toUTF8
  let postResponseBody : ByteArray := "H1RouteFastPath-R5-b-post-response".toUTF8
  let followBody : ByteArray := "H1RouteFastPath-R5-b-follow-body".toUTF8
  let eagerOpens ← IO.mkRef (0 : Nat)
  let genericOpens ← IO.mkRef (0 : Nat)
  let genericPulls ← IO.mkRef (0 : Nat)
  let followOpens ← IO.mkRef (0 : Nat)
  let eagerSource := instrumentedEagerSource postResponseBody eagerOpens
  let genericSource := countingGenericSource postResponseBody genericOpens genericPulls
  let followSource := instrumentedEagerSource followBody followOpens
  let handler := mailboxHandlerFor script fun target =>
    if target == postEagerTarget || target == pipePostTarget || target == keepPostTarget then
      { status := { code := 201 }, body := some eagerSource }
    else if target == postGenericTarget then
      { status := { code := 201 }, body := some genericSource }
    else if target == pipeGetTarget || target == keepGetTarget then
      { status := { code := 200 }, body := some followSource }
    else
      { status := { code := 404 } }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R5BObservation := do
    let postEagerWire ← exchangeClose port
      (fixedPostRequest postEagerTarget requestBody true)
    let postGenericWire ← exchangeClose port
      (fixedPostRequest postGenericTarget requestBody true)
    let pipeWire ← exchangeClose port
      (fixedPostRequest pipePostTarget requestBody false ++ getRequest pipeGetTarget true)
    let (keepPostOutcome, keepGetOutcome) ← withClient port fun client => do
      let first ← sendThenRead client (fixedPostRequest keepPostTarget requestBody false) .post
      let second ← sendThenRead client (getRequest keepGetTarget true) .get
      pure (first, second)
    pure { postEagerWire := postEagerWire, postGenericWire := postGenericWire,
           pipeWire := pipeWire, keepPostOutcome := keepPostOutcome,
           keepGetOutcome := keepGetOutcome }
  let run ← withMailboxDispatchRoute 1 4 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: four bodyful exchanges complete" run.clientResult with
  | none => pure false
  | some observation => do
      ok := (← checkEqBytes
        s!"{label}: eager bodyful POST wire equals the generic control wire"
        observation.postGenericWire observation.postEagerWire) && ok
      ok := (← checkFixedResponse s!"{label} eager bodyful POST" observation.postEagerWire
        201 postResponseBody (some false) .post) && ok
      ok := (← checkFixedResponse s!"{label} generic bodyful POST control"
        observation.postGenericWire 201 postResponseBody (some false) .post) && ok
      match splitFixedResponse observation.pipeWire with
      | .error detail => do
          reportFailure s!"{label}: the bodyful POST pipeline responses split" detail
          ok := false
      | .ok (postWire, followWire) => do
          ok := (← checkFixedResponse s!"{label} pipelined bodyful POST response" postWire 201
            postResponseBody (some true) .post) && ok
          ok := (← checkFixedResponse s!"{label} pipelined follow-up GET response" followWire 200
            followBody (some false) .get) && ok
      ok := (← checkFixedOutcome s!"{label} keep-alive bodyful POST response"
        observation.keepPostOutcome 201 postResponseBody (some true) .post) && ok
      ok := (← checkFixedOutcome s!"{label} keep-alive follow-up GET response"
        observation.keepGetOutcome 200 followBody (some false) .get) && ok
      ok := (← checkEq s!"{label}: eager POST source open count" 0
        (← eagerOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control open count" 1
        (← genericOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic POST control piece pull count" 1
        (← genericPulls.get)) && ok
      ok := (← checkEq s!"{label}: eager follow-up GET source open count" 0
        (← followOpens.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed six exchanges" 6 records.size) && ok
      for target in [postEagerTarget, postGenericTarget, pipePostTarget, keepPostTarget] do
        ok := (← checkMailboxBody s!"{label} buffered request body for {target}" records
          target requestBody) && ok
      for target in [pipeGetTarget, keepGetTarget] do
        ok := (← checkMailboxBody s!"{label} empty follow-up body for {target}" records
          target ByteArray.empty) && ok
      pure ok

/-! ### R5-c: mailbox onHandlerFailure error containment -/

def runR5CContainment : IO Bool := do
  let label := r5Label ++ " R5-c mailbox onHandlerFailure error containment"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let errorTarget := "/r5c/handler-fail"
  let okTarget := "/r5c/control"
  let body : ByteArray := "H1RouteFastPath-R5-c-body".toUTF8
  let errorMessage := "check-r5c-handler-failure-boom"
  let expectedError : IO.Error := IO.userError errorMessage
  let opens ← IO.mkRef (0 : Nat)
  let okSource := instrumentedEagerSource body opens
  let handler : MailboxHandler Unit := fun _ request => do
    let target := request.head.target
    mailboxObserve script request
    if target == errorTarget then
      throw (.userError errorMessage)
    else
      pure { status := { code := 200 }, body := some okSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let failWire ← exchangeClose port (getRequest errorTarget true)
    let okWire ← exchangeClose port (getRequest okTarget true)
    pure (failWire, okWire)
  let run ← withMailboxDispatchRoute 1 2 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkOneExactFailure s!"{label}: onHandlerFailure receives the exact error once"
    expectedError (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: failing and following exchanges complete"
      run.clientResult with
  | none => pure false
  | some (failWire, okWire) => do
      ok := (← checkAbsent s!"{label}: failing connection closes with zero response bytes"
        failWire) && ok
      ok := (← checkFixedResponse s!"{label} following eager control" okWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: following eager source open count" 0 (← opens.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed both requests" 2 records.size) && ok
      for target in [errorTarget, okTarget] do
        ok := (← checkMailboxBody s!"{label} empty buffered body for {target}" records
          target ByteArray.empty) && ok
      pure ok

/-! ### R5-d: mailbox fallback controls -/

def runR5DMoved : IO Bool := do
  let label := r5Label ++ " R5-d mailbox moved-attestation fallback"
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let controlTarget := "/r5d/moved-control"
  let movedTarget := "/r5d/moved-attestation"
  let controlBody : ByteArray := "H1RouteFastPath-R5-d-moved-control".toUTF8
  let movedBody : ByteArray := "H1RouteFastPath-R5-d-moved-body".toUTF8
  let controlOpens ← IO.mkRef (0 : Nat)
  let movedOpens ← IO.mkRef (0 : Nat)
  let controlSource := instrumentedEagerSource controlBody controlOpens
  let movedSource := movedAttestationSource movedBody movedOpens
  let handler : MailboxHandler Unit := fun _ request => do
    let target := request.head.target
    if target == movedTarget then
      pure { status := { code := 200 }, body := some movedSource }
    else
      pure { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← exchangeClose port (getRequest controlTarget true)
    let movedWire ← exchangeClose port (getRequest movedTarget true)
    pure (controlWire, movedWire)
  let run ← withMailboxDispatchRoute 1 2 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: control and moved exchanges complete"
      run.clientResult with
  | none => pure false
  | some (controlWire, movedWire) => do
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 controlBody
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: moved-attestation source open count" 1
        (← movedOpens.get)) && ok
      ok := (← checkIncompleteWire
        s!"{label}: streams its attested bytes under the mismatched declared length"
        movedWire 200 movedBody) && ok
      pure ok

def runR5DNextError : IO Bool := do
  let label := r5Label ++ " R5-d mailbox generic erroring-next containment"
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let controlTarget := "/r5d/next-control"
  let errorTarget := "/r5d/next-error"
  let body : ByteArray := "H1RouteFastPath-R5-d-next-body".toUTF8
  let controlOpens ← IO.mkRef (0 : Nat)
  let opens ← IO.mkRef (0 : Nat)
  let pulls ← IO.mkRef (0 : Nat)
  let controlSource := instrumentedEagerSource body controlOpens
  let errorSource := erroringNextSource body.size opens pulls "check-r5d-source-next-boom"
  let handler : MailboxHandler Unit := fun _ request => do
    let target := request.head.target
    if target == errorTarget then
      pure { status := { code := 200 }, body := some errorSource }
    else
      pure { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← exchangeClose port (getRequest controlTarget true)
    let errorWire ← exchangeClose port (getRequest errorTarget true)
    pure (controlWire, errorWire)
  let run ← withMailboxDispatchRoute 1 2 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: control and error exchanges complete"
      run.clientResult with
  | none => pure false
  | some (controlWire, errorWire) => do
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: generic error source open count" 1
        (← opens.get)) && ok
      ok := (← checkEq s!"{label}: generic error source pull count" 1
        (← pulls.get)) && ok
      ok := (← checkIncompleteWire
        s!"{label}: sends the head first and closes without a complete response"
        errorWire 200 ByteArray.empty) && ok
      pure ok

def runR5DThrow : IO Bool := do
  let label := r5Label ++ " R5-d mailbox generic throwing-openReader containment"
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let controlTarget := "/r5d/throw-control"
  let errorTarget := "/r5d/throw-error"
  let body : ByteArray := "H1RouteFastPath-R5-d-throw-body".toUTF8
  let controlOpens ← IO.mkRef (0 : Nat)
  let opens ← IO.mkRef (0 : Nat)
  let controlSource := instrumentedEagerSource body controlOpens
  let errorSource := throwingGenericSource body.size opens
    (IO.userError "check-r5d-open-reader-boom")
  let handler : MailboxHandler Unit := fun _ request => do
    let target := request.head.target
    if target == errorTarget then
      pure { status := { code := 200 }, body := some errorSource }
    else
      pure { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
    let controlWire ← exchangeClose port (getRequest controlTarget true)
    let errorWire ← exchangeClose port (getRequest errorTarget true)
    pure (controlWire, errorWire)
  let run ← withMailboxDispatchRoute 1 2 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: control and error exchanges complete"
      run.clientResult with
  | none => pure false
  | some (controlWire, errorWire) => do
      ok := (← checkFixedResponse s!"{label} eager control" controlWire 200 body
        (some false)) && ok
      ok := (← checkEq s!"{label}: eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkEq s!"{label}: throwing openReader source open count" 1
        (← opens.get)) && ok
      ok := (← checkIncompleteWire
        s!"{label}: sends the head first and closes without a complete response"
        errorWire 200 ByteArray.empty) && ok
      pure ok

/-! ### R5-e: mailbox gated unknown-length fallback -/

def runR5EGatedUnknown : IO Bool := do
  let label := r5Label ++ " R5-e mailbox gated unknown-length fallback"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let gatedTarget := "/r5e/gated"
  let controlTarget := "/r5e/control"
  let firstPiece : ByteArray := "H1RouteFastPath-R5-e-first-piece".toUTF8
  let secondPiece : ByteArray := "H1RouteFastPath-R5-e-second-piece".toUTF8
  let controlBody : ByteArray := "H1RouteFastPath-R5-e-control-body".toUTF8
  let parked ← Gate.new
  let release ← Gate.new
  let controlOpens ← IO.mkRef (0 : Nat)
  let gatedSource := gatedUnknownSource firstPiece secondPiece parked release
  let controlSource := instrumentedEagerSource controlBody controlOpens
  let handler := mailboxHandlerFor script fun target =>
    if target == gatedTarget then
      { status := { code := 200 }, body := some gatedSource }
    else
      { status := { code := 200 }, body := some controlSource }
  let client (port : Nat) :
      LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray × Bool) := do
    withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client (getRequest gatedTarget true) :
        LeanIn.Task.EAsync IO.Error Unit)
      monadLift (parked.wait : IO Unit)
      let (headBytes, _head) ← readUntilHeadBytes client ByteArray.empty
      let siblingWire ← withClient port fun sibling =>
        sendReadToEnd sibling (getRequest controlTarget true)
      let releaseWasClosed ← monadLift (release.isSet : IO Bool)
      monadLift (release.release : IO Unit)
      let remaining ← readToEnd client
      pure (headBytes, siblingWire, remaining, releaseWasClosed)
  let run ← withMailboxDispatchRoute 1 2 1 64 {} false handler
    (fun error => mutexPush failuresM error) client
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: gated and sibling exchanges complete"
      run.clientResult with
  | none => pure false
  | some (headBytes, siblingWire, remaining, releaseWasClosed) => do
      ok := (← checkThat
        s!"{label}: sibling completed while the source gate was closed"
        "the release gate was already set when the sibling response completed"
        (!releaseWasClosed)) && ok
      ok := (← checkFixedResponse s!"{label} sibling eager control" siblingWire 200
        controlBody (some false)) && ok
      ok := (← checkEq s!"{label}: sibling eager control source open count" 0
        (← controlOpens.get)) && ok
      ok := (← checkChunkedHeadPrefix
        s!"{label}: gated source reads a chunked head before parking" headBytes) && ok
      ok := (← checkChunkedResponse s!"{label}: gated source completes after release"
        (headBytes ++ remaining) 200 (firstPiece ++ secondPiece) (some false)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed two requests" 2 records.size) && ok
      for target in [gatedTarget, controlTarget] do
        ok := (← checkMailboxBody s!"{label} empty buffered body for {target}" records
          target ByteArray.empty) && ok
      pure ok

/-! ### R5-f: mailbox capacity-1 withheld and report control -/

structure R5FWithheldObservation where
  beforeRelease : DispatchGateState
  firstWire : ByteArray
  secondWire : ByteArray
  thirdWire : ByteArray
  beforeStop : MailboxCounts

def runR5FWithheld : IO Bool := do
  let label := r5Label ++ " R5-f mailbox capacity-1 withheld and report control"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let firstTarget := "/r5f/withheld-first"
  let secondTarget := "/r5f/withheld-second"
  let thirdTarget := "/r5f/withheld-third"
  let firstBody : ByteArray := "H1RouteFastPath-R5-f-first".toUTF8
  let secondBody : ByteArray := "H1RouteFastPath-R5-f-second".toUTF8
  let thirdBody : ByteArray := "H1RouteFastPath-R5-f-third".toUTF8
  let firstOpens ← IO.mkRef (0 : Nat)
  let secondOpens ← IO.mkRef (0 : Nat)
  let thirdOpens ← IO.mkRef (0 : Nat)
  let firstSource := instrumentedEagerSource firstBody firstOpens
  let secondSource := instrumentedEagerSource secondBody secondOpens
  let thirdSource := instrumentedEagerSource thirdBody thirdOpens
  let gate ← DispatchGate.new
  let handler := gatedMailboxHandler gate script firstTarget fun target =>
    if target == firstTarget then
      { status := { code := 200 }, body := some firstSource }
    else if target == secondTarget then
      { status := { code := 200 }, body := some secondSource }
    else if target == thirdTarget then
      { status := { code := 200 }, body := some thirdSource }
    else
      { status := { code := 404 } }
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let push := LeanIn.Runtime.sharedPush executor
  let mailbox ← RequestMailbox.new Unit executor handler
    (fun error => mutexPush failuresM error) 1 1
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R5FWithheldObservation := do
    let clientA ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientA (getRequest firstTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    monadLift (gate.waitStarted firstTarget : IO Unit)
    let clientB ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientB (getRequest secondTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    let clientC ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientC (getRequest thirdTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    let _between ← monadLift (Mailbox.waitFor mailbox.mailbox fun counts =>
      counts.admitted == 2 && counts.running == 1 && counts.withheld == 1
        && counts.completed == 0 : IO MailboxCounts)
    let beforeRelease ← monadLift (gate.snapshot : IO DispatchGateState)
    monadLift (gate.open push : IO Unit)
    let firstWire ← readToEnd clientA
    let secondWire ← readToEnd clientB
    let thirdWire ← readToEnd clientC
    closeClientQuietly clientA
    closeClientQuietly clientB
    closeClientQuietly clientC
    let beforeStop ← monadLift (Mailbox.waitFor mailbox.mailbox fun counts =>
      counts.completed == 3 && counts.withheld == 0 && counts.running == 0 :
      IO MailboxCounts)
    pure { beforeRelease := beforeRelease, firstWire := firstWire,
           secondWire := secondWire, thirdWire := thirdWire, beforeStop := beforeStop }
  let run ← withDispatchRouteCore executor 1 3 (.mailbox mailbox) {} true client
  let finalState ← gate.snapshot
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match run.report?, ← checkClientOk s!"{label}: withheld exchanges complete"
      run.clientResult with
  | some report, some observation => do
      ok := (← checkTrue
        s!"{label}: only A started before release"
        (observation.beforeRelease.starts == #[firstTarget]
          && observation.beforeRelease.completions.isEmpty
          && !observation.beforeRelease.gateOpen)) && ok
      ok := (← checkFixedResponse s!"{label} A eager response" observation.firstWire 200
        firstBody (some false)) && ok
      ok := (← checkFixedResponse s!"{label} B eager response" observation.secondWire 200
        secondBody (some false)) && ok
      ok := (← checkFixedResponse s!"{label} C eager response" observation.thirdWire 200
        thirdBody (some false)) && ok
      ok := (← checkEq s!"{label}: eager A source open count" 0 (← firstOpens.get)) && ok
      ok := (← checkEq s!"{label}: eager B source open count" 0 (← secondOpens.get)) && ok
      ok := (← checkEq s!"{label}: eager C source open count" 0 (← thirdOpens.get)) && ok
      ok := (← checkEq s!"{label}: drain order starts are A, B, C"
        #[firstTarget, secondTarget, thirdTarget] finalState.starts) && ok
      ok := (← checkEq s!"{label}: drain order completions are A, B, C"
        #[firstTarget, secondTarget, thirdTarget] finalState.completions) && ok
      ok := (← checkThat s!"{label}: report outcome is closed"
        "the report outcome was not closed" (outcomeClosed report.outcome)) && ok
      ok := (← checkTrue s!"{label}: handler outcomes are three completed only"
        (handlerCountsAre report.handlerOutcomes 3 0 0 0 0)) && ok
      ok := (← checkTrue s!"{label}: group accepted and settled are three"
        (report.group.accepted == 3 && report.group.settled == 3)) && ok
      ok := (← checkTrue s!"{label}: teardown steps have the mailbox shape"
        (dispatchStepsShape report.steps false)) && ok
      ok := (← checkTrue s!"{label}: mailbox close reports one loop and one drained withheld"
        (mailboxReportIs report 1 1)) && ok
      ok := (← checkTrue s!"{label}: pre-stop mailbox counts have zero withheld and three completed"
        (observation.beforeStop.admitted == 3
          && observation.beforeStop.withheld == 0
          && observation.beforeStop.running == 0
          && observation.beforeStop.completed == 3)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed three requests" 3 records.size) && ok
      for target in [firstTarget, secondTarget, thirdTarget] do
        ok := (← checkMailboxBody s!"{label} empty buffered body for {target}" records
          target ByteArray.empty) && ok
      pure ok
  | _, _ => do
      reportFailure s!"{label}: report and client observation are present"
        "the route returned no report or the client failed"
      pure false

/-! ### R5-g: mailbox admission, stop, and cancellation controls -/

def runR5GAdmission : IO Bool := do
  let label := r5Label ++ " R5-g mailbox admission control"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let firstTarget := "/r5g/admission-first"
  let refusedTarget := "/r5g/admission-refused"
  let thirdTarget := "/r5g/admission-third"
  let firstBody : ByteArray := "H1RouteFastPath-R5-g-first-body".toUTF8
  let thirdBody : ByteArray := "H1RouteFastPath-R5-g-third-body".toUTF8
  let firstOpens ← IO.mkRef (0 : Nat)
  let thirdOpens ← IO.mkRef (0 : Nat)
  let firstSource := instrumentedEagerSource firstBody firstOpens
  let thirdSource := instrumentedEagerSource thirdBody thirdOpens
  let gate ← DispatchGate.new
  let handler := gatedMailboxHandler gate script firstTarget fun target =>
    if target == firstTarget then
      { status := { code := 200 }, body := some firstSource }
    else if target == thirdTarget then
      { status := { code := 200 }, body := some thirdSource }
    else
      { status := { code := 404 } }
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let push := LeanIn.Runtime.sharedPush executor
  let mailbox ← RequestMailbox.new Unit executor handler
    (fun error => mutexPush failuresM error) 1 64
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R4EAdmissionObservation := do
    let clientA ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientA (getRequest firstTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    monadLift (gate.waitStarted firstTarget : IO Unit)
    let beforeB ← monadLift (gate.snapshot : IO DispatchGateState)
    let clientB ← connectPort port
    let bEnd ← readToEnd clientB
    let afterB ← monadLift (gate.snapshot : IO DispatchGateState)
    closeClientQuietly clientB
    monadLift (gate.open push : IO Unit)
    let aOutcome ← readOneResponse clientA .get
    let aEnd ← readToEnd clientA
    closeClientQuietly clientA
    let clientC ← connectPort port
    let cOutcome ← sendThenRead clientC (getRequest thirdTarget true) .get
    closeClientQuietly clientC
    pure { beforeB := beforeB, afterB := afterB, bEnd := bEnd,
           aOutcome := aOutcome, aEnd := aEnd, cOutcome := cOutcome }
  let run ← withDispatchRouteCore executor 1 3 (.mailbox mailbox)
    { admission? := some 1 } false client
  let finalState ← gate.snapshot
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match ← checkClientOk s!"{label}: admission exchanges complete" run.clientResult with
  | none => pure false
  | some observation => do
      ok := (← checkAbsent s!"{label}: refused connection reads to EOF empty"
        observation.bEnd) && ok
      ok := (← checkEq s!"{label}: only A started before release" #[firstTarget]
        observation.beforeB.starts) && ok
      ok := (← checkEq s!"{label}: no handler completed before release" (#[] : Array String)
        observation.beforeB.completions) && ok
      ok := (← checkEq s!"{label}: refused connection B triggers no handler start"
        #[firstTarget] observation.afterB.starts) && ok
      ok := (← checkFixedOutcome s!"{label} gated A eager response"
        observation.aOutcome 200 firstBody (some false)) && ok
      ok := (← checkAbsent s!"{label}: gated A connection reaches EOF" observation.aEnd) && ok
      ok := (← checkFixedOutcome s!"{label} admitted C eager response"
        observation.cOutcome 200 thirdBody (some false)) && ok
      ok := (← checkEq s!"{label}: starts are A then C" #[firstTarget, thirdTarget]
        finalState.starts) && ok
      ok := (← checkEq s!"{label}: completions are A then C" #[firstTarget, thirdTarget]
        finalState.completions) && ok
      ok := (← checkEq s!"{label}: A eager source open count" 0
        (← firstOpens.get)) && ok
      ok := (← checkEq s!"{label}: C eager source open count" 0
        (← thirdOpens.get)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed A and C only" 2 records.size) && ok
      for target in [firstTarget, thirdTarget] do
        ok := (← checkMailboxBody s!"{label} empty buffered body for {target}" records
          target ByteArray.empty) && ok
      pure ok

def runR5GStop : IO Bool := do
  let label := r5Label ++ " R5-g mailbox stop/report control"
  let script ← MailboxScript.new
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let servedTarget := "/r5g/stop-served"
  let refusedTarget := "/r5g/stop-refused"
  let body : ByteArray := "H1RouteFastPath-R5-g-stop-body".toUTF8
  let opens ← IO.mkRef (0 : Nat)
  let source := instrumentedEagerSource body opens
  let gate ← DispatchGate.new
  let stopToken ← LeanIn.Task.Cancel.new
  let handler := gatedMailboxHandler gate script "" fun target =>
    if target == servedTarget then
      { status := { code := 200 }, body := some source }
    else
      { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let mailbox ← RequestMailbox.new Unit executor handler
    (fun error => mutexPush failuresM error) 1 64
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error R4EStopObservation := do
    let clientA ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientA (getRequest servedTarget true) :
      LeanIn.Task.EAsync IO.Error Unit)
    let responseOutcome ← readOneResponse clientA .get
    let aEnd ← readToEnd clientA
    closeClientQuietly clientA
    monadLift (gate.waitUntil fun state => state.completions.contains servedTarget :
      IO Unit)
    monadLift (LeanIn.Task.Cancel.cancel stopToken : IO Unit)
    let clientB ← connectPort port
    let bEnd ← readToEnd clientB
    closeClientQuietly clientB
    pure { responseOutcome := responseOutcome, aEnd := aEnd, bEnd := bEnd }
  let run ← withDispatchRouteCore executor 1 2 (.mailbox mailbox)
    { stop? := some stopToken } true client
  let finalState ← gate.snapshot
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  match run.report?, ← checkClientOk s!"{label}: stop exchanges complete" run.clientResult with
  | some report, some observation => do
      ok := (← checkThat s!"{label}: report outcome is closed"
        "the report outcome was not closed" (outcomeClosed report.outcome)) && ok
      ok := (← checkTrue s!"{label}: handler outcomes are one completed only"
        (handlerCountsAre report.handlerOutcomes 1 0 0 0 0)) && ok
      ok := (← checkEq s!"{label}: refused connections" 1 report.refusedConnections) && ok
      ok := (← checkTrue s!"{label}: teardown steps have the mailbox shape"
        (dispatchStepsShape report.steps false)) && ok
      ok := (← checkTrue s!"{label}: mailbox close reports one loop and no withheld drain"
        (mailboxReportIs report 1 0)) && ok
      ok := (← checkTrue s!"{label}: group accepted equals settled"
        (report.group.accepted == report.group.settled)) && ok
      ok := (← checkFixedOutcome s!"{label} served eager response"
        observation.responseOutcome 200 body (some false)) && ok
      ok := (← checkAbsent s!"{label}: served connection reaches EOF"
        observation.aEnd) && ok
      ok := (← checkAbsent s!"{label}: refused connection reads to EOF empty"
        observation.bEnd) && ok
      ok := (← checkEq s!"{label}: eager source open count" 0 (← opens.get)) && ok
      ok := (← checkEq s!"{label}: only the served target ran" #[servedTarget]
        finalState.starts) && ok
      ok := (← checkTrue s!"{label}: no refused connection handler ran"
        (!finalState.starts.contains refusedTarget)) && ok
      let records ← mutexRead script.records
      ok := (← checkEq s!"{label}: handler observed one request" 1 records.size) && ok
      ok := (← checkMailboxBody s!"{label} empty buffered body" records servedTarget
        ByteArray.empty) && ok
      pure ok
  | _, _ => do
      reportFailure s!"{label}: report and client observation are present"
        "the route returned no report or the client failed"
      pure false

def runR5GCancel : IO Bool := do
  let label := r5Label ++ " R5-g mailbox request cancellation control"
  let failuresM ← Std.Mutex.new (#[] : Array IO.Error)
  let target := "/r5g/cancel-target"
  let body : ByteArray := "H1RouteFastPath-R5-g-cancel-body".toUTF8
  let cancelTokenRef ← IO.mkRef (none : Option LeanIn.Task.Cancel)
  let stopToken ← LeanIn.Task.Cancel.new
  let gate ← DispatchGate.new
  let parkChannel ← LeanIn.Task.Sync.Channel.new Unit 1
  let handler : MailboxHandler Unit := fun _ request => do
    match request.cancel? with
    | none => throw (.userError "the request carried no cancellation token")
    | some cancel =>
        monadLift (cancelTokenRef.set (some cancel) : IO Unit)
        monadLift (gate.recordStart request.head.target : IO Unit)
        let _received ← LeanIn.Task.EAsync.ofAsync
          (LeanIn.Task.Sync.Channel.recv parkChannel)
        monadLift (gate.recordCompleted request.head.target : IO Unit)
        pure { status := { code := 200 }, body := some (Http.BodySource.ofBytes body) }
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let push := LeanIn.Runtime.sharedPush executor
  let mailbox ← RequestMailbox.new Unit executor handler
    (fun error => mutexPush failuresM error) 1 64
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error ByteArray := do
    let clientA ← connectPort port
    let _ ← (LeanIn.Net.Tcp.send clientA (getRequest target true) :
      LeanIn.Task.EAsync IO.Error Unit)
    monadLift (gate.waitStarted target : IO Unit)
    let cancel? ← monadLift (cancelTokenRef.get : IO (Option LeanIn.Task.Cancel))
    match cancel? with
    | none => throw (IO.userError "the handler did not record a cancellation token")
    | some cancel =>
        monadLift (LeanIn.Task.Cancel.cancel cancel : IO Unit)
    monadLift (LeanIn.Task.Cancel.cancel stopToken : IO Unit)
    let wire ← readToEnd clientA
    let released ← monadLift (LeanIn.Task.Sync.Channel.trySend parkChannel () push :
      IO LeanIn.Task.Sync.SendResult)
    match released with
    | .sent => pure ()
    | .full => pure ()
    | .closed => pure ()
    closeClientQuietly clientA
    pure wire
  let run ← withDispatchRouteCore executor 1 1 (.mailbox mailbox)
    { teardown := .abort, stop? := some stopToken } true client
  let finalState ← gate.snapshot
  let mut ok := true
  ok := (← checkGroupRouteOk label run.routeResult) && ok
  ok := (← checkNoFailures s!"{label}: onHandlerFailure stays empty"
    (← mutexRead failuresM)) && ok
  ok := (← checkTrue s!"{label}: the handler recorded a cancellation token"
    (match ← cancelTokenRef.get with | some _ => true | none => false)) && ok
  ok := (← checkEq s!"{label}: the handler started once" #[target]
    finalState.starts) && ok
  match run.report?, ← checkClientOk s!"{label}: cancellation exchange completes"
      run.clientResult with
  | some report, some wire => do
      ok := (← checkAbsent s!"{label}: cancelled connection closes with zero response bytes"
        wire) && ok
      ok := (← checkTrue s!"{label}: handler outcomes are one cancelledRunning only"
        (handlerCountsAre report.handlerOutcomes 0 0 0 1 0)) && ok
      ok := (← checkTrue s!"{label}: teardown steps have the mailbox shape"
        (dispatchStepsShape report.steps false)) && ok
      ok := (← checkTrue s!"{label}: mailbox close reports one loop and no withheld drain"
        (mailboxReportIs report 1 0)) && ok
      ok := (← checkTrue s!"{label}: group accepted and settled are one"
        (report.group.accepted == 1 && report.group.settled == 1)) && ok
      pure ok
  | _, _ => do
      reportFailure s!"{label}: report and client observation are present"
        "the route returned no report or the client failed"
      pure false

def runR5 : IO Bool := do
  let label := r5Label
  let aRow ← runSafe s!"{label}: R5-a bodyless parity" runR5ABodyless
  let bRow ← runSafe s!"{label}: R5-b bodyful parity" runR5BBodyful
  let cRow ← runSafe s!"{label}: R5-c error containment" runR5CContainment
  let dMoved ← runSafe s!"{label}: R5-d moved attestation" runR5DMoved
  let dNext ← runSafe s!"{label}: R5-d next error" runR5DNextError
  let dThrow ← runSafe s!"{label}: R5-d throwing openReader" runR5DThrow
  let eRow ← runSafe s!"{label}: R5-e gated unknown-length" runR5EGatedUnknown
  let fRow ← runSafe s!"{label}: R5-f withheld and report" runR5FWithheld
  let gAdmission ← runSafe s!"{label}: R5-g admission" runR5GAdmission
  let gStop ← runSafe s!"{label}: R5-g stop/report" runR5GStop
  let gCancel ← runSafe s!"{label}: R5-g cancellation" runR5GCancel
  pure (aRow && bRow && cRow && dMoved && dNext && dThrow && eRow && fRow
    && gAdmission && gStop && gCancel)

/-! ## R6: group-pinned-streaming-sink finite fast-path parity -/

def withGroupSinkRoute {α : Type} (connections : Nat)
    (handler : PinnedResponsePlanHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : RequestLimits := {}) : IO (GroupRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink executor () 1
          (LeanIn.Runtime.loopback 0) handler
          (requestLimits := requestLimits) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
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
          LeanIn.Runtime.Io.stop
          pure { clientResult := .ok value, routeResult := served }

def r6Label : String := "R6 group-pinned-streaming-sink finite fast-path parity"

def r6HeadCloseRequest (target : String) : ByteArray :=
  ("HEAD " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def runR6FiniteFastPath : IO Bool := do
  let label := r6Label
  let getTarget := "/r6/finite/get"
  let headTarget := "/r6/finite/head"
  let bodylessTarget := "/r6/finite/bodyless"
  let getBody : ByteArray := "H1RouteFastPath-R6-get-body".toUTF8
  let headBody : ByteArray := "H1RouteFastPath-R6-head-body".toUTF8
  let sinkOpens ← IO.mkRef (0 : Nat)
  let controlOpens ← IO.mkRef (0 : Nat)
  let sinkHandler : PinnedResponsePlanHandler Unit := fun () request => do
    let target := request.head.target
    if target == getTarget then
      pure (.finite { status := { code := 200 },
                      body := some (instrumentedEagerSource getBody sinkOpens) })
    else if target == headTarget then
      pure (.finite { status := { code := 200 },
                      body := some (instrumentedEagerSource headBody sinkOpens) })
    else if target == bodylessTarget then
      pure (.finite { status := { code := 204 } })
    else
      throw (.userError s!"the R6 sink handler received an unexpected target {target}")
  let controlHandler : PinnedStreamingHandler Unit := fun () request => do
    let target := request.head.target
    if target == getTarget then
      pure { status := { code := 200 }, body := some (instrumentedEagerSource getBody controlOpens) }
    else if target == headTarget then
      pure { status := { code := 200 }, body := some (instrumentedEagerSource headBody controlOpens) }
    else if target == bodylessTarget then
      pure { status := { code := 204 } }
    else
      throw (.userError s!"the R6 control handler received an unexpected target {target}")
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray × ByteArray) := do
    let getWire ← withClient port fun client => sendReadToEnd client (getRequest getTarget true)
    let headWire ← withClient port fun client =>
      sendReadToEnd client (r6HeadCloseRequest headTarget)
    let bodylessWire ← withClient port fun client =>
      sendReadToEnd client (getRequest bodylessTarget true)
    pure (getWire, headWire, bodylessWire)
  let sinkRun ← withGroupSinkRoute 3 sinkHandler client
  let controlRun ← withGroupRoute 3 controlHandler client
  let mut ok := true
  ok := (← checkGroupRouteOk (label ++ " sink route") sinkRun.routeResult) && ok
  ok := (← checkGroupRouteOk (label ++ " existing route control") controlRun.routeResult) && ok
  match ← checkClientOk s!"{label}: sink exchanges complete" sinkRun.clientResult,
      ← checkClientOk s!"{label}: control exchanges complete" controlRun.clientResult with
  | some (sinkGet, sinkHead, sinkBodyless), some (ctlGet, ctlHead, ctlBodyless) => do
      ok := (← checkEqBytes s!"{label}: GET eager wire equals the existing route control"
        ctlGet sinkGet) && ok
      ok := (← checkEqBytes s!"{label}: HEAD eager wire equals the existing route control"
        ctlHead sinkHead) && ok
      ok := (← checkEqBytes s!"{label}: bodyless 204 wire equals the existing route control"
        ctlBodyless sinkBodyless) && ok
      ok := (← checkFixedResponse s!"{label} GET eager response" sinkGet 200 getBody (some false)) && ok
      match parseWireResponse sinkHead .head with
      | .error detail => do
          reportFailure s!"{label}: HEAD eager response decodes" detail
          ok := false
      | .ok parsed => do
          ok := (← checkEq s!"{label}: HEAD eager response status" 200 parsed.statusCode) && ok
          ok := (← checkEqBytes s!"{label}: HEAD eager response carries no body"
            ByteArray.empty parsed.body) && ok
      match parseWireResponse sinkBodyless with
      | .error detail => do
          reportFailure s!"{label}: bodyless 204 response decodes" detail
          ok := false
      | .ok parsed => do
          ok := (← checkEq s!"{label}: bodyless response status" 204 parsed.statusCode) && ok
          ok := (← checkEqBytes s!"{label}: bodyless response carries no body"
            ByteArray.empty parsed.body) && ok
      ok := (← checkEq s!"{label}: sink route eager and bodyless source open count" 0
        (← sinkOpens.get)) && ok
      ok := (← checkEq s!"{label}: existing route eager control open count" 0
        (← controlOpens.get)) && ok
      pure ok
  | _, _ => pure false

/-! ## Entry -/

def runAll : IO UInt32 := do
  let r1 ← runR1
  let r2 ← runR2
  let r3 ← runR3
  let r4 ← runR4
  let r5 ← runR5
  let r6 ← runSafe r6Label runR6FiniteFastPath
  let passes ← passCountRef.get
  let failures ← failCountRef.get
  IO.println s!"H1 route fast-path contract: {passes} PASS, {failures} FAIL"
  if r1 && r2 && r3 && r4 && r5 && r6 && failures == 0 then do
    IO.println "H1 route fast-path contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 route fast-path contract: at least one assertion failed"
    pure 1

end H1RouteFastPathContract

def main : IO UInt32 := H1RouteFastPathContract.runAll

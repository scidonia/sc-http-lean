/-
  Engine behavior checks for the H2 exchange machine, through the public `Http.Engine.start`
  and `Http.Engine.step` entry points only.

  Actor: a deterministic Lean exchange driver. Its boundary is one started exchange: the driver
  renders the request head and body through `start`, feeds received byte batches, the peer's end
  of input, and the adapter's deadline and cancellation signals through `step`, and observes the
  ordered public actions and the successor state. The engine reads no clock and performs no I/O;
  the driver supplies every byte and every signal explicitly, so no socket, fake clock, network,
  or other external service is involved.

  The checks bind request writes to the rendered head and the request body exactly once, bind the
  delivered response head to the parsed final head (never to an interim `1xx` head), and require a
  completed exchange to emit its head, body chunks, trailer section, and completion in that order.
  Each framing and completion fixture runs whole and also at every two-part byte cut, including
  the empty prefix and the empty suffix. Completion is asserted on the exact input transition: a
  strict prefix stays receiving with no trailer section and no completion, completion on the
  fixed-length and chunked framings arrives in the receipt that supplies the completing bytes, and
  only the close-delimited framing completes at the end of input. Every byte prefix of a valid
  complete fixed-length or chunked response is followed by the end of input, and the truncation
  failure is emitted by that end-of-input step, bound to the bytes the cut leaves behind. End of
  input distinguishes an incomplete head, a short fixed body with its exact remainder, an
  incomplete chunked body, and a close-delimited body that completes; the deadline and
  cancellation signals are typed failures. A completed exchange
  absorbs later empty input and signals, and refuses later nonempty bytes as typed trailing bytes
  without emitting completion again or any body chunk. A trailer section the limits refuse is
  turned into a typed failure before its decoder successor is adopted, and the refusing transition
  emits no body bytes.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/engine/Check.lean
-/
import Http.Engine

open Http
open Http.Wire
open Http.Engine

namespace EngineCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance in
this toolchain, so byte comparisons report their content through this function. -/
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

def describeField (header : Header) : String :=
  s!"{header.name}: {header.value}"

def describeHeaders (headers : Array Header) : String :=
  "{" ++ String.intercalate ", " (headers.toList.map describeField) ++ "}"

def describeAction : Action → String
  | .writeRequestHead bytes => s!"writeRequestHead {describeBytes bytes}"
  | .writeRequestBody bytes => s!"writeRequestBody {describeBytes bytes}"
  | .writeRequestBodySource declaredLength =>
      s!"writeRequestBodySource {reprStr declaredLength}"
  | .responseHead head => s!"responseHead {head.status.code} {describeHeaders head.headers}"
  | .bodyChunk bytes => s!"bodyChunk {describeBytes bytes}"
  | .trailers fields => s!"trailers {describeHeaders fields}"
  | .complete => "complete"
  | .switchProtocols prefetched => s!"switchProtocols {describeBytes prefetched}"
  | .fail failure => s!"fail {reprStr failure}"

def describeActions (actions : Array Action) : String :=
  "[" ++ String.intercalate "; " (actions.toList.map describeAction) ++ "]"

def checkActions (label : String) (expected actual : Array Action) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeActions expected}, got {describeActions actual}"
    pure false

/-- Assert that an action trace carries no body chunk at all, reporting the chunks if any. -/
def checkNoBodyChunks (label : String) (actions : Array Action) : IO Bool :=
  let chunks := bodyChunks actions
  if chunks.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"body chunks were emitted: {String.intercalate "; " (chunks.toList.map describeBytes)}"
    pure false

/-! ## Fixtures -/

def utf8 (text : String) : ByteArray := text.toUTF8

/-- Build fixture headers through the public smart constructor. A refused fixture header is
reported by the caller as a failed check rather than silently dropped. -/
def headersOf? (pairs : Array (String × String)) : Except HeaderError (Array Header) := do
  let headers ← pairs.toList.mapM fun (name, value) => Header.of? name value
  pure headers.toArray

def getRequest : Request :=
  { method := .get, url := { scheme := "http", host := "example.test", path := "/" } }

def postRequest : Request :=
  { method := .post
    url := { scheme := "http", host := "example.test", path := "/" }
    body := ByteArray.mk #[0x41] }

def emptyBodyRequest : Request :=
  { method := .get, url := { scheme := "http", host := "example.test", path := "/" }
    body := ByteArray.empty }

def headRequest : Request :=
  { method := .head, url := { scheme := "http", host := "example.test", path := "/" } }

/-- Distinct pieces for a known-length body source. The declared length is derived from the pieces
so the fixture cannot disagree with the count the source reports. -/
def sourcePieces : Array ByteArray :=
  #[utf8 "hello", ByteArray.mk #[0x00, 0xFF], utf8 "tail"]

def sourceDeclaredLength : Nat :=
  sourcePieces.foldl (fun total piece => total + piece.size) 0

/-- A fresh cursor over `sourcePieces`, opened once per exchange attempt. -/
def knownLengthSource : BodySource :=
  { length := some sourceDeclaredLength
    openReader := do
      let cursor ← IO.mkRef (0 : Nat)
      pure { next := do
        let index ← cursor.get
        match sourcePieces[index]? with
        | some piece =>
            cursor.set (index + 1)
            pure (.piece piece)
        | none => pure .end } }

/-- A POST whose body is the known-length source rather than whole-body bytes. -/
def knownLengthSourceRequest : Request :=
  { method := .post
    url := { scheme := "http", host := "example.test", path := "/upload" }
    bodySource := some knownLengthSource }

def defaultLimits : Limits := {}

def fixedResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"

def oneByteFixedResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\na"

def zeroLengthResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"

def chunkedResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nX-Trailer: yes\r\n\r\n"

def chunkedHeadBytes : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"

/-- A complete fixed-length response split into the head and the body it announces, so a
truncation prefix is classified by where it ends relative to each part. -/
def truncationFixedHead : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n"

def truncationFixedBody : ByteArray := utf8 "abc"

def truncationFixedResponse : ByteArray := truncationFixedHead ++ truncationFixedBody

/-- A complete chunked response split into the head and the chunked body carrying a trailer. A
cut anywhere after the head but before the final empty line leaves the chunked grammar
unfinished. -/
def truncationChunkedBody : ByteArray :=
  utf8 "5\r\nhello\r\n0\r\nX-Trailer: yes\r\n\r\n"

def truncationChunkedResponse : ByteArray := chunkedHeadBytes ++ truncationChunkedBody

def closeDelimitedResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\n\r\nbody"

def noBody204 : ByteArray :=
  utf8 "HTTP/1.1 204 No Content\r\n\r\n"

def noBody304 : ByteArray :=
  utf8 "HTTP/1.1 304 Not Modified\r\nContent-Length: 5\r\n\r\n"

def headResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n"

def interimThenFinal : ByteArray :=
  utf8 "HTTP/1.1 103 Early Hints\r\nLink: </style.css>\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nxyz"

/-- A clean `101 Switching Protocols`: no `Content-Length` and no `Transfer-Encoding`, so the
exchange ends at the head and the live carrier passes to the caller. -/
def switchHeadBytes : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"

/-- The bytes already read after the switch head. They are not valid UTF-8 and are not a response
body, so only the exact byte-for-byte handoff satisfies the comparison. -/
def switchPrefix : ByteArray :=
  ByteArray.mk #[0x00, 0x81, 0xFE, 0xFF, 0x0D, 0x0A, 0x7F]

def switchResponse : ByteArray := switchHeadBytes ++ switchPrefix

def switchWithContentLengthBad : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nContent-Length: bad\r\n\r\n"

def switchWithTransferEncoding : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nTransfer-Encoding: chunked\r\n\r\n"

def switchWithBothFramingFields : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nContent-Length: bad\r\nTransfer-Encoding: chunked\r\n\r\n"

/-- A non-101 response with the same malformed length keeps the body-decoder's own refusal. -/
def nonSwitchContentLengthBad : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: bad\r\n\r\n"

/-- Build the expected final response head from the public `Header.of?` constructor, so a
fixture header cannot disagree with the value the parser would produce. -/
def expectResponse (label : String) (code : Nat) (pairs : Array (String × String))
    : IO (Option ResponseHead) :=
  match headersOf? pairs with
  | .ok headers =>
    pure (some { version := Version.http11, status := { code := code }, headers := headers })
  | .error error => do
    reportFailure label s!"expected-head fixture refused a header: {repr error}"
    pure none

def expectTrailers (label : String) (pairs : Array (String × String))
    : IO (Option (Array Header)) :=
  match headersOf? pairs with
  | .ok headers => pure (some headers)
  | .error error => do
    reportFailure label s!"expected-trailer fixture refused a header: {repr error}"
    pure none

/-! ## Driving the exchange -/

/-- Feed the inputs to one engine state in order, accumulating every action the engine asked its
transport to perform. The start transition's own actions are passed in by the caller when it
wants them; a response trace starts from the state `start` produced. -/
def driveFrom (state : State) (inputs : List Input) : Array Action × State :=
  let rec go (state : State) (acc : Array Action) : List Input → Array Action × State
    | [] => (acc, state)
    | input :: rest =>
      let next := step state input
      go next.state (acc ++ next.actions) rest
  go state #[] inputs

def isBodyChunk : Action → Bool
  | .bodyChunk _ => true
  | _ => false

/-- The observable shape of a completed response trace: exactly one delivered head first, only
body chunks in the middle, then one trailer section and completion. A trace with a failure, a
second head, a body chunk after completion, or a missing completion has no shape, so segmentation
checks compare the head, concatenated body, and trailers without pinning how many chunk actions a
particular cut produces. -/
structure Completion where
  head : ResponseHead
  body : ByteArray
  trailers : Array Header
deriving BEq

def completionOf? (actions : Array Action) : Option Completion :=
  match actions.toList with
  | .responseHead head :: rest =>
    match rest.reverse with
    | .complete :: .trailers fields :: reversedBody =>
      if reversedBody.all isBodyChunk then
        let pieces := reversedBody.map (fun action =>
          match action with
          | .bodyChunk bytes => bytes
          | _ => ByteArray.empty)
        some { head := head, body := concatBytes pieces.reverse.toArray, trailers := fields }
      else
        none
    | _ => none
  | _ => none

def describeCompletion (completion : Completion) : String :=
  s!"head {completion.head.status.code} {describeHeaders completion.head.headers} / body {describeBytes completion.body} / trailers {describeHeaders completion.trailers}"

def expectedCompletionActions (head : ResponseHead) (body : ByteArray)
    (trailers : Array Header) : Array Action :=
  let bodyActions : Array Action :=
    if body.isEmpty then #[] else #[.bodyChunk body]
  #[.responseHead head] ++ bodyActions ++ #[.trailers trailers, .complete]

def checkCompletion (label : String) (state : State) (inputs : List Input)
    (expectedHead : ResponseHead) (expectedBody : ByteArray)
    (expectedTrailers : Array Header) : IO Bool := do
  let (actions, final) := driveFrom state inputs
  let a ← checkActions label
    (expectedCompletionActions expectedHead expectedBody expectedTrailers) actions
  let b ← checkEq (label ++ " - final mode") Mode.complete final.mode
  let c ← checkEq (label ++ " - no delivered head retained")
    (none : Option ResponseHead) final.decoder.head?
  let d ← checkEq (label ++ " - trailer section retained") expectedTrailers final.decoder.trailers
  let e ← checkTrue (label ++ " - retained line within maxHeadBytes")
    (decide (final.decoder.retainedHead.size ≤ final.limits.maxHeadBytes))
  let f ← checkTrue (label ++ " - trailer count within maxHeaderFields")
    (decide (final.decoder.trailers.size ≤ final.limits.maxHeaderFields))
  let g ← checkTrue (label ++ " - each trailer field within maxHeadBytes")
    (final.decoder.trailers.all fun header =>
      decide (fieldOctets header ≤ final.limits.maxHeadBytes))
  let h ← checkActions (label ++ " - no request write in a later step") #[]
    (requestWrites actions)
  pure (a && b && c && d && e && f && g && h)

/-- Complete one response path from a fresh started exchange by feeding the response bytes alone.
The framing that completes on its own bytes must deliver the exact head, body chunks, trailer
section, and completion in that receipt and be complete before any later input; the peer's end of
input afterwards is then an empty no-op. The close-delimited path uses
`checkCloseDelimitedPath`, which observes completion at the end of input instead. -/
def checkCompletedPath (label : String) (limits : Limits) (request : Request)
    (input : ByteArray) (expectedHead : ResponseHead) (expectedBody : ByteArray)
    (expectedTrailers : Array Header) : IO Bool := do
  let started := start limits request
  match started.state.mode with
  | .receiving => do
    let a ← checkCompletion label started.state [.received input]
      expectedHead expectedBody expectedTrailers
    let (_, completed) := driveFrom started.state [.received input]
    let eof := step completed .endOfInput
    let b ← checkActions
      (label ++ " - end of input after the completing receipt emits nothing") #[] eof.actions
    let c ← checkEq (label ++ " - end of input after the completing receipt stays complete")
      Mode.complete eof.state.mode
    let d ← checkNoBodyChunks
      (label ++ " - end of input after the completing receipt emits no body chunk") eof.actions
    pure (a && b && c && d)
  | other => do
    reportFailure label s!"start did not leave the exchange receiving: {repr other}"
    pure false

/-- A close-delimited response completes only when the peer's end of input arrives. Feed the
response bytes alone and require the exchange to stay receiving with no trailer or completion
action, then feed the end of input and require exactly the empty trailer section followed by
completion. Aggregating the bytes and the end of input would still pass if completion were emitted
before the end of input. -/
def checkCloseDelimitedPath (label : String) (limits : Limits) (request : Request)
    (input : ByteArray) (expectedHead : ResponseHead) (expectedBody : ByteArray) : IO Bool := do
  let started := start limits request
  match started.state.mode with
  | .receiving => do
    let (beforeEof, beforeState) := driveFrom started.state [.received input]
    let a ← checkActions
      (label ++ " - the bytes alone deliver the head and body, with no trailers or completion")
      #[.responseHead expectedHead, .bodyChunk expectedBody] beforeEof
    let b ← checkEq (label ++ " - the exchange is still receiving before end of input")
      Mode.receiving beforeState.mode
    let c ← checkActions (label ++ " - no trailer action before end of input") #[]
      (beforeEof.filter fun action =>
        match action with
        | .trailers _ => true
        | _ => false)
    let d ← checkActions (label ++ " - no completion action before end of input") #[]
      (beforeEof.filter fun action => action == .complete)
    let (eofActions, final) := driveFrom beforeState [.endOfInput]
    let e ← checkActions
      (label ++ " - end of input emits the empty trailer section then completion")
      #[.trailers (#[] : Array Header), .complete] eofActions
    let f ← checkEq (label ++ " - end of input completes the exchange") Mode.complete final.mode
    let g ← checkEq (label ++ " - no delivered head retained")
      (none : Option ResponseHead) final.decoder.head?
    let h ← checkEq (label ++ " - empty trailer section retained") (#[] : Array Header)
      final.decoder.trailers
    let i ← checkTrue (label ++ " - retained line within maxHeadBytes")
      (decide (final.decoder.retainedHead.size ≤ final.limits.maxHeadBytes))
    pure (a && b && c && d && e && f && g && h && i)
  | other => do
    reportFailure label s!"start did not leave the exchange receiving: {repr other}"
    pure false

/-- Feed the response at every two-part byte cut, including the empty prefix and the empty
suffix, observing each part on its own. A strict prefix must still be receiving and must have
emitted no trailer section and no completion, so a framing that completed on its prefix is
reported. The suffix receipt must then deliver the full expected completion before any end of
input, so a framing that deferred completion is reported. At the cut equal to the input size the
first receipt alone forms the exact completion, and both the empty suffix and the end of input
emit nothing. -/
def checkEverySplit (label : String) (limits : Limits) (request : Request)
    (input : ByteArray) (expectedHead : ResponseHead) (expectedBody : ByteArray)
    (expectedTrailers : Array Header) : IO Bool := do
  let state := (start limits request).state
  let expected : Completion :=
    { head := expectedHead, body := expectedBody, trailers := expectedTrailers }
  let expectedActions := expectedCompletionActions expectedHead expectedBody expectedTrailers
  let mut allOk := true
  for k in List.range (input.size + 1) do
    let (prefixActions, prefixState) := driveFrom state [.received (input.extract 0 k)]
    if k == input.size then
      if prefixActions != expectedActions then
        allOk := false
        reportFailure
          s!"{label}: the whole input receipt at byte {k} does not form the expected completion"
          s!"expected {describeActions expectedActions}, got {describeActions prefixActions}"
      else if prefixState.mode != .complete then
        allOk := false
        reportFailure
          s!"{label}: the whole input receipt at byte {k} leaves the exchange uncompleted"
          s!"mode {repr prefixState.mode}"
      else
        let (emptySuffixActions, afterEmpty) := driveFrom prefixState
          [.received ByteArray.empty]
        let eof := step afterEmpty .endOfInput
        if !emptySuffixActions.isEmpty then
          allOk := false
          reportFailure s!"{label}: the empty suffix at byte {k} emits actions"
            (describeActions emptySuffixActions)
        else if afterEmpty.mode != .complete then
          allOk := false
          reportFailure s!"{label}: the empty suffix at byte {k} leaves the exchange uncompleted"
            s!"mode {repr afterEmpty.mode}"
        else if !eof.actions.isEmpty then
          allOk := false
          reportFailure s!"{label}: end of input at byte {k} after completion emits actions"
            (describeActions eof.actions)
        else if eof.state.mode != .complete then
          allOk := false
          reportFailure s!"{label}: end of input at byte {k} after completion is not a no-op"
            s!"mode {repr eof.state.mode}"
    else
      let terminalBefore := prefixActions.filter fun action =>
        match action with
        | .trailers _ => true
        | .complete => true
        | _ => false
      if prefixState.mode != .receiving then
        allOk := false
        reportFailure s!"{label}: split at byte {k} does not stay receiving on its prefix"
          s!"mode {repr prefixState.mode}, actions {describeActions prefixActions}"
      else if !terminalBefore.isEmpty then
        allOk := false
        reportFailure s!"{label}: split at byte {k} emits trailers or completion before the suffix"
          (describeActions terminalBefore)
      else
        let (suffixActions, final) := driveFrom prefixState
          [.received (input.extract k input.size)]
        match completionOf? (prefixActions ++ suffixActions) with
        | some actual =>
          if actual != expected then
            allOk := false
            reportFailure
              s!"{label}: split at byte {k} delivers a different head, body or trailers"
              s!"expected {describeCompletion expected}, got {describeCompletion actual}"
          else if final.mode != .complete then
            allOk := false
            reportFailure
              s!"{label}: split at byte {k} is uncompleted after its suffix receipt and before end of input"
              s!"mode {repr final.mode}"
        | none =>
          allOk := false
          reportFailure s!"{label}: split at byte {k} does not complete on its suffix receipt"
            (describeActions (prefixActions ++ suffixActions))
  if allOk then
    IO.println s!"PASS {label}: all {input.size + 1} split positions complete on the exact receipt"
  else
    IO.println s!"FAIL {label}: at least one split position diverged"
  pure allOk

/-- The close-delimited sweep: observe every byte prefix on its own and then the remaining bytes,
requiring both the prefix and the full byte stream to remain receiving with no trailer or
completion action. Completion happens only in the end-of-input step, which must emit exactly the
empty trailer section followed by completion. The aggregate `checkEverySplit` cannot see
premature completion, because a completed state absorbs the later end of input. -/
def checkCloseDelimitedEverySplit (label : String) (limits : Limits) (request : Request)
    (input : ByteArray) (expectedHead : ResponseHead) (expectedBody : ByteArray) : IO Bool := do
  let state := (start limits request).state
  let expected : Completion := { head := expectedHead, body := expectedBody, trailers := #[] }
  let expectedEof : Array Action := #[.trailers (#[] : Array Header), .complete]
  let mut allOk := true
  for k in List.range (input.size + 1) do
    let (prefixActions, prefixState) := driveFrom state [.received (input.extract 0 k)]
    let (suffixActions, afterSuffix) := driveFrom prefixState
      [.received (input.extract k input.size)]
    let beforeEof := prefixActions ++ suffixActions
    let terminalBeforeEof := beforeEof.filter fun action =>
      match action with
      | .trailers _ => true
      | .complete => true
      | _ => false
    if prefixState.mode != .receiving then
      allOk := false
      reportFailure s!"{label}: byte prefix {k} does not stay receiving before the suffix"
        s!"mode {repr prefixState.mode}, actions {describeActions prefixActions}"
    else if afterSuffix.mode != .receiving then
      allOk := false
      reportFailure s!"{label}: split at byte {k} does not stay receiving before end of input"
        s!"mode {repr afterSuffix.mode}, actions {describeActions beforeEof}"
    else if !terminalBeforeEof.isEmpty then
      allOk := false
      reportFailure s!"{label}: split at byte {k} emits trailers or completion before end of input"
        (describeActions terminalBeforeEof)
    else
      let (eofActions, final) := driveFrom afterSuffix [.endOfInput]
      if eofActions != expectedEof then
        allOk := false
        reportFailure
          s!"{label}: end of input at split {k} does not emit exactly the empty trailer section and completion"
          s!"expected {describeActions expectedEof}, got {describeActions eofActions}"
      else if final.mode != .complete then
        allOk := false
        reportFailure s!"{label}: split at byte {k} is uncompleted after end of input"
          s!"mode {repr final.mode}"
      else
        match completionOf? (beforeEof ++ eofActions) with
        | some actual =>
          if actual != expected then
            allOk := false
            reportFailure s!"{label}: split at byte {k} delivers a different head, body or trailers"
              s!"expected {describeCompletion expected}, got {describeCompletion actual}"
        | none =>
          allOk := false
          reportFailure s!"{label}: split at byte {k} does not form head, chunks, trailers, completion"
            (describeActions (beforeEof ++ eofActions))
  if allOk then
    IO.println s!"PASS {label}: all {input.size + 1} split positions wait for end of input and then complete"
  else
    IO.println s!"FAIL {label}: at least one split position diverged"
  pure allOk

/-- Feed every byte prefix of a valid complete response and then the peer's end of input. A strict
prefix must stay receiving and emit no trailer section, completion, or failure, so neither
completion nor a truncation error can occur before end of input; the end-of-input step must then
emit exactly the typed failure the cut's position implies and leave the exchange failed. The full
byte stream is the positive control: its receipt alone completes, and the following end of input
emits nothing. -/
def checkTruncation (label : String) (limits : Limits) (request : Request)
    (input : ByteArray)
    (expectedHead : ResponseHead) (expectedBody : ByteArray)
    (expectedTrailers : Array Header) (failureAt : Nat → WireError) : IO Bool := do
  let state := (start limits request).state
  let expectedActions := expectedCompletionActions expectedHead expectedBody expectedTrailers
  let mut allOk := true
  for k in List.range (input.size + 1) do
    let (prefixActions, prefixState) := driveFrom state [.received (input.extract 0 k)]
    if k == input.size then
      if prefixActions != expectedActions then
        allOk := false
        reportFailure
          s!"{label}: the full byte stream at {k} does not form the expected completion"
          s!"expected {describeActions expectedActions}, got {describeActions prefixActions}"
      else if prefixState.mode != .complete then
        allOk := false
        reportFailure s!"{label}: the full byte stream at {k} leaves the exchange uncompleted"
          s!"mode {repr prefixState.mode}"
      else
        let eof := step prefixState .endOfInput
        if !eof.actions.isEmpty then
          allOk := false
          reportFailure s!"{label}: end of input after the full byte stream emits actions"
            (describeActions eof.actions)
        else if eof.state.mode != .complete then
          allOk := false
          reportFailure s!"{label}: end of input after the full byte stream is not a no-op"
            s!"mode {repr eof.state.mode}"
    else
      let terminalBefore := prefixActions.filter fun action =>
        match action with
        | .trailers _ => true
        | .complete => true
        | .fail _ => true
        | _ => false
      if prefixState.mode != .receiving then
        allOk := false
        reportFailure s!"{label}: byte prefix {k} does not stay receiving before end of input"
          s!"mode {repr prefixState.mode}, actions {describeActions prefixActions}"
      else if !terminalBefore.isEmpty then
        allOk := false
        reportFailure s!"{label}: byte prefix {k} emits a terminal action before end of input"
          (describeActions terminalBefore)
      else
        let eof := step prefixState .endOfInput
        let expectedFailure := failureAt k
        let expectedEofActions : Array Action := #[.fail (.wire expectedFailure)]
        if eof.actions != expectedEofActions then
          allOk := false
          reportFailure
            s!"{label}: end of input at byte {k} does not emit the expected truncation failure"
            s!"expected {describeActions expectedEofActions}, got {describeActions eof.actions}"
        else if eof.state.mode != .failed (.wire expectedFailure) then
          allOk := false
          reportFailure
            s!"{label}: end of input at byte {k} does not leave the exchange failed with that failure"
            s!"expected mode {repr (Mode.failed (.wire expectedFailure))}, got {repr eof.state.mode}"
  if allOk then
    IO.println
      s!"PASS {label}: all {input.size + 1} byte prefixes stay receiving and fail only at end of input"
  else
    IO.println s!"FAIL {label}: at least one byte prefix diverged"
  pure allOk

def checkFailurePath (label : String) (state : State) (inputs : List Input)
    (expectedActions : Array Action) (expectedMode : Mode) : IO Bool := do
  let (actions, final) := driveFrom state inputs
  let a ← checkActions label expectedActions actions
  let b ← checkEq (label ++ " - failed mode") expectedMode final.mode
  pure (a && b)

/-! ## Request writes and response action order -/

def countRequestHeadWrites (actions : Array Action) : Nat :=
  (actions.toList.filter fun action =>
    match action with
    | .writeRequestHead _ => true
    | _ => false).length

def countRequestBodyWrites (actions : Array Action) : Nat :=
  (actions.toList.filter fun action =>
    match action with
    | .writeRequestBody _ => true
    | _ => false).length

def checkRequestWrites : IO Bool := do
  match renderRequestHead postRequest with
  | .error error => do
    reportFailure "the witness request renders successfully"
      s!"renderRequestHead refused: {repr error}"
    pure false
  | .ok head => do
    let started := start defaultLimits postRequest
    let a ← checkActions
      "start writes the rendered request head once, then the request body once"
      #[.writeRequestHead head, .writeRequestBody postRequest.body] started.actions
    let b ← checkEq "start leaves the exchange receiving" Mode.receiving started.state.mode
    let c ← checkEq "start retains no delivered response head"
      (none : Option ResponseHead) started.state.decoder.head?
    let d ← checkEq "exactly one request-head write action" 1
      (countRequestHeadWrites started.actions)
    let e ← checkEq "exactly one request-body write action" 1
      (countRequestBodyWrites started.actions)
    let (stepActions, _) := driveFrom started.state [.received fixedResponse, .endOfInput]
    let f ← checkActions "no later step emits a request write" #[]
      (requestWrites stepActions)
    let g ← checkEq "the whole exchange carries exactly the two request writes" 2
      (requestWrites (started.actions ++ stepActions)).size
    pure (a && b && c && d && e && f && g)

/-- A render result is compared by typed error or exact emitted bytes. -/
def describeRenderResult : Except WireError ByteArray → String
  | .error error => s!"error {reprStr error}"
  | .ok bytes => s!"ok {describeBytes bytes}"

/-! Compare a public `renderRequestHead request mode` result with its exact expected value. The
mode defaults to `.closing`, preserving existing assertions; upgrade and keep-alive contracts
select their mode explicitly. The constructor and payload are both compared, so a different typed
error, count, or rendered head fails the assertion. `ByteArray` has no `BEq (Except …)` instance
in this toolchain, so success payloads use `checkEqBytes`. -/
def checkRenderRequestHead (label : String) (request : Request)
    (expected : Except WireError ByteArray)
    (mode : ConnectionMode := .closing) : IO Bool :=
  match expected, renderRequestHead request mode with
  | .error expectedError, .error actualError => checkEq label expectedError actualError
  | .ok expectedBytes, .ok actualBytes => checkEqBytes label expectedBytes actualBytes
  | _, actual => do
    reportFailure label
      s!"expected {describeRenderResult expected}, got {describeRenderResult actual}"
    pure false

/-! ## Upgrade rendering -/

/-- The upgrade fixture carries an `Upgrade` field, a caller `Connection` field that must be
stripped, and one ordinary field that must pass through. -/
def upgradeHeaders : Except HeaderError (Array Header) :=
  headersOf? #[("Upgrade", "websocket"), ("Connection", "keep-alive"), ("X-Test", "1")]

/-- The same fixture without an `Upgrade` field, for the typed refusal. -/
def noUpgradeHeaders : Except HeaderError (Array Header) :=
  headersOf? #[("Connection", "keep-alive"), ("X-Test", "1")]

def upgradeUrl : Url := { scheme := "http", host := "example.test", path := "/chat" }

/-- Assert the upgrade renderer's exact bytes, its missing-`Upgrade` refusal, the engine's head
write, and the unchanged default modes. Each exact expected head carries exactly one
`Connection: Upgrade`; the caller's `Connection: keep-alive` never appears. -/
def checkUpgradeRendering : IO Bool := do
  match upgradeHeaders, noUpgradeHeaders with
  | .error error, _ => do
      reportFailure "the upgrade fixture headers are accepted"
        s!"the fixture header was refused: {repr error}"
      pure false
  | _, .error error => do
      reportFailure "the missing-upgrade fixture headers are accepted"
        s!"the fixture header was refused: {repr error}"
      pure false
  | .ok headers, .ok missing => do
      let request : Request := { method := .get, url := upgradeUrl, headers }
      let missingRequest : Request := { method := .get, url := upgradeUrl, headers := missing }
      let expectedUpgrade := utf8
        "GET /chat HTTP/1.1\r\nHost: example.test\r\nUpgrade: websocket\r\nX-Test: 1\r\nConnection: Upgrade\r\n\r\n"
      let expectedClosing := utf8
        "GET /chat HTTP/1.1\r\nHost: example.test\r\nUpgrade: websocket\r\nX-Test: 1\r\nConnection: close\r\n\r\n"
      let expectedKeepAlive := utf8
        "GET /chat HTTP/1.1\r\nHost: example.test\r\nUpgrade: websocket\r\nX-Test: 1\r\n\r\n"
      let a ← checkRenderRequestHead
        "the upgrade mode writes exactly the caller fields and one generated Connection: Upgrade"
        request (.ok expectedUpgrade) .upgrade
      let b ← checkRenderRequestHead
        "the upgrade mode without an Upgrade field is exactly missingUpgrade"
        missingRequest (.error .missingUpgrade) .upgrade
      let c ← checkRenderRequestHead
        "the closing mode is byte-identical and strips the caller Connection"
        request (.ok expectedClosing)
      let d ← checkRenderRequestHead
        "the keep-alive mode is byte-identical and writes no Connection field"
        request (.ok expectedKeepAlive) .keepAlive
      let started := start defaultLimits request .upgrade
      let e ← checkActions
        "Engine.start in upgrade mode writes exactly the rendered head then the body"
        #[.writeRequestHead expectedUpgrade, .writeRequestBody ByteArray.empty]
        started.actions
      let failed := start defaultLimits missingRequest .upgrade
      let f ← checkActions
        "Engine.start in upgrade mode without Upgrade emits exactly the typed failure"
        #[.fail (.wire .missingUpgrade)] failed.actions
      let g ← checkEq "the refused start writes no request bytes" 0
        (requestWrites failed.actions).size
      let h ← checkEq "the refused start leaves the exchange failed"
        (Mode.failed (.wire .missingUpgrade)) failed.state.mode
      pure (a && b && c && d && e && f && g && h)

/-- Every value of one request-head field, matched without case, from the rendered bytes. -/
def headFieldValues (bytes : ByteArray) (name : String) : List String :=
  let text := String.fromUTF8? bytes |>.getD ""
  (text.splitOn "\r\n").filterMap fun line =>
    match line.splitOn ":" with
    | field :: value :: rest =>
        if field.trimAscii.toString.toLower == name.toLower then
          some (String.intercalate ":" (value :: rest)).trimAscii.toString
        else
          none
    | _ => none

/-- A request head rendered from a known-length body source carries exactly one
`Content-Length`, and its value is the source's declared length. A renderer that falls back to the
empty whole-body array would write `Content-Length: 0` for this POST. -/
def checkKnownLengthSourceHead : IO Bool := do
  match renderRequestHead knownLengthSourceRequest with
  | .error error => do
      reportFailure "the source-backed request renders a head"
        s!"renderRequestHead refused: {repr error}"
      pure false
  | .ok head => do
      let lengths := headFieldValues head "content-length"
      let encodings := headFieldValues head "transfer-encoding"
      let a ← checkEq
        "the source-backed request emits exactly one Content-Length field"
        1 lengths.length
      let b ←
        match lengths with
        | [declared] =>
            checkEq "the emitted Content-Length equals the source's declared length"
              (toString sourceDeclaredLength) declared
        | _ => do
            reportFailure "the emitted Content-Length equals the source's declared length"
              s!"expected one field carrying {sourceDeclaredLength}, got {repr lengths}"
            pure false
      let c ← checkTrue
        "a known-length source does not emit chunked framing"
        encodings.isEmpty
      pure (a && b && c)

/-- A caller's explicit `Content-Length` that disagrees with a known-length source is a typed
refusal, never a silently normalized field: the source's declared length is the framing the
renderer writes. The fixture source's pieces total 11 bytes while the caller says 0, so a renderer
that falls back to the empty legacy body would accept the caller's count instead of refusing it.
The expected result binds both operands to their intended sources: the caller's `0` and the
source's own derived declared length. -/
def checkExplicitContentLengthConflict : IO Bool := do
  match headersOf? #[("Content-Length", "0")] with
  | .error error => do
      reportFailure "the explicit Content-Length fixture is accepted"
        s!"the fixture header was refused: {repr error}"
      pure false
  | .ok headers => do
      let request : Request :=
        { method := .post
          url := { scheme := "http", host := "example.test", path := "/upload" }
          headers
          bodySource := some knownLengthSource }
      checkRenderRequestHead
        "a source-backed request with the caller's Content-Length 0 is refused with exactly mismatchedContentLength 0 at the source's derived length"
        request
        (.error (.mismatchedContentLength 0 sourceDeclaredLength))

/-- A request that names both nonempty whole-body bytes and a body source is refused by `start`
with exactly one typed failure action and no write action, and the source is not opened. The
fixture's two body operands are asserted nonempty, so the conflict is the request's rather than a
missing body's, and the failure detail is the request's own `bodyConflict?` description rather
than a retyped prose. The source's open callback flips a marker; the marker is asserted false
immediately after `start`, and a manual open of the same source afterwards is the positive control
that flips it true in this same run, so the no-open assertion cannot pass vacuously. -/
def checkConflictingBodyRequest : IO Bool := do
  let opened ← IO.mkRef false
  let body : ByteArray := ByteArray.mk #[0x41]
  let piece : ByteArray := ByteArray.mk #[0x41]
  let source : BodySource :=
    { length := some piece.size
      openReader := do
        opened.set true
        let cursor ← IO.mkRef (some piece)
        pure { next := do
          match ← cursor.get with
          | some bytes =>
            cursor.set none
            pure (.piece bytes)
          | none => pure .end } }
  let url : Url := { scheme := "http", host := "example.test", path := "/upload" }
  let request : Request :=
    { method := .post, url, body, bodySource := some source }
  let a ← checkTrue "the conflict fixture carries a nonempty whole body" (!body.isEmpty)
  let b ← checkTrue "the conflict fixture carries a body source"
    request.bodySource.isSome
  let started := start defaultLimits request
  let c ←
    match started.actions, Request.bodyConflict? request with
    | #[.fail (.invalidRequestBody detail)], some expected =>
        checkEq
          "start refuses a two-body request with exactly the typed invalidRequestBody action"
          expected detail
    | actions, conflict =>
        reportFailure
          "start refuses a two-body request with exactly the typed invalidRequestBody action"
          s!"expected exactly [.fail (.invalidRequestBody {reprStr conflict})], got {describeActions actions}"
        pure false
  let d ← checkEq "start refuses a two-body request before writing the head" 0
    (countRequestHeadWrites started.actions)
  let e ← checkEq "start refuses a two-body request before writing any request bytes" 0
    (requestWrites started.actions).size
  let touched ← opened.get
  let f ← checkTrue "start does not open the source of a two-body request" (!touched)
  let reader ← source.openReader
  let openedAfterControl ← opened.get
  let g ← checkTrue "opening the same source flips the marker (positive control)"
    openedAfterControl
  let first ← reader.next
  let second ← reader.next
  let h ← checkTrue "the same source's fresh reader yields the body byte"
    (first == .piece piece)
  let i ← checkTrue "the same source's fresh reader then yields end" (second == .end)
  let j ←
    match started.state.mode with
    | .failed (.invalidRequestBody detail) =>
        checkEq "start leaves the exchange failed with the request's own conflict detail"
          (Request.bodyConflict? request) (some detail)
    | other => do
        reportFailure
          "start leaves the exchange failed with the request's own conflict detail"
          s!"expected the invalidRequestBody failure, got mode {repr other}"
        pure false
  pure (a && b && c && d && e && f && g && h && i && j)

def checkEmptyBodyRequest : IO Bool := do
  match renderRequestHead emptyBodyRequest with
  | .error error => do
    reportFailure "the empty-body request renders successfully"
      s!"renderRequestHead refused: {repr error}"
    pure false
  | .ok head => do
    let started := start defaultLimits emptyBodyRequest
    let a ← checkActions
      "start emits one empty request-body action even when the body is empty"
      #[.writeRequestHead head, .writeRequestBody ByteArray.empty] started.actions
    let b ←
      match (started.actions.toList.drop 1).head? with
      | some (.writeRequestBody bytes) =>
        checkEqBytes "the empty request-body action carries no bytes" ByteArray.empty bytes
      | some other => do
        reportFailure "the second start action is the request body"
          s!"got {describeAction other}"
        pure false
      | none => do
        reportFailure "the second start action is the request body" "no second action"
        pure false
    pure (a && b)

def checkResponseActionOrder : IO Bool := do
  let some head ← expectResponse "response-order head" 200 #[("Content-Length", "3")]
    | pure false
  let (actions, _) := driveFrom (start defaultLimits getRequest).state
    [.received fixedResponse, .endOfInput]
  checkActions
    "the response head, each body chunk, the trailer section, and completion occur in that order"
    #[.responseHead head, .bodyChunk (utf8 "abc"), .trailers (#[] : Array Header), .complete]
    actions

def checkChunksFollowReceipts : IO Bool := do
  let some fixedHead ← expectResponse "fixed chunk-split head" 200 #[("Content-Length", "3")]
    | pure false
  let fixedState := (start defaultLimits getRequest).state
  let a ← checkActions
    "two fixed-body receipts yield two body chunks in receipt order, then trailers and completion"
    #[.responseHead fixedHead, .bodyChunk (utf8 "a"), .bodyChunk (utf8 "bc"),
      .trailers (#[] : Array Header), .complete]
    (driveFrom fixedState
      [.received (utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\na"),
       .received (utf8 "bc")]).1
  let some chunkedHead ← expectResponse "chunked chunk-split head" 200
      #[("Transfer-Encoding", "chunked")]
    | pure false
  let chunkedState := (start defaultLimits getRequest).state
  let b ← checkActions
    "a chunked body split across receipts yields its chunks in order, then trailers and completion"
    #[.responseHead chunkedHead, .bodyChunk (utf8 "he"), .bodyChunk (utf8 "llo"),
      .trailers (#[] : Array Header), .complete]
    (driveFrom chunkedState
      [.received (chunkedHeadBytes ++ utf8 "5\r\nhe"),
       .received (utf8 "llo\r\n0\r\n\r\n")]).1
  pure (a && b)

/-! ## Framing and completion paths -/

def checkFramingPaths : IO Bool := do
  let some fixedHead ← expectResponse "fixed response head" 200 #[("Content-Length", "3")]
    | pure false
  let a ← checkCompletedPath
    "a fixed Content-Length response delivers head, body, empty trailers, and completion"
    defaultLimits getRequest fixedResponse fixedHead (utf8 "abc") #[]

  let some chunkedHead ← expectResponse "chunked response head" 200
      #[("Transfer-Encoding", "chunked")]
    | pure false
  let some chunkedTrailers ← expectTrailers "chunked trailer fields" #[("X-Trailer", "yes")]
    | pure false
  let b ← checkCompletedPath
    "a chunked response delivers head, body, its trailer section, and completion"
    defaultLimits getRequest chunkedResponse chunkedHead (utf8 "hello") chunkedTrailers

  let some closeHead ← expectResponse "close-delimited response head" 200 #[]
    | pure false
  let c ← checkCloseDelimitedPath
    "a close-delimited body completes only when the peer's end of input arrives"
    defaultLimits getRequest closeDelimitedResponse closeHead (utf8 "body")

  let some noBody204Head ← expectResponse "204 response head" 204 #[]
    | pure false
  let d ← checkCompletedPath
    "a 204 response delivers no body and no body action"
    defaultLimits getRequest noBody204 noBody204Head ByteArray.empty #[]

  let some noBody304Head ← expectResponse "304 response head" 304 #[("Content-Length", "5")]
    | pure false
  let e ← checkCompletedPath
    "a 304 response delivers no body even when it announces a length"
    defaultLimits getRequest noBody304 noBody304Head ByteArray.empty #[]

  let some headResponseHead ← expectResponse "HEAD response head" 200 #[("Content-Length", "3")]
    | pure false
  let f ← checkCompletedPath
    "a HEAD response delivers no body even when it announces a length"
    defaultLimits headRequest headResponse headResponseHead ByteArray.empty #[]

  let some interimHead ← expectResponse "103-then-200 final head" 200 #[("Content-Length", "3")]
    | pure false
  let g ← checkCompletedPath
    "an interim 103 head is skipped and only the final 200 head is delivered"
    defaultLimits getRequest interimThenFinal interimHead (utf8 "xyz") #[]

  let some zeroHead ← expectResponse "zero-length response head" 200 #[("Content-Length", "0")]
    | pure false
  let h ← checkCompletedPath
    "a fixed body of length zero completes with no body action"
    defaultLimits getRequest zeroLengthResponse zeroHead ByteArray.empty #[]
  pure (a && b && c && d && e && f && g && h)

/-! ## A 101 upgrade switches at the head -/

/-- The clean switch: a `101` with neither framing field delivers its final head and then exactly
one terminal switch action whose payload is every byte already read after the head terminator. No
body chunk, trailer section, or normal completion follows, and the switched exchange emits nothing
on later input. The whole response arrives in one receipt, so the payload is bound to the bytes
after the terminator rather than to a later read. -/
def checkCleanSwitch : IO Bool := do
  let some switchHead ← expectResponse "101 switch head" 101
      #[("Upgrade", "websocket"), ("Connection", "Upgrade")]
    | pure false
  let started := start defaultLimits getRequest
  let a ← checkEq "start leaves the exchange receiving before the 101"
    Mode.receiving started.state.mode
  let (actions, final) := driveFrom started.state [.received switchResponse]
  let b ← checkActions
    "a clean 101 delivers its head then one switch carrying the exact already-read suffix"
    #[.responseHead switchHead, .switchProtocols switchPrefix] actions
  let c ← checkEq "a switched exchange ends in switched mode" Mode.switched final.mode
  let d ← checkNoBodyChunks "a clean 101 emits no body chunk" actions
  let e ← checkActions "a clean 101 emits no trailer section" #[]
    (actions.filter fun action =>
      match action with
      | .trailers _ => true
      | _ => false)
  let f ← checkActions "a clean 101 emits no normal completion" #[]
    (actions.filter fun action => action == .complete)
  let g ← checkEq "a switched exchange retains no delivered head"
    (none : Option ResponseHead) final.decoder.head?
  let h ← checkEqBytes "a switched exchange retains no response bytes"
    ByteArray.empty final.decoder.retainedHead
  let (laterActions, afterLater) := driveFrom final
    [.received (utf8 "later"), .endOfInput, .deadline, .cancel]
  let i ← checkActions "a switched exchange emits nothing on later input" #[] laterActions
  let j ← checkEq "later input leaves the switched mode unchanged" Mode.switched afterLater.mode

  -- The payload is the empty suffix when the receipt ends at the head terminator.
  let (emptyActions, emptyFinal) := driveFrom started.state [.received switchHeadBytes]
  let k ← checkActions
    "a clean 101 with no bytes after the head switches on the empty suffix"
    #[.responseHead switchHead, .switchProtocols ByteArray.empty] emptyActions
  let l ← checkEq "an empty-suffix switch ends in switched mode" Mode.switched emptyFinal.mode
  pure (a && b && c && d && e && f && g && h && i && j && k && l)

/-- A final `101` carrying `Content-Length`, `Transfer-Encoding`, or both is a protocol violation:
each fails with exactly the typed switch refusal, yields no head and no switch, and ends failed. A
non-101 response with the same malformed length is the control that the decoder's own
`invalidContentLength` refusal is unchanged. -/
def checkSwitchFramingRefusals : IO Bool := do
  let refusals : Array (String × ByteArray) :=
    #[("Content-Length", switchWithContentLengthBad),
      ("Transfer-Encoding", switchWithTransferEncoding),
      ("Content-Length and Transfer-Encoding", switchWithBothFramingFields)]
  let expected : Array Action := #[.fail (.wire .unsupportedProtocolSwitch)]
  let expectedMode := Mode.failed (.wire .unsupportedProtocolSwitch)
  let mut allRefused := true
  for entry in refusals do
    let label := entry.1
    let (actions, final) :=
      driveFrom (start defaultLimits getRequest).state [.received entry.2]
    let refusedActions ← checkActions
      s!"a 101 carrying {label} fails with exactly the typed switch refusal and no head or switch"
      expected actions
    let refusedMode ← checkEq
      s!"a 101 carrying {label} leaves the exchange failed with that refusal"
      expectedMode final.mode
    allRefused := (refusedActions && refusedMode) && allRefused
  let (controlActions, controlFinal) :=
    driveFrom (start defaultLimits getRequest).state [.received nonSwitchContentLengthBad]
  let expectedControl : Array Action := #[.fail (.wire (.invalidContentLength "bad"))]
  let controlOk ← checkActions
    "a non-101 response with Content-Length bad keeps the existing invalidContentLength refusal"
    expectedControl controlActions
  let controlMode ← checkEq
    "the non-101 invalid Content-Length failure leaves the exchange failed"
    (.failed (.wire (.invalidContentLength "bad"))) controlFinal.mode
  pure (allRefused && controlOk && controlMode)

/-! ## Every two-part byte cut -/

def checkAllSplits : IO Bool := do
  let some fixedHead ← expectResponse "fixed response head" 200 #[("Content-Length", "3")]
    | pure false
  let a ← checkEverySplit
    "fixed Content-Length response"
    defaultLimits getRequest fixedResponse fixedHead (utf8 "abc") #[]

  let some chunkedHead ← expectResponse "chunked response head" 200
      #[("Transfer-Encoding", "chunked")]
    | pure false
  let some chunkedTrailers ← expectTrailers "chunked trailer fields" #[("X-Trailer", "yes")]
    | pure false
  let b ← checkEverySplit
    "chunked response with a trailer section"
    defaultLimits getRequest chunkedResponse chunkedHead (utf8 "hello") chunkedTrailers

  let some closeHead ← expectResponse "close-delimited response head" 200 #[]
    | pure false
  let c ← checkCloseDelimitedEverySplit
    "close-delimited response completed at end of input"
    defaultLimits getRequest closeDelimitedResponse closeHead (utf8 "body")

  let some noBody204Head ← expectResponse "204 response head" 204 #[]
    | pure false
  let d ← checkEverySplit
    "no-body 204 response"
    defaultLimits getRequest noBody204 noBody204Head ByteArray.empty #[]

  let some noBody304Head ← expectResponse "304 response head" 304 #[("Content-Length", "5")]
    | pure false
  let e ← checkEverySplit
    "no-body 304 response"
    defaultLimits getRequest noBody304 noBody304Head ByteArray.empty #[]

  let some headResponseHead ← expectResponse "HEAD response head" 200 #[("Content-Length", "3")]
    | pure false
  let f ← checkEverySplit
    "HEAD response with an announced length"
    defaultLimits headRequest headResponse headResponseHead ByteArray.empty #[]

  let some interimHead ← expectResponse "103-then-200 final head" 200 #[("Content-Length", "3")]
    | pure false
  let g ← checkEverySplit
    "interim 103 head followed by the final 200 head"
    defaultLimits getRequest interimThenFinal interimHead (utf8 "xyz") #[]

  let some zeroHead ← expectResponse "zero-length response head" 200 #[("Content-Length", "0")]
    | pure false
  let h ← checkEverySplit
    "fixed body of length zero"
    defaultLimits getRequest zeroLengthResponse zeroHead ByteArray.empty #[]

  let some oneByteHead ← expectResponse "one-byte fixed response head" 200
      #[("Content-Length", "1")]
    | pure false
  let i ← checkEverySplit
    "fixed Content-Length response with a one-byte body"
    defaultLimits getRequest oneByteFixedResponse oneByteHead (utf8 "a") #[]
  pure (a && b && c && d && e && f && g && h && i)

/-! ## End of input and the abstract signals -/

def checkEofAndSignals : IO Bool := do
  let state := (start defaultLimits getRequest).state
  let a ← checkFailurePath
    "end of input before any response byte is headIncomplete"
    state [.endOfInput] #[.fail (.wire .headIncomplete)] (.failed (.wire .headIncomplete))
  let b ← checkFailurePath
    "end of input inside a response head is headIncomplete"
    state [.received (utf8 "HTTP/1.1 200 OK\r\nContent-Len"), .endOfInput]
    #[.fail (.wire .headIncomplete)] (.failed (.wire .headIncomplete))

  let some fixedHead ← expectResponse "short fixed-body head" 200 #[("Content-Length", "3")]
    | pure false
  let c ← checkFailurePath
    "end of input with two fixed-body bytes owed is bodyTooShort 2"
    state [.received (utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\na"), .endOfInput]
    #[.responseHead fixedHead, .bodyChunk (utf8 "a"), .fail (.wire (.bodyTooShort 2))]
    (.failed (.wire (.bodyTooShort 2)))

  let some chunkedHead ← expectResponse "chunked response head" 200
      #[("Transfer-Encoding", "chunked")]
    | pure false
  let d ← checkFailurePath
    "end of input inside chunk data is chunkIncomplete"
    state [.received (utf8 "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhel"),
           .endOfInput]
    #[.responseHead chunkedHead, .bodyChunk (utf8 "hel"), .fail (.wire .chunkIncomplete)]
    (.failed (.wire .chunkIncomplete))
  let e ← checkFailurePath
    "end of input inside the trailer section is chunkIncomplete"
    state [.received (utf8 "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX: y\r\n"),
           .endOfInput]
    #[.responseHead chunkedHead, .fail (.wire .chunkIncomplete)]
    (.failed (.wire .chunkIncomplete))

  let some closeHead ← expectResponse "close-delimited response head" 200 #[]
    | pure false
  let f ← checkCloseDelimitedPath
    "end of input completes a close-delimited body"
    defaultLimits getRequest closeDelimitedResponse closeHead (utf8 "body")

  let g ← checkFailurePath
    "a deadline before completion fails with deadlineExpired"
    state [.received (utf8 "HTTP/1.1 200 OK\r\n"), .deadline]
    #[.fail .deadlineExpired] (.failed .deadlineExpired)
  let h ← checkFailurePath
    "cancellation before completion fails with cancelled"
    state [.received (utf8 "HTTP/1.1 200 OK\r\n"), .cancel]
    #[.fail .cancelled] (.failed .cancelled)

  let (_, failedState) := driveFrom state [.endOfInput]
  let (laterActions, afterLater) := driveFrom failedState [.received (utf8 "x"), .deadline]
  let i ← checkActions "a failed exchange emits nothing on later input" #[] laterActions
  let j ← checkEq "the failed mode is unchanged by later input"
    (.failed (.wire .headIncomplete)) afterLater.mode
  pure (a && b && c && d && e && f && g && h && i && j)

/-! ## Truncated prefixes fail only at end of input -/

def checkTruncationEveryPrefix : IO Bool := do
  let some fixedHead ← expectResponse "truncation fixed response head" 200
      #[("Content-Length", "3")]
    | pure false
  let fixedFailure (k : Nat) : WireError :=
    if k < truncationFixedHead.size then
      .headIncomplete
    else
      .bodyTooShort (truncationFixedResponse.size - k)
  let a ← checkTruncation
    "every byte prefix of a complete fixed-length response fails only at end of input"
    defaultLimits getRequest truncationFixedResponse fixedHead truncationFixedBody
    (#[] : Array Header) fixedFailure

  let some chunkedHead ← expectResponse "truncation chunked response head" 200
      #[("Transfer-Encoding", "chunked")]
    | pure false
  let some chunkedTrailers ← expectTrailers "truncation chunked trailer fields"
      #[("X-Trailer", "yes")]
    | pure false
  let chunkedFailure (k : Nat) : WireError :=
    if k < chunkedHeadBytes.size then .headIncomplete else .chunkIncomplete
  let b ← checkTruncation
    "every byte prefix of a complete chunked response fails only at end of input"
    defaultLimits getRequest truncationChunkedResponse chunkedHead (utf8 "hello")
    chunkedTrailers chunkedFailure
  pure (a && b)

/-! ## A completed exchange absorbs later input -/

def checkPostCompletionAbsorption : IO Bool := do
  let some head ← expectResponse "one-byte fixed head" 200 #[("Content-Length", "1")]
    | pure false
  let state := (start defaultLimits getRequest).state
  let a ← checkCompletion
    "a fixed body of one byte delivers that body chunk before completion"
    state [.received oneByteFixedResponse] head (utf8 "a") #[]
  let (_, completed) := driveFrom state [.received oneByteFixedResponse]
  let trailing := step completed (.received (utf8 "zz"))
  let b ← checkActions
    "nonempty bytes after completion are typed trailingBytes with their count"
    #[.fail (.wire (.trailingBytes 2))] trailing.actions
  let c ← checkEq "the completed state stays complete after trailing bytes"
    Mode.complete trailing.state.mode
  let d ← checkNoBodyChunks "trailing bytes after completion emit no body chunk" trailing.actions
  let e ← checkActions "trailing bytes after completion do not repeat completion" #[]
    (trailing.actions.filter fun action => action == .complete)

  let absorbed (label : String) (input : Input) : IO Bool := do
    let next := step completed input
    let a ← checkActions (label ++ ": emits no action") #[] next.actions
    let b ← checkEq (label ++ ": stays complete") Mode.complete next.state.mode
    let c ← checkNoBodyChunks (label ++ ": emits no body chunk") next.actions
    let d ← checkActions (label ++ ": repeats no completion") #[]
      (next.actions.filter fun action => action == .complete)
    pure (a && b && c && d)
  let f ← absorbed "empty bytes after completion" (.received ByteArray.empty)
  let g ← absorbed "end of input after completion" .endOfInput
  let h ← absorbed "deadline after completion" .deadline
  let i ← absorbed "cancellation after completion" .cancel

  let one := step completed (.received (utf8 "q"))
  let j ← checkActions "a single later byte is trailingBytes 1" #[.fail (.wire (.trailingBytes 1))]
    one.actions
  pure (a && b && c && d && e && f && g && h && i && j)

/-! ## Retained-line and trailer bounds -/

def sixtyTwoA : String := String.ofList (List.replicate 62 'a')
def sixtyThreeA : String := String.ofList (List.replicate 63 'a')
def sixtyFourA : String := String.ofList (List.replicate 64 'a')

def tightLimits : Limits := { maxHeadBytes := 64, maxHeaderFields := 1 }

def checkBounds : IO Bool := do
  let state := (start tightLimits getRequest).state
  let some chunkedHead ← expectResponse "chunked head" 200 #[("Transfer-Encoding", "chunked")]
    | pure false
  let afterHead := step state (.received chunkedHeadBytes)
  let a ← checkActions "the chunked head is delivered before any trailer refusal"
    #[.responseHead chunkedHead] afterHead.actions
  let before := afterHead.state

  -- A completed parsed trailer field is 65 octets (`X`, the colon, and 63 value octets), over
  -- `maxHeadBytes` 64. The same transition also carries a completed chunk's body bytes, which must
  -- not be emitted once the trailer section is refused.
  let refused := step before (.received (utf8 s!"5\r\nhello\r\n0\r\nX: {sixtyThreeA}\r\n\r\n"))
  let b ← checkActions
    "a completed trailer field over maxHeadBytes fails with lineTooLarge 64"
    #[.fail (.wire (.lineTooLarge 64))] refused.actions
  let c ← checkNoBodyChunks "the trailer refusal emits no same-transition body chunk"
    refused.actions
  let d ← checkEq "the trailer refusal adopts no successor decoder phase"
    before.decoder.phase refused.state.decoder.phase
  let e ← checkEq "the trailer refusal commits no trailer field"
    before.decoder.trailers refused.state.decoder.trailers
  let f ← checkEqBytes "the trailer refusal adopts no retained decoder line"
    before.decoder.retainedHead refused.state.decoder.retainedHead
  let g ← checkEq "the trailer refusal leaves no delivered head"
    (none : Option ResponseHead) refused.state.decoder.head?

  let some goodTrailers ← expectTrailers "boundary-control trailers" #[("X", sixtyTwoA)]
    | pure false
  let h ← checkCompletedPath
    "a completed trailer field of exactly maxHeadBytes is accepted (positive control)"
    tightLimits getRequest
    (chunkedHeadBytes ++ utf8 s!"5\r\nhello\r\n0\r\nX: {sixtyTwoA}\r\n\r\n")
    chunkedHead (utf8 "hello") goodTrailers

  let i ← checkFailurePath
    "more trailer fields than maxHeaderFields fails with tooManyHeaderFields 1"
    before [.received (utf8 "5\r\nhello\r\n0\r\nX: a\r\nY: b\r\n\r\n")]
    #[.fail (.wire (.tooManyHeaderFields 1))] (.failed (.wire (.tooManyHeaderFields 1)))

  let j ← checkFailurePath
    "an unfinished chunk-size line over maxHeadBytes fails with lineTooLarge 64"
    before [.received (utf8 ("5" ++ sixtyFourA))]
    #[.fail (.wire (.lineTooLarge 64))] (.failed (.wire (.lineTooLarge 64)))

  let k ← checkFailurePath
    "an unfinished response head over maxHeadBytes fails with headTooLarge 64"
    state [.received (utf8 ("HTTP/1.1 200 OK\r\nX: " ++ sixtyFourA))]
    #[.fail (.wire (.headTooLarge 64))] (.failed (.wire (.headTooLarge 64)))
  pure (a && b && c && d && e && f && g && h && i && j && k)

/-! ## Response-head parser parity and precedence -/

/-- Compare two `Except WireError α` results, reporting an error/value shape mismatch rather than
failing a `BEq` comparison silently. -/
def checkExceptWire {α : Type} [BEq α] [Repr α] (label : String)
    (expected actual : Except WireError α) : IO Bool :=
  match expected, actual with
  | .error e, .error a => checkEq (label ++ ": error constructor and payload") e a
  | .ok v, .ok a => checkEq (label ++ ": parsed value") v a
  | .error e, .ok _ => do
      reportFailure label s!"expected error {repr e}, got a parsed value"
      pure false
  | .ok v, .error e => do
      reportFailure label s!"expected {repr v}, got error {repr e}"
      pure false

def checkParseResponseHead (label : String) (limits : Limits) (input : ByteArray)
    (expectedHead : ResponseHead) (expectedRest : ByteArray) : IO Bool :=
  match parseResponseHead limits input with
  | .ok (head, rest) => do
      let a ← checkEq (label ++ ": parsed head") expectedHead head
      let b ← checkEqBytes (label ++ ": exact remainder") expectedRest rest
      pure (a && b)
  | .error e => do
      reportFailure label s!"expected a parsed head, got error {repr e}"
      pure false

def checkParseResponseHeadError (label : String) (limits : Limits) (input : ByteArray)
    (expected : WireError) : IO Bool :=
  match parseResponseHead limits input with
  | .error e => checkEq (label ++ ": error constructor and payload") expected e
  | .ok _ => do
      reportFailure label s!"expected error {repr expected}, got a parsed head"
      pure false

def checkParseHeadBlock (label : String) (limits : Limits) (block : ByteArray)
    (expectedHead : ResponseHead) : IO Bool :=
  match parseHeadBlock limits block with
  | .ok head => checkEq (label ++ ": parsed head") expectedHead head
  | .error e => do
      reportFailure label s!"expected a parsed head, got error {repr e}"
      pure false

def checkParseHeadBlockError (label : String) (limits : Limits) (block : ByteArray)
    (expected : WireError) : IO Bool :=
  match parseHeadBlock limits block with
  | .error e => checkEq (label ++ ": error constructor and payload") expected e
  | .ok _ => do
      reportFailure label s!"expected error {repr expected}, got a parsed head"
      pure false

def checkScanComplete (label : String) (limits : Limits) (bytes : ByteArray)
    (expectedHead : ResponseHead) (expectedRest : ByteArray) : IO Bool :=
  match scanHead limits bytes with
  | .ok (.complete head rest) => do
      let a ← checkEq (label ++ ": parsed head") expectedHead head
      let b ← checkEqBytes (label ++ ": exact remainder") expectedRest rest
      pure (a && b)
  | .ok (.incomplete retained) => do
      reportFailure label
        s!"expected a complete head, got an incomplete head retaining {describeBytes retained}"
      pure false
  | .error e => do
      reportFailure label s!"expected a complete head, got error {repr e}"
      pure false

def checkScanIncomplete (label : String) (limits : Limits) (bytes : ByteArray)
    (expectedRetained : ByteArray) : IO Bool :=
  match scanHead limits bytes with
  | .ok (.incomplete retained) =>
      checkEqBytes (label ++ ": exact retained bytes") expectedRetained retained
  | .ok (.complete _ _) => do
      reportFailure label "expected an incomplete head, got a complete head"
      pure false
  | .error e => do
      reportFailure label s!"expected an incomplete head, got error {repr e}"
      pure false

def checkScanError (label : String) (limits : Limits) (bytes : ByteArray)
    (expected : WireError) : IO Bool :=
  match scanHead limits bytes with
  | .error e => checkEq (label ++ ": error constructor and payload") expected e
  | .ok _ => do
      reportFailure label s!"expected error {repr expected}, got a head progress result"
      pure false

/-- Parser-focused parity and precedence checks over public `Http.Wire` entry points. -/
def checkParserParity : IO Bool := do
  let mut ok := true
  let ctrl := String.singleton (Char.ofNat 1)

  -- Interim heads and 101 at the parser boundary: `scanHead`/`parseResponseHead` parse one head
  -- and do not skip interim heads or apply framing policy; `parseHeadBlock` parses 101 too.
  let some interimHead ← expectResponse "interim 103 head" 103 #[("Link", "</style.css>")]
    | pure false
  let interimBytes := utf8 "HTTP/1.1 103 Early Hints\r\nLink: </style.css>\r\n\r\n"
  let finalBytes := utf8 "HTTP/1.1 200 OK\r\n\r\n"
  ok := (← checkParseResponseHead "parseResponseHead returns the 103 interim head with exact remainder"
    defaultLimits (interimBytes ++ finalBytes) interimHead finalBytes) && ok
  ok := (← checkScanComplete "scanHead returns the 103 head complete with exact remainder"
    defaultLimits (interimBytes ++ finalBytes) interimHead finalBytes) && ok
  let some continueHead ← expectResponse "interim 100 head" 100 #[]
    | pure false
  ok := (← checkParseResponseHead "parseResponseHead returns the 100 interim head"
    defaultLimits (utf8 "HTTP/1.1 100 Continue\r\n\r\n") continueHead ByteArray.empty) && ok
  let some switchHead ← expectResponse "switch 101 head" 101
      #[("Upgrade", "websocket"), ("Connection", "Upgrade")]
    | pure false
  let switchBytes := utf8 "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
  ok := (← checkScanComplete "scanHead parses 101 as a complete head (framing refusal is elsewhere)"
    defaultLimits switchBytes switchHead ByteArray.empty) && ok
  ok := (← checkParseResponseHead "parseResponseHead returns the 101 head and exact prefetched remainder"
    defaultLimits (switchBytes ++ switchPrefix) switchHead switchPrefix) && ok
  ok := (← checkParseHeadBlock "parseHeadBlock parses a 101 head"
    defaultLimits switchBytes switchHead) && ok

  -- Error precedence: size cap, then bare LF, then field-count cap, then status, then fields.
  let oneFieldLimits : Limits := { defaultLimits with maxHeaderFields := 1 }
  let zeroFieldLimits : Limits := { defaultLimits with maxHeaderFields := 0 }
  ok := (← checkParseResponseHeadError "tooManyHeaderFields precedes malformed status"
    oneFieldLimits (utf8 "BAD\r\nA: b\r\nC: d\r\n\r\n") (.tooManyHeaderFields 1)) && ok
  ok := (← checkParseHeadBlockError "tooManyHeaderFields precedes field syntax errors"
    oneFieldLimits (utf8 "HTTP/1.1 200 OK\r\nBad\r\nB: 2\r\n\r\n") (.tooManyHeaderFields 1)) && ok
  ok := (← checkParseHeadBlockError "malformed status still wins after field count is allowed"
    oneFieldLimits (utf8 "BAD\r\nA: b\r\n\r\n")
      (.malformedStatusLine s!"the status line has no version separator: {reprStr "BAD"}")) && ok
  let tinyLimits : Limits := { defaultLimits with maxHeadBytes := 10 }
  let tinyBareLfComplete := utf8 "HTTP/1.1 200 OK\nX: y\r\n\r\n"
  ok := (← checkScanError "headTooLarge precedes bareLf in a complete head"
    tinyLimits tinyBareLfComplete (.headTooLarge 10)) && ok
  ok := (← checkParseResponseHeadError "parseResponseHead headTooLarge precedes bareLf"
    tinyLimits tinyBareLfComplete (.headTooLarge 10)) && ok
  let fiveLimits : Limits := { defaultLimits with maxHeadBytes := 5 }
  ok := (← checkScanError "headTooLarge precedes bareLf in an incomplete head"
    fiveLimits (utf8 "HTTP/1.1 200 OK\n") (.headTooLarge 5)) && ok
  ok := (← checkScanError "bareLf precedes malformed status in a complete head"
    defaultLimits (utf8 "BAD\nX: y\r\n\r\n") .bareLf) && ok
  ok := (← checkParseResponseHeadError "parseResponseHead bareLf precedes malformed status"
    defaultLimits (utf8 "BAD\nX: y\r\n\r\n") .bareLf) && ok

  -- Status-line parse order and payloads.
  ok := (← checkExceptWire "parseStatusLine no version separator"
    (.error (.malformedStatusLine s!"the status line has no version separator: {reprStr "X"}"))
    (parseStatusLine "X")) && ok
  ok := (← checkExceptWire "parseStatusLine missing separator after status code"
    (.error (.malformedStatusLine "the status line has no separator after the status code"))
    (parseStatusLine "HTTP/1.1 200")) && ok
  ok := (← checkExceptWire "parseStatusLine short status code beats missing separator"
    (.error (.invalidStatusCode "20")) (parseStatusLine "HTTP/1.1 20")) && ok
  ok := (← checkExceptWire "parseStatusLine short status code before separator"
    (.error (.invalidStatusCode "20")) (parseStatusLine "HTTP/1.1 20 ")) && ok
  ok := (← checkExceptWire "parseStatusLine four-digit status code"
    (.error (.invalidStatusCode "1000")) (parseStatusLine "HTTP/1.1 1000 OK")) && ok
  ok := (← checkExceptWire "parseStatusLine non-decimal status code"
    (.error (.invalidStatusCode "2a0")) (parseStatusLine "HTTP/1.1 2a0 OK")) && ok
  ok := (← checkExceptWire "parseStatusLine status range before missing separator"
    (.error (.statusOutOfRange 99)) (parseStatusLine "HTTP/1.1 099")) && ok
  ok := (← checkExceptWire "parseStatusLine status 999 is in range before missing separator"
    (.error (.malformedStatusLine "the status line has no separator after the status code"))
    (parseStatusLine "HTTP/1.1 999")) && ok
  ok := (← checkExceptWire "parseStatusLine status zero is out of range"
    (.error (.statusOutOfRange 0)) (parseStatusLine "HTTP/1.1 000 OK")) && ok
  ok := (← checkExceptWire "parseStatusLine invalid version token"
    (.error (.invalidVersion "HTTP/x")) (parseStatusLine "HTTP/x 200 OK")) && ok
  let reasonLine := "HTTP/1.1 200 OK" ++ ctrl
  ok := (← checkExceptWire "parseStatusLine reason phrase control byte"
    (.error (.malformedStatusLine
      s!"the reason phrase carries a control character: {reprStr reasonLine}"))
    (parseStatusLine reasonLine)) && ok
  ok := (← checkExceptWire "parseStatusLine HTTP/1.1 version and status"
    (.ok (Version.http11, { code := 200 })) (parseStatusLine "HTTP/1.1 200 OK")) && ok
  ok := (← checkExceptWire "parseStatusLine HTTP/1.0 version"
    (.ok ({ major := 1, minor := some 0 }, { code := 404 }))
    (parseStatusLine "HTTP/1.0 404 Not Found")) && ok
  ok := (← checkExceptWire "parseStatusLine textual HTTP/2 version"
    (.ok ({ major := 2, minor := none }, { code := 204 }))
    (parseStatusLine "HTTP/2 204 No Content")) && ok
  ok := (← checkParseHeadBlockError "status-line version bytes not UTF-8"
    defaultLimits (utf8 "HTTP/" ++ ByteArray.mk #[0xFF] ++ utf8 " 200 OK\r\n\r\n")
    (.malformedStatusLine "the status-line version token is not UTF-8")) && ok

  -- Structural head errors.
  ok := (← checkParseHeadBlockError "parseHeadBlock shorter than CRLFCRLF"
    defaultLimits (utf8 "\r\n")
    (.malformedHead "a response head is shorter than its terminating CRLFCRLF")) && ok
  ok := (← checkParseHeadBlockError "parseHeadBlock missing terminating CRLFCRLF"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\n")
    (.malformedHead "a response head does not end with CRLFCRLF")) && ok

  -- Field-line parse order and payloads.
  ok := (← checkExceptWire "parseHeaderLine empty line"
    (.error (.malformedFieldLine "an empty line inside the response head"))
    (parseHeaderLine "")) && ok
  ok := (← checkExceptWire "parseHeaderLine obs-fold before missing colon"
    (.error .obsFold) (parseHeaderLine " folded")) && ok
  ok := (← checkExceptWire "parseHeaderLine missing colon"
    (.error (.malformedFieldLine s!"a field line has no colon: {reprStr "NoColon"}"))
    (parseHeaderLine "NoColon")) && ok
  ok := (← checkExceptWire "parseHeaderLine empty name"
    (.error (.malformedFieldLine s!"a field line has an empty name: {reprStr ": value"}"))
    (parseHeaderLine ": value")) && ok
  ok := (← checkExceptWire "parseHeaderLine non-token name before value control"
    (.error (.malformedFieldLine s!"a field name is not a token: {reprStr "Bad Name"}"))
    (parseHeaderLine ("Bad Name: " ++ ctrl))) && ok
  let controlLine := "X: a" ++ ctrl ++ "b"
  ok := (← checkExceptWire "parseHeaderLine control in value"
    (.error (.malformedFieldLine
      s!"a field value carries a control character: {reprStr controlLine}"))
    (parseHeaderLine controlLine)) && ok
  ok := (← checkParseHeadBlockError "first malformed field line wins over later folded line"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nBad\r\n Fold\r\n\r\n")
    (.malformedFieldLine s!"a field line has no colon: {reprStr "Bad"}")) && ok
  ok := (← checkParseHeadBlockError "later obs-fold field line is refused"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX: y\r\n folded\r\n\r\n") .obsFold) && ok
  ok := (← checkParseHeadBlockError "malformed status wins over malformed field line"
    defaultLimits (utf8 "BAD\r\nX: " ++ ByteArray.mk #[0x01] ++ utf8 "\r\n\r\n")
    (.malformedStatusLine s!"the status line has no version separator: {reprStr "BAD"}")) && ok
  ok := (← checkParseHeadBlockError "non-UTF-8 field name diagnostic uses decimal octets"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX" ++ ByteArray.mk #[0xFF] ++ utf8 ": v\r\n\r\n")
    (.malformedFieldLine s!"a field name is not a token: {reprStr "88 255"}")) && ok

  -- Bare LF, CR-only input, incomplete heads, and exact retained/remainder bytes.
  ok := (← checkScanError "scanHead bareLf in an incomplete input"
    defaultLimits (utf8 "HTTP/1.1 200 OK\n") .bareLf) && ok
  ok := (← checkScanError "scanHead bareLf in a complete head"
    defaultLimits (utf8 "HTTP/1.1 200 OK\nX: y\r\n\r\n") .bareLf) && ok
  let crOnly := utf8 "HTTP/1.1 200 OK\rX: y\r\r"
  ok := (← checkScanIncomplete "CR-only bytes without LF remain an incomplete head"
    defaultLimits crOnly crOnly) && ok
  ok := (← checkParseResponseHeadError "parseResponseHead CR-only bytes are headIncomplete"
    defaultLimits crOnly .headIncomplete) && ok
  let incompleteHead := utf8 "HTTP/1.1 200 OK\r\nX: y"
  ok := (← checkScanIncomplete "incomplete head retains exact bytes"
    defaultLimits incompleteHead incompleteHead) && ok
  ok := (← checkParseResponseHeadError "parseResponseHead reports an incomplete head"
    defaultLimits incompleteHead .headIncomplete) && ok
  ok := (← checkParseHeadBlockError "bare CR inside a field line is a control octet"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX: y\rZ: w\r\n\r\n")
    (.malformedFieldLine
      s!"a field value carries a control character: {reprStr ("X: y\rZ: w")}")) && ok
  let headPrefix := utf8 "HTTP/1.1 200 OK\r\nContent-"
  match Decoder.step defaultLimits DecoderState.initial headPrefix with
  | .needMore next =>
      ok := (← checkEqBytes "decoder step on an incomplete head retains exact prefix bytes"
        headPrefix next.retainedHead) && ok
  | _ => do
      reportFailure "decoder incomplete-head retention"
        "expected .needMore for a prefix with no terminating CRLFCRLF"
      ok := false

  -- Header limits at their exact boundaries.
  let fieldlessHead := utf8 "HTTP/1.1 200 OK\r\n\r\n"
  let some fieldlessParsed ← expectResponse "fieldless head" 200 #[]
    | pure false
  ok := (← checkParseResponseHead "maxHeadBytes equal to head size accepts the complete head"
    { defaultLimits with maxHeadBytes := fieldlessHead.size }
    fieldlessHead fieldlessParsed ByteArray.empty) && ok
  ok := (← checkParseResponseHeadError "maxHeadBytes one below head size refuses the head"
    { defaultLimits with maxHeadBytes := fieldlessHead.size - 1 }
    fieldlessHead (.headTooLarge (fieldlessHead.size - 1))) && ok
  let suffix := utf8 "tail"
  ok := (← checkParseResponseHead "maxHeadBytes bounds the head, not the bytes after it"
    { defaultLimits with maxHeadBytes := fieldlessHead.size }
    (fieldlessHead ++ suffix) fieldlessParsed suffix) && ok
  let incompleteWithin := utf8 "HTTP/1.1 200 OK\r\nX: a"
  ok := (← checkScanIncomplete "maxHeadBytes equal to an incomplete input retains it"
    { defaultLimits with maxHeadBytes := incompleteWithin.size }
    incompleteWithin incompleteWithin) && ok
  ok := (← checkScanError "maxHeadBytes one below an incomplete input refuses it"
    { defaultLimits with maxHeadBytes := incompleteWithin.size - 1 }
    incompleteWithin (.headTooLarge (incompleteWithin.size - 1))) && ok
  let oneFieldHead := utf8 "HTTP/1.1 200 OK\r\nX: y\r\n\r\n"
  let some oneFieldParsed ← expectResponse "one-field head" 200 #[("X", "y")]
    | pure false
  ok := (← checkParseResponseHead "maxHeaderFields zero accepts a fieldless head"
    zeroFieldLimits fieldlessHead fieldlessParsed ByteArray.empty) && ok
  ok := (← checkParseResponseHeadError "maxHeaderFields zero refuses one field"
    zeroFieldLimits oneFieldHead (.tooManyHeaderFields 0)) && ok
  ok := (← checkParseResponseHead "maxHeaderFields one accepts one field"
    oneFieldLimits oneFieldHead oneFieldParsed ByteArray.empty) && ok
  ok := (← checkParseResponseHeadError "maxHeaderFields one refuses two fields"
    oneFieldLimits (utf8 "HTTP/1.1 200 OK\r\nA: 1\r\nB: 2\r\n\r\n")
    (.tooManyHeaderFields 1)) && ok

  -- Obs-text carrier, ASCII values, trimming, and obs-fold refusal through head parsing.
  let raw80 := String.singleton (Char.ofNat 0x80)
  let some raw80Head ← expectResponse "raw 0x80 header" 200 #[("X-Raw", raw80)]
    | pure false
  let raw80Input := utf8 "HTTP/1.1 200 OK\r\nX-Raw: " ++ ByteArray.mk #[0x80] ++ utf8 "\r\n\r\n"
  ok := (← checkParseResponseHead "raw obs-text octet 0x80 stays U+0080 in the header value"
    defaultLimits raw80Input raw80Head ByteArray.empty) && ok
  let utf8Carrier := String.ofList [Char.ofNat 0xC3, Char.ofNat 0xA9]
  let some utf8Head ← expectResponse "raw UTF-8 bytes header" 200 #[("X-Utf8", utf8Carrier)]
    | pure false
  let utf8Input := utf8 "HTTP/1.1 200 OK\r\nX-Utf8: " ++ ByteArray.mk #[0xC3, 0xA9] ++ utf8 "\r\n\r\n"
  ok := (← checkParseResponseHead "obs-text bytes stay one carrier character per octet"
    defaultLimits utf8Input utf8Head ByteArray.empty) && ok
  let some trimmedHead ← expectResponse "trimmed header" 200 #[("X-Trim", "value")]
    | pure false
  ok := (← checkParseResponseHead "field value trims SP and HTAB at both edges"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX-Trim: \t  value \t \r\n\r\n")
    trimmedHead ByteArray.empty) && ok
  let some emptyValueHead ← expectResponse "whitespace-only value header" 200 #[("X-Ws", "")]
    | pure false
  ok := (← checkParseResponseHead "whitespace-only field value trims to empty"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX-Ws: \t \r\n\r\n")
    emptyValueHead ByteArray.empty) && ok
  let edgeLine := "X-Bad: \t" ++ ctrl ++ " "
  ok := (← checkParseResponseHeadError "control octet at a value edge is not trimmed away"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\n" ++ utf8 edgeLine ++ utf8 "\r\n\r\n")
    (.malformedFieldLine
      s!"a field value carries a control character: {reprStr edgeLine}")) && ok

  -- parseResponseHead remainder/parity and parseStatusLine/parseHeaderLine parity.
  let some simpleHead ← expectResponse "simple parity head" 200 #[("X-Test", "value")]
    | pure false
  let bodySuffix := ByteArray.mk #[0x00, 0x80, 0xFF]
  ok := (← checkParseResponseHead "parseResponseHead returns exact non-UTF-8 remainder"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX-Test: value\r\n\r\n" ++ bodySuffix)
    simpleHead bodySuffix) && ok
  ok := (← checkParseHeadBlock "parseHeadBlock equals parseResponseHead's head"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX-Test: value\r\n\r\n") simpleHead) && ok
  let statusBlock := utf8 "HTTP/1.1 200 OK\r\nX-Test: value\r\n\r\n"
  match parseHeadBlock defaultLimits statusBlock, parseStatusLine "HTTP/1.1 200 OK",
      parseHeaderLine "X-Test: value" with
  | .ok head, statusResult, headerResult =>
      ok := (← checkExceptWire "parseStatusLine matches parseHeadBlock's status line"
        (.ok (head.version, head.status)) statusResult) && ok
      match head.headers.toList with
      | header :: _ =>
          ok := (← checkExceptWire "parseHeaderLine matches parseHeadBlock's field line"
            (.ok header) headerResult) && ok
      | [] => do
          reportFailure "parseHeaderLine parity" "parseHeadBlock returned no headers"
          ok := false
  | .error e, _, _ => do
      reportFailure "parser parity fixture" s!"parseHeadBlock refused the fixture: {repr e}"
      ok := false
  pure ok

/-! ## Engine/decoder head-resolution parity and precedence -/

def checkEngineWireError (label : String) (limits : Limits) (input : ByteArray)
    (expected : WireError) : IO Bool := do
  let (actions, final) := driveFrom (start limits getRequest).state [.received input]
  let a ← checkActions label #[.fail (.wire expected)] actions
  let b ← checkEq (label ++ " - failed mode") (.failed (.wire expected)) final.mode
  pure (a && b)

def checkTwoPartSplitActions (label : String) (limits : Limits) (input : ByteArray)
    (expectedActions : Array Action) (expectedMode : Mode) : IO Bool := do
  let state := (start limits getRequest).state
  let mut allOk := true
  for k in List.range (input.size + 1) do
    let (firstActions, firstState) := driveFrom state [.received (input.extract 0 k)]
    let (secondActions, final) := driveFrom firstState [.received (input.extract k input.size)]
    let total := firstActions ++ secondActions
    if total != expectedActions then
      allOk := false
      reportFailure s!"{label}: two-part split at {k} does not yield the expected actions"
        s!"expected {describeActions expectedActions}, got {describeActions total}"
    else if final.mode != expectedMode then
      allOk := false
      reportFailure s!"{label}: two-part split at {k} does not end in the expected mode"
        s!"expected {repr expectedMode}, got {repr final.mode}"
  if allOk then
    IO.println s!"PASS {label}: all {input.size + 1} two-part splits match"
  else
    IO.println s!"FAIL {label}: at least one two-part split diverged"
  pure allOk

def checkHeadResolutionEngine : IO Bool := do
  let mut ok := true
  let some head200two ← expectResponse "200 two-byte head" 200 #[("Content-Length", "2")]
    | pure false
  let some head101Clean ← expectResponse "clean 101 head" 101
      #[("Upgrade", "websocket"), ("Connection", "Upgrade")]
    | pure false

  let continueBytes := utf8 "HTTP/1.1 100 Continue\r\n\r\n"
  let earlyHintsBytes := utf8 "HTTP/1.1 103 Early Hints\r\nLink: </style.css>\r\n\r\n"
  let final200Bytes := utf8 "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"

  -- 100/103 interim heads are validated and skipped before the final head, across every split.
  let interim200 := continueBytes ++ final200Bytes
  ok := (← checkEverySplit "interim 100 head followed by the final 200 head"
    defaultLimits getRequest interim200 head200two (utf8 "hi") #[]) && ok
  let hints200 := earlyHintsBytes ++ final200Bytes
  ok := (← checkEverySplit "interim 103 head followed by the final 200 head"
    defaultLimits getRequest hints200 head200two (utf8 "hi") #[]) && ok

  -- Clean 101: every two-part split of the head, and exact prefetched bytes in one receipt.
  let switchHeadActions : Array Action :=
    #[.responseHead head101Clean, .switchProtocols ByteArray.empty]
  ok := (← checkTwoPartSplitActions "clean 101 head"
    defaultLimits switchHeadBytes switchHeadActions .switched) && ok
  let interimSwitchHead := continueBytes ++ switchHeadBytes
  ok := (← checkTwoPartSplitActions "valid 100 head then clean 101 head"
    defaultLimits interimSwitchHead switchHeadActions .switched) && ok
  let switchActions : Array Action :=
    #[.responseHead head101Clean, .switchProtocols switchPrefix]
  let (cleanActions, cleanFinal) :=
    driveFrom (start defaultLimits getRequest).state [.received (switchHeadBytes ++ switchPrefix)]
  ok := (← checkActions "clean 101 delivers its head then the exact prefetched suffix"
    switchActions cleanActions) && ok
  ok := (← checkEq "clean 101 with prefetched suffix ends switched" Mode.switched
    cleanFinal.mode) && ok
  let (interimSwitchActions, interimSwitchFinal) :=
    driveFrom (start defaultLimits getRequest).state
      [.received (continueBytes ++ switchHeadBytes ++ switchPrefix)]
  ok := (← checkActions
    "valid 100 then clean 101 delivers its head then the exact prefetched suffix"
    switchActions interimSwitchActions) && ok
  ok := (← checkEq "valid 100 then clean 101 with prefetched suffix ends switched" Mode.switched
    interimSwitchFinal.mode) && ok

  -- 101 switch policy versus head syntax and interim framing validation.
  ok := (← checkEngineWireError "101 with malformed Content-Length is refused unsupportedProtocolSwitch"
    defaultLimits switchWithContentLengthBad .unsupportedProtocolSwitch) && ok
  let malformed101 := utf8 "HTTP/1.1 101 Switching Protocols\r\nBad\r\n\r\n"
  ok := (← checkEngineWireError "syntactically malformed 101 reports its head syntax error"
    defaultLimits malformed101
    (.malformedFieldLine s!"a field line has no colon: {reprStr "Bad"}")) && ok
  let malformedInterimThen101 := continueBytes ++ malformed101
  ok := (← checkEngineWireError "malformed interim head before 101 reports the interim syntax error"
    defaultLimits malformedInterimThen101
    (.malformedFieldLine s!"a field line has no colon: {reprStr "Bad"}")) && ok
  let badInterimFramingThen101 :=
    utf8 "HTTP/1.1 100 Continue\r\nContent-Length: bad\r\n\r\n" ++ switchHeadBytes
  ok := (← checkEngineWireError "interim head with invalid framing before 101 reports the framing error"
    defaultLimits badInterimFramingThen101 (.invalidContentLength "bad")) && ok
  ok := (← checkEngineWireError "non-101 invalid Content-Length keeps invalidContentLength"
    defaultLimits nonSwitchContentLengthBad (.invalidContentLength "bad")) && ok

  -- Error precedence through Engine head resolution.
  ok := (← checkEngineWireError "engine headTooLarge precedes bareLf"
    { defaultLimits with maxHeadBytes := 10 }
    (utf8 "HTTP/1.1 200 OK\nX: y\r\n\r\n") (.headTooLarge 10)) && ok
  ok := (← checkEngineWireError "engine bareLf precedes malformed status"
    defaultLimits (utf8 "BAD\nX: y\r\n\r\n") .bareLf) && ok
  ok := (← checkEngineWireError "engine tooManyHeaderFields precedes malformed status"
    { defaultLimits with maxHeaderFields := 1 }
    (utf8 "BAD\r\nA: b\r\nC: d\r\n\r\n") (.tooManyHeaderFields 1)) && ok
  ok := (← checkEngineWireError "engine malformed status precedes malformed field line"
    defaultLimits (utf8 "BAD\r\nX: " ++ ByteArray.mk #[0x01] ++ utf8 "\r\n\r\n")
    (.malformedStatusLine s!"the status line has no version separator: {reprStr "BAD"}")) && ok
  ok := (← checkEngineWireError "engine first field-line error precedes later folded line"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nBad\r\n Fold\r\n\r\n")
    (.malformedFieldLine s!"a field line has no colon: {reprStr "Bad"}")) && ok

  -- Incomplete final tail after an interim head is retained exactly, through engine and decoder.
  let interimTail := utf8 "HTTP/1.1 200 OK\r\nContent-"
  let interimPrefix := continueBytes ++ interimTail
  let (prefixActions, prefixState) :=
    driveFrom (start defaultLimits getRequest).state [.received interimPrefix]
  ok := (← checkActions "incomplete final head after interim emits no action" #[]
    prefixActions) && ok
  ok := (← checkEq "incomplete final head after interim stays receiving"
    Mode.receiving prefixState.mode) && ok
  ok := (← checkEqBytes "engine retains only the final head's exact incomplete tail"
    interimTail prefixState.decoder.retainedHead) && ok
  ok := (← checkEq "engine incomplete final head stays in the head phase"
    DecoderPhase.head prefixState.decoder.phase) && ok
  match Decoder.step defaultLimits DecoderState.initial interimPrefix with
  | .needMore next =>
      ok := (← checkEqBytes "decoder retains only the final head's exact incomplete tail"
        interimTail next.retainedHead) && ok
      ok := (← checkEq "decoder incomplete final head stays in the head phase"
        DecoderPhase.head next.phase) && ok
  | _ => do
      reportFailure "decoder incomplete final tail after interim"
        "expected .needMore for an unfinished final head after an interim head"
      ok := false
  pure ok

end EngineCheck

open EngineCheck

/-! ## Public signatures the checks rest on -/

#check @Http.Engine.start
#check @Http.Engine.step
#check Http.Engine.Action
#check Http.Engine.Input
#check Http.Engine.Failure
#check Http.Engine.State
#check Http.Engine.Transition
#check @Http.Engine.requestWrites
#check @Http.Engine.bodyChunks
#check @Http.Engine.noBodyAfterComplete
#check @Http.Engine.fieldOctets
#check @Http.Engine.retainedOctets
#check @Http.Engine.retainedStateWithin
#check @Http.Engine.no_body_bytes_after_completion
#check @Http.Engine.request_bytes_emitted_once
#check @Http.Engine.retained_state_is_bounded
#check @Http.Engine.terminal_input_classification

/-! ## Axiom reports for the kernel-checked exchange invariants -/

#print axioms Http.Engine.no_body_bytes_after_completion
#print axioms Http.Engine.request_bytes_emitted_once
#print axioms Http.Engine.retained_state_is_bounded
#print axioms Http.Engine.terminal_input_classification

/-- A computable equality for `Except` results, so a concrete renderer result can be
kernel-decided. -/
private instance exceptDecidableEq {ε α : Type} [DecidableEq ε] [DecidableEq α] :
    DecidableEq (Except ε α) :=
  fun a b =>
    match a, b with
    | .error x, .error y =>
        if h : x = y then isTrue (by rw [h]) else isFalse (by intro he; cases he; exact h rfl)
    | .error _, .ok _ => isFalse (by intro he; cases he)
    | .ok x, .ok y =>
        if h : x = y then isTrue (by rw [h]) else isFalse (by intro he; cases he; exact h rfl)
    | .ok _, .error _ => isFalse (by intro he; cases he)

/-! ## Kernel-checked concrete instances of the exchange invariants -/

example :
  let completed : State :=
    { limits := defaultLimits
      decoder := DecoderState.terminal
      mode := .complete }
  let input : Input := .received (ByteArray.mk #[0x71])
  noBodyAfterComplete (step completed input).actions.toList = true ∧
  (step completed input).actions = #[.fail (.wire (.trailingBytes 1))] ∧
  (step completed input).state.mode = .complete ∧
  bodyChunks (step completed input).actions = #[] := by
  dsimp only
  let completed : State :=
    { limits := defaultLimits, decoder := DecoderState.terminal, mode := .complete }
  let input : Input := .received (ByteArray.mk #[0x71])
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact (no_body_bytes_after_completion completed input).1
  · with_unfolding_all rfl
  · exact ((no_body_bytes_after_completion completed input).2 rfl).1
  · exact ((no_body_bytes_after_completion completed input).2 rfl).2

example :
  Http.Wire.renderRequestHead postRequest =
    .ok (utf8 "POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 1\r\nConnection: close\r\n\r\n") ∧
  requestWrites (start defaultLimits postRequest).actions =
    #[.writeRequestHead
        (utf8 "POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 1\r\nConnection: close\r\n\r\n"),
      .writeRequestBody postRequest.body] := by
  refine ⟨?_, ?_⟩
  · decide +kernel
  · have hhead :
        Http.Wire.renderRequestHead postRequest =
          .ok (utf8 "POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 1\r\nConnection: close\r\n\r\n") := by
      decide +kernel
    have hsource : postRequest.bodySource = none := rfl
    simp [start, requestWrites, hhead, hsource, Request.bodyConflict?, requestBodyAction]

example :
  let initial := (start tightLimits postRequest).state
  let afterDeadline := step initial .deadline
  retainedStateWithin tightLimits initial ∧
  retainedStateWithin tightLimits afterDeadline.state ∧
  initial.mode = .receiving ∧
  afterDeadline.actions = #[.fail .deadlineExpired] := by
  dsimp only
  have hhead :
      Http.Wire.renderRequestHead postRequest =
        .ok (utf8 "POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 1\r\nConnection: close\r\n\r\n") := by
    decide +kernel
  have hsource : postRequest.bodySource = none := rfl
  have hinitial : retainedStateWithin tightLimits (start tightLimits postRequest).state := by
    simp [start, hhead, hsource, Request.bodyConflict?, requestBodyAction,
      retainedStateWithin, retainedOctets, DecoderState.initialFor]
  refine ⟨hinitial, ?_, ?_, ?_⟩
  · exact (retained_state_is_bounded tightLimits postRequest).2 _ .deadline hinitial
  · decide +kernel
  · with_unfolding_all rfl

example :
  let initial := (start defaultLimits postRequest).state
  let eof := step initial .endOfInput
  let completed : State :=
    { limits := defaultLimits
      decoder := DecoderState.terminal
      mode := .complete }
  let later := step completed (.received (ByteArray.mk #[0x71]))
  initial.mode = .receiving ∧
  initial.decoder.phase = .head ∧
  eof.actions = #[.fail (.wire .headIncomplete)] ∧
  eof.state.mode = .failed (.wire .headIncomplete) ∧
  completed.mode = .complete ∧
  later.actions = #[.fail (.wire (.trailingBytes 1))] ∧
  later.state.mode = .complete ∧
  bodyChunks later.actions = #[] := by
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · decide +kernel
  · decide +kernel
  · with_unfolding_all rfl
  · decide +kernel
  · with_unfolding_all rfl
  · with_unfolding_all rfl
  · with_unfolding_all rfl
  · with_unfolding_all rfl

/-! ## Request-head accessors

Actor: a Lean HTTP client (a request caller) that constructs a `Url` and a `Request` and obtains
request-head values through the public `Http.Wire` boundary — `requestAuthority`,
`requestTarget`, and `renderRequestHead`. Each check compares what those public entry points
return for one URL with the `Host` value and request-line target the rendered head carries for
the same URL, and compares the complete head with its expected bytes. -/

/-- The target token of a rendered request head's first line, taken from the
`METHOD SP target SP HTTP-version` form. `none` means the bytes carry no such line. -/
def requestLineTarget? (head : ByteArray) : Option String :=
  let text := String.fromUTF8? head |>.getD ""
  match text.splitOn "\r\n" with
  | line :: _ =>
      match line.splitOn " " with
      | [_method, target, _version] => some target
      | _ => none
  | [] => none

/-- Check one URL as a Lean HTTP client's request caller sees it through the public `Http.Wire`
request-head boundary: `renderRequestHead` renders the `Request` the caller built, the
`requestAuthority` accessor equals the sole `Host` value in that head, the `requestTarget`
accessor equals the target token of that head's request line, and each accessor and the complete
rendered head carry the expected value. -/
def checkRequestHeadAccessorsFor (label : String) (url : Url)
    (expectedAuthority expectedTarget expectedHead : String) : IO Bool := do
  let request : Request := { method := .get, url }
  match renderRequestHead request with
  | .error error => do
      reportFailure s!"{label}: the request renders a head"
        s!"renderRequestHead refused: {repr error}"
      pure false
  | .ok head => do
      let hostValues := headFieldValues head "host"
      let parsedTarget := requestLineTarget? head
      let a ← checkEqBytes s!"{label}: the rendered head carries the exact expected bytes"
        (utf8 expectedHead) head
      let b ← checkEq s!"{label}: the authority accessor equals the rendered Host value"
        [requestAuthority url] hostValues
      let c ← checkEq s!"{label}: the target accessor equals the rendered request-line target"
        (some (requestTarget url)) parsedTarget
      let d ← checkEq s!"{label}: the authority accessor carries the expected value"
        expectedAuthority (requestAuthority url)
      let e ← checkEq s!"{label}: the target accessor carries the expected value"
        expectedTarget (requestTarget url)
      pure (a && b && c && d && e)

/-- A request head a Lean HTTP client renders: its `Host` and request-line target equal the
public `Http.Wire` `requestAuthority` and `requestTarget` values for a bracketed IPv6 authority
with an empty path and a present-but-empty raw query, and for a plain host with a path and a raw
query that itself carries a `?`. -/

def checkRequestHeadAccessors : IO Bool := do
  let ipv6 : Url :=
    { scheme := "http"
      host := "2001:db8::1"
      port := some 80
      path := ""
      query := .raw "" }
  let a ← checkRequestHeadAccessorsFor "bracketed IPv6 request with an empty path" ipv6
    "[2001:db8::1]:80"
    "/?"
    "GET /? HTTP/1.1\r\nHost: [2001:db8::1]:80\r\nConnection: close\r\n\r\n"
  let plain : Url :=
    { scheme := "http"
      host := "example.test"
      path := "/p"
      query := .raw "x?y" }
  let b ← checkRequestHeadAccessorsFor "plain-host request with a raw query" plain
    "example.test"
    "/p?x?y"
    "GET /p?x?y HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n"
  pure (a && b)

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkRequestWrites) && allOk
  allOk := (← checkUpgradeRendering) && allOk
  allOk := (← checkKnownLengthSourceHead) && allOk
  allOk := (← checkExplicitContentLengthConflict) && allOk
  allOk := (← checkConflictingBodyRequest) && allOk
  allOk := (← checkEmptyBodyRequest) && allOk
  allOk := (← checkResponseActionOrder) && allOk
  allOk := (← checkChunksFollowReceipts) && allOk
  allOk := (← checkFramingPaths) && allOk
  allOk := (← checkCleanSwitch) && allOk
  allOk := (← checkSwitchFramingRefusals) && allOk
  allOk := (← checkAllSplits) && allOk
  allOk := (← checkEofAndSignals) && allOk
  allOk := (← checkTruncationEveryPrefix) && allOk
  allOk := (← checkPostCompletionAbsorption) && allOk
  allOk := (← checkBounds) && allOk
  allOk := (← checkRequestHeadAccessors) && allOk
  allOk := (← checkParserParity) && allOk
  allOk := (← checkHeadResolutionEngine) && allOk
  if allOk then
    IO.println "engine check: all assertions passed"
  else
    throw (IO.userError "engine check: at least one assertion failed")

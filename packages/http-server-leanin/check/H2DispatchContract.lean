/-
  H2D: `serveH2CarrierGroupPinnedStreaming`'s dispatch selection — the inline and mailbox arms serve the same fixed body,
  the inline arm runs without a per-stream mailbox (owner-lane serialization), the inline arm
  delivers a multi-piece request body in full, and its pre-response failure policy is unchanged.

  Actor: a check-owned raw-HTTP/2 loopback client driving the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming`
  route in-process, with check-owned handlers, gates, signals, and registers.

  Boundary: the public `serveH2CarrierGroupPinnedStreaming` route's dispatch selection observed at the h2c wire exchange on
  `127.0.0.1` (ephemeral port); the client sends requests and reads responses. Nothing inside the
  route, the runtime, or the harness is reached.

  Given: each arm starts `serveH2CarrierGroupPinnedStreaming` on its own executor with `H2Options.dispatch` set and a
  check-owned handler register. Request frames, the fixed 200-byte body, the multi-piece body
  segments, the gate/signal cells, and all expected wire values are constructed by the check.
  No external network, model, clock, or fixture file is used.

  When:
  1. Identical bodyless `GET /` requests are driven through `.inline` and `.mailbox`.
  2. Two bodyless requests on one connection carry handlers that gate on check-owned cells, under
     `.inline` and under `.mailbox`.
  3. One `POST` request carries a multi-piece body across several DATA frames under `.inline`.
  4. Under `.inline`, one handler raises before any response byte and a subsequent request on the
     same connection expects the fixed body.

  Then:
  1. Each response has status 200, exactly one explicit `Content-Length` equal to the constructed
     body's octet length, and body bytes equal to the constructed fixed 200-byte body; the inline
     and mailbox response bodies are byte-identical.
  2. Under `.inline`, stream 2's handler starts strictly after stream 1's handler returns
     (owner-lane serialization: the second handler does not start while the first is gated); under
     `.mailbox`, both handlers start while both gates hold. The serialization observable is the
     handler's start/complete order, not OS-thread identity.
  3. The handler receives every constructed body piece at contiguous cumulative offsets with
     padding stripped, assembles the exact sent octets, and the response reflects every sent octet.
  4. The failed stream's only wire frame is `RST_STREAM(INTERNAL_ERROR)` with no HEADERS or DATA
     for it, the callback observes exactly one stream-scoped failure with the handler's raised
     detail, and the subsequent request on the same connection completes with the fixed body.

  Why: the public dispatch selection must preserve the route's response, body, serialization, and
  failure semantics across both selections, with `.inline` running the handler on the connection's
  owner lane rather than through a per-stream mailbox.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-dispatch-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-dispatch-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer

open Http
open HttpServerLeanin
open H2Peer

namespace H2DispatchContract

/-! ## Shared check-owned fixed body, response, and assertions -/

def fixedBodySize : Nat := 200

/-- The fixed 200-byte body: a deterministic constructed octet sequence. -/
def fixedBody : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < fixedBodySize do
      out := out.push ((i * 37 + 11) % 251).toUInt8
      i := i + 1
    return out

/-- Build a response with `status` and an explicit `Content-Length` derived from the body's
octet length. -/
def responseWithLength (status : Nat) (body : ByteArray) : IO Http.Server.Response := do
  match Http.Header.of? "Content-Length" (toString body.size) with
  | .ok header =>
      pure { status := { code := status }, headers := #[header],
             body := some (finiteSource body) }
  | .error error =>
      throw (IO.userError s!"the check's Content-Length header is invalid: {reprStr error}")

def fixedResponse : IO Http.Server.Response := responseWithLength 200 fixedBody

def fixedHandler : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ _ => do
    let response ← eio fixedResponse
    pure response

def contentLengthFields (response : WireResponse) : Array (String × String) :=
  response.fields.filter fun field => field.1 == "content-length"

def checkFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

/-- Assert one response is the fixed 200-byte response: status 200, exactly one explicit
`Content-Length` naming the constructed body's octet length, and byte-identical body bytes. -/
def checkFixedResponse (label : String) (response : WireResponse) : IO Bool := do
  let mut ok := true
  ok := (← checkStatus s!"{label}: status 200" 200 response) && ok
  ok := (← checkEq
    s!"{label}: explicit Content-Length names the constructed fixed body's octet length"
    #[("content-length", toString fixedBody.size)] (contentLengthFields response)) && ok
  ok := (← checkEqBytes
    s!"{label}: response body equals the constructed fixed 200-byte body"
    fixedBody response.body) && ok
  pure ok

/-! ## Pin 1 — inline and mailbox selections serve the same fixed body -/

def fixedBodyRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/" }

structure FixedBodyObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse

def fixedBodyClient (port : Nat) : LeanIn.Task.EAsync IO.Error FixedBodyObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[fixedBodyRequest.frame true]
  let response ← readResponse peer fixedBodyRequest.streamId
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, response := response }

def runFixedBodyArm (dispatch : H2Dispatch) :
    IO (Except IO.Error (HttpServerLeanin.H2Options × FixedBodyObservations)) := do
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2Route 1 fixedHandler options fixedBodyClient with
  | .error error => pure (.error error)
  | .ok observed => pure (.ok (options, observed))

def checkFixedBodyArm (label : String) (options : HttpServerLeanin.H2Options)
    (observed : FixedBodyObservations) : IO Bool := do
  let mut ok := true
  ok := (← checkServerSettingsFrame
    s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
    options observed.firstFrame) && ok
  ok := (← checkSettingsAckFrame
    s!"{label}: the server acknowledges the client's SETTINGS"
    observed.secondFrame) && ok
  ok := (← checkFixedResponse label observed.response) && ok
  pure ok

def runPin1 : IO Bool := do
  match ← runFixedBodyArm .inline, ← runFixedBodyArm .mailbox with
  | .error error, _ => do
      reportFailure "H2D same-fixed-body: the inline route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | _, .error error => do
      reportFailure "H2D same-fixed-body: the mailbox route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok (inlineOptions, inlineObserved), .ok (mailboxOptions, mailboxObserved) => do
      let mut ok := true
      ok := (← checkFixedBodyArm "H2D same-fixed-body inline" inlineOptions inlineObserved) && ok
      ok := (← checkFixedBodyArm "H2D same-fixed-body mailbox" mailboxOptions mailboxObserved) && ok
      ok := (← checkEq
        "H2D same-fixed-body: inline and mailbox response statuses are identical"
        mailboxObserved.response.status inlineObserved.response.status) && ok
      ok := (← checkEq
        "H2D same-fixed-body: inline and mailbox Content-Length fields are identical"
        (contentLengthFields mailboxObserved.response)
        (contentLengthFields inlineObserved.response)) && ok
      ok := (← checkEqBytes
        "H2D same-fixed-body: inline and mailbox response bodies are byte-identical"
        mailboxObserved.response.body inlineObserved.response.body) && ok
      pure ok

/-! ## Pin 2 — no per-stream mailbox: owner-lane serialization -/

inductive HandlerEvent where
  | started (streamId : UInt32)
  | completed (streamId : UInt32)
  deriving Repr, BEq

structure SerializationRegisterState where
  events : Array HandlerEvent := #[]

def recordHandlerEvent (register : Std.Mutex SerializationRegisterState)
    (event : HandlerEvent) : IO Unit :=
  register.atomically do
    let before ← get
    set { before with events := before.events.push event }

def snapshotHandlerEvents (register : Std.Mutex SerializationRegisterState) :
    IO (Array HandlerEvent) :=
  register.atomically do pure (← get).events

def gateHeld (gate : Gate) : IO Bool := do
  let released ← Gate.isReleased gate
  pure (!released)

def serializationRequest1 : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/first" }

def serializationRequest2 : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/second" }

/-- A handler that records its start, signals its entry, gates until released, records its
completion, and returns the fixed response. -/
def serializationHandler (register : Std.Mutex SerializationRegisterState)
    (gate1 gate3 : Gate) (entered : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (recordHandlerEvent register (.started request.streamId))
    Signal.send entered request.streamId
    if request.streamId == serializationRequest1.streamId then
      Gate.wait gate1
    else if request.streamId == serializationRequest2.streamId then
      Gate.wait gate3
    else
      throw (IO.userError s!"unexpected stream {request.streamId}")
    eio (recordHandlerEvent register (.completed request.streamId))
    let response ← eio fixedResponse
    pure response

structure SerializationObservations where
  firstFrame : Frame
  secondFrame : Frame
  entered : Array UInt32
  gatesHeldWhileBothStarted : Bool
  eventsWhileGated : Array HandlerEvent
  responses : Array WireResponse
  events : Array HandlerEvent

def mailboxSerializationClient (register : Std.Mutex SerializationRegisterState)
    (gate1 gate3 : Gate) (entered : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error SerializationObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[serializationRequest1.frame true]
  let entered1 ← Signal.await entered
  peer.sendFrames #[serializationRequest2.frame true]
  let entered2 ← Signal.await entered
  let gate1Held ← eio (gateHeld gate1)
  let gate3Held ← eio (gateHeld gate3)
  let eventsWhileGated ← eio (snapshotHandlerEvents register)
  eio (Gate.release gate1)
  eio (Gate.release gate3)
  let responses ← readResponses peer #[1, 3]
  let events ← eio (snapshotHandlerEvents register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      entered := #[entered1, entered2]
      gatesHeldWhileBothStarted := gate1Held && gate3Held
      eventsWhileGated := eventsWhileGated, responses := responses, events := events }

def inlineSerializationClient (register : Std.Mutex SerializationRegisterState)
    (gate1 gate3 : Gate) (entered : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error SerializationObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[serializationRequest1.frame true]
  let entered1 ← Signal.await entered
  peer.sendFrames #[serializationRequest2.frame true]
  eio (Gate.release gate1)
  let entered2 ← Signal.await entered
  eio (Gate.release gate3)
  let responses ← readResponses peer #[1, 3]
  let events ← eio (snapshotHandlerEvents register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      entered := #[entered1, entered2]
      gatesHeldWhileBothStarted := false
      eventsWhileGated := #[], responses := responses, events := events }

def checkSerializationFrames (label : String) (options : HttpServerLeanin.H2Options)
    (observed : SerializationObservations) : IO Bool := do
  let mut ok := true
  ok := (← checkServerSettingsFrame
    s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
    options observed.firstFrame) && ok
  ok := (← checkSettingsAckFrame
    s!"{label}: the server acknowledges the client's SETTINGS"
    observed.secondFrame) && ok
  ok := (← checkEq
    s!"{label}: both requested streams started their handlers"
    #[serializationRequest1.streamId, serializationRequest2.streamId]
    (observed.entered.qsort (· < ·))) && ok
  ok := (← checkEq s!"{label}: both responses complete" 2 observed.responses.size) && ok
  if observed.responses.size == 2 then do
    ok := (← checkFixedResponse s!"{label} stream 1" observed.responses[0]!) && ok
    ok := (← checkFixedResponse s!"{label} stream 3" observed.responses[1]!) && ok
  else
    ok := false
  pure ok

def runMailboxSerialization : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : SerializationRegisterState)
  let gate1 ← Gate.new
  let gate3 ← Gate.new
  let entered ← Signal.new UInt32
  match ← withH2Route 1 (serializationHandler register gate1 gate3 entered) options
      (mailboxSerializationClient register gate1 gate3 entered) with
  | .error error => do
      reportFailure "H2D owner-lane serialization mailbox: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkSerializationFrames "H2D owner-lane serialization mailbox"
        options observed) && ok
      ok := (← checkTrue
        "H2D owner-lane serialization mailbox: both handlers start while both gates hold"
        observed.gatesHeldWhileBothStarted) && ok
      let startedWhileGated := observed.eventsWhileGated.filterMap fun event =>
        match event with
        | .started streamId => some streamId
        | .completed _ => none
      let completedWhileGated := observed.eventsWhileGated.filter fun event =>
        match event with
        | .completed _ => true
        | .started _ => false
      ok := (← checkEq
        "H2D owner-lane serialization mailbox: both handlers started while both gates were held"
        #[serializationRequest1.streamId, serializationRequest2.streamId]
        (startedWhileGated.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2D owner-lane serialization mailbox: no handler completed while both gates were held"
        0 completedWhileGated.size) && ok
      let completedIds := observed.events.filterMap fun event =>
        match event with
        | .started _ => none
        | .completed streamId => some streamId
      ok := (← checkEq
        "H2D owner-lane serialization mailbox: both gated handlers completed after release"
        #[serializationRequest1.streamId, serializationRequest2.streamId]
        (completedIds.qsort (· < ·))) && ok
      pure ok

def runInlineSerialization : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .inline }
  let register ← Std.Mutex.new ({} : SerializationRegisterState)
  let gate1 ← Gate.new
  let gate3 ← Gate.new
  let entered ← Signal.new UInt32
  match ← withH2Route 1 (serializationHandler register gate1 gate3 entered) options
      (inlineSerializationClient register gate1 gate3 entered) with
  | .error error => do
      reportFailure "H2D owner-lane serialization inline: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkSerializationFrames "H2D owner-lane serialization inline"
        options observed) && ok
      ok := (← checkEq
        "H2D owner-lane serialization inline: stream 3's handler starts strictly after stream 1's handler returns"
        #[.started serializationRequest1.streamId, .completed serializationRequest1.streamId,
          .started serializationRequest2.streamId, .completed serializationRequest2.streamId]
        observed.events) && ok
      pure ok

/-! ## Pin 3 — buffered body delivered in full under inline -/

structure BodyPiece where
  offset : Nat
  bytes : ByteArray
  endStream : Bool
  deriving Inhabited

structure BodyRegisterState where
  pieces : Array BodyPiece := #[]
  errorDetail : Option String := none

def bodySegment1 : ByteArray := "buffered-".toUTF8
def bodySegment2 : ByteArray := "multi-piece-".toUTF8
def bodySegment3 : ByteArray := "request-body-".toUTF8
def bodySegment4 : ByteArray := "delivered-in-full".toUTF8

def bodySegments : Array ByteArray :=
  #[bodySegment1, bodySegment2, bodySegment3, bodySegment4]

def fullRequestBody : ByteArray :=
  bodySegments.foldl (· ++ ·) ByteArray.empty

def bodyRequest : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := "h2.dispatch",
    path := "/body" }

def bodyDataFrames : Array Frame :=
  #[dataFrame bodyRequest.streamId bodySegment1 false none,
    dataFrame bodyRequest.streamId bodySegment2 false (some 2),
    dataFrame bodyRequest.streamId bodySegment3 false none,
    dataFrame bodyRequest.streamId bodySegment4 true none]

/-- A handler that consumes the request body cursor to the end, records every received piece with
its offset, and derives its response body from the concatenated received pieces. -/
def bodyHandler (register : Std.Mutex BodyRegisterState) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    let mut pieces : Array BodyPiece := #[]
    let mut errorDetail : Option String := none
    let mut done := false
    while !done do
      match ← request.body.next with
      | .piece offset bytes endStream => do
          pieces := pieces.push { offset := offset, bytes := bytes, endStream := endStream }
          if endStream then done := true
      | .trailers _ => do
          done := true
      | .end => do
          done := true
      | .error detail => do
          errorDetail := some detail
          done := true
    eio (register.atomically do
      let before ← get
      set { before with pieces := pieces, errorDetail := errorDetail })
    let assembled := pieces.foldl (fun acc piece => acc ++ piece.bytes) ByteArray.empty
    let response ← eio (responseWithLength 200 assembled)
    pure response

structure BodyObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  register : BodyRegisterState

def bodySnapshot (register : Std.Mutex BodyRegisterState) : IO BodyRegisterState :=
  register.atomically do pure (← get)

def bodyClient (register : Std.Mutex BodyRegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodyObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames (#[bodyRequest.frame false] ++ bodyDataFrames)
  let response ← readResponse peer bodyRequest.streamId
  let register ← eio (bodySnapshot register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
      register := register }

/-- Assert the handler's recorded body pieces: contiguous cumulative offsets starting at 0,
matching the constructed segments with padding stripped, END_STREAM only on the final piece, and
the concatenation equal to the full sent body. -/
def checkBufferedBody (label : String) (segments : Array ByteArray)
    (register : BodyRegisterState) : IO Bool := do
  let pieces := register.pieces
  let mut ok := true
  ok := (← checkEq s!"{label}: the handler reports no body cursor error"
    (none : Option String) register.errorDetail) && ok
  ok := (← checkEq s!"{label}: the handler received every constructed body piece"
    segments.size pieces.size) && ok
  let firstOffsetOk := pieces.size != 0 && pieces[0]!.offset == 0
  ok := (← checkTrue s!"{label}: the first received piece starts at offset 0"
    firstOffsetOk) && ok
  let mut contiguous := pieces.size != 0
  let mut index := 1
  while index < pieces.size do
    let previous := pieces[index - 1]!
    let current := pieces[index]!
    if current.offset != previous.offset + previous.bytes.size then contiguous := false
    index := index + 1
  ok := (← checkTrue
    s!"{label}: each received piece continues at the previous offset plus its length (no gap or overlap)"
    contiguous) && ok
  let mut matchesSegments := pieces.size == segments.size
  if matchesSegments then
    for pieceIndex in [:pieces.size] do
      let piece := pieces[pieceIndex]!
      let segment := segments[pieceIndex]!
      let expectedEndStream := pieceIndex + 1 == pieces.size
      if piece.bytes != segment || piece.endStream != expectedEndStream then
        matchesSegments := false
  ok := (← checkTrue
    s!"{label}: the received pieces match the constructed DATA frames with padding stripped and END_STREAM on the final piece"
    matchesSegments) && ok
  let assembled := pieces.foldl (fun acc piece => acc ++ piece.bytes) ByteArray.empty
  let expectedBody := segments.foldl (· ++ ·) ByteArray.empty
  ok := (← checkEqBytes s!"{label}: the concatenated received pieces equal the full sent body"
    expectedBody assembled) && ok
  pure ok

def runPin3 : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .inline }
  let register ← Std.Mutex.new ({} : BodyRegisterState)
  match ← withH2Route 1 (bodyHandler register) options (bodyClient register) with
  | .error error => do
      reportFailure "H2D buffered-body inline: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2D buffered-body inline: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2D buffered-body inline: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkStatus "H2D buffered-body inline: response status 200"
        200 observed.response) && ok
      ok := (← checkEq
        "H2D buffered-body inline: response Content-Length names the full sent body's octet length"
        #[("content-length", toString fullRequestBody.size)]
        (contentLengthFields observed.response)) && ok
      ok := (← checkEqBytes
        "H2D buffered-body inline: response body reflects every sent octet"
        fullRequestBody observed.response.body) && ok
      ok := (← checkBufferedBody "H2D buffered-body inline" bodySegments observed.register) && ok
      pure ok

/-! ## Pin 4 — inline pre-response failure is stream-local with sibling completion -/

/-- RFC 9113 §7 INTERNAL_ERROR: the reset code the route writes on a stream-local failure before
any response byte. -/
def rfcInternalErrorCode : UInt32 := 2

def failureMessage : String := "inline handler failure before any response byte"

def failureError : IO.Error := IO.userError failureMessage

def failureRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/fails" }

def followupRequest : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/fixed" }

def failureHandler : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    if request.head.path == failureRequest.path then
      throw failureError
    else do
      let response ← eio fixedResponse
      pure response

structure FailureObservations where
  firstFrame : Frame
  secondFrame : Frame
  responseFollowup : WireResponse
  failures : Array FailureObservation
  frames : Array Frame

def failureClient (failuresRegister : Std.Mutex (Array FailureObservation))
    (port : Nat) : LeanIn.Task.EAsync IO.Error FailureObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[failureRequest.frame true]
  let _ ← peer.nextFrame
  peer.sendFrames #[followupRequest.frame true]
  let responseFollowup ← readResponse peer followupRequest.streamId
  let failures ← eio (snapshotFailures failuresRegister)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      responseFollowup := responseFollowup, failures := failures, frames := frames }

def runPin4 : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .inline }
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withH2RouteObservingFailures 1 failureHandler failuresRegister options
      (failureClient failuresRegister) with
  | .error error => do
      reportFailure "H2D inline failure policy: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2D inline failure policy: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2D inline failure policy: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      let stream1Frames := streamFramesFor observed.frames failureRequest.streamId
      ok := (← checkFramesEq
        "H2D inline failure policy: the failed stream's only wire frame is RST_STREAM carrying INTERNAL_ERROR"
        #[rstStreamFrame failureRequest.streamId rfcInternalErrorCode] stream1Frames) && ok
      let responseFrames := stream1Frames.filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq
        "H2D inline failure policy: no HEADERS or DATA response bytes are written for the failed stream"
        0 responseFrames.size) && ok
      let expectedFailures : Array FailureObservation :=
        #[FailureObservation.stream failureRequest.streamId (toString failureError)]
      ok := (← checkEq
        "H2D inline failure policy: the callback observes exactly one stream-scoped failure with the failed stream's identifier and the handler's detail"
        expectedFailures observed.failures) && ok
      ok := (← checkFixedResponse "H2D inline failure policy subsequent request"
        observed.responseFollowup) && ok
      pure ok

/-! ## Contract run -/

def run : IO Bool := do
  let sameFixedBody ← runPin1
  let serializationMailbox ← runMailboxSerialization
  let serializationInline ← runInlineSerialization
  let bufferedBody ← runPin3
  let inlineFailure ← runPin4
  pure (sameFixedBody && serializationMailbox && serializationInline && bufferedBody
    && inlineFailure)

end H2DispatchContract

open H2DispatchContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2D dispatch contract: all assertions passed"
    pure 0
  else do
    IO.println "H2D dispatch contract: at least one assertion failed"
    pure 1

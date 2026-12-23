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
  5. One inline connection carries eight concurrent long-lived streaming responses whose sources
     emit their first piece immediately and then wait on per-stream gates.
  6. Under `.inline`, a stream whose response HEADERS and first non-final DATA have been written
     and whose source is gated receives a peer RST_STREAM while the gate holds, with a sibling
     stream on the same connection completing.

  Then:
  1. Each response has status 200, exactly one explicit `Content-Length` equal to the constructed
     body's octet length, and body bytes equal to the constructed fixed 200-byte body; the inline
     and mailbox response bodies are byte-identical. Every non-head-only fixed response uses the
     uniform response frame sequence: HEADERS, one non-final DATA frame carrying the body octets,
     then one empty final DATA frame carrying END_STREAM.
  2. Under `.inline`, stream 2's handler starts strictly after stream 1's handler returns
     (owner-lane serialization: the second handler does not start while the first is gated); under
     `.mailbox`, both handlers start while both gates hold. The serialization observable is the
     handler's start/complete order, not OS-thread identity.
  3. The handler receives every constructed body piece at contiguous cumulative offsets with
     padding stripped, assembles the exact sent octets, and the response reflects every sent octet.
  4. The failed stream's only wire frame is `RST_STREAM(INTERNAL_ERROR)` with no HEADERS or DATA
     for it, the callback observes exactly one stream-scoped failure with the handler's raised
     detail, and the subsequent request on the same connection completes with the fixed body.
  5. Every one of the eight streams receives its response HEADERS and first non-final DATA while
     all stream source gates are held, and each completes after its own gate is released while
     the remaining gates stay held; all bodies, statuses, and headers match per-stream constructed
     responses.
  6. The sibling stream completes while the reset stream's source gate is still held, no further
     response frames are written for the reset stream after reset and gate release, the source
     pump stops without pulling past the in-flight reset-discarded pull, the sibling completes
     with full status/headers/body, the connection stays usable, and a non-reset control
     completes with the uniform frame sequence.

  Why: the public dispatch selection must preserve the route's response, body, serialization, and
  failure semantics across both selections, with `.inline` running the handler on the connection's
  owner lane rather than through a per-stream mailbox while a streaming response body pump runs
  off the owner lane so independent streams progress concurrently and a peer reset is observed
  during a live gated response. Mailbox bodyless `END_STREAM` heads use the
  direct worker and constant `.end` reader with no per-stream mailbox channel, work item, pending
  queue, or drain, while bodyful streams keep the mailbox path; the bodyless mailbox rows drive that cursor,
  concurrency, early response, and exact crossing counts through the public loopback route and its
  documented stage diagnostic.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-dispatch-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h2-dispatch-contract'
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

/-! ## Bodyless mailbox rows and stage child diagnostic -/

def bodylessStageChildVariable : String := "H2_STAGE_CHILD_ROW"
def bodylessStageDumpVariable : String := "H2_STAGE_CHILD_DUMP"

structure StageCounts where
  requestId : Nat
  streamId : Nat
  spawns : Nat
  channel : Nat

def stageNatField (token pre : String) : Option Nat :=
  if token.startsWith pre then
    (token.drop pre.length).toString.toNat?
  else
    none

def parseStageCounts (content : String) (requestId : Nat) : Option StageCounts := do
  let target := s!"request={requestId}"
  let tokens ← (content.splitOn "\n").findSome? fun line =>
    let tokens := (line.splitOn " ").filter fun token => !token.isEmpty
    if tokens.head? == some "h2-stage" && tokens.contains target then some tokens else none
  let streamId ← tokens.findSome? fun token => stageNatField token "stream="
  let spawns ← tokens.findSome? fun token => stageNatField token "spawns="
  let channel ← tokens.findSome? fun token => stageNatField token "channel="
  pure { requestId := requestId, streamId := streamId, spawns := spawns, channel := channel }

def removeStageDump (path : String) : IO Unit := do
  let file : System.FilePath := path
  if ← file.pathExists then
    try IO.FS.removeFile file catch _ => pure ()

def readStageCounts (path : String) (requestId : Nat) : IO (Option StageCounts) := do
  let file : System.FilePath := path
  if ← file.pathExists then do
    let content ← IO.FS.readFile file
    pure (parseStageCounts content requestId)
  else
    pure none

def checkStageCounts (label : String) (path : String) (requestId : Nat)
    (expectedSpawns expectedChannel : Nat) : IO Bool := do
  match ← readStageCounts path requestId with
  | none => do
      reportFailure label
        s!"expected spawns={expectedSpawns} channel={expectedChannel}, observed no h2-stage request={requestId} record in {path}"
      pure false
  | some counts =>
      if counts.spawns == expectedSpawns && counts.channel == expectedChannel then do
        reportPass s!"{label}: observed spawns={counts.spawns} channel={counts.channel}"
        pure true
      else do
        reportFailure label
          s!"expected spawns={expectedSpawns} channel={expectedChannel}, observed spawns={counts.spawns} channel={counts.channel}"
        pure false

def checkStageMinimum (label : String) (path : String) (requestId : Nat) : IO Bool := do
  match ← readStageCounts path requestId with
  | none => do
      reportFailure label
        s!"expected spawns>=1 channel>=1, observed no h2-stage request={requestId} record in {path}"
      pure false
  | some counts =>
      if counts.spawns >= 1 && counts.channel >= 1 then do
        reportPass s!"{label}: observed spawns={counts.spawns} channel={counts.channel}"
        pure true
      else do
        reportFailure label
          s!"expected spawns>=1 channel>=1, observed spawns={counts.spawns} channel={counts.channel}"
        pure false

def stageDumpPath (contract rowId : String) : IO String := do
  let pid ← IO.Process.getPID
  pure s!"/tmp/h2-stage-child-{contract}-{rowId}-{pid}.dump"

def runStageChildRow (contract label rowId : String) : IO Bool := do
  let dumpPath ← stageDumpPath contract rowId
  removeStageDump dumpPath
  let child ← IO.Process.spawn {
    cmd := "/proc/self/exe",
    env := #[("H2_STAGE_CHILD_ROW", some rowId), ("H2_STAGE_CHILD_DUMP", some dumpPath),
            ("H2_STAGE_INSTRUMENT", some (dumpPath ++ "|1"))],
    stdout := .inherit, stderr := .inherit, inheritEnv := true }
  let code ← child.wait
  removeStageDump dumpPath
  if code == 0 then do
    reportPass s!"{label}: the diagnostic child passed every assertion"
    pure true
  else do
    reportFailure s!"{label}: the diagnostic child exited nonzero"
      s!"exit status {code}"
    pure false

def getStageDumpPath : IO String := do
  match ← IO.getEnv bodylessStageDumpVariable with
  | some path => pure path
  | none => do
      reportFailure "bodyless diagnostic child: the stage dump path is present"
        "H2_STAGE_CHILD_DUMP is absent"
      pure ""

inductive BodylessBodyRead where
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (fields : Array (String × String))
  | end
  | error (detail : String)
  deriving BEq

def bodylessDescribeBodyRead : BodylessBodyRead → String
  | .piece offset bytes endStream =>
      s!"piece(offset={offset}, bytes={describeBytes bytes}, endStream={endStream})"
  | .trailers fields => s!"trailers({reprStr fields})"
  | .end => "end"
  | .error detail => s!"error({reprStr detail})"

def checkBodylessReadsEq (label : String) (expected actual : Array BodylessBodyRead) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected {reprStr (expected.map bodylessDescribeBodyRead)}, got {reprStr (actual.map bodylessDescribeBodyRead)}"
    pure false

def bodylessObservationOf (read : H2BodyRead) : BodylessBodyRead :=
  match read with
  | .piece offset bytes endStream => .piece offset bytes endStream
  | .trailers trailers =>
      .trailers (trailers.map fun (header : Http.Header) => (header.name, header.value))
  | .end => .end
  | .error detail => .error detail

structure BodylessBodyRegisterState where
  reads : Array (UInt32 × Array BodylessBodyRead) := #[]

def bodylessRecordReads (register : Std.Mutex BodylessBodyRegisterState) (streamId : UInt32)
    (reads : Array BodylessBodyRead) : IO Unit :=
  register.atomically do
    let before ← get
    set { before with reads := before.reads.push (streamId, reads) }

def bodylessSnapshotReads (register : Std.Mutex BodylessBodyRegisterState) :
    IO (Array (UInt32 × Array BodylessBodyRead)) :=
  register.atomically do pure (← get).reads

def bodylessReadsFor (reads : Array (UInt32 × Array BodylessBodyRead)) (streamId : UInt32) :
    Option (Array BodylessBodyRead) :=
  reads.findSome? fun entry => if entry.1 == streamId then some entry.2 else none

def bodylessFixedHeaders : IO (Array Http.Header) := do
  match Http.Header.of? "Content-Length" (toString fixedBody.size) with
  | .ok header => pure #[header]
  | .error error => throw (IO.userError s!"invalid fixed response header: {reprStr error}")

def bodylessExpectedHeadFrame (streamId : UInt32) (status : Nat) (headers : Array Http.Header)
    (endStream : Bool := false) : Frame :=
  let flags :=
    if endStream then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders Http.H2.Codec.Flags.endStream
    else Http.H2.Codec.Flags.endHeaders
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := Http.H2.Server.encodeResponseHead ({ code := status } : Http.Status) headers }

def bodylessFixedResponseFrames (streamId : UInt32) : IO (Array Frame) := do
  let headers ← bodylessFixedHeaders
  pure #[bodylessExpectedHeadFrame streamId 200 headers false,
    dataFrame streamId fixedBody false, dataFrame streamId ByteArray.empty true]

def bodylessPullBodyReads (reader : H2BodyReader) :
    LeanIn.Task.EAsync IO.Error (ByteArray × Array BodylessBodyRead) := do
  let mut bytes := ByteArray.empty
  let mut reads : Array BodylessBodyRead := #[]
  let mut done := false
  while !done do
    match ← reader.next with
    | .piece offset chunk endStream => do
        bytes := bytes ++ chunk
        reads := reads.push (.piece offset chunk endStream)
        if endStream then done := true
    | .trailers trailers => do
        reads := reads.push
          (.trailers (trailers.map fun (header : Http.Header) => (header.name, header.value)))
        done := true
    | .end => do
        reads := reads.push .end
        done := true
    | .error detail => do
        reads := reads.push (.error detail)
        done := true
  pure (bytes, reads)

def bodylessD5Request1 : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/cursor" }

def bodylessD5Request3 : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/fixed" }

def bodylessD5Handler (register : Std.Mutex BodylessBodyRegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    if request.streamId == bodylessD5Request1.streamId then do
      let r1 ← request.body.next
      let r2 ← request.body.next
      let r3 ← request.body.next
      eio (bodylessRecordReads register request.streamId
        #[bodylessObservationOf r1, bodylessObservationOf r2, bodylessObservationOf r3])
    let response ← eio fixedResponse
    pure response

structure BodylessD5Observations where
  firstFrame : Frame
  secondFrame : Frame
  responses : Array WireResponse
  reads : Array (UInt32 × Array BodylessBodyRead)
  frames : Array Frame

def bodylessD5Client (register : Std.Mutex BodylessBodyRegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessD5Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[bodylessD5Request1.frame true]
  peer.sendFrames #[bodylessD5Request3.frame true]
  let responses ← readResponses peer #[1, 3]
  let reads ← eio (bodylessSnapshotReads register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, responses := responses,
      reads := reads, frames := frames }

def runBodylessD5Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : BodylessBodyRegisterState)
  match ← withH2Route 1 (bodylessD5Handler register) options (bodylessD5Client register) with
  | .error error => do
      reportFailure "H2D5 bodyless-mailbox-cursor: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkBodylessReadsEq
        "H2D5 bodyless-mailbox-cursor: stream 1 handler observes .end on all three cursor pulls"
        (#[BodylessBodyRead.end, BodylessBodyRead.end, BodylessBodyRead.end] : Array BodylessBodyRead)
        ((bodylessReadsFor observed.reads 1).getD #[])) && ok
      let expectedFrames ← bodylessFixedResponseFrames 1
      ok := (← checkFramesEq
        "H2D5 bodyless-mailbox-cursor: stream 1 response frames equal the fixed head, non-final body DATA, and empty final DATA sequence"
        expectedFrames (streamFramesFor observed.frames 1)) && ok
      if observed.responses.size == 2 then do
        ok := (← checkFixedResponse "H2D5 bodyless-mailbox-cursor stream 1"
          observed.responses[0]!) && ok
        ok := (← checkFixedResponse "H2D5 bodyless-mailbox-cursor follow-up stream 3"
          observed.responses[1]!) && ok
      else do
        reportFailure "H2D5 bodyless-mailbox-cursor: both stream responses complete"
          s!"expected 2 responses, got {observed.responses.size}"
        ok := false
      pure ok

def runBodylessD5 : IO Bool :=
  runStageChildRow "dispatch" "H2D5 bodyless-mailbox-cursor" "H2D5"

def bodylessD5Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessD5Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2D5 bodyless-mailbox-cursor: stage crossing counts for request=1" path 1 4 5
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def runBodylessD6Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : SerializationRegisterState)
  let gate1 ← Gate.new
  let gate3 ← Gate.new
  let entered ← Signal.new UInt32
  match ← withH2Route 1 (serializationHandler register gate1 gate3 entered) options
      (mailboxSerializationClient register gate1 gate3 entered) with
  | .error error => do
      reportFailure "H2D6 bodyless-mailbox-concurrency: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkSerializationFrames "H2D6 bodyless-mailbox-concurrency" options observed) && ok
      ok := (← checkTrue
        "H2D6 bodyless-mailbox-concurrency: both handlers start while both gates hold"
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
        "H2D6 bodyless-mailbox-concurrency: both handlers started while both gates were held"
        #[serializationRequest1.streamId, serializationRequest2.streamId]
        (startedWhileGated.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2D6 bodyless-mailbox-concurrency: no handler completed while both gates were held"
        0 completedWhileGated.size) && ok
      let completedIds := observed.events.filterMap fun event =>
        match event with
        | .started _ => none
        | .completed streamId => some streamId
      ok := (← checkEq
        "H2D6 bodyless-mailbox-concurrency: both gated handlers completed after release"
        #[serializationRequest1.streamId, serializationRequest2.streamId]
        (completedIds.qsort (· < ·))) && ok
      pure ok

def runBodylessD6 : IO Bool :=
  runStageChildRow "dispatch" "H2D6 bodyless-mailbox-concurrency" "H2D6"

def bodylessD6Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessD6Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2D6 bodyless-mailbox-concurrency: stage crossing counts for request=1" path 1 4 5
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def bodylessD7EarlyRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/early" }

def bodylessD7BodyRequest : RequestSpec :=
  { streamId := 3, method := "POST", scheme := "http", authority := "h2.dispatch",
    path := "/body" }

def bodylessD7BodyData : ByteArray := "bodyful-data".toUTF8

def bodylessD7TrailerPairs : Array (String × String) :=
  #[("x-trailer", "early-body")]

structure BodylessD7Entry where
  streamId : UInt32
  started : Bool := false
  completed : Bool := false
  observations : Array BodylessBodyRead := #[]

structure BodylessD7RegisterState where
  entries : Array BodylessD7Entry := #[]

def bodylessD7Update (register : Std.Mutex BodylessD7RegisterState) (streamId : UInt32)
    (f : BodylessD7Entry → BodylessD7Entry) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := before.entries.map fun entry =>
      if entry.streamId == streamId then f entry else entry
    set { before with entries := entries }

def bodylessD7RecordStart (register : Std.Mutex BodylessD7RegisterState) (streamId : UInt32) :
    IO Unit :=
  register.atomically do
    let before ← get
    let entries :=
      if before.entries.any fun entry => entry.streamId == streamId then before.entries
      else before.entries.push { streamId := streamId, started := true }
    let entries := entries.map fun entry =>
      if entry.streamId == streamId then { entry with started := true } else entry
    set { before with entries := entries }

def bodylessD7RecordComplete (register : Std.Mutex BodylessD7RegisterState) (streamId : UInt32)
    (observations : Array BodylessBodyRead) : IO Unit :=
  bodylessD7Update register streamId fun entry =>
    { entry with observations := observations, completed := true, started := true }

def bodylessD7Snapshot (register : Std.Mutex BodylessD7RegisterState) : IO BodylessD7RegisterState :=
  register.atomically do pure (← get)

def bodylessD7Find (state : BodylessD7RegisterState) (streamId : UInt32) : Option BodylessD7Entry :=
  state.entries.findSome? fun entry =>
    if entry.streamId == streamId then some entry else none

def bodylessD7Handler (register : Std.Mutex BodylessD7RegisterState)
    (startedSignal : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    if request.streamId == bodylessD7BodyRequest.streamId then do
      eio (bodylessD7RecordStart register request.streamId)
      Signal.send startedSignal request.streamId
      let (bytes, reads) ← bodylessPullBodyReads request.body
      eio (bodylessD7RecordComplete register request.streamId reads)
      pure (responseOf 200 bytes)
    else do
      let response ← eio fixedResponse
      pure response

structure BodylessD7Observations where
  firstFrame : Frame
  secondFrame : Frame
  responseEarly : WireResponse
  responseBody : WireResponse
  startedStream : UInt32
  registerWhileEarly : BodylessD7RegisterState
  registerAfter : BodylessD7RegisterState
  frames : Array Frame

def bodylessD7Client (register : Std.Mutex BodylessD7RegisterState)
    (startedSignal : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessD7Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[bodylessD7EarlyRequest.frame true, bodylessD7BodyRequest.frame false]
  let responseEarly ← readResponse peer bodylessD7EarlyRequest.streamId
  let startedStream ← Signal.await startedSignal
  let registerWhileEarly ← eio (bodylessD7Snapshot register)
  peer.sendFrames #[dataFrame bodylessD7BodyRequest.streamId bodylessD7BodyData false,
    headersFrame bodylessD7BodyRequest.streamId
      (bodylessD7TrailerPairs.map fun pair => headerField pair.1 pair.2) true]
  let responseBody ← readResponse peer bodylessD7BodyRequest.streamId
  let registerAfter ← eio (bodylessD7Snapshot register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, responseEarly := responseEarly,
      responseBody := responseBody, startedStream := startedStream,
      registerWhileEarly := registerWhileEarly, registerAfter := registerAfter,
      frames := frames }

def runBodylessD7Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : BodylessD7RegisterState)
  let startedSignal ← Signal.new UInt32
  match ← withH2Route 1 (bodylessD7Handler register startedSignal) options
      (bodylessD7Client register startedSignal) with
  | .error error => do
      reportFailure "H2D7 bodyless-mailbox-early-response: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkEq
        "H2D7 bodyless-mailbox-early-response: the bodyful stream handler started"
        bodylessD7BodyRequest.streamId observed.startedStream) && ok
      let whileBodyful := bodylessD7Find observed.registerWhileEarly bodylessD7BodyRequest.streamId
      let earlyShape :=
        match whileBodyful with
        | some entry => entry.started && !entry.completed && entry.observations.isEmpty
        | none => false
      ok := (← checkTrue
        "H2D7 bodyless-mailbox-early-response: the bodyful handler is started and incomplete while the bodyless response is complete"
        earlyShape) && ok
      ok := (← checkFixedResponse "H2D7 bodyless-mailbox-early-response stream 1"
        observed.responseEarly) && ok
      let expectedFrames ← bodylessFixedResponseFrames 1
      ok := (← checkFramesEq
        "H2D7 bodyless-mailbox-early-response: stream 1 response frames equal the fixed head, non-final body DATA, and empty final DATA sequence"
        expectedFrames (streamFramesFor observed.frames 1)) && ok
      match bodylessD7Find observed.registerAfter bodylessD7BodyRequest.streamId with
      | none => do
          reportFailure
            "H2D7 bodyless-mailbox-early-response: the bodyful stream observations are recorded"
            "no register entry for stream 3"
          ok := false
      | some entry => do
          ok := (← checkTrue
            "H2D7 bodyless-mailbox-early-response: the bodyful handler completed after its body and trailers arrived"
            (entry.started && entry.completed)) && ok
          ok := (← checkBodylessReadsEq
            "H2D7 bodyless-mailbox-early-response: the bodyful cursor observes the single piece and exact trailers"
            (#[.piece 0 bodylessD7BodyData false,
               .trailers bodylessD7TrailerPairs] : Array BodylessBodyRead)
            entry.observations) && ok
      ok := (← checkStatus "H2D7 bodyless-mailbox-early-response: stream 3 status"
        200 observed.responseBody) && ok
      ok := (← checkEqBytes "H2D7 bodyless-mailbox-early-response: stream 3 echo body"
        bodylessD7BodyData observed.responseBody.body) && ok
      pure ok

def runBodylessD7 : IO Bool :=
  runStageChildRow "dispatch" "H2D7 bodyless-mailbox-early-response" "H2D7"

def bodylessD7Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessD7Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2D7 bodyless-mailbox-early-response: stage crossing counts for request=1" path 1 4 5
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

structure BodylessSingleObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame

def bodylessSingleGetClient (request : RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessSingleObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[request.frame true]
  let response ← readResponse peer request.streamId
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
      frames := frames }

def bodylessD8RequestA : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/arm-a" }

def bodylessD8RequestB : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/arm-b" }

def bodylessD8BHandler : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ _ => do
    let headers ← eio bodylessFixedHeaders
    pure { status := ({ code := 200 } : Http.Status), headers := headers,
           body := some (Http.BodySource.ofBytes fixedBody) }

structure BodylessD8ArmResult where
  ok : Bool
  frames : Array Frame := #[]
  response : WireResponse := default

def runBodylessD8ArmA (dumpPath : String) : IO BodylessD8ArmResult := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  removeStageDump dumpPath
  match ← withH2Route 1 fixedHandler options (bodylessSingleGetClient bodylessD8RequestA) with
  | .error error => do
      reportFailure "H2D8 bodyless-mailbox-crossing-counts Arm A: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure { ok := false }
  | .ok observed => do
      let mut ok := true
      let expected ← bodylessFixedResponseFrames 1
      let frames := streamFramesFor observed.frames 1
      ok := (← checkFramesEq
        "H2D8 Arm A: response frames equal the fixed head, non-final body DATA, and empty final DATA sequence"
        expected frames) && ok
      ok := (← checkFixedResponse "H2D8 Arm A" observed.response) && ok
      let stageOk ← checkStageCounts
        "H2D8 Arm A: stage crossing counts for request=1" dumpPath 1 4 5
      removeStageDump dumpPath
      pure { ok := ok && stageOk, frames := frames, response := observed.response }

def runBodylessD8ArmB (dumpPath : String) (armA : BodylessD8ArmResult) : IO BodylessD8ArmResult := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  removeStageDump dumpPath
  match ← withH2Route 1 bodylessD8BHandler options (bodylessSingleGetClient bodylessD8RequestB) with
  | .error error => do
      reportFailure "H2D8 bodyless-mailbox-crossing-counts Arm B: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure { ok := false }
  | .ok observed => do
      let mut ok := true
      let frames := streamFramesFor observed.frames 1
      ok := (← checkFramesEq
        "H2D8 Arm B: response frames equal Arm A's exact fixed response frames"
        armA.frames frames) && ok
      ok := (← checkEq
        "H2D8 Arm B: parsed status equals Arm A's"
        armA.response.status observed.response.status) && ok
      ok := (← checkEqBytes
        "H2D8 Arm B: parsed body equals Arm A's"
        armA.response.body observed.response.body) && ok
      ok := (← checkStatus "H2D8 Arm B: status 200" 200 observed.response) && ok
      ok := (← checkEqBytes "H2D8 Arm B: body equals fixedBody"
        fixedBody observed.response.body) && ok
      let stageOk ← checkStageCounts
        "H2D8 Arm B: stage crossing counts for request=1" dumpPath 1 1 1
      removeStageDump dumpPath
      pure { ok := ok && stageOk, frames := frames, response := observed.response }

def bodylessD8CRequest : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := "h2.dispatch",
    path := "/bodyful-control" }

def bodylessD8CSeg1 : ByteArray := "control-alpha-".toUTF8
def bodylessD8CSeg2 : ByteArray := "control-bravo-".toUTF8
def bodylessD8CSeg3 : ByteArray := "control-charlie".toUTF8
def bodylessD8CFullBody : ByteArray := bodylessD8CSeg1 ++ bodylessD8CSeg2 ++ bodylessD8CSeg3
def bodylessD8CTrailerPairs : Array (String × String) :=
  #[("x-trailer", "control-done"), ("x-extra", "value")]

def bodylessD8CDataFrames : Array Frame :=
  #[dataFrame 1 bodylessD8CSeg1 false (some 3),
    dataFrame 1 bodylessD8CSeg2 false none,
    dataFrame 1 bodylessD8CSeg3 false (some 1)]

def bodylessD8CTrailersFrame : Frame :=
  headersFrame 1 (bodylessD8CTrailerPairs.map fun pair => headerField pair.1 pair.2) true

def bodylessD8CHandler (register : Std.Mutex BodylessBodyRegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    let (bytes, reads) ← bodylessPullBodyReads request.body
    eio (bodylessRecordReads register request.streamId reads)
    pure (responseOf 200 bytes)

structure BodylessD8CObservations where
  response : WireResponse
  reads : Array (UInt32 × Array BodylessBodyRead)
  frames : Array Frame

def bodylessD8CClient (register : Std.Mutex BodylessBodyRegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessD8CObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames (#[bodylessD8CRequest.frame false] ++ bodylessD8CDataFrames ++ #[bodylessD8CTrailersFrame])
  let response ← readResponse peer bodylessD8CRequest.streamId
  let reads ← eio (bodylessSnapshotReads register)
  let frames ← eio peer.log.get
  peer.close
  pure { response := response, reads := reads, frames := frames }

def runBodylessD8ArmC (dumpPath : String) : IO BodylessD8ArmResult := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : BodylessBodyRegisterState)
  removeStageDump dumpPath
  match ← withH2Route 1 (bodylessD8CHandler register) options (bodylessD8CClient register) with
  | .error error => do
      reportFailure "H2D8 bodyless-mailbox-crossing-counts Arm C: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure { ok := false }
  | .ok observed => do
      let mut ok := true
      let expectedReads : Array BodylessBodyRead :=
        #[.piece 0 bodylessD8CSeg1 false,
          .piece bodylessD8CSeg1.size bodylessD8CSeg2 false,
          .piece (bodylessD8CSeg1.size + bodylessD8CSeg2.size) bodylessD8CSeg3 false,
          .trailers bodylessD8CTrailerPairs]
      ok := (← checkBodylessReadsEq
        "H2D8 Arm C: bodyful cursor records contiguous pieces with padding stripped and exact trailers"
        expectedReads ((bodylessReadsFor observed.reads 1).getD #[])) && ok
      ok := (← checkStatus "H2D8 Arm C: response status" 200 observed.response) && ok
      ok := (← checkEqBytes "H2D8 Arm C: response echo body"
        bodylessD8CFullBody observed.response.body) && ok
      let stageOk ← checkStageMinimum
        "H2D8 Arm C: bodyful mailbox stage crossings are observed for request=1" dumpPath 1
      removeStageDump dumpPath
      pure { ok := ok && stageOk, frames := streamFramesFor observed.frames 1,
             response := observed.response }

def runBodylessD8 : IO Bool :=
  runStageChildRow "dispatch" "H2D8 bodyless-mailbox-crossing-counts-and-bodyful-control" "H2D8"

def bodylessD8Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  match dumpPath with
  | "" => pure false
  | path => do
      let armA ← runBodylessD8ArmA path
      let armB ← runBodylessD8ArmB path armA
      let armC ← runBodylessD8ArmC path
      pure (armA.ok && armB.ok && armC.ok)

def runStageChild (rowId : String) : IO Bool := do
  match rowId with
  | "H2D5" => bodylessD5Child
  | "H2D6" => bodylessD6Child
  | "H2D7" => bodylessD7Child
  | "H2D8" => bodylessD8Child
  | other => do
      reportFailure s!"bodyless diagnostic child: known row {other}"
        "the H2_STAGE_CHILD_ROW value names no bodyless row"
      pure false

/-! ## H2D9 — inline concurrent long-lived streaming streams -/

/-- A check-owned blocking gate for a scripted response source: the source's `next` is an `IO`
action running on the route's blocking pool, so it waits on a mutex/condition; `Gate` signals
when the source entered the wait so the client can observe the gated pull position. -/
structure SourceIOGate where
  state : Std.Mutex Bool
  cv : Std.Condvar
  entered : Gate

def SourceIOGate.new : IO SourceIOGate := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new,
         entered := ← Gate.new }

def SourceIOGate.release (gate : SourceIOGate) : IO Unit := do
  gate.state.atomically do
    set true
    gate.cv.notifyAll

def SourceIOGate.isReleased (gate : SourceIOGate) : IO Bool :=
  gate.state.atomically do get

def SourceIOGate.wait (gate : SourceIOGate) : IO Unit := do
  Gate.release gate.entered
  gate.state.atomicallyOnce gate.cv (pred := do pure (← get)) (k := pure ())

inductive ScriptedResponseStep where
  | piece (bytes : ByteArray)
  | waitGate (gate : SourceIOGate)
  | pieceAndRelease (bytes : ByteArray) (after : Gate)
  | end

def scriptedResponseReader (steps : List ScriptedResponseStep)
    (log : IO.Ref (Array String)) : IO Http.BodyReader := do
  let remaining ← IO.mkRef steps
  let rec pull (current : List ScriptedResponseStep) :
      IO (Http.BodyRead × List ScriptedResponseStep) := do
    match current with
    | [] => do
        log.modify fun entries => entries.push "end"
        pure (.end, [])
    | step :: rest =>
        match step with
        | .piece bytes => do
            log.modify fun entries => entries.push s!"piece:{bytes.size}"
            pure (.piece bytes, rest)
        | .pieceAndRelease bytes after => do
            log.modify fun entries => entries.push s!"piece:{bytes.size}"
            Gate.release after
            pure (.piece bytes, rest)
        | .waitGate gate => do
            log.modify fun entries => entries.push "gate"
            gate.wait
            pull rest
        | .end => do
            log.modify fun entries => entries.push "end"
            pure (.end, rest)
  pure { next := do
    let current ← remaining.get
    let (result, rest) ← pull current
    remaining.set rest
    pure result }

def scriptedResponseSource (length : Option Nat) (script : List ScriptedResponseStep)
    (log : IO.Ref (Array String)) : Http.BodySource :=
  { length := length,
    openReader := do
      log.modify fun entries => entries.push "open"
      scriptedResponseReader script log }

def responseWithSource (status : Nat) (contentLength : Nat) (source : Http.BodySource) :
    IO Http.Server.Response := do
  match Http.Header.of? "Content-Length" (toString contentLength) with
  | .ok header =>
      pure { status := { code := status }, headers := #[header], body := some source }
  | .error error =>
      throw (IO.userError s!"the check's Content-Length header is invalid: {reprStr error}")

def dynamicBytes (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

def allSourceGatesHeld (gates : Array SourceIOGate) : IO Bool := do
  let mut held := true
  for gate in gates do
    if ← SourceIOGate.isReleased gate then held := false
  pure held

def updateResponseBuilds (builds : Array (UInt32 × ResponseBuild)) (frame : Frame) :
    Except String (Array (UInt32 × ResponseBuild)) := do
  let mut found := false
  let mut out : Array (UInt32 × ResponseBuild) := #[]
  for entry in builds do
    if entry.1 == frame.streamId then
      found := true
      let next ← feedFrameToResponse entry.2 frame
      out := out.push (entry.1, next)
    else
      out := out.push entry
  if !found then
    throw s!"the server sent a frame for stream {frame.streamId}, which the row did not open"
  return out

structure ConcurrentStreamSpec where
  streamId : UInt32
  first : ByteArray
  second : ByteArray
  gate : SourceIOGate
  response : Http.Server.Response

def buildConcurrentStreams : IO (Array ConcurrentStreamSpec) := do
  let streamIds : Array UInt32 := #[1, 3, 5, 7, 9, 11, 13, 15]
  let mut specs : Array ConcurrentStreamSpec := #[]
  let mut index := 0
  for streamId in streamIds do
    let first := dynamicBytes (16 + index) (11 + index * 7)
    let second := dynamicBytes (8 + index) (23 + index * 5)
    let total := first.size + second.size
    let gate ← SourceIOGate.new
    let log ← IO.mkRef (#[] : Array String)
    let source := scriptedResponseSource (some total)
      [.piece first, .waitGate gate, .piece second, .end] log
    let response ← responseWithSource 200 total source
    specs := specs.push
      { streamId := streamId, first := first, second := second, gate := gate,
        response := response }
    index := index + 1
  pure specs

def concurrentStreamHandler (specs : Array ConcurrentStreamSpec)
    (register : Std.Mutex SerializationRegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    match specs.findSome? fun spec =>
        if spec.streamId == request.streamId then some spec else none with
    | none => throw (IO.userError s!"unexpected stream {request.streamId}")
    | some spec => do
        eio (recordHandlerEvent register (.started request.streamId))
        eio (recordHandlerEvent register (.completed request.streamId))
        pure spec.response

structure ConcurrentStreamObservation where
  streamId : UInt32
  headObserved : Bool := false
  firstDataObserved : Bool := false
  firstDataPayload : Option ByteArray := none
  firstDataEndStream : Option Bool := none
  gatesHeldAtFirstData : Bool := false
  completedOnOwnRelease : Bool := false

structure ConcurrentObservations where
  firstFrame : Frame
  secondFrame : Frame
  observations : Array ConcurrentStreamObservation
  responses : Array WireResponse
  frames : Array Frame
  registerEvents : Array HandlerEvent

partial def readConcurrentFirstData (peer : PeerClient)
    (specs : Array ConcurrentStreamSpec) (gates : Array SourceIOGate)
    (obsRef : IO.Ref (Array ConcurrentStreamObservation))
    (buildsRef : IO.Ref (Array (UInt32 × ResponseBuild))) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let obs ← eio obsRef.get
  if obs.all (fun item => item.firstDataObserved) then
    pure ()
  else do
    let frame ← peer.nextFrame
    let builds ← eio buildsRef.get
    match updateResponseBuilds builds frame with
    | .error message => throw (.userError message)
    | .ok next => eio (buildsRef.set next)
    match specs.findSome? fun spec =>
        if spec.streamId == frame.streamId then some spec else none with
    | none => readConcurrentFirstData peer specs gates obsRef buildsRef
    | some _spec =>
        let current ← eio obsRef.get
        match current.findSome? fun item =>
            if item.streamId == frame.streamId then some item else none with
        | none => readConcurrentFirstData peer specs gates obsRef buildsRef
        | some item =>
            if frame.frameType == .headers && !item.headObserved then do
              eio (obsRef.modify fun entries => entries.map fun entry =>
                if entry.streamId == item.streamId then { entry with headObserved := true }
                else entry)
              readConcurrentFirstData peer specs gates obsRef buildsRef
            else if frame.frameType == .data && !item.firstDataObserved then do
              let held ← eio (allSourceGatesHeld gates)
              let endStream :=
                Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
              let updated : ConcurrentStreamObservation :=
                { streamId := item.streamId
                  headObserved := item.headObserved
                  firstDataObserved := true
                  firstDataPayload := some frame.payload
                  firstDataEndStream := some endStream
                  gatesHeldAtFirstData := held
                  completedOnOwnRelease := item.completedOnOwnRelease }
              eio (obsRef.modify fun entries => entries.map fun entry =>
                if entry.streamId == item.streamId then updated else entry)
              readConcurrentFirstData peer specs gates obsRef buildsRef
            else
              readConcurrentFirstData peer specs gates obsRef buildsRef

partial def readStreamToCompletion (peer : PeerClient) (streamId : UInt32)
    (buildsRef : IO.Ref (Array (UInt32 × ResponseBuild))) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let builds ← eio buildsRef.get
  match builds.findSome? fun entry =>
      if entry.1 == streamId then some entry.2 else none with
  | none => throw (.userError s!"missing response build for stream {streamId}")
  | some build =>
      if build.complete then
        pure ()
      else do
        let frame ← peer.nextFrame
        let builds ← eio buildsRef.get
        match updateResponseBuilds builds frame with
        | .error message => throw (.userError message)
        | .ok next => eio (buildsRef.set next)
        readStreamToCompletion peer streamId buildsRef

def responsesFromBuilds (builds : Array (UInt32 × ResponseBuild)) : Array WireResponse :=
  builds.map fun entry =>
    { status := entry.2.status, fields := entry.2.fields, body := entry.2.body,
      trailers := entry.2.trailers }

def concurrentClient (specs : Array ConcurrentStreamSpec)
    (register : Std.Mutex SerializationRegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ConcurrentObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let gates := specs.map fun spec => spec.gate
  let initialObservations : Array ConcurrentStreamObservation :=
    specs.map fun spec => { streamId := spec.streamId }
  let obsRef ← eio (IO.mkRef initialObservations)
  let buildsRef ← eio (IO.mkRef
    (specs.map fun spec => (spec.streamId, ({} : ResponseBuild))))
  for spec in specs do
    let request : RequestSpec :=
      { streamId := spec.streamId, method := "GET", scheme := "http",
        authority := "h2.dispatch", path := s!"/stream/{spec.streamId}" }
    peer.sendFrames #[request.frame true]
  readConcurrentFirstData peer specs gates obsRef buildsRef
  let mut index := 0
  while index < specs.size do
    match specs[index]? with
    | none => pure ()
    | some spec => do
        eio (SourceIOGate.release spec.gate)
        readStreamToCompletion peer spec.streamId buildsRef
        let mut laterGatesHeld := true
        for laterIndex in [index + 1:specs.size] do
          match specs[laterIndex]? with
          | some laterSpec =>
              if ← eio (SourceIOGate.isReleased laterSpec.gate) then
                laterGatesHeld := false
          | none => pure ()
        eio (obsRef.modify fun entries => entries.map fun entry =>
          if entry.streamId == spec.streamId then
            { entry with completedOnOwnRelease := laterGatesHeld }
          else entry)
    index := index + 1
  let observations ← eio obsRef.get
  let builds ← eio buildsRef.get
  let frames ← eio peer.log.get
  let registerEvents ← eio (snapshotHandlerEvents register)
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         observations := observations, responses := responsesFromBuilds builds,
         frames := frames, registerEvents := registerEvents }

def runInlineConcurrentStreaming : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .inline }
  let specs ← buildConcurrentStreams
  let register ← Std.Mutex.new ({} : SerializationRegisterState)
  let _watchdog ← IO.asTask do
    IO.sleep 10000
    for spec in specs do
      SourceIOGate.release spec.gate
  match ← withH2Route 1 (concurrentStreamHandler specs register) options
      (concurrentClient specs register) with
  | .error error => do
      reportFailure "H2D9 inline-concurrent-streaming: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2D9 inline-concurrent-streaming: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2D9 inline-concurrent-streaming: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      let streamIds := specs.map fun spec => spec.streamId
      let startedIds := observed.registerEvents.filterMap fun event =>
        match event with
        | .started streamId => some streamId
        | .completed _ => none
      let completedIds := observed.registerEvents.filterMap fun event =>
        match event with
        | .started _ => none
        | .completed streamId => some streamId
      ok := (← checkEq
        "H2D9 inline-concurrent-streaming: every stream's handler started"
        (streamIds.qsort (· < ·)) (startedIds.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2D9 inline-concurrent-streaming: every stream's handler completed"
        (streamIds.qsort (· < ·)) (completedIds.qsort (· < ·))) && ok
      for index in [:specs.size] do
        match specs[index]?, observed.responses[index]? with
        | some spec, some response => do
            let label := s!"H2D9 inline-concurrent-streaming stream {spec.streamId}"
            match observed.observations.findSome? fun item =>
                if item.streamId == spec.streamId then some item else none with
            | none => do
                reportFailure s!"{label}: the stream observation is present"
                  "no observation recorded for the stream"
                ok := false
            | some item => do
                ok := (← checkTrue s!"{label}: response HEADERS observed" item.headObserved) && ok
                ok := (← checkTrue s!"{label}: first DATA observed" item.firstDataObserved) && ok
                ok := (← checkTrue s!"{label}: first DATA payload is recorded"
                  item.firstDataPayload.isSome) && ok
                ok := (← checkEqBytes s!"{label}: first DATA carries the stream's first piece"
                  spec.first (item.firstDataPayload.getD ByteArray.empty)) && ok
                ok := (← checkEq s!"{label}: first DATA is non-final (END_STREAM unset)"
                  (some false) item.firstDataEndStream) && ok
                ok := (← checkTrue
                  s!"{label}: first DATA arrives while all stream source gates are still held"
                  item.gatesHeldAtFirstData) && ok
                ok := (← checkTrue
                  s!"{label}: stream completes after its own gate release while later gates are held"
                  item.completedOnOwnRelease) && ok
                let total := spec.first.size + spec.second.size
                ok := (← checkStatus s!"{label}: status 200" 200 response) && ok
                ok := (← checkEq s!"{label}: Content-Length names the stream's constructed body length"
                  #[("content-length", toString total)] (contentLengthFields response)) && ok
                ok := (← checkEqBytes s!"{label}: response body equals the stream's constructed pieces"
                  (spec.first ++ spec.second) response.body) && ok
        | _, _ => do
            reportFailure
              s!"H2D9 inline-concurrent-streaming: stream spec and response {index} are present"
              "the concurrent stream list and response list have fewer entries than expected"
            ok := false
      pure ok

/-! ## H2D10 — inline reset during a live gated response -/

def resetStream1Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/live" }

def resetSiblingRequest : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/sibling" }

def resetFollowupRequest : RequestSpec :=
  { streamId := 5, method := "GET", scheme := "http", authority := "h2.dispatch",
    path := "/after-reset" }

structure ResetDuringObservations where
  firstFrame : Frame
  secondFrame : Frame
  stream1FirstData : Option Frame
  gateHeldAtFirstData : Bool
  stream1FramesAtReset : Array Frame
  siblingResponse : WireResponse
  siblingGateHeldAtCompletion : Bool
  followupResponse : WireResponse
  stream1FramesFinal : Array Frame
  sourceLog : Array String

partial def readUntilStreamComplete (peer : PeerClient) (streamId : UInt32)
    (buildRef : IO.Ref ResponseBuild) : LeanIn.Task.EAsync IO.Error Unit := do
  let build ← eio buildRef.get
  if build.complete then
    pure ()
  else do
    let frame ← peer.nextFrame
    if frame.streamId == streamId then
      match feedFrameToResponse build frame with
      | .error message => throw (.userError message)
      | .ok next => eio (buildRef.set next)
    readUntilStreamComplete peer streamId buildRef

def resetDuringResponseClient (gate1 : SourceIOGate) (doneSignal : Gate)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ResetDuringObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[resetStream1Request.frame true]
  let mut headSeen := false
  let mut firstData : Option Frame := none
  while firstData.isNone do
    let frame ← peer.nextFrame
    if frame.streamId == resetStream1Request.streamId then
      if frame.frameType == .headers then
        headSeen := true
      else if frame.frameType == .data && headSeen then
        firstData := some frame
  let gateHeldAtFirstData := !(← eio (SourceIOGate.isReleased gate1))
  let _ ← Gate.wait gate1.entered
  peer.sendFrames #[rstStreamFrame resetStream1Request.streamId 8,
    resetSiblingRequest.frame true]
  let siblingBuildRef ← eio (IO.mkRef ({} : ResponseBuild))
  readUntilStreamComplete peer resetSiblingRequest.streamId siblingBuildRef
  let siblingBuild ← eio siblingBuildRef.get
  let siblingResponse : WireResponse :=
    { status := siblingBuild.status, fields := siblingBuild.fields, body := siblingBuild.body,
      trailers := siblingBuild.trailers }
  let siblingGateHeldAtCompletion := !(← eio (SourceIOGate.isReleased gate1))
  let framesSoFar ← eio peer.log.get
  let stream1FramesAtReset := streamFramesFor framesSoFar resetStream1Request.streamId
  eio (SourceIOGate.release gate1)
  let _ ← Gate.wait doneSignal
  peer.sendFrames #[resetFollowupRequest.frame true]
  let followupBuildRef ← eio (IO.mkRef ({} : ResponseBuild))
  readUntilStreamComplete peer resetFollowupRequest.streamId followupBuildRef
  let followupBuild ← eio followupBuildRef.get
  let followupResponse : WireResponse :=
    { status := followupBuild.status, fields := followupBuild.fields, body := followupBuild.body,
      trailers := followupBuild.trailers }
  let allFrames ← eio peer.log.get
  let stream1FramesFinal := streamFramesFor allFrames resetStream1Request.streamId
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         stream1FirstData := firstData, gateHeldAtFirstData := gateHeldAtFirstData,
         stream1FramesAtReset := stream1FramesAtReset, siblingResponse := siblingResponse,
         siblingGateHeldAtCompletion := siblingGateHeldAtCompletion,
         followupResponse := followupResponse, stream1FramesFinal := stream1FramesFinal,
         sourceLog := sourceLog }

def resetResponseHandler (stream1Response siblingResponse followupResponse :
    Http.Server.Response) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    if request.streamId == resetStream1Request.streamId then
      pure stream1Response
    else if request.streamId == resetSiblingRequest.streamId then
      pure siblingResponse
    else if request.streamId == resetFollowupRequest.streamId then
      pure followupResponse
    else
      throw (IO.userError s!"unexpected stream {request.streamId}")

def runInlineResetDuringLiveResponse : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .inline }
  let p1 := dynamicBytes 24 31
  let q1 := dynamicBytes 12 47
  let q2 := dynamicBytes 10 59
  let total1 := p1.size + q1.size + q2.size
  let gate1 ← SourceIOGate.new
  let doneSignal ← Gate.new
  let log ← IO.mkRef (#[] : Array String)
  let source1 := scriptedResponseSource (some total1)
    [.piece p1, .waitGate gate1, .pieceAndRelease q1 doneSignal, .piece q2, .end] log
  let stream1Response ← responseWithSource 200 total1 source1
  let siblingFirst := dynamicBytes 32 71
  let siblingSecond := dynamicBytes 16 83
  let siblingTotal := siblingFirst.size + siblingSecond.size
  let siblingLog ← IO.mkRef (#[] : Array String)
  let siblingSource := scriptedResponseSource (some siblingTotal)
    [.piece siblingFirst, .piece siblingSecond, .end] siblingLog
  let siblingResponse ← responseWithSource 200 siblingTotal siblingSource
  let followupResponse ← fixedResponse
  let _watchdog ← IO.asTask do
    IO.sleep 10000
    SourceIOGate.release gate1
  match ← withH2Route 1
      (resetResponseHandler stream1Response siblingResponse followupResponse) options
      (resetDuringResponseClient gate1 doneSignal log) with
  | .error error => do
      reportFailure "H2D10 inline-reset-during-live-response: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2D10 inline-reset-during-live-response: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2D10 inline-reset-during-live-response: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      match observed.stream1FirstData with
      | none => do
          reportFailure
            "H2D10 inline-reset-during-live-response: stream 1 writes HEADERS and a first DATA frame"
            "no first DATA frame for stream 1 was observed"
          ok := false
      | some firstData =>
          ok := (← checkFramesEq
            "H2D10 inline-reset-during-live-response: stream 1's first DATA carries the first piece and is non-final"
            #[dataFrame 1 p1 false] #[firstData]) && ok
      ok := (← checkTrue
        "H2D10 inline-reset-during-live-response: stream 1's first DATA arrives while its source gate is still held"
        observed.gateHeldAtFirstData) && ok
      let headers1 ← match Http.Header.of? "Content-Length" (toString total1) with
        | .ok header => pure #[header]
        | .error error => throw (IO.userError s!"invalid header: {reprStr error}")
      let expectedAtReset : Array Frame :=
        #[bodylessExpectedHeadFrame 1 200 headers1 false, dataFrame 1 p1 false]
      ok := (← checkFramesEq
        "H2D10 inline-reset-during-live-response: at reset observation stream 1 has only HEADERS and its first non-final DATA"
        expectedAtReset observed.stream1FramesAtReset) && ok
      ok := (← checkTrue
        "H2D10 inline-reset-during-live-response: the sibling stream completes while stream 1's source gate is still held"
        observed.siblingGateHeldAtCompletion) && ok
      ok := (← checkStatus "H2D10 inline-reset-during-live-response: sibling status 200"
        200 observed.siblingResponse) && ok
      ok := (← checkEq
        "H2D10 inline-reset-during-live-response: sibling Content-Length names its constructed body"
        #[("content-length", toString siblingTotal)]
        (contentLengthFields observed.siblingResponse)) && ok
      ok := (← checkEqBytes
        "H2D10 inline-reset-during-live-response: sibling body equals its constructed pieces"
        (siblingFirst ++ siblingSecond) observed.siblingResponse.body) && ok
      ok := (← checkFramesEq
        "H2D10 inline-reset-during-live-response: no further response frames are written for stream 1 after reset and gate release"
        observed.stream1FramesAtReset observed.stream1FramesFinal) && ok
      let expectedLog : Array String :=
        #["open", s!"piece:{p1.size}", "gate", s!"piece:{q1.size}"]
      ok := (← checkEq
        "H2D10 inline-reset-during-live-response: the source opened, pulled piece 1, gated, and stopped after the in-flight reset-discarded pull"
        expectedLog observed.sourceLog) && ok
      ok := (← checkFixedResponse
        "H2D10 inline-reset-during-live-response: follow-up stream 5 completes on the same connection"
        observed.followupResponse) && ok
      pure ok

structure ResetControlObservations where
  firstFrame : Frame
  secondFrame : Frame
  gateHeldAtFirstData : Bool
  response : WireResponse
  frames : Array Frame

def resetControlClient (gate : SourceIOGate) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ResetControlObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[resetStream1Request.frame true]
  let buildRef ← eio (IO.mkRef ({} : ResponseBuild))
  let mut headSeen := false
  let mut firstDataSeen := false
  while !firstDataSeen do
    let frame ← peer.nextFrame
    if frame.streamId == resetStream1Request.streamId then do
      let build ← eio buildRef.get
      match feedFrameToResponse build frame with
      | .error message => throw (.userError message)
      | .ok next => eio (buildRef.set next)
      if frame.frameType == .headers then
        headSeen := true
      else if frame.frameType == .data && headSeen then
        firstDataSeen := true
  let gateHeldAtFirstData := !(← eio (SourceIOGate.isReleased gate))
  eio (SourceIOGate.release gate)
  readUntilStreamComplete peer resetStream1Request.streamId buildRef
  let build ← eio buildRef.get
  let response : WireResponse :=
    { status := build.status, fields := build.fields, body := build.body,
      trailers := build.trailers }
  let frames ← eio peer.log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         gateHeldAtFirstData := gateHeldAtFirstData, response := response,
         frames := frames }

def runInlineResetControl : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .inline }
  let p1 := dynamicBytes 20 37
  let q1 := dynamicBytes 14 53
  let total := p1.size + q1.size
  let gate ← SourceIOGate.new
  let log ← IO.mkRef (#[] : Array String)
  let source := scriptedResponseSource (some total)
    [.piece p1, .waitGate gate, .piece q1, .end] log
  let response ← responseWithSource 200 total source
  let _watchdog ← IO.asTask do
    IO.sleep 10000
    SourceIOGate.release gate
  let handler : HttpServerLeanin.H2StreamingHandler Unit :=
    fun _ _ => pure response
  match ← withH2Route 1 handler options (resetControlClient gate) with
  | .error error => do
      reportFailure "H2D10 reset-control: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2D10 reset-control: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2D10 reset-control: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkTrue
        "H2D10 reset-control: first DATA arrives while the source gate is still held"
        observed.gateHeldAtFirstData) && ok
      ok := (← checkStatus "H2D10 reset-control: status 200" 200 observed.response) && ok
      ok := (← checkEq
        "H2D10 reset-control: Content-Length names the constructed body"
        #[("content-length", toString total)] (contentLengthFields observed.response)) && ok
      ok := (← checkEqBytes "H2D10 reset-control: body equals the constructed pieces"
        (p1 ++ q1) observed.response.body) && ok
      let headers ← match Http.Header.of? "Content-Length" (toString total) with
        | .ok header => pure #[header]
        | .error error => throw (IO.userError s!"invalid header: {reprStr error}")
      let expected : Array Frame :=
        #[bodylessExpectedHeadFrame 1 200 headers false,
          dataFrame 1 p1 false, dataFrame 1 q1 false, dataFrame 1 ByteArray.empty true]
      ok := (← checkFramesEq
        "H2D10 reset-control: response frames equal HEADERS, non-final pieces, and empty final DATA"
        expected (streamFramesFor observed.frames 1)) && ok
      pure ok

/-! ## Contract run -/

def run : IO Bool := do
  let sameFixedBody ← runPin1
  let serializationMailbox ← runMailboxSerialization
  let serializationInline ← runInlineSerialization
  let bufferedBody ← runPin3
  let inlineFailure ← runPin4
  let bodylessCursor ← runBodylessD5
  let bodylessConcurrency ← runBodylessD6
  let bodylessEarly ← runBodylessD7
  let bodylessCrossings ← runBodylessD8
  let inlineConcurrent ← runInlineConcurrentStreaming
  let inlineReset ← runInlineResetDuringLiveResponse
  let inlineResetControl ← runInlineResetControl
  pure (sameFixedBody && serializationMailbox && serializationInline && bufferedBody
    && inlineFailure && bodylessCursor && bodylessConcurrency && bodylessEarly
    && bodylessCrossings && inlineConcurrent && inlineReset && inlineResetControl)

end H2DispatchContract

open H2DispatchContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv bodylessStageChildVariable with
    | some rowId => runStageChild rowId
    | none => run
  if passed then do
    IO.println "H2D dispatch contract: all assertions passed"
    pure 0
  else do
    IO.println "H2D dispatch contract: at least one assertion failed"
    pure 1

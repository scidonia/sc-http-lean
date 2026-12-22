/-
  H2C4: body octets are delivered in stream order, asserted by offset contiguity.

  Actor: a loopback peer sending one request stream whose body is fragmented across DATA frames
  (padding included) in wire order, a one-frame control, and a trailers variant.

  Boundary: the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route; the handler assembles the body.

  Given: the check starts `serveH2CarrierGroupPinnedStreaming` on its own executor with a handler that records every request
  body observation in a check-owned register and echoes the assembled body; the body segments,
  padding lengths, trailer fields, and all expected offsets are constructed by the check. No
  external network, model, clock, or file is used.

  When: the check-owned loopback client sends on fresh streams a fragmented body across mixed
  padded and unpadded DATA frames ending with END_STREAM, the same body in one unpadded DATA frame,
  and a fragmented body ended with a trailers HEADERS block carrying END_STREAM.

  Then: the handler's recorded pieces start at offset 0, each later offset equals the previous
  offset plus the previous piece's length with no gap or overlap, only the final piece carries
  END_STREAM, and the assembled bytes equal the exact application octets the client sent; the
  wire echoes equal the sent bytes and the fragmented and one-frame control echoes are
  byte-identical; and the trailers variant reports `.trailers` with the sent fields after the final
  piece.

  Why: body octets must reach the handler in wire order with the pure core's cumulative offsets,
  independent of frame fragmentation and padding. Mixed bodyless and bodyful streams on one
  connection preserve the bodyless constant `.end` cursor and the bodyful pieces/trailers order
  while the bodyless response is written through the direct mailbox worker.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-body-order-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-body-order-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync

open Http
open HttpServerLeanin
open H2Peer

namespace H2BodyOrderContract

/-! ## Check-owned body observations -/

inductive BodyObservation where
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (fields : Array (String × String))
  | end
  | error (detail : String)
deriving Inhabited

structure StreamRecord where
  streamId : UInt32
  bytes : ByteArray := ByteArray.empty
  observations : Array BodyObservation := #[]
  completed : Bool := false

structure RegisterState where
  records : Array StreamRecord := #[]

def recordStream (register : Std.Mutex RegisterState) (streamId : UInt32)
    (bytes : ByteArray) (observations : Array BodyObservation) : IO Unit :=
  register.atomically do
    let before ← get
    let records := before.records.map fun record =>
      if record.streamId == streamId then
        { record with bytes := bytes, observations := observations, completed := true }
      else record
    let records :=
      if records.any (fun record => record.streamId == streamId) then records
      else records.push { streamId := streamId, bytes := bytes, observations := observations,
                          completed := true }
    set { before with records := records }

def snapshotRegister (register : Std.Mutex RegisterState) : IO RegisterState :=
  register.atomically do pure (← get)

def findRecord (state : RegisterState) (streamId : UInt32) : Option StreamRecord :=
  state.records.findSome? fun record =>
    if record.streamId == streamId then some record else none

/-! ## Constructed segments, frames, and requests -/

def segment1 : ByteArray := "alpha-".toUTF8
def segment2 : ByteArray := "bravo-".toUTF8
def segment3 : ByteArray := "charlie-".toUTF8
def segment4 : ByteArray := "delta".toUTF8

def fullBody : ByteArray := segment1 ++ segment2 ++ segment3 ++ segment4
def trailerBody : ByteArray := segment1 ++ segment2 ++ segment3

def requestFrag : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := "h2.body",
    path := "/frag" }

def requestControl : RequestSpec :=
  { streamId := 3, method := "POST", scheme := "http", authority := "h2.body",
    path := "/control" }

def requestTrailers : RequestSpec :=
  { streamId := 5, method := "POST", scheme := "http", authority := "h2.body",
    path := "/trailers" }

def trailerFieldPairs : Array (String × String) :=
  #[("x-trailer", "done"), ("x-extra", "value")]

def trailerFields : Array Http.H2.Codec.Hpack.HeaderField :=
  trailerFieldPairs.map fun field => headerField field.1 field.2

/-- The fragmented body: mixed PADDED and unpadded DATA frames, END_STREAM on the final frame. -/
def fragFrames : Array Frame :=
  #[dataFrame requestFrag.streamId segment1 false (some 3),
    dataFrame requestFrag.streamId segment2 false none,
    dataFrame requestFrag.streamId segment3 false (some 1),
    dataFrame requestFrag.streamId segment4 true none]

def controlFrame : Frame :=
  dataFrame requestControl.streamId fullBody true none

def trailerBodyFrames : Array Frame :=
  #[dataFrame requestTrailers.streamId segment1 false (some 2),
    dataFrame requestTrailers.streamId segment2 false none,
    dataFrame requestTrailers.streamId segment3 false none]

def trailersFrame : Frame :=
  headersFrame requestTrailers.streamId trailerFields true

def fragSegments : Array ByteArray := #[segment1, segment2, segment3, segment4]
def controlSegments : Array ByteArray := #[fullBody]
def trailerSegments : Array ByteArray := #[segment1, segment2, segment3]

/-! ## Handler -/

def pullAllBody (reader : HttpServerLeanin.H2BodyReader) :
    LeanIn.Task.EAsync IO.Error (ByteArray × Array BodyObservation) := do
  let mut bytes := ByteArray.empty
  let mut observations : Array BodyObservation := #[]
  let mut done := false
  while !done do
    match ← reader.next with
    | .piece offset chunk endStream => do
        bytes := bytes ++ chunk
        observations := observations.push (.piece offset chunk endStream)
        if endStream then done := true
    | .trailers trailers => do
        observations := observations.push
          (.trailers (trailers.map fun (header : Http.Header) => (header.name, header.value)))
        done := true
    | .end => do
        observations := observations.push .end
        done := true
    | .error detail => do
        observations := observations.push (.error detail)
        done := true
  pure (bytes, observations)

def handler (register : Std.Mutex RegisterState) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    let (bytes, observations) ← pullAllBody request.body
    eio (recordStream register request.streamId bytes observations)
    pure (responseOf 200 bytes)

/-! ## Loopback client -/

structure Observations where
  firstFrame : Frame
  secondFrame : Frame
  responseFrag : WireResponse
  responseControl : WireResponse
  responseTrailers : WireResponse
  register : RegisterState

def client (register : Std.Mutex RegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames (#[requestFrag.frame false] ++ fragFrames)
  let responseFrag ← readResponse peer requestFrag.streamId
  peer.sendFrames #[requestControl.frame false, controlFrame]
  let responseControl ← readResponse peer requestControl.streamId
  peer.sendFrames (#[requestTrailers.frame false] ++ trailerBodyFrames ++ #[trailersFrame])
  let responseTrailers ← readResponse peer requestTrailers.streamId
  let register ← eio (snapshotRegister register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, responseFrag := responseFrag,
      responseControl := responseControl, responseTrailers := responseTrailers,
      register := register }

/-! ## Assertions over recorded observations -/

def piecesOf (observations : Array BodyObservation) :
    Array (Nat × ByteArray × Bool) :=
  observations.filterMap fun observation =>
    match observation with
    | .piece offset bytes endStream => some (offset, bytes, endStream)
    | _ => none

def lastObservation? (observations : Array BodyObservation) : Option BodyObservation :=
  if observations.size == 0 then none else some observations[observations.size - 1]!

def assembledOf (observations : Array BodyObservation) : ByteArray :=
  (piecesOf observations).foldl (fun acc piece => acc ++ piece.2.1) ByteArray.empty

def expectedOffsets (segments : Array ByteArray) : Array (Nat × Nat) :=
  Id.run do
    let mut out : Array (Nat × Nat) := #[]
    let mut offset := 0
    for segment in segments do
      out := out.push (offset, segment.size)
      offset := offset + segment.size
    return out

/-- Assert one stream's recorded pieces against the constructed fragment segments: contiguous
offsets, only the final piece carrying END_STREAM (when the request ended with DATA), and the
exact application octets. -/
def checkPieces (label : String) (segments : Array ByteArray)
    (expectFinalEndStream : Bool) (observations : Array BodyObservation) : IO Bool := do
  let pieces := piecesOf observations
  let expected := expectedOffsets segments
  let mut ok := true
  ok := (← checkEq s!"{label}: piece count" segments.size pieces.size) && ok
  let firstOffsetOk :=
    pieces.size != 0 && pieces[0]!.1 == 0
  ok := (← checkTrue s!"{label}: first offset is 0" firstOffsetOk) && ok
  let mut contiguous := pieces.size != 0
  let mut index := 1
  while index < pieces.size do
    let previous := pieces[index - 1]!
    let current := pieces[index]!
    if current.1 != previous.1 + previous.2.1.size then contiguous := false
    index := index + 1
  ok := (← checkTrue s!"{label}: each offset continues the previous offset plus its length (no gap or overlap)"
    contiguous) && ok
  let mut endFlagsOk := pieces.size != 0
  for pieceIndex in [:pieces.size] do
    let expectedEnd := expectFinalEndStream && pieceIndex + 1 == pieces.size
    if pieces[pieceIndex]!.2.2 != expectedEnd then endFlagsOk := false
  let endLabel :=
    if expectFinalEndStream then
      s!"{label}: only the final piece carries END_STREAM"
    else
      s!"{label}: no body piece carries END_STREAM before the trailers block"
  ok := (← checkTrue endLabel endFlagsOk) && ok
  let mut matchesFrames := pieces.size == expected.size
  if matchesFrames then
    for pieceIndex in [:pieces.size] do
      let piece := pieces[pieceIndex]!
      let want := expected[pieceIndex]!
      let segment := segments[pieceIndex]!
      let expectedEnd := expectFinalEndStream && pieceIndex + 1 == pieces.size
      if piece.1 != want.1 || piece.2.1 != segment || piece.2.2 != expectedEnd then
        matchesFrames := false
  ok := (← checkTrue s!"{label}: recorded pieces match the constructed frames with padding stripped"
    matchesFrames) && ok
  let expectedBody := segments.foldl (· ++ ·) ByteArray.empty
  let assembled := assembledOf observations
  ok := (← checkEqBytes s!"{label}: assembled body equals the sent application octets"
    expectedBody assembled) && ok
  pure ok

def checkTrailersReported (label : String) (expected : Array (String × String))
    (observations : Array BodyObservation) : IO Bool := do
  match lastObservation? observations with
  | some (.trailers fields) =>
      checkEq s!"{label}: the cursor reports .trailers with the sent fields after the final piece"
        expected fields
  | some other => do
      reportFailure
        s!"{label}: the cursor reports .trailers with the sent fields after the final piece"
        s!"the final observation was not trailers: {reprStr (toString (match other with | .end => "end" | .error d => "error " ++ d | .piece _ _ _ => "piece" | .trailers _ => "trailers"))}"
      pure false
  | none => do
      reportFailure
        s!"{label}: the cursor reports .trailers with the sent fields after the final piece"
        "no body observation was recorded"
      pure false

def recordBytes (state : RegisterState) (streamId : UInt32) : ByteArray :=
  match findRecord state streamId with
  | some record => record.bytes
  | none => ByteArray.empty

def recordCompleted (state : RegisterState) (streamId : UInt32) : Bool :=
  match findRecord state streamId with
  | some record => record.completed
  | none => false

/-! ## Mixed bodyless/bodyful row and stage child diagnostic -/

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

def bodylessExpectedHeadFrame (streamId : UInt32) (status : Nat) (headers : Array Http.Header)
    (endStream : Bool := false) : Frame :=
  let flags :=
    if endStream then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders Http.H2.Codec.Flags.endStream
    else Http.H2.Codec.Flags.endHeaders
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := Http.H2.Server.encodeResponseHead ({ code := status } : Http.Status) headers }

def bodylessResponseFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFramesFor frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data

def bodylessCheckFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def bodylessObservationOf (read : H2BodyRead) : BodyObservation :=
  match read with
  | .piece offset bytes endStream => .piece offset bytes endStream
  | .trailers trailers =>
      .trailers (trailers.map fun (header : Http.Header) => (header.name, header.value))
  | .end => .end
  | .error detail => .error detail

def bodylessRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.body",
    path := "/bodyless" }

def bodylessMixedRequest : RequestSpec :=
  { streamId := 3, method := "POST", scheme := "http", authority := "h2.body",
    path := "/mixed-frag" }

def bodylessBody : ByteArray := "bodyless-ok".toUTF8

def bodylessSeg1 : ByteArray := "mixed-alpha-".toUTF8
def bodylessSeg2 : ByteArray := "mixed-bravo-".toUTF8
def bodylessSeg3 : ByteArray := "mixed-charlie".toUTF8
def bodylessMixedBody : ByteArray := bodylessSeg1 ++ bodylessSeg2 ++ bodylessSeg3

def bodylessSegments : Array ByteArray := #[bodylessSeg1, bodylessSeg2, bodylessSeg3]

def bodylessMixedTrailerPairs : Array (String × String) :=
  #[("x-trailer", "done"), ("x-extra", "value")]

def bodylessMixedFrames : Array Frame :=
  #[dataFrame 3 bodylessSeg1 false (some 3),
    dataFrame 3 bodylessSeg2 false none,
    dataFrame 3 bodylessSeg3 false (some 1),
    headersFrame 3 (bodylessMixedTrailerPairs.map fun pair => headerField pair.1 pair.2) true]

def bodylessB1Handler (register : Std.Mutex RegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    if request.streamId == bodylessRequest.streamId then do
      let r1 ← request.body.next
      let r2 ← request.body.next
      let reads : Array BodyObservation := #[bodylessObservationOf r1, bodylessObservationOf r2]
      eio (recordStream register request.streamId ByteArray.empty reads)
      pure (responseOf 200 bodylessBody)
    else do
      let (bytes, observations) ← pullAllBody request.body
      eio (recordStream register request.streamId bytes observations)
      pure (responseOf 200 bytes)

structure BodylessB1Observations where
  firstFrame : Frame
  secondFrame : Frame
  responseBodyless : WireResponse
  responseMixed : WireResponse
  register : RegisterState
  frames : Array Frame

def bodylessB1Client (register : Std.Mutex RegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessB1Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames (#[bodylessRequest.frame true, bodylessMixedRequest.frame false]
    ++ bodylessMixedFrames)
  let responses ← readResponses peer #[bodylessRequest.streamId, bodylessMixedRequest.streamId]
  let register ← eio (snapshotRegister register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      responseBodyless := responses[0]!, responseMixed := responses[1]!,
      register := register, frames := frames }

def runBodylessB1Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : RegisterState)
  match ← withH2Route 1 (bodylessB1Handler register) options (bodylessB1Client register) with
  | .error error => do
      reportFailure "H2B1 mixed-bodyless-bodyful-order-trailers: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      match findRecord observed.register bodylessRequest.streamId with
      | none => do
          reportFailure
            "H2B1 mixed-bodyless-bodyful-order-trailers: the bodyless stream record is present"
            "no handler record for stream 1"
          ok := false
      | some record => do
          let twoEnds :=
            record.observations.size == 2 &&
              match record.observations[0]!, record.observations[1]! with
              | .end, .end => true
              | _, _ => false
          ok := (← checkTrue
            "H2B1 mixed-bodyless-bodyful-order-trailers: stream 1 bodyless cursor observes .end twice"
            twoEnds) && ok
          ok := (← checkTrue
            "H2B1 mixed-bodyless-bodyful-order-trailers: stream 1 bodyless handler completed"
            record.completed) && ok
      match findRecord observed.register bodylessMixedRequest.streamId with
      | none => do
          reportFailure
            "H2B1 mixed-bodyless-bodyful-order-trailers: the bodyful stream record is present"
            "no handler record for stream 3"
          ok := false
      | some record => do
          ok := (← checkTrue
            "H2B1 mixed-bodyless-bodyful-order-trailers: stream 3 bodyful handler completed"
            record.completed) && ok
          ok := (← checkPieces "H2B1 mixed bodyful" bodylessSegments false record.observations) && ok
          ok := (← checkTrailersReported "H2B1 mixed trailers" bodylessMixedTrailerPairs
            record.observations) && ok
          ok := (← checkEq
            "H2B1 mixed-bodyless-bodyful-order-trailers: stream 3 observations are the pieces followed by trailers"
            (bodylessSegments.size + 1) record.observations.size) && ok
          ok := (← checkEqBytes
            "H2B1 mixed-bodyless-bodyful-order-trailers: stream 3 handler body equals the constructed trailers body"
            bodylessMixedBody record.bytes) && ok
      ok := (← checkStatus
        "H2B1 mixed-bodyless-bodyful-order-trailers: bodyless stream status"
        200 observed.responseBodyless) && ok
      ok := (← checkEqBytes
        "H2B1 mixed-bodyless-bodyful-order-trailers: bodyless stream body"
        bodylessBody observed.responseBodyless.body) && ok
      let expectedBodylessFrames : Array Frame :=
        #[bodylessExpectedHeadFrame bodylessRequest.streamId 200 #[] false,
          dataFrame bodylessRequest.streamId bodylessBody false,
          dataFrame bodylessRequest.streamId ByteArray.empty true]
      ok := (← bodylessCheckFramesEq
        "H2B1 mixed-bodyless-bodyful-order-trailers: bodyless response frames equal the head, non-final body DATA, and empty final DATA sequence"
        expectedBodylessFrames
        (bodylessResponseFramesFor observed.frames bodylessRequest.streamId)) && ok
      ok := (← checkStatus
        "H2B1 mixed-bodyless-bodyful-order-trailers: bodyful stream status"
        200 observed.responseMixed) && ok
      ok := (← checkEqBytes
        "H2B1 mixed-bodyless-bodyful-order-trailers: bodyful echo response body"
        bodylessMixedBody observed.responseMixed.body) && ok
      let expectedMixedFrames : Array Frame :=
        #[bodylessExpectedHeadFrame bodylessMixedRequest.streamId 200 #[] false,
          dataFrame bodylessMixedRequest.streamId bodylessMixedBody false,
          dataFrame bodylessMixedRequest.streamId ByteArray.empty true]
      ok := (← bodylessCheckFramesEq
        "H2B1 mixed-bodyless-bodyful-order-trailers: bodyful response frames equal the head, non-final body DATA, and empty final DATA sequence"
        expectedMixedFrames
        (bodylessResponseFramesFor observed.frames bodylessMixedRequest.streamId)) && ok
      pure ok

def runBodylessB1 : IO Bool :=
  runStageChildRow "body-order" "H2B1 mixed-bodyless-bodyful-order-trailers" "H2B1"

def bodylessB1Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessB1Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2B1 mixed-bodyless-bodyful-order-trailers: stage crossing counts for request=1" path 1 4 5
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def runStageChild (rowId : String) : IO Bool := do
  match rowId with
  | "H2B1" => bodylessB1Child
  | other => do
      reportFailure s!"bodyless diagnostic child: known row {other}"
        "the H2_STAGE_CHILD_ROW value names no bodyless row"
      pure false

/-! ## Response-trailer route rows (H2B2 / H2B3) -/

inductive TrailerRouteShape where
  | groupMailbox
  | groupInline
  | inlineGroup
  | single

def trailerShapeLabel : TrailerRouteShape → String
  | .groupMailbox => "group-mailbox"
  | .groupInline => "group-inline"
  | .inlineGroup => "inline-group"
  | .single => "single-pinned"

def describePinnedRouteFailure : LeanIn.Runtime.PinnedServeFailure → String
  | .refused refusal =>
      match refusal with
      | .nonOwner => ".refused .nonOwner"
      | .unregisteredThread => ".refused .unregisteredThread"
      | .stoppedLane => ".refused .stoppedLane"
  | .failed cause =>
      match cause with
      | .userError message => s!".failed ({message})"
      | other => s!".failed ({toString other})"

structure TrailerRouteRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except IO.Error Unit)
  failures : Array FailureObservation

private def withTrailerRouteCore {α : Type}
    (shape : TrailerRouteShape) (connections : Nat)
    (handler : H2TrailerStreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (serverSettings : Http.H2.ServerSettings) (inlinePrefetch : Bool)
    (stop? : Option (LeanIn.Task.Task Unit))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α × Option (Except IO.Error Unit)) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let readControls : ReadControls := { stop? := stop? }
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        match shape with
        | .groupMailbox | .groupInline =>
            let dispatch : H2Dispatch :=
              match shape with
              | .groupMailbox => .mailbox
              | _ => .inline
            let options : H2Options :=
              { serverSettings := serverSettings, dispatch := dispatch,
                readControls := readControls,
                inlineResponsePrefetch := inlinePrefetch }
            let (_carriers, outcome) ←
              serveH2CarrierGroupPinnedStreamingTrailers executor () 1
                (LeanIn.Runtime.loopback 0) handler onFailure options
                (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
            routeOutcomeRef.set (some outcome)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
        | .inlineGroup =>
            let options : H2InlineOptions :=
              { serverSettings := serverSettings, readControls := readControls,
                inlineResponsePrefetch := inlinePrefetch }
            let (_carriers, outcome) ←
              serveH2CarrierGroupPinnedStreamingInlineTrailers executor () 1
                (LeanIn.Runtime.loopback 0) handler onFailure options
                (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
            routeOutcomeRef.set (some outcome)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
        | .single =>
            let options : H2InlineOptions :=
              { serverSettings := serverSettings, readControls := readControls,
                inlineResponsePrefetch := inlinePrefetch }
            let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
              serveH2SinglePinnedStreamingTrailers loop executor () 
                (LeanIn.Runtime.loopback 0) handler onFailure options
                (count? := some connections)
                (announce := fun address _ => Announce.publish announce address)
            let outcome : Except IO.Error Unit :=
              match result with
              | .ok () => .ok ()
              | .error failure =>
                  .error (.userError (describePinnedRouteFailure failure))
            routeOutcomeRef.set (some outcome)
            match outcome with
            | .ok () => pure ()
            | .error error => throw error
      catch error =>
        if (← routeOutcomeRef.get).isNone then
          routeOutcomeRef.set (some (.error error))
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (.error error, ← routeOutcomeRef.get)
  | .ok address => do
      let port :=
        match address with
        | .v4 bound => bound.port.toNat
        | .v6 bound => bound.port.toNat
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _ => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      pure (outcome, ← routeOutcomeRef.get)

def withTrailerRoute {α : Type} (shape : TrailerRouteShape) (connections : Nat)
    (handler : H2TrailerStreamingHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (serverSettings : Http.H2.ServerSettings := {})
    (inlinePrefetch : Bool := false)
    (stop? : Option (LeanIn.Task.Task Unit) := none)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (TrailerRouteRun α) := do
  let (outcome, routeOutcome?) ← withTrailerRouteCore shape connections handler
    (recordFailure failures) serverSettings inlinePrefetch stop? client
  pure { clientResult := outcome, routeOutcome? := routeOutcome?,
         failures := ← snapshotFailures failures }

/-! ### Source logs and constructed response fixtures -/

structure TrailerLog where
  state : Std.Mutex (Array String)
  cv : Std.Condvar

def TrailerLog.new : IO TrailerLog := do
  let state ← Std.Mutex.new (#[] : Array String)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def TrailerLog.record (log : TrailerLog) (entry : String) : IO Unit :=
  log.state.atomically do
    set ((← get).push entry)
    log.cv.notifyAll

def TrailerLog.snapshot (log : TrailerLog) : IO (Array String) :=
  log.state.atomically do pure (← get)

def TrailerLog.waitForEntry (log : TrailerLog) (entry : String) : IO Unit :=
  log.state.atomicallyOnce log.cv
    (pred := do return (← get).contains entry)
    (k := pure ())

def countLogEntry (entries : Array String) (target : String) : Nat :=
  entries.foldl (fun count entry => if entry == target then count + 1 else count) 0

def trailerScriptedSource (pieces : Array ByteArray) (length : Option Nat)
    (log : TrailerLog) : Http.BodySource :=
  { length := length
    openReader := do
      log.record "open"
      let index ← IO.mkRef 0
      let ended ← IO.mkRef false
      pure { next := do
        let current ← index.get
        if current < pieces.size then do
          index.set (current + 1)
          let piece := pieces[current]!
          log.record s!"piece:{piece.size}"
          pure (.piece piece)
        else do
          let already ← ended.modifyGet fun done => (done, true)
          if !already then log.record "end"
          pure .end } }

def attestedTrailerLoggingSource (bytes : ByteArray) (log : TrailerLog) :
    Http.BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        log.record "open"
        let stage ← IO.mkRef (0 : Nat)
        pure { next := do
          let current ← stage.get
          if current == 0 && !bytes.isEmpty then do
            stage.set 1
            log.record s!"piece:{bytes.size}"
            pure (.piece bytes)
          else if current < 2 then do
            stage.set 2
            log.record "end"
            pure .end
          else pure .end } }

def trailerPairsToHeaders (pairs : Array (String × String)) : IO (Array Http.Header) := do
  let mut headers : Array Http.Header := #[]
  for pair in pairs do
    match Http.Header.of? pair.1 pair.2 with
    | .ok header => headers := headers.push header
    | .error error =>
        throw (IO.userError
          s!"the trailer fixture pair {reprStr pair} was refused: {reprStr error}")
  pure headers

def routeHeadPairs : Array (String × String) := #[("X-Head", "value")]
def routeHeadExpectedPairs : Array (String × String) := #[("x-head", "value")]
def routeTrailerPairs : Array (String × String) :=
  #[("X-Trailer-A", "one"), ("x-trailer-b", "two")]
def routeTrailerExpectedPairs : Array (String × String) :=
  #[("x-trailer-a", "one"), ("x-trailer-b", "two")]

def routePiece1 : ByteArray := "first-".toUTF8
def routePiece2 : ByteArray := "second".toUTF8
def routeBody : ByteArray := routePiece1 ++ routePiece2

def trailerHasEndStream (frame : Frame) : Bool :=
  Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream

def trailerHasEndHeaders (frame : Frame) : Bool :=
  Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders

def trailerFrameFor (streamId : UInt32) (trailers : Array Http.Header) : Frame :=
  { frameType := .headers,
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
      Http.H2.Codec.Flags.endStream,
    streamId := streamId,
    payload := Http.H2.Server.encodeResponseTrailers trailers }

def trailerResponseFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFramesFor frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data

def trailerCheckFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def closedConnectionFailureDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def checkTrailerNoStreamFailure (label : String)
    (failures : Array FailureObservation) : IO Bool :=
  let onlyClosed :=
    failures.isEmpty || failures == #[FailureObservation.connection closedConnectionFailureDetail]
  if onlyClosed then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected no stream failure and at most the connection-closed row, got {reprStr failures}"
    pure false

def checkTrailerStreamFailure (label : String) (streamId : UInt32) (detail : String)
    (failures : Array FailureObservation) : IO Bool :=
  let okRows :=
    match failures.toList with
    | [FailureObservation.stream id d] => id == streamId && d == detail
    | [FailureObservation.stream id d, FailureObservation.connection c] =>
        id == streamId && d == detail && c == closedConnectionFailureDetail
    | _ => false
  if okRows then do
    reportPass label
    pure true
  else do
    reportFailure label
      s!"expected the stream-scoped refusal (and at most the connection-closed row), got {reprStr failures}"
    pure false

def checkUniformTrailerFreeFrames (label : String) (frames : Array Frame)
    (streamId : UInt32) (headHeaders : Array Http.Header)
    (expectedBody : ByteArray) : IO Bool := do
  let response := trailerResponseFramesFor frames streamId
  let headers := response.filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
  let data := response.filter fun frame => frame.frameType == .data
  let mut ok := true
  ok := (← checkEq s!"{label}: exactly one response HEADERS block and no trailing block"
    (some 1) (some headers.size)) && ok
  let firstOk :=
    match response[0]? with
    | some frame =>
        frame.frameType == .headers && !trailerHasEndStream frame
          && frame.payload == Http.H2.Server.encodeResponseHead { code := 200 } headHeaders
    | none => false
  ok := (← checkTrue s!"{label}: the first frame is HEADERS without END_STREAM carrying the constructed head"
    firstOk) && ok
  let lastDataOk :=
    match data[data.size - 1]? with
    | some frame => frame.payload.isEmpty && trailerHasEndStream frame
    | none => false
  ok := (← checkTrue s!"{label}: the final DATA frame is empty and carries END_STREAM"
    lastDataOk) && ok
  let earlierOk := Id.run do
    let mut result := true
    let mut index := 0
    while index < data.size do
      match data[index]? with
      | some frame =>
        if index + 1 < data.size then
          if frame.payload.isEmpty || trailerHasEndStream frame then result := false
      | none => result := false
      index := index + 1
    return result
  ok := (← checkTrue s!"{label}: every earlier DATA frame is non-empty and non-final"
    earlierOk) && ok
  let payload := data.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty
  ok := (← checkEqBytes s!"{label}: concatenated DATA payload equals the constructed body"
    expectedBody payload) && ok
  pure ok

def checkZeroWindowTrailerFrames (label : String) (frames : Array Frame)
    (streamId : UInt32) (expectedBody : ByteArray)
    (expectedTrailers : Array Http.Header) : IO Bool := do
  let response := trailerResponseFramesFor frames streamId
  let mut ok := true
  let firstOk :=
    match response[0]? with
    | some frame => frame.frameType == .headers && !trailerHasEndStream frame
    | none => false
  ok := (← checkTrue s!"{label}: response starts with HEADERS without END_STREAM" firstOk) && ok
  let lastOk :=
    match response[response.size - 1]? with
    | some frame =>
        frame.frameType == .headers && trailerHasEndStream frame && trailerHasEndHeaders frame
          && frame.payload == Http.H2.Server.encodeResponseTrailers expectedTrailers
    | none => false
  ok := (← checkTrue s!"{label}: the final frame is trailing HEADERS with END_STREAM and END_HEADERS"
    lastOk) && ok
  let middle := if response.size >= 2 then response.extract 1 (response.size - 1) else #[]
  let data := middle.filter fun frame => frame.frameType == .data
  let allData := middle.all fun frame => frame.frameType == .data
  ok := (← checkTrue s!"{label}: body DATA frames sit between the head and trailing block"
    (allData && !data.isEmpty)) && ok
  let noFinalData := data.all fun frame => !trailerHasEndStream frame && !frame.payload.isEmpty
  ok := (← checkTrue s!"{label}: every body DATA frame is non-final and non-empty (no empty final DATA)"
    noFinalData) && ok
  let payload := data.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty
  ok := (← checkEqBytes s!"{label}: body DATA payload equals the constructed body"
    expectedBody payload) && ok
  pure ok

def checkDeferredTrailers (label : String) (frames : Array Frame) (streamId : UInt32) :
    IO Bool := do
  let response := trailerResponseFramesFor frames streamId
  let headers := response.filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
  let data := response.filter fun frame => frame.frameType == .data
  let mut ok := true
  ok := (← checkEq s!"{label}: only the response head HEADERS is present"
    (some 1) (some headers.size)) && ok
  ok := (← checkEq s!"{label}: no DATA frame is written under the zero window"
    (some 0) (some data.size)) && ok
  let firstOk :=
    match headers[0]? with
    | some frame => frame.frameType == .headers && !trailerHasEndStream frame
    | none => false
  ok := (← checkTrue s!"{label}: the head HEADERS carries no END_STREAM" firstOk) && ok
  pure ok

def trailerHandshake (peer : PeerClient)
    (settings : Array Http.H2.Codec.Settings.Setting := Http.H2.clientSettings) :
    LeanIn.Task.EAsync IO.Error (Frame × Frame) := do
  peer.sendHandshake settings
  let first ← peer.nextFrame
  let second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  pure (first, second)

def trailerZeroWindowSettings : Array Http.H2.Codec.Settings.Setting :=
  #[{ id := .enablePush, value := 0 }, { id := .initialWindowSize, value := 0 }]

def trailerPingFrame : Frame :=
  { frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7] }

partial def awaitTrailerPingAck (peer : PeerClient) :
    LeanIn.Task.EAsync IO.Error Frame := do
  let frame ← peer.nextFrame
  if frame.frameType == .ping
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
    pure frame
  else awaitTrailerPingAck peer

partial def readTrailerResponseFrom (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) : LeanIn.Task.EAsync IO.Error WireResponse := do
  if build.complete then
    pure { status := build.status, fields := build.fields, body := build.body,
           trailers := build.trailers }
  else
    match ← PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the stream response completed")
    | some frame =>
        if frame.streamId == streamId then
          match feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => readTrailerResponseFrom peer streamId next
        else readTrailerResponseFrom peer streamId build

partial def collectTrailerFramesUntilClose (peer : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  match ← PeerClient.nextFrame? peer with
  | some _ => collectTrailerFramesUntilClose peer
  | none => do
      let leftover ← eio peer.buffer.get
      let frames ← eio peer.log.get
      pure (frames, leftover)

/-! ### H2B2 — wire parity across the trailer-aware route shapes -/

structure TrailerWireObservations where
  responseTrailers : WireResponse
  responseControl : WireResponse
  frames : Array Frame
  trailerLog : Array String
  controlLog : Array String

def trailerWireHandler (headHeaders trailers : Array Http.Header)
    (trailerLog controlLog : TrailerLog) : H2TrailerStreamingHandler Unit :=
  fun _ request => do
    if request.head.path == "/trailers" then
      pure { head :=
               { status := { code := 200 }, headers := headHeaders,
                 body := some (trailerScriptedSource #[routePiece1, routePiece2]
                   (some routeBody.size) trailerLog) },
             trailers := trailers }
    else
      pure { head :=
               { status := { code := 200 }, headers := headHeaders,
                 body := some (trailerScriptedSource #[routePiece1, routePiece2]
                   (some routeBody.size) controlLog) },
             trailers := #[] }

def trailerWireRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.trailers",
    path := "/trailers" }

def trailerControlRequest : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.trailers",
    path := "/control" }

def trailerWireClient (trailerLog controlLog : TrailerLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TrailerWireObservations := do
  let peer ← PeerClient.connect port
  let _ ← trailerHandshake peer
  peer.sendFrames #[trailerWireRequest.frame true, trailerControlRequest.frame true]
  let responses ← readResponses peer #[trailerWireRequest.streamId,
    trailerControlRequest.streamId]
  let frames ← eio peer.log.get
  let trailerLog ← eio (TrailerLog.snapshot trailerLog)
  let controlLog ← eio (TrailerLog.snapshot controlLog)
  peer.close
  pure { responseTrailers := responses[0]!, responseControl := responses[1]!,
         frames := frames, trailerLog := trailerLog, controlLog := controlLog }

def runTrailerWireArm (shape : TrailerRouteShape) : IO Bool := do
  let label := s!"H2B2 response-trailers-wire-parity ({trailerShapeLabel shape})"
  let headHeaders ← trailerPairsToHeaders routeHeadPairs
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let trailerLog ← TrailerLog.new
  let controlLog ← TrailerLog.new
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withTrailerRoute shape 1
      (trailerWireHandler headHeaders trailers trailerLog controlLog)
      failures (client := trailerWireClient trailerLog controlLog) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok observed, routeOutcome?, failures := failuresObserved } => do
      let mut ok := true
      ok := (← checkTrue s!"{label}: the route returns .ok ()"
        (match routeOutcome? with | some (.ok ()) => true | _ => false)) && ok
      ok := (← checkTrailerNoStreamFailure s!"{label}: no stream failure callback row is reported"
        failuresObserved) && ok
      let expectedTrailerFrames : Array Frame :=
        #[bodylessExpectedHeadFrame 1 200 headHeaders false,
          dataFrame 1 routePiece1 false,
          dataFrame 1 routePiece2 false,
          trailerFrameFor 1 trailers]
      ok := (← trailerCheckFramesEq
        s!"{label}: trailer response frames are head, non-final body pieces, then trailing HEADERS END_STREAM with no empty final DATA"
        expectedTrailerFrames (streamFramesFor observed.frames 1)) && ok
      ok := (← checkStatus s!"{label}: trailer response status" 200 observed.responseTrailers) && ok
      ok := (← checkEq s!"{label}: parsed response headers match constructed order"
        routeHeadExpectedPairs observed.responseTrailers.fields) && ok
      ok := (← checkEqBytes s!"{label}: parsed response body equals the constructed pieces"
        routeBody observed.responseTrailers.body) && ok
      ok := (← checkEq s!"{label}: parsed response trailers match constructed lowercased order"
        routeTrailerExpectedPairs observed.responseTrailers.trailers) && ok
      let expectedControlFrames : Array Frame :=
        #[bodylessExpectedHeadFrame 3 200 headHeaders false,
          dataFrame 3 routePiece1 false,
          dataFrame 3 routePiece2 false,
          dataFrame 3 ByteArray.empty true]
      ok := (← trailerCheckFramesEq
        s!"{label}: trailer-free control frames are uniform HEADERS, non-final DATA, empty final DATA with no trailing HEADERS"
        expectedControlFrames (streamFramesFor observed.frames 3)) && ok
      ok := (← checkStatus s!"{label}: trailer-free control status"
        200 observed.responseControl) && ok
      ok := (← checkEq s!"{label}: trailer-free control parsed headers parity"
        observed.responseTrailers.fields observed.responseControl.fields) && ok
      ok := (← checkEqBytes s!"{label}: trailer-free control parsed body parity"
        observed.responseTrailers.body observed.responseControl.body) && ok
      ok := (← checkEq s!"{label}: trailer-free control carries no trailers"
        (#[] : Array (String × String)) observed.responseControl.trailers) && ok
      ok := (← checkEq s!"{label}: trailer-bearing source log shows one open, the pulls and terminal end"
        #["open", s!"piece:{routePiece1.size}", s!"piece:{routePiece2.size}", "end"]
        observed.trailerLog) && ok
      ok := (← checkEq s!"{label}: trailer-free control source log shows one open, the pulls and terminal end"
        #["open", s!"piece:{routePiece1.size}", s!"piece:{routePiece2.size}", "end"]
        observed.controlLog) && ok
      pure ok

structure TrailerZeroObservations where
  headFrame : Frame
  framesBeforeUpdate : Array Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def trailerZeroClient (log : TrailerLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TrailerZeroObservations := do
  let peer ← PeerClient.connect port
  let _ ← trailerHandshake peer trailerZeroWindowSettings
  peer.sendFrames #[trailerWireRequest.frame true]
  let headFrame ← peer.nextFrame
  eio (log.waitForEntry "end")
  peer.sendFrames #[trailerPingFrame]
  let _ ← awaitTrailerPingAck peer
  let framesBeforeUpdate ← eio peer.log.get
  let build ← match feedFrameToResponse ({} : ResponseBuild) headFrame with
    | .ok build => pure build
    | .error message => throw (.userError message)
  peer.sendFrames #[windowUpdateFrame 1 routeBody.size]
  let response ← readTrailerResponseFrom peer 1 build
  let frames ← eio peer.log.get
  let sourceLog ← eio (TrailerLog.snapshot log)
  peer.close
  pure { headFrame := headFrame, framesBeforeUpdate := framesBeforeUpdate,
         response := response, frames := frames, sourceLog := sourceLog }

def runTrailerZeroWindowArm (shape : TrailerRouteShape) : IO Bool := do
  let label := s!"H2B2 response-trailers-zero-window ({trailerShapeLabel shape})"
  let headHeaders ← trailerPairsToHeaders routeHeadPairs
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let log ← TrailerLog.new
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let handler : H2TrailerStreamingHandler Unit := fun _ _ => do
    pure { head :=
             { status := { code := 200 }, headers := headHeaders,
               body := some (trailerScriptedSource #[routePiece1, routePiece2]
                 (some routeBody.size) log) },
           trailers := trailers }
  match ← withTrailerRoute shape 1 handler failures
      (serverSettings := {}) (inlinePrefetch := false)
      (client := trailerZeroClient log) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok observed, routeOutcome?, failures := failuresObserved } => do
      let mut ok := true
      ok := (← checkTrue s!"{label}: the route returns .ok ()"
        (match routeOutcome? with | some (.ok ()) => true | _ => false)) && ok
      ok := (← checkTrailerNoStreamFailure s!"{label}: no stream failure callback row is reported"
        failuresObserved) && ok
      ok := (← checkDeferredTrailers
        s!"{label}: before WINDOW_UPDATE"
        observed.framesBeforeUpdate 1) && ok
      ok := (← checkStatus s!"{label}: completed response status"
        200 observed.response) && ok
      ok := (← checkEq s!"{label}: parsed response trailers match constructed order"
        routeTrailerExpectedPairs observed.response.trailers) && ok
      ok := (← checkEqBytes s!"{label}: completed response body equals the constructed body"
        routeBody observed.response.body) && ok
      ok := (← checkZeroWindowTrailerFrames
        s!"{label}: after WINDOW_UPDATE" observed.frames 1 routeBody trailers) && ok
      ok := (← checkEq s!"{label}: source log is one open, the pulls and terminal end"
        #["open", s!"piece:{routePiece1.size}", s!"piece:{routePiece2.size}", "end"]
        observed.sourceLog) && ok
      pure ok

def runTrailerBodylessArm : IO Bool := do
  let label := "H2B2 response-trailers-bodyless-head"
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let handler : H2TrailerStreamingHandler Unit := fun _ _ => do
    pure { head := { status := { code := 200 }, headers := #[], body := none },
           trailers := trailers }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error
      (WireResponse × Array Frame) := do
    let peer ← PeerClient.connect port
    let _ ← trailerHandshake peer
    peer.sendFrames #[trailerWireRequest.frame true]
    let response ← readResponse peer 1
    let frames ← eio peer.log.get
    peer.close
    pure (response, frames)
  match ← withTrailerRoute .inlineGroup 1 handler failures (client := client) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok (response, frames), routeOutcome?, .. } => do
      let mut ok := true
      ok := (← checkTrue s!"{label}: the route returns .ok ()"
        (match routeOutcome? with | some (.ok ()) => true | _ => false)) && ok
      let expected : Array Frame :=
        #[bodylessExpectedHeadFrame 1 200 #[] false, trailerFrameFor 1 trailers]
      ok := (← trailerCheckFramesEq
        s!"{label}: frames are HEADERS without END_STREAM then trailing HEADERS END_STREAM with no DATA"
        expected (streamFramesFor frames 1)) && ok
      ok := (← checkStatus s!"{label}: status" 200 response) && ok
      ok := (← checkEq s!"{label}: trailers match constructed order"
        routeTrailerExpectedPairs response.trailers) && ok
      ok := (← checkEqBytes s!"{label}: body is empty" ByteArray.empty response.body) && ok
      pure ok

/-! ### H2B3 — fast-path skip, head-only refusals, request trailers, reset/GOAWAY/stop controls -/

def runTrailerFastPathSkipArm : IO Bool := do
  let label := "H2B3 response-trailers-fast-path-skip"
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let logAttestedTrailer ← TrailerLog.new
  let logAttestedControl ← TrailerLog.new
  let logPrefetchTrailer ← TrailerLog.new
  let logPrefetchControl ← TrailerLog.new
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let handler : H2TrailerStreamingHandler Unit := fun _ request => do
    match request.head.path with
    | "/trailer-attested" =>
        pure { head :=
                 { status := { code := 200 }, headers := #[],
                   body := some (attestedTrailerLoggingSource routeBody logAttestedTrailer) },
               trailers := trailers }
    | "/control-attested" =>
        pure { head :=
                 { status := { code := 200 }, headers := #[],
                   body := some (attestedTrailerLoggingSource routeBody logAttestedControl) },
               trailers := #[] }
    | "/trailer-prefetch" =>
        pure { head :=
                 { status := { code := 200 }, headers := #[],
                   body := some (trailerScriptedSource #[routePiece1, routePiece2]
                     (some routeBody.size) logPrefetchTrailer) },
               trailers := trailers }
    | _ =>
        pure { head :=
                 { status := { code := 200 }, headers := #[],
                   body := some (trailerScriptedSource #[routePiece1, routePiece2]
                     (some routeBody.size) logPrefetchControl) },
               trailers := #[] }
  let specs : Array RequestSpec :=
    #[ { streamId := 1, method := "GET", scheme := "http", authority := "h2.fast",
         path := "/trailer-attested" },
       { streamId := 3, method := "GET", scheme := "http", authority := "h2.fast",
         path := "/control-attested" },
       { streamId := 5, method := "GET", scheme := "http", authority := "h2.fast",
         path := "/trailer-prefetch" },
       { streamId := 7, method := "GET", scheme := "http", authority := "h2.fast",
         path := "/control-prefetch" } ]
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error
      (Array WireResponse × Array Frame × Array (Array String)) := do
    let peer ← PeerClient.connect port
    let _ ← trailerHandshake peer
    peer.sendFrames (specs.map fun spec => spec.frame true)
    let responses ← readResponses peer #[1, 3, 5, 7]
    let frames ← eio peer.log.get
    let logs ← eio (do
      let a ← TrailerLog.snapshot logAttestedTrailer
      let b ← TrailerLog.snapshot logAttestedControl
      let c ← TrailerLog.snapshot logPrefetchTrailer
      let d ← TrailerLog.snapshot logPrefetchControl
      pure (#[a, b, c, d]))
    peer.close
    pure (responses, frames, logs)
  match ← withTrailerRoute .inlineGroup 1 handler failures
      (serverSettings := {}) (inlinePrefetch := true) (client := client) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok (responses, frames, logs), routeOutcome?, .. } => do
      let mut ok := true
      ok := (← checkTrue s!"{label}: the route returns .ok ()"
        (match routeOutcome? with | some (.ok ()) => true | _ => false)) && ok
      let expectedTrailerFrames (streamId : UInt32) : Array Frame :=
        #[bodylessExpectedHeadFrame streamId 200 #[] false,
          dataFrame streamId routeBody false,
          trailerFrameFor streamId trailers]
      ok := (← trailerCheckFramesEq
        s!"{label}: attested trailer response uses streaming and ends with trailing HEADERS"
        (expectedTrailerFrames 1) (streamFramesFor frames 1)) && ok
      ok := (← checkEqBytes s!"{label}: attested trailer response body"
        routeBody responses[0]!.body) && ok
      ok := (← checkEq s!"{label}: attested trailer source opened and streamed once, not zero-open batch"
        #["open", s!"piece:{routeBody.size}", "end"] logs[0]!) && ok
      ok := (← checkEq s!"{label}: attested trailer-free control opens the source zero times"
        (#[] : Array String) logs[1]!) && ok
      ok := (← checkUniformTrailerFreeFrames
        s!"{label}: attested trailer-free control framing" frames 3 #[] routeBody) && ok
      ok := (← checkEqBytes s!"{label}: attested trailer-free control body"
        routeBody responses[1]!.body) && ok
      ok := (← checkEq s!"{label}: prefetch-eligible trailer source streams with terminal end instead of prefetch batch"
        #["open", s!"piece:{routePiece1.size}", s!"piece:{routePiece2.size}", "end"]
        logs[2]!) && ok
      let expectedPrefetchTrailer : Array Frame :=
        #[bodylessExpectedHeadFrame 5 200 #[] false,
          dataFrame 5 routePiece1 false,
          dataFrame 5 routePiece2 false,
          trailerFrameFor 5 trailers]
      ok := (← trailerCheckFramesEq
        s!"{label}: prefetch-eligible trailer response streams body pieces then trailing HEADERS"
        expectedPrefetchTrailer (streamFramesFor frames 5)) && ok
      ok := (← checkEq s!"{label}: prefetch-eligible trailer-free control stops at declared length"
        #["open", s!"piece:{routePiece1.size}", s!"piece:{routePiece2.size}"] logs[3]!) && ok
      ok := (← checkUniformTrailerFreeFrames
        s!"{label}: prefetch-eligible trailer-free control framing" frames 7 #[] routeBody) && ok
      pure ok

def headOnlyRefusalDetail : String := "a head-only response cannot carry response trailers"

def trailerHeadOnlyHandler (trailers : Array Http.Header) : H2TrailerStreamingHandler Unit :=
  fun _ request => do
    match request.head.path with
    | "/valid" =>
        pure { head :=
                 { status := { code := 200 }, headers := #[],
                   body := some (finiteSource routeBody) },
               trailers := trailers }
    | "/head" =>
        pure { head := { status := { code := 200 }, headers := #[], body := none },
               trailers := trailers }
    | "/204" =>
        pure { head := { status := { code := 204 }, headers := #[], body := none },
               trailers := trailers }
    | "/304" =>
        pure { head := { status := { code := 304 }, headers := #[], body := none },
               trailers := trailers }
    | _ =>
        pure { head := { status := { code := 205 }, headers := #[], body := none },
               trailers := trailers }

def headOnlyRequestFor (shape : TrailerRouteShape) : RequestSpec :=
  match shape with
  | .groupMailbox => { streamId := 1, method := "HEAD", scheme := "http",
                       authority := "h2.headonly", path := "/head" }
  | .groupInline => { streamId := 1, method := "GET", scheme := "http",
                      authority := "h2.headonly", path := "/204" }
  | .inlineGroup => { streamId := 1, method := "GET", scheme := "http",
                      authority := "h2.headonly", path := "/304" }
  | .single => { streamId := 1, method := "GET", scheme := "http",
                 authority := "h2.headonly", path := "/205" }

def headOnlyFollowup : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.headonly",
    path := "/valid" }

partial def awaitStreamFrame (peer : PeerClient) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error Frame := do
  let frame ← peer.nextFrame
  if frame.streamId == streamId then pure frame else awaitStreamFrame peer streamId

def trailerHeadOnlyClient (failedRequest : RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Frame × WireResponse × Array Frame) := do
  let peer ← PeerClient.connect port
  let _ ← trailerHandshake peer
  peer.sendFrames #[failedRequest.frame true]
  let rst ← awaitStreamFrame peer failedRequest.streamId
  peer.sendFrames #[headOnlyFollowup.frame true]
  let response ← readResponse peer headOnlyFollowup.streamId
  let frames ← eio peer.log.get
  peer.close
  pure (rst, response, frames)

def runTrailerHeadOnlyArm (shape : TrailerRouteShape) : IO Bool := do
  let label := s!"H2B3 response-trailers-head-only-refusal ({trailerShapeLabel shape})"
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let failedRequest := headOnlyRequestFor shape
  match ← withTrailerRoute shape 1 (trailerHeadOnlyHandler trailers) failures
      (client := trailerHeadOnlyClient failedRequest) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok (rst, response, frames), failures := failuresObserved, .. } => do
      let mut ok := true
      ok := (← trailerCheckFramesEq
        s!"{label}: the failed stream writes only RST_STREAM INTERNAL_ERROR"
        #[rstStreamFrame failedRequest.streamId 2] #[rst]) && ok
      let responseFrames := streamFramesFor frames failedRequest.streamId |>.filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
          || frame.frameType == .continuation
      ok := (← trailerCheckFramesEq
        s!"{label}: no HEADERS, CONTINUATION or DATA bytes are written for the failed stream"
        (#[] : Array Frame) responseFrames) && ok
      ok := (← checkTrailerStreamFailure
        s!"{label}: onFailure records one stream-scoped head-only-trailers refusal"
        failedRequest.streamId headOnlyRefusalDetail failuresObserved) && ok
      ok := (← checkStatus s!"{label}: follow-up request status" 200 response) && ok
      ok := (← checkEqBytes s!"{label}: follow-up request body"
        routeBody response.body) && ok
      let expectedFollowup : Array Frame :=
        #[bodylessExpectedHeadFrame 3 200 #[] false,
          dataFrame 3 routeBody false,
          trailerFrameFor 3 trailers]
      ok := (← trailerCheckFramesEq
        s!"{label}: the paired valid trailer response completes on the same connection"
        expectedFollowup (streamFramesFor frames 3)) && ok
      ok := (← checkEq s!"{label}: the valid control carries the trailers"
        routeTrailerExpectedPairs response.trailers) && ok
      pure ok

def requestTrailerPairs : Array (String × String) :=
  #[("x-req-a", "one"), ("x-req-b", "two")]

def runTrailerRequestPreservedArm : IO Bool := do
  let label := "H2B3 response-trailers-request-trailers-preserved"
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let register ← Std.Mutex.new ({} : RegisterState)
  let handler : H2TrailerStreamingHandler Unit :=
    fun _ request => do
      let (bytes, observations) ← pullAllBody request.body
      eio (recordStream register request.streamId bytes observations)
      pure { head :=
               { status := { code := 200 }, headers := #[],
                 body := some (finiteSource bytes) },
             trailers := trailers }
  let seg1 : ByteArray := "req-".toUTF8
  let seg2 : ByteArray := "body".toUTF8
  let requestSpec : RequestSpec :=
    { streamId := 1, method := "POST", scheme := "http", authority := "h2.req",
      path := "/echo" }
  let dataFramesReq : Array Frame :=
    #[dataFrame 1 seg1 false (some 2), dataFrame 1 seg2 false none]
  let trailerFrame := headersFrame 1
    (requestTrailerPairs.map fun pair => headerField pair.1 pair.2) true
  let wireBytes := dataFramesReq.foldl (fun total frame => total + frame.payload.size) 0
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error
      (WireResponse × Array Frame × RegisterState) := do
    let peer ← PeerClient.connect port
    let _ ← trailerHandshake peer
    peer.sendFrames (#[requestSpec.frame false] ++ dataFramesReq ++ #[trailerFrame])
    let response ← readResponse peer 1
    let frames ← eio peer.log.get
    let registerState ← eio (snapshotRegister register)
    peer.close
    pure (response, frames, registerState)
  match ← withTrailerRoute .groupMailbox 1 handler failures
      (client := client) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok (response, frames, registerState),
      routeOutcome?, failures := failuresObserved } => do
      let mut ok := true
      ok := (← checkTrue s!"{label}: the route returns .ok ()"
        (match routeOutcome? with | some (.ok ()) => true | _ => false)) && ok
      ok := (← checkTrailerNoStreamFailure s!"{label}: no stream failure callback row is reported"
        failuresObserved) && ok
      match findRecord registerState 1 with
      | none => do
          reportFailure s!"{label}: handler record is present" "no stream 1 record"
          ok := false
      | some record => do
          ok := (← checkTrue s!"{label}: handler completed" record.completed) && ok
          ok := (← checkPieces s!"{label}: request body pieces" #[seg1, seg2] false
            record.observations) && ok
          ok := (← checkTrailersReported s!"{label}: request trailers preserved"
            requestTrailerPairs record.observations) && ok
          ok := (← checkEqBytes s!"{label}: assembled request body"
            (seg1 ++ seg2) record.bytes) && ok
      ok := (← checkStatus s!"{label}: response status" 200 response) && ok
      ok := (← checkEqBytes s!"{label}: response echoes the request body"
        (seg1 ++ seg2) response.body) && ok
      ok := (← checkEq s!"{label}: response trailers match constructed order"
        routeTrailerExpectedPairs response.trailers) && ok
      let expectedBody := seg1 ++ seg2
      let expectedFrames : Array Frame :=
        #[bodylessExpectedHeadFrame 1 200 #[] false,
          dataFrame 1 expectedBody false,
          trailerFrameFor 1 trailers]
      ok := (← trailerCheckFramesEq
        s!"{label}: response frames are head, non-final body DATA and trailing HEADERS END_STREAM"
        expectedFrames (trailerResponseFramesFor frames 1)) && ok
      ok := (← checkEq s!"{label}: stream WINDOW_UPDATE returns the constructed request wire payload"
        wireBytes (totalWindowUpdateIncrement frames 1)) && ok
      ok := (← checkEq s!"{label}: connection WINDOW_UPDATE returns the same request wire payload"
        wireBytes (totalWindowUpdateIncrement frames 0)) && ok
      pure ok

def trailerPendingHandler (headHeaders trailers : Array Http.Header)
    (log : TrailerLog) : H2TrailerStreamingHandler Unit :=
  fun _ request => do
    match request.head.path with
    | "/sibling" =>
        pure { head := { status := { code := 204 }, headers := #[], body := none },
               trailers := #[] }
    | _ =>
        pure { head :=
                 { status := { code := 200 }, headers := headHeaders,
                   body := some (trailerScriptedSource #[routePiece1, routePiece2]
                     (some routeBody.size) log) },
               trailers := trailers }

def trailerPendingRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.pending",
    path := "/pending" }

def trailerSiblingRequest : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.pending",
    path := "/sibling" }

structure TrailerResetObservations where
  framesBeforeReset : Array Frame
  framesAfterReset : Array Frame
  siblingResponse : WireResponse
  logBefore : Array String
  logAfter : Array String

def trailerResetClient (log : TrailerLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TrailerResetObservations := do
  let peer ← PeerClient.connect port
  let _ ← trailerHandshake peer trailerZeroWindowSettings
  peer.sendFrames #[trailerPendingRequest.frame true]
  let _head ← peer.nextFrame
  eio (log.waitForEntry "end")
  peer.sendFrames #[trailerPingFrame]
  let _ ← awaitTrailerPingAck peer
  let framesBeforeReset ← eio peer.log.get
  let logBefore ← eio (TrailerLog.snapshot log)
  let indexBeforeReset ← PeerClient.logSize peer
  peer.sendFrames #[rstStreamFrame 1 8, trailerSiblingRequest.frame true]
  let siblingResponse ← readResponse peer trailerSiblingRequest.streamId
  peer.sendFrames #[windowUpdateFrame 1 128, windowUpdateFrame 0 128, trailerPingFrame]
  let _ ← awaitTrailerPingAck peer
  let framesAfterReset ← peer.framesSentSince indexBeforeReset
  let logAfter ← eio (TrailerLog.snapshot log)
  peer.close
  pure { framesBeforeReset := framesBeforeReset, framesAfterReset := framesAfterReset,
         siblingResponse := siblingResponse, logBefore := logBefore, logAfter := logAfter }

def runTrailerResetArm (shape : TrailerRouteShape) : IO Bool := do
  let label := s!"H2B3 response-trailers-reset-during-pending ({trailerShapeLabel shape})"
  let headHeaders ← trailerPairsToHeaders routeHeadPairs
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let log ← TrailerLog.new
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withTrailerRoute shape 1 (trailerPendingHandler headHeaders trailers log)
      failures (client := trailerResetClient log) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok observed, failures := failuresObserved, .. } => do
      let mut ok := true
      ok := (← checkTrailerNoStreamFailure
        s!"{label}: no stream failure callback row is reported for a peer reset"
        failuresObserved) && ok
      ok := (← checkDeferredTrailers s!"{label}: before reset"
        observed.framesBeforeReset 1) && ok
      ok := (← checkStatus s!"{label}: sibling stream 3 completes"
        204 observed.siblingResponse) && ok
      ok := (← trailerCheckFramesEq s!"{label}: no frame for the reset stream after RST_STREAM (no trailing block or late DATA)"
        (#[] : Array Frame) (streamFramesFor observed.framesAfterReset 1)) && ok
      ok := (← checkEq s!"{label}: no DATA frame is written anywhere after the reset"
        (some 0) (some ((observed.framesAfterReset.filter fun frame =>
          frame.frameType == .data).size))) && ok
      ok := (← checkEq s!"{label}: source log before reset"
        #["open", s!"piece:{routePiece1.size}", s!"piece:{routePiece2.size}", "end"]
        observed.logBefore) && ok
      ok := (← checkEq s!"{label}: later WINDOW_UPDATE produces no further pull or late block"
        observed.logBefore observed.logAfter) && ok
      pure ok

def peerGoAwayFrameFor (lastStreamId code : UInt32) : Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := u32Bytes lastStreamId ++ u32Bytes code }

structure TrailerGoAwayObservations where
  framesBeforeGoAway : Array Frame
  framesAfterGoAway : Array Frame
  leftover : ByteArray
  logBefore : Array String
  logAfter : Array String

def trailerGoAwayClient (log : TrailerLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TrailerGoAwayObservations := do
  let peer ← PeerClient.connect port
  let _ ← trailerHandshake peer trailerZeroWindowSettings
  peer.sendFrames #[trailerPendingRequest.frame true]
  let _head ← peer.nextFrame
  eio (log.waitForEntry "end")
  peer.sendFrames #[trailerPingFrame]
  let _ ← awaitTrailerPingAck peer
  let framesBeforeGoAway ← eio peer.log.get
  let logBefore ← eio (TrailerLog.snapshot log)
  let indexBeforeGoAway ← PeerClient.logSize peer
  peer.sendFrames #[peerGoAwayFrameFor 1 0]
  let (_, leftover) ← collectTrailerFramesUntilClose peer
  let framesAfterGoAway ← peer.framesSentSince indexBeforeGoAway
  let logAfter ← eio (TrailerLog.snapshot log)
  try PeerClient.close peer catch _ => pure ()
  pure { framesBeforeGoAway := framesBeforeGoAway, framesAfterGoAway := framesAfterGoAway,
         leftover := leftover, logBefore := logBefore, logAfter := logAfter }

def goAwayFailureDetail : String :=
  reprStr ((Http.H2.Server.ServerError.protocol (.goAway 0 1)) :
    Http.H2.Server.ServerError)

def expectedServerGoAway (lastStreamId code : UInt32) : Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := u32Bytes lastStreamId ++ u32Bytes code }

def runTrailerGoAwayArm : IO Bool := do
  let label := "H2B3 response-trailers-goaway-during-pending"
  let headHeaders ← trailerPairsToHeaders routeHeadPairs
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let log ← TrailerLog.new
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withTrailerRoute .groupMailbox 1 (trailerPendingHandler headHeaders trailers log)
      failures (client := trailerGoAwayClient log) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok observed, failures := failuresObserved, .. } => do
      let mut ok := true
      ok := (← checkDeferredTrailers s!"{label}: before GOAWAY"
        observed.framesBeforeGoAway 1) && ok
      ok := (← trailerCheckFramesEq s!"{label}: no trailing HEADERS or other stream frame follows GOAWAY"
        (#[] : Array Frame) (streamFramesFor observed.framesAfterGoAway 1)) && ok
      ok := (← trailerCheckFramesEq
        s!"{label}: the server writes only its GOAWAY and no trailing block"
        #[expectedServerGoAway 1 0] observed.framesAfterGoAway) && ok
      ok := (← checkEqBytes s!"{label}: no unread partial frame bytes remain"
        ByteArray.empty observed.leftover) && ok
      ok := (← checkEq s!"{label}: source pulls stop with the connection GOAWAY"
        observed.logBefore observed.logAfter) && ok
      let expectedFailures : Array FailureObservation :=
        #[FailureObservation.stream 1 goAwayFailureDetail,
          FailureObservation.connection goAwayFailureDetail]
      ok := (← checkEq
        s!"{label}: failure callback preserves the stream and connection GOAWAY rows"
        expectedFailures failuresObserved) && ok
      pure ok

def newTrailerReadStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def stopFailureDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport
    (Http.H2.TransportError.readFailed "the HTTP/2 connection read was stopped")) :
    Http.H2.Server.ServerError)

structure TrailerStopObservations where
  framesBeforeStop : Array Frame
  framesAfterStop : Array Frame
  leftover : ByteArray
  logBefore : Array String
  logAfter : Array String

def trailerStopClient (stop : LeanIn.Task.Task Unit) (log : TrailerLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TrailerStopObservations := do
  let peer ← PeerClient.connect port
  let _ ← trailerHandshake peer trailerZeroWindowSettings
  peer.sendFrames #[trailerPendingRequest.frame true]
  let _head ← peer.nextFrame
  eio (log.waitForEntry "end")
  peer.sendFrames #[trailerPingFrame]
  let _ ← awaitTrailerPingAck peer
  let framesBeforeStop ← eio peer.log.get
  let logBefore ← eio (TrailerLog.snapshot log)
  let indexBeforeStop ← PeerClient.logSize peer
  eio (LeanIn.Task.Cancel.cancel stop.token)
  let (_, leftover) ← collectTrailerFramesUntilClose peer
  let framesAfterStop ← peer.framesSentSince indexBeforeStop
  let logAfter ← eio (TrailerLog.snapshot log)
  try PeerClient.close peer catch _ => pure ()
  pure { framesBeforeStop := framesBeforeStop, framesAfterStop := framesAfterStop,
         leftover := leftover, logBefore := logBefore, logAfter := logAfter }

def runTrailerStopArm : IO Bool := do
  let label := "H2B3 response-trailers-read-stop-during-pending"
  let headHeaders ← trailerPairsToHeaders routeHeadPairs
  let trailers ← trailerPairsToHeaders routeTrailerPairs
  let log ← TrailerLog.new
  let stop ← newTrailerReadStop
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withTrailerRoute .groupMailbox 1 (trailerPendingHandler headHeaders trailers log)
      failures (stop? := some stop)
      (client := trailerStopClient stop log) with
  | { clientResult := .error error, .. } => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | { clientResult := .ok observed, failures := failuresObserved, .. } => do
      let mut ok := true
      ok := (← checkDeferredTrailers s!"{label}: before stop"
        observed.framesBeforeStop 1) && ok
      ok := (← trailerCheckFramesEq s!"{label}: no trailing HEADERS or stream frame follows the stop"
        (#[] : Array Frame) (streamFramesFor observed.framesAfterStop 1)) && ok
      ok := (← checkTrue s!"{label}: the wire after stop carries only GOAWAY frames"
        (observed.framesAfterStop.all fun frame => frame.frameType == .goAway)) && ok
      ok := (← trailerCheckFramesEq
        s!"{label}: exactly one GOAWAY NO_ERROR frame closes the connection"
        #[expectedServerGoAway 1 0] observed.framesAfterStop) && ok
      ok := (← checkEqBytes s!"{label}: no unread partial frame bytes remain"
        ByteArray.empty observed.leftover) && ok
      ok := (← checkEq s!"{label}: source pulls stop with the read stop"
        observed.logBefore observed.logAfter) && ok
      let expectedFailures : Array FailureObservation :=
        #[FailureObservation.stream 1 stopFailureDetail,
          FailureObservation.connection stopFailureDetail]
      ok := (← checkEq
        s!"{label}: failure callback preserves the stream and connection read-stopped rows"
        expectedFailures failuresObserved) && ok
      pure ok

def runExistingStreamingRouteControl : IO Bool := do
  let label := "H2B3 existing H2StreamingHandler route control"
  let response : Http.Server.Response :=
    { status := { code := 200 }, headers := #[],
      body := some (finiteSource routeBody) }
  let handler : H2StreamingHandler Unit := fun _ _ => pure response
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error
      (WireResponse × Array Frame) := do
    let peer ← PeerClient.connect port
    let _ ← trailerHandshake peer
    peer.sendFrames #[trailerWireRequest.frame true]
    let response ← readResponse peer 1
    let frames ← eio peer.log.get
    peer.close
    pure (response, frames)
  match ← withH2Route 1 handler {} client with
  | .error error => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | .ok (response, frames) => do
      let mut ok := true
      let expected : Array Frame :=
        #[bodylessExpectedHeadFrame 1 200 #[] false,
          dataFrame 1 routeBody false,
          dataFrame 1 ByteArray.empty true]
      ok := (← trailerCheckFramesEq
        s!"{label}: frames are uniform HEADERS, non-final DATA and empty final DATA with no trailing HEADERS"
        expected (streamFramesFor frames 1)) && ok
      ok := (← checkStatus s!"{label}: status" 200 response) && ok
      ok := (← checkEqBytes s!"{label}: body" routeBody response.body) && ok
      ok := (← checkEq s!"{label}: no trailers" (#[] : Array (String × String))
        response.trailers) && ok
      pure ok

def runTrailerRows : IO Bool := do
  let mut ok := true
  let shapes : Array TrailerRouteShape :=
    #[.groupMailbox, .groupInline, .inlineGroup, .single]
  for shape in shapes do
    ok := (← runTrailerWireArm shape) && ok
    ok := (← runTrailerZeroWindowArm shape) && ok
    ok := (← runTrailerHeadOnlyArm shape) && ok
  ok := (← runTrailerBodylessArm) && ok
  ok := (← runTrailerFastPathSkipArm) && ok
  ok := (← runTrailerRequestPreservedArm) && ok
  ok := (← runTrailerResetArm .groupMailbox) && ok
  ok := (← runTrailerResetArm .groupInline) && ok
  ok := (← runTrailerGoAwayArm) && ok
  ok := (← runTrailerStopArm) && ok
  ok := (← runExistingStreamingRouteControl) && ok
  pure ok

/-! ## Contract run -/

def run : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : RegisterState)
  match ← withH2Route 1 (handler register) options (client register) with
  | .error error => do
      reportFailure "H2C4: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C4: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C4: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      match findRecord observed.register requestFrag.streamId with
      | none => do
          reportFailure "H2C4: the fragmented request reaches the handler"
            "no handler record was written for stream 1"
          ok := false
      | some record => do
          ok := (← checkTrue "H2C4: the fragmented handler completed"
            record.completed) && ok
          ok := (← checkPieces "H2C4 fragmented body" fragSegments true record.observations) && ok
      match findRecord observed.register requestControl.streamId with
      | none => do
          reportFailure "H2C4: the one-frame control request reaches the handler"
            "no handler record was written for stream 3"
          ok := false
      | some record => do
          ok := (← checkTrue "H2C4: the one-frame control handler completed"
            record.completed) && ok
          ok := (← checkPieces "H2C4 one-frame control body" controlSegments true
            record.observations) && ok
      match findRecord observed.register requestTrailers.streamId with
      | none => do
          reportFailure "H2C4: the trailers request reaches the handler"
            "no handler record was written for stream 5"
          ok := false
      | some record => do
          ok := (← checkTrue "H2C4: the trailers handler completed"
            record.completed) && ok
          ok := (← checkPieces "H2C4 trailers body" trailerSegments false
            record.observations) && ok
          ok := (← checkTrailersReported "H2C4 trailers" trailerFieldPairs
            record.observations) && ok
      -- Wire echoes equal the sent application octets.
      ok := (← checkStatus "H2C4: fragmented response status" 200 observed.responseFrag) && ok
      ok := (← checkBody "H2C4: fragmented response echoes the exact sent body"
        fullBody observed.responseFrag) && ok
      ok := (← checkStatus "H2C4: control response status" 200 observed.responseControl) && ok
      ok := (← checkBody "H2C4: one-frame control response echoes the exact sent body"
        fullBody observed.responseControl) && ok
      ok := (← checkTrue "H2C4: fragmented and one-frame control echoes are byte-identical"
        (observed.responseFrag.body == observed.responseControl.body)) && ok
      ok := (← checkStatus "H2C4: trailers response status" 200 observed.responseTrailers) && ok
      ok := (← checkBody "H2C4: trailers response echoes the exact sent body"
        trailerBody observed.responseTrailers) && ok
      -- Handler-side assembled bytes agree with the wire echoes and with each other.
      let fragBytes := recordBytes observed.register requestFrag.streamId
      let controlBytes := recordBytes observed.register requestControl.streamId
      let trailerBytes := recordBytes observed.register requestTrailers.streamId
      ok := (← checkTrue "H2C4: the fragmented and one-frame control handler bodies are byte-identical"
        (fragBytes == controlBytes && fragBytes == fullBody)) && ok
      ok := (← checkTrue "H2C4: the trailers handler body equals the sent body"
        (trailerBytes == trailerBody)) && ok
      ok := (← checkTrue "H2C4: every handler record is completed"
        (recordCompleted observed.register requestFrag.streamId
          && recordCompleted observed.register requestControl.streamId
          && recordCompleted observed.register requestTrailers.streamId)) && ok
      let mixedBodylessBodyful ← runBodylessB1
      let trailerRows ← runTrailerRows
      pure (ok && mixedBodylessBodyful && trailerRows)

end H2BodyOrderContract

open H2BodyOrderContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv bodylessStageChildVariable with
    | some rowId => runStageChild rowId
    | none => run
  if passed then do
    IO.println "H2C4 body-order contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C4 body-order contract: at least one assertion failed"
    pure 1

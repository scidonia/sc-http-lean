/-
  H2C2: a stalled stream worker withholds its stream's receive credit while a sibling completes.

  Actor: a loopback peer sending two request streams whose handler work is gated in-process.

  Boundary: the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route with one stream's handler computation held
  by a check-owned gate.

  Given: the client advertises a small `SETTINGS_INITIAL_WINDOW_SIZE`; the server's advertised
  receive window and frame-size limit determine the DATA frames the client sends up to the
  advertised window; the expected credit and body are derived from those constructed frames. The
  stream-1 handler records its start, signals the gate, waits on the gate before pulling any body
  octets, then completes; sibling handlers respond immediately.

  When: the check-owned loopback client sends the stream-1 request head and its DATA frames up to
  the advertised window, plus two sibling requests, while the gate holds; it then releases the
  gate and reads the stalled stream's completion.

  Then: while the gate holds, no frame for stream 1 (and no stream-1 `WINDOW_UPDATE`) is written,
  the stream-1 register entry is started but not completed with no body consumption, and both
  sibling responses complete; after release, stream 1 completes and its stream `WINDOW_UPDATE`
  increments total the constructed wire payload (consumed application octets plus released padding),
  and the handler receives the exact application octets.

  Why: a stalled stream worker must withhold that stream's receive credit instead of blocking the
  owner lane, so a sibling stream can complete while the stalled stream's credit stays withheld.
  A bodyless sibling completes through the direct worker outside the bodyful mailbox while the
  bodyful stream's credit stays withheld, then releases its exact request credit after the gate.

  The same file also drives the response-credit route rows over both `.inline` and `.mailbox`
  dispatch: H2K2 zero-window pending bound and backpressure (zero peer window, 12x8192-octet
  counting source, HEADERS only, exactly 8 pulls/65536 octets at the snapshot, then stream and
  connection WINDOW_UPDATE release the full 98304-octet body and resume pulls to completion);
  H2K3 reset during the credit wait (RST_STREAM stops at 8 pulls, later WINDOW_UPDATE still
  pulls nothing, sibling completes); H2K4 read-control stop during the credit wait (typed
  read-stopped stream and connection failure, no later pull or DATA); and H2K5 normal-window
  control (uniform HEADERS, non-final body DATA, empty final DATA framing).

  The same file's H2K6/H2K7 rows drive the public streaming response sink group route under both
  dispatch selections: a zero-window peer receives no DATA while `sink.write` blocks for a payload
  larger than the 65536-octet pending bound, and incremental stream and connection WINDOW_UPDATE
  releases the exact granted slices in order through to the full payload and final END_STREAM;
  a reset during the zero-credit wait closes the pending write, status, waitClosed and end with
  `.closed`, emits no late response frames for the reset stream, and lets a sibling complete.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-credit-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-h2-credit-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer

open Http
open HttpServerLeanin
open H2Peer

namespace H2CreditContract

/-! ## Check-owned handler register -/

structure StreamEntry where
  streamId : UInt32
  started : Bool := false
  completed : Bool := false
  bodyPieces : Nat := 0
  bodyBytes : ByteArray := ByteArray.empty

structure RegisterState where
  entries : Array StreamEntry := #[]

private def ensureEntry (entries : Array StreamEntry) (streamId : UInt32) :
    Array StreamEntry :=
  if entries.any (fun entry => entry.streamId == streamId) then entries
  else entries.push { streamId := streamId }

def updateEntry (register : Std.Mutex RegisterState) (streamId : UInt32)
    (f : StreamEntry → StreamEntry) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := ensureEntry before.entries streamId
    let entries := entries.map fun entry =>
      if entry.streamId == streamId then f entry else entry
    set { before with entries := entries }

def recordStart (register : Std.Mutex RegisterState) (streamId : UInt32) : IO Unit :=
  updateEntry register streamId fun entry => { entry with started := true }

def recordBody (register : Std.Mutex RegisterState) (streamId : UInt32)
    (bytes : ByteArray) (pieces : Nat) : IO Unit :=
  updateEntry register streamId fun entry =>
    { entry with bodyPieces := pieces, bodyBytes := bytes }

def recordComplete (register : Std.Mutex RegisterState) (streamId : UInt32) : IO Unit :=
  updateEntry register streamId fun entry => { entry with completed := true }

def snapshotRegister (register : Std.Mutex RegisterState) : IO RegisterState :=
  register.atomically do pure (← get)

def findEntry (state : RegisterState) (streamId : UInt32) : Option StreamEntry :=
  state.entries.findSome? fun entry =>
    if entry.streamId == streamId then some entry else none

/-! ## Constructed requests and DATA frames derived from the server's advertised limits -/

def request1 : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := "h2.credit",
    path := "/gated" }

def request3 : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.credit",
    path := "/sibling" }

def request5 : RequestSpec :=
  { streamId := 5, method := "GET", scheme := "http", authority := "h2.credit",
    path := "/sibling-two" }

/-- The client's initial SETTINGS advertise a small stream receive window for responses. -/
def clientSettings : Array Http.H2.Codec.Settings.Setting :=
  #[{ id := .enablePush, value := 0 },
    { id := .initialWindowSize, value := 64 }]

def bytesOfSize (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

/-- The stream-1 DATA frames fill the server's advertised stream receive window exactly, with the
first frame padded so both application octets and released padding are observable on the wire. -/
def buildStream1Frames (window maxFrame : Nat) : Array Frame :=
  Id.run do
    let mut frames : Array Frame := #[]
    let mut remaining := window
    let mut index := 0
    while remaining > 0 do
      let chunk := min maxFrame remaining
      let last := chunk == remaining
      if index == 0 && chunk >= 4 then
        let pad := 2
        let appSize := chunk - 1 - pad
        frames := frames.push (dataFrame request1.streamId (bytesOfSize appSize index) last (some pad))
      else
        frames := frames.push (dataFrame request1.streamId (bytesOfSize chunk index) last none)
      remaining := remaining - chunk
      index := index + 1
    return frames

def frameApplicationBytes (frame : Frame) : Except String ByteArray :=
  match Http.H2.Codec.applicationPayload? frame with
  | .ok bytes => .ok bytes
  | .error error => .error s!"constructed DATA frame was refused: {reprStr error}"

def expectedApplicationBytes (frames : Array Frame) : Except String ByteArray := do
  let mut out := ByteArray.empty
  for frame in frames do
    out := out ++ (← frameApplicationBytes frame)
  return out

def expectedWirePayload (frames : Array Frame) : Nat :=
  frames.foldl (fun total frame => total + dataFrameWireSize frame) 0

def expectedPieceCount (frames : Array Frame) : Nat :=
  frames.foldl (fun count frame =>
    match frameApplicationBytes frame with
    | .ok bytes => if bytes.isEmpty then count else count + 1
    | .error _ => count) 0

def pullAllBody (reader : HttpServerLeanin.H2BodyReader) :
    LeanIn.Task.EAsync IO.Error (ByteArray × Nat) := do
  let mut bytes := ByteArray.empty
  let mut pieces := 0
  let mut done := false
  while !done do
    match ← reader.next with
    | .piece _ chunk endStream => do
        bytes := bytes ++ chunk
        pieces := pieces + 1
        if endStream then done := true
    | .trailers _ => done := true
    | .end => done := true
    | .error _ => done := true
  pure (bytes, pieces)

/-! ## Handler -/

def handler (register : Std.Mutex RegisterState) (gate : Gate)
    (gateEntered : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (recordStart register request.streamId)
    if request.head.path == request1.path then do
      Signal.send gateEntered request.streamId
      Gate.wait gate
      let (bytes, pieces) ← pullAllBody request.body
      eio (recordBody register request.streamId bytes pieces)
      eio (recordComplete register request.streamId)
      pure (responseOf 200 ("gated-complete:" ++ request.head.path).toUTF8)
    else do
      eio (recordComplete register request.streamId)
      pure (responseOf 200 ("sibling:" ++ request.head.path).toUTF8)

def siblingBodyFor (path : String) : ByteArray :=
  ("sibling:" ++ path).toUTF8

/-! ## Loopback client -/

structure Observations where
  firstFrame : Frame
  secondFrame : Frame
  gateStartedStream : UInt32
  framesWhileGated : Array Frame
  registerWhileGated : RegisterState
  gateReleasedWhileGated : Bool
  response3 : WireResponse
  response5 : WireResponse
  framesAfterRelease : Array Frame
  response1 : WireResponse
  registerAfter : RegisterState
  expectedWire : Nat
  expectedApp : ByteArray
  expectedPieces : Nat

def client (options : HttpServerLeanin.H2Options) (register : Std.Mutex RegisterState)
    (gate : Gate) (gateEntered : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let dataFrames := buildStream1Frames options.serverSettings.initialWindowSize
    options.serverSettings.maxFrameSize
  let expectedApp ← match expectedApplicationBytes dataFrames with
    | .ok bytes => pure bytes
    | .error message => throw (.userError message)
  let requestFrames := #[request1.frame false]
    ++ dataFrames
    ++ #[request3.frame true, request5.frame true]
  peer.sendFrames requestFrames
  let gateStartedStream ← Signal.await gateEntered
  let responses ← readResponses peer #[request3.streamId, request5.streamId]
  let framesWhileGated ← eio peer.log.get
  let registerWhileGated ← eio (snapshotRegister register)
  let gateReleasedWhileGated ← eio (Gate.isReleased gate)
  let indexBeforeRelease ← PeerClient.logSize peer
  eio (Gate.release gate)
  let response1 ← readResponse peer request1.streamId
  let framesAfterRelease ← peer.framesSentSince indexBeforeRelease
  let registerAfter ← eio (snapshotRegister register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      gateStartedStream := gateStartedStream, framesWhileGated := framesWhileGated
      registerWhileGated := registerWhileGated, gateReleasedWhileGated := gateReleasedWhileGated
      response3 := responses[0]!, response5 := responses[1]!
      framesAfterRelease := framesAfterRelease, response1 := response1
      registerAfter := registerAfter
      expectedWire := expectedWirePayload dataFrames
      expectedApp := expectedApp
      expectedPieces := expectedPieceCount dataFrames }

/-! ## Assertions -/

def checkSiblingResponse (label : String) (path : String) (response : WireResponse) : IO Bool := do
  let statusOk ← checkStatus s!"{label}: status" 200 response
  let bodyOk ← checkBody s!"{label}: body" (siblingBodyFor path) response
  pure (statusOk && bodyOk)

def run : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : RegisterState)
  let gate ← Gate.new
  let gateEntered ← Signal.new UInt32
  match ← withH2Route 1 (handler register gate gateEntered) options
      (client options register gate gateEntered) with
  | .error error => do
      reportFailure "H2C2: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C2: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C2: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkEq
        "H2C2: the stream-1 handler reached the gate before the client observed the hold"
        request1.streamId observed.gateStartedStream) && ok
      ok := (← checkTrue
        "H2C2: the gate was still held when the wire absence and sibling completion were observed"
        (!observed.gateReleasedWhileGated)) && ok
      -- While the gate holds, the stream-1 worker is started, not completed, and has consumed no
      -- body octets; the sibling handlers completed.
      let whileEntry := findEntry observed.registerWhileGated request1.streamId
      let stream1Stalled :=
        match whileEntry with
        | some entry => entry.started && !entry.completed && entry.bodyPieces == 0
            && entry.bodyBytes.isEmpty
        | none => false
      ok := (← checkTrue
        "H2C2: while the gate holds, the stream-1 handler is started, incomplete and reports no body consumption"
        stream1Stalled) && ok
      let sibling3Done :=
        match findEntry observed.registerWhileGated request3.streamId with
        | some entry => entry.started && entry.completed
        | none => false
      let sibling5Done :=
        match findEntry observed.registerWhileGated request5.streamId with
        | some entry => entry.started && entry.completed
        | none => false
      ok := (← checkTrue
        "H2C2: both sibling handlers complete while the stream-1 worker is stalled"
        (sibling3Done && sibling5Done)) && ok
      -- No stream-1 frame, and in particular no stream-1 WINDOW_UPDATE, was written while gated.
      let stream1FramesWhileGated := streamFramesFor observed.framesWhileGated request1.streamId
      ok := (← checkEq
        "H2C2: no stream-1 frame is written while the gate holds"
        0 stream1FramesWhileGated.size) && ok
      ok := (← checkEq
        "H2C2: no stream-1 WINDOW_UPDATE is written while the gate holds"
        0 (windowUpdatesFor observed.framesWhileGated request1.streamId).size) && ok
      ok := (← checkTrue
        "H2C2: no connection-level WINDOW_UPDATE appears while the gate holds"
        ((observed.framesWhileGated.filter fun frame =>
          frame.frameType == .windowUpdate).isEmpty)) && ok
      -- Sibling responses completed on the wire while the gate held.
      ok := (← checkSiblingResponse "H2C2: sibling stream 3 completes while gated"
        request3.path observed.response3) && ok
      ok := (← checkSiblingResponse "H2C2: sibling stream 5 completes while gated"
        request5.path observed.response5) && ok
      -- After release: the affirmative control, the stream-1 WINDOW_UPDATE whose increments total
      -- the constructed wire payload (application octets plus released padding).
      let updatesAfter := windowUpdatesFor observed.framesAfterRelease request1.streamId
      ok := (← checkTrue
        "H2C2: after the gate releases, the stream-1 WINDOW_UPDATE is observed"
        (!updatesAfter.isEmpty)) && ok
      ok := (← checkEq
        "H2C2: stream-1 WINDOW_UPDATE increments total the constructed wire payload"
        observed.expectedWire
        (totalWindowUpdateIncrement observed.framesAfterRelease request1.streamId)) && ok
      ok := (← checkEq
        "H2C2: connection-level WINDOW_UPDATE increments match the same consumed credit"
        observed.expectedWire
        (totalWindowUpdateIncrement observed.framesAfterRelease 0)) && ok
      ok := (← checkStatus "H2C2: the stalled stream completes with the scripted status"
        200 observed.response1) && ok
      ok := (← checkBody "H2C2: the stalled stream's response body reaches the peer"
        ("gated-complete:" ++ request1.path).toUTF8 observed.response1) && ok
      let afterEntry := findEntry observed.registerAfter request1.streamId
      let stream1Completed :=
        match afterEntry with
        | some entry => entry.completed
        | none => false
      ok := (← checkTrue
        "H2C2: after release the stream-1 handler completes"
        stream1Completed) && ok
      let bodyMatches :=
        match afterEntry with
        | some entry => entry.bodyBytes == observed.expectedApp
            && entry.bodyPieces == observed.expectedPieces
        | none => false
      ok := (← checkTrue
        "H2C2: the stalled handler receives the exact application octets in the constructed pieces"
        bodyMatches) && ok
      pure ok

/-! ## Bodyless sibling credit row and stage child diagnostic -/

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

def bodylessSiblingRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.credit",
    path := "/bodyless-sibling" }

def bodylessGatedRequest : RequestSpec :=
  { streamId := 3, method := "POST", scheme := "http", authority := "h2.credit",
    path := "/gated" }

def bodylessSiblingBody : ByteArray := "bodyless-sibling".toUTF8

def bodylessBuildFilledWindowFrames (streamId : UInt32) (window maxFrame : Nat) : Array Frame :=
  Id.run do
    let mut frames : Array Frame := #[]
    let mut remaining := window
    let mut index := 0
    while remaining > 0 do
      let chunk := min maxFrame remaining
      let last := chunk == remaining
      if index == 0 && chunk >= 4 then
        let pad := 2
        let appSize := chunk - 1 - pad
        frames := frames.push (dataFrame streamId (bytesOfSize appSize index) last (some pad))
      else
        frames := frames.push (dataFrame streamId (bytesOfSize chunk index) last none)
      remaining := remaining - chunk
      index := index + 1
    return frames

def bodylessK1Handler (register : Std.Mutex RegisterState) (gate : Gate)
    (gateEntered : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    if request.streamId == bodylessGatedRequest.streamId then do
      eio (recordStart register request.streamId)
      Signal.send gateEntered request.streamId
      Gate.wait gate
      let (bytes, pieces) ← pullAllBody request.body
      eio (recordBody register request.streamId bytes pieces)
      eio (recordComplete register request.streamId)
      pure (responseOf 200 ("gated-complete:" ++ request.head.path).toUTF8)
    else do
      eio (recordStart register request.streamId)
      eio (recordComplete register request.streamId)
      pure (responseOf 200 bodylessSiblingBody)

structure BodylessK1Observations where
  firstFrame : Frame
  secondFrame : Frame
  gateStartedStream : UInt32
  response1 : WireResponse
  framesWhileGated : Array Frame
  registerWhileGated : RegisterState
  gateReleasedWhileGated : Bool
  response3 : WireResponse
  framesAfterRelease : Array Frame
  registerAfter : RegisterState
  expectedWire : Nat
  expectedApp : ByteArray
  expectedPieces : Nat

def bodylessK1Client (options : HttpServerLeanin.H2Options) (register : Std.Mutex RegisterState)
    (gate : Gate) (gateEntered : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessK1Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let dataFrames := bodylessBuildFilledWindowFrames bodylessGatedRequest.streamId
    options.serverSettings.initialWindowSize options.serverSettings.maxFrameSize
  let expectedApp ← match expectedApplicationBytes dataFrames with
    | .ok bytes => pure bytes
    | .error message => throw (.userError message)
  peer.sendFrames (#[bodylessSiblingRequest.frame true, bodylessGatedRequest.frame false]
    ++ dataFrames)
  let gateStartedStream ← Signal.await gateEntered
  let response1 ← readResponse peer bodylessSiblingRequest.streamId
  let framesWhileGated ← eio peer.log.get
  let registerWhileGated ← eio (snapshotRegister register)
  let gateReleasedWhileGated ← eio (Gate.isReleased gate)
  let indexBeforeRelease ← PeerClient.logSize peer
  eio (Gate.release gate)
  let response3 ← readResponse peer bodylessGatedRequest.streamId
  let framesAfterRelease ← peer.framesSentSince indexBeforeRelease
  let registerAfter ← eio (snapshotRegister register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      gateStartedStream := gateStartedStream, response1 := response1,
      framesWhileGated := framesWhileGated, registerWhileGated := registerWhileGated,
      gateReleasedWhileGated := gateReleasedWhileGated, response3 := response3,
      framesAfterRelease := framesAfterRelease, registerAfter := registerAfter,
      expectedWire := expectedWirePayload dataFrames, expectedApp := expectedApp,
      expectedPieces := expectedPieceCount dataFrames }

def runBodylessK1Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : RegisterState)
  let gate ← Gate.new
  let gateEntered ← Signal.new UInt32
  match ← withH2Route 1 (bodylessK1Handler register gate gateEntered) options
      (bodylessK1Client options register gate gateEntered) with
  | .error error => do
      reportFailure "H2K1 bodyless-sibling-bodyful-credit-withheld: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2K1 bodyless-sibling-bodyful-credit-withheld: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2K1 bodyless-sibling-bodyful-credit-withheld: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: the bodyful stream 3 handler reached the gate"
        bodylessGatedRequest.streamId observed.gateStartedStream) && ok
      ok := (← checkTrue
        "H2K1 bodyless-sibling-bodyful-credit-withheld: the gate remained held while the bodyless sibling completed"
        (!observed.gateReleasedWhileGated)) && ok
      let whileEntry := findEntry observed.registerWhileGated bodylessGatedRequest.streamId
      let stream3Stalled :=
        match whileEntry with
        | some entry => entry.started && !entry.completed && entry.bodyPieces == 0
            && entry.bodyBytes.isEmpty
        | none => false
      ok := (← checkTrue
        "H2K1 bodyless-sibling-bodyful-credit-withheld: stream 3 handler is started, incomplete and reports no body consumption while gated"
        stream3Stalled) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: no stream 3 frames are written while the gate holds"
        0 (streamFramesFor observed.framesWhileGated bodylessGatedRequest.streamId).size) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: no stream 3 WINDOW_UPDATE is written while the gate holds"
        0 (windowUpdatesFor observed.framesWhileGated bodylessGatedRequest.streamId).size) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: no stream 1 WINDOW_UPDATE is written while the gate holds"
        0 (windowUpdatesFor observed.framesWhileGated bodylessSiblingRequest.streamId).size) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: no connection-level WINDOW_UPDATE is written while the gate holds"
        0 ((observed.framesWhileGated.filter fun frame =>
          frame.frameType == .windowUpdate && frame.streamId == 0).size)) && ok
      ok := (← checkStatus
        "H2K1 bodyless-sibling-bodyful-credit-withheld: bodyless sibling status"
        200 observed.response1) && ok
      ok := (← checkBody
        "H2K1 bodyless-sibling-bodyful-credit-withheld: bodyless sibling body"
        bodylessSiblingBody observed.response1) && ok
      let updatesAfter := windowUpdatesFor observed.framesAfterRelease bodylessGatedRequest.streamId
      ok := (← checkTrue
        "H2K1 bodyless-sibling-bodyful-credit-withheld: after release the stream 3 WINDOW_UPDATE is observed"
        (!updatesAfter.isEmpty)) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: stream 3 WINDOW_UPDATE increments total the constructed wire payload"
        observed.expectedWire
        (totalWindowUpdateIncrement observed.framesAfterRelease bodylessGatedRequest.streamId)) && ok
      ok := (← checkEq
        "H2K1 bodyless-sibling-bodyful-credit-withheld: connection-level WINDOW_UPDATE increments match the same consumed credit"
        observed.expectedWire
        (totalWindowUpdateIncrement observed.framesAfterRelease 0)) && ok
      ok := (← checkStatus
        "H2K1 bodyless-sibling-bodyful-credit-withheld: gated stream status"
        200 observed.response3) && ok
      ok := (← checkBody
        "H2K1 bodyless-sibling-bodyful-credit-withheld: gated stream response body"
        (("gated-complete:" ++ bodylessGatedRequest.path).toUTF8) observed.response3) && ok
      let afterEntry := findEntry observed.registerAfter bodylessGatedRequest.streamId
      let stream3Done :=
        match afterEntry with
        | some entry => entry.completed
        | none => false
      ok := (← checkTrue
        "H2K1 bodyless-sibling-bodyful-credit-withheld: after release the stream 3 handler completes"
        stream3Done) && ok
      let bodyMatches :=
        match afterEntry with
        | some entry => entry.bodyBytes == observed.expectedApp
            && entry.bodyPieces == observed.expectedPieces
        | none => false
      ok := (← checkTrue
        "H2K1 bodyless-sibling-bodyful-credit-withheld: the stream 3 handler receives the exact application octets in the constructed pieces"
        bodyMatches) && ok
      pure ok

def runBodylessK1 : IO Bool :=
  runStageChildRow "credit" "H2K1 bodyless-sibling-bodyful-credit-withheld" "H2K1"

def bodylessK1Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessK1Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2K1 bodyless-sibling-bodyful-credit-withheld: stage crossing counts for request=1" path 1 4 5
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def runStageChild (rowId : String) : IO Bool := do
  match rowId with
  | "H2K1" => bodylessK1Child
  | other => do
      reportFailure s!"bodyless diagnostic child: known row {other}"
        "the H2_STAGE_CHILD_ROW value names no bodyless row"
      pure false

/-! ## Slice 3 route rows — zero-window pending bound, reset/stop, normal control -/

structure PullLog where
  state : Std.Mutex (Nat × Array String)
  cv : Std.Condvar

def PullLog.new : IO PullLog := do
  let state ← Std.Mutex.new (0, (#[] : Array String))
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def PullLog.record (log : PullLog) (entry : String) (isPull : Bool) : IO Unit :=
  log.state.atomically do
    match ← get with
    | (count, entries) =>
      set (if isPull then count + 1 else count, entries.push entry)
      log.cv.notifyAll

def PullLog.snapshot (log : PullLog) : IO (Array String) :=
  log.state.atomically do
    match ← get with
    | (_, entries) => pure entries

def PullLog.waitAtLeast (log : PullLog) (n : Nat) : IO Unit :=
  log.state.atomicallyOnce log.cv
    (pred := do
      match ← get with
      | (count, _) => return count >= n)
    (k := do pure ())

def scriptedPiecesSource (pieces : Array ByteArray) (length : Option Nat)
    (log : PullLog) : Http.BodySource :=
  { length := length
    openReader := do
      log.record "open" false
      let index ← IO.mkRef 0
      let ended ← IO.mkRef false
      pure { next := do
        let current ← index.get
        if current < pieces.size then do
          index.set (current + 1)
          let piece := pieces[current]!
          log.record s!"piece:{piece.size}" true
          pure (.piece piece)
        else do
          let already ← ended.modifyGet fun done => (done, true)
          if !already then log.record "end" false
          pure .end } }

def responsePieces (count size seed : Nat) : Array ByteArray :=
  (Array.range count).map fun index => bytesOfSize size (seed + index * 17)

def concatPieces (pieces : Array ByteArray) : ByteArray :=
  pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

def zeroWindowSettings : Array Http.H2.Codec.Settings.Setting :=
  #[{ id := .enablePush, value := 0 },
    { id := .initialWindowSize, value := 0 }]

def contractHeaderPairs : Array (String × String) :=
  #[("x-contract", "h2-credit")]

def buildContractHeaders : IO (Array Http.Header) := do
  let mut headers : Array Http.Header := #[]
  for pair in contractHeaderPairs do
    match Http.Header.of? pair.1 pair.2 with
    | .ok header => headers := headers.push header
    | .error error =>
        throw (IO.userError s!"the check header pair was refused: {reprStr error}")
  pure headers

def contractResponse (headers : Array Http.Header) (log : PullLog)
    (pieceCount pieceSize seed : Nat) : Http.Server.Response :=
  let pieces := responsePieces pieceCount pieceSize seed
  { status := { code := 200 }, headers := headers,
    body := some (scriptedPiecesSource pieces (some (pieceCount * pieceSize)) log) }

def resetPath : String := "/reset"
def controlPath : String := "/control"

def creditBoundHandler (headers : Array Http.Header) (log : PullLog) :
    H2StreamingHandler Unit :=
  fun _ request => do
    if request.head.path == resetPath then
      pure (contractResponse headers log 12 8192 3)
    else if request.head.path == controlPath then
      pure (contractResponse headers log 1 200 9)
    else
      pure { status := { code := 204 }, headers := #[], body := none }

def resetSpec : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.credit-bound",
    path := resetPath }

def resetSiblingSpec : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.credit-bound",
    path := "/sibling" }

def controlSpec : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.credit-bound",
    path := controlPath }

def pingFrame : Frame :=
  { frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7] }

def isPingAck (frame : Frame) : Bool :=
  frame.frameType == .ping
    && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack

partial def awaitPingAck (peer : PeerClient) :
    LeanIn.Task.EAsync IO.Error Frame := do
  let frame ← peer.nextFrame
  if isPingAck frame then pure frame else awaitPingAck peer

partial def readResponseFrom (peer : PeerClient) (streamId : UInt32)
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
          | .ok next => readResponseFrom peer streamId next
        else
          readResponseFrom peer streamId build

partial def collectFramesUntilClose (peer : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  match ← PeerClient.nextFrame? peer with
  | some _ => collectFramesUntilClose peer
  | none => do
      let leftover ← eio peer.buffer.get
      let frames ← eio peer.log.get
      pure (frames, leftover)

def newReadStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireReadStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

def stopFailureDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport
    (Http.H2.TransportError.readFailed "the HTTP/2 connection read was stopped")) :
    Http.H2.Server.ServerError)

def hasEndStreamFlag (frame : Frame) : Bool :=
  Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream

def responseFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  let streamOwn := streamFramesFor frames streamId
  streamOwn.filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data

def dataFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (responseFramesFor frames streamId).filter fun frame => frame.frameType == .data

def responseDataBytesFor (frames : Array Frame) (streamId : UInt32) : ByteArray :=
  let dataFrames := dataFramesFor frames streamId
  dataFrames.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty

def checkHeadersOnlyZeroWindow (label : String) (frames : Array Frame)
    (streamId : UInt32) : IO Bool := do
  let streamOwn := streamFramesFor frames streamId
  let mut ok := true
  ok := (← checkTrue s!"{label}: the stream carries at least one response frame"
    (!streamOwn.isEmpty)) && ok
  ok := (← checkTrue s!"{label}: every stream frame is HEADERS or CONTINUATION"
    (streamOwn.all fun frame =>
      frame.frameType == .headers || frame.frameType == .continuation)) && ok
  ok := (← checkTrue s!"{label}: no stream frame carries END_STREAM"
    (streamOwn.all fun frame => !hasEndStreamFlag frame)) && ok
  ok := (← checkEq s!"{label}: the stream writes no DATA frame under the zero window"
    0 (dataFramesFor frames streamId).size) && ok
  pure ok

def checkUniformResponseFraming (label : String) (frames : Array Frame)
    (streamId : UInt32) (expectedBody : ByteArray) : IO Bool := do
  let responseFrames := responseFramesFor frames streamId
  let dataFrames := responseFrames.filter fun frame => frame.frameType == .data
  let headerFrames := responseFrames.filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
  let mut ok := true
  let startsWithHeaders :=
    match responseFrames[0]? with
    | some frame => frame.frameType == .headers
    | none => false
  ok := (← checkTrue s!"{label}: response starts with HEADERS frames"
    (!headerFrames.isEmpty && startsWithHeaders)) && ok
  ok := (← checkTrue s!"{label}: response HEADERS carry no END_STREAM"
    (headerFrames.all fun frame => !hasEndStreamFlag frame)) && ok
  ok := (← checkEqBytes s!"{label}: concatenated DATA payload matches the constructed body"
    expectedBody (responseDataBytesFor frames streamId)) && ok
  let endStreamData := dataFrames.filter fun frame => hasEndStreamFlag frame
  ok := (← checkEq s!"{label}: exactly one DATA frame carries END_STREAM"
    1 endStreamData.size) && ok
  let finalFrame? := dataFrames.toList.getLast?
  let finalIsEmptyEndStream :=
    match finalFrame? with
    | some frame => frame.payload.isEmpty && hasEndStreamFlag frame
    | none => false
  ok := (← checkTrue
    s!"{label}: the final DATA frame is empty and carries END_STREAM"
    finalIsEmptyEndStream) && ok
  let earlierData :=
    if dataFrames.isEmpty then (#[] : Array Frame)
    else dataFrames.extract 0 (dataFrames.size - 1)
  ok := (← checkTrue
    s!"{label}: every earlier DATA frame is non-empty and non-final"
    (earlierData.all fun frame => !frame.payload.isEmpty && !hasEndStreamFlag frame)) && ok
  pure ok

def checkFrameArraysEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def expectedResponseHeadFrame (streamId : UInt32) (status : Http.Status)
    (headers : Array Http.Header) (endStream : Bool := false) : Frame :=
  let flags :=
    if endStream then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders Http.H2.Codec.Flags.endStream
    else Http.H2.Codec.Flags.endHeaders
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := Http.H2.Server.encodeResponseHead status headers }

structure BoundObservations where
  firstFrame : Frame
  secondFrame : Frame
  framesBeforeUpdate : Array Frame
  sourceLogBefore : Array String
  response : WireResponse
  allFrames : Array Frame
  sourceLogAfter : Array String

def zeroWindowBoundClient (log : PullLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BoundObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake zeroWindowSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[resetSpec.frame true]
  let head ← peer.nextFrame
  eio (log.waitAtLeast 8)
  peer.sendFrames #[pingFrame]
  let _ack ← awaitPingAck peer
  let sourceLogBefore ← eio (log.snapshot)
  let framesBeforeUpdate ← eio peer.log.get
  let build ← match feedFrameToResponse ({} : ResponseBuild) head with
    | .ok build => pure build
    | .error message => throw (.userError message)
  peer.sendFrames #[windowUpdateFrame 1 131072, windowUpdateFrame 0 131072]
  let response ← readResponseFrom peer 1 build
  let allFrames ← eio peer.log.get
  let sourceLogAfter ← eio (log.snapshot)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      framesBeforeUpdate := framesBeforeUpdate, sourceLogBefore := sourceLogBefore,
      response := response, allFrames := allFrames, sourceLogAfter := sourceLogAfter }

structure ResetObservations where
  firstFrame : Frame
  secondFrame : Frame
  framesBeforeReset : Array Frame
  sourceLogBefore : Array String
  siblingResponse : WireResponse
  framesAfterReset : Array Frame
  sourceLogAfter : Array String

def zeroWindowResetClient (log : PullLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ResetObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake zeroWindowSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[resetSpec.frame true]
  let _head ← peer.nextFrame
  eio (log.waitAtLeast 8)
  peer.sendFrames #[pingFrame]
  let _ack ← awaitPingAck peer
  let sourceLogBefore ← eio (log.snapshot)
  let framesBeforeReset ← eio peer.log.get
  let indexBeforeReset ← PeerClient.logSize peer
  peer.sendFrames #[rstStreamFrame 1 8, resetSiblingSpec.frame true]
  let siblingResponse ← readResponse peer resetSiblingSpec.streamId
  peer.sendFrames #[windowUpdateFrame 1 131072, windowUpdateFrame 0 131072, pingFrame]
  let _barrier ← awaitPingAck peer
  let framesAfterReset ← peer.framesSentSince indexBeforeReset
  let sourceLogAfter ← eio (log.snapshot)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      framesBeforeReset := framesBeforeReset, sourceLogBefore := sourceLogBefore,
      siblingResponse := siblingResponse, framesAfterReset := framesAfterReset,
      sourceLogAfter := sourceLogAfter }

structure StopObservations where
  firstFrame : Frame
  secondFrame : Frame
  framesBeforeStop : Array Frame
  sourceLogBefore : Array String
  framesAfterStop : Array Frame
  leftover : ByteArray
  sourceLogAfter : Array String

def zeroWindowStopClient (stop : LeanIn.Task.Task Unit) (log : PullLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error StopObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake zeroWindowSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[resetSpec.frame true]
  let _head ← peer.nextFrame
  eio (log.waitAtLeast 8)
  peer.sendFrames #[pingFrame]
  let _ack ← awaitPingAck peer
  let sourceLogBefore ← eio (log.snapshot)
  let framesBeforeStop ← eio peer.log.get
  let indexBeforeStop ← PeerClient.logSize peer
  eio (fireReadStop stop)
  let (_, leftover) ← collectFramesUntilClose peer
  let framesAfterStop ← peer.framesSentSince indexBeforeStop
  let sourceLogAfter ← eio (log.snapshot)
  try PeerClient.close peer catch _error => pure ()
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      framesBeforeStop := framesBeforeStop, sourceLogBefore := sourceLogBefore,
      framesAfterStop := framesAfterStop, leftover := leftover,
      sourceLogAfter := sourceLogAfter }

structure ControlObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def controlClient (log : PullLog) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ControlObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[controlSpec.frame true]
  let response ← readResponse peer controlSpec.streamId
  let frames ← eio peer.log.get
  let sourceLog ← eio (log.snapshot)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      response := response, frames := frames, sourceLog := sourceLog }

def dispatchLabel (dispatch : H2Dispatch) : String :=
  match dispatch with
  | .inline => "inline"
  | .mailbox => "mailbox"

def runBoundRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2K2 response-zero-window-pending-bound ({dispatchLabel dispatch})"
  let headers ← buildContractHeaders
  let log ← PullLog.new
  let expectedBody := concatPieces (responsePieces 12 8192 3)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2Route 1 (creditBoundHandler headers log) options
      (zeroWindowBoundClient log) with
  | .error error => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        s!"{label}: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkHeadersOnlyZeroWindow
        s!"{label}: while the stream window is zero" observed.framesBeforeUpdate 1) && ok
      let expectedSnapshot : Array String :=
        #["open"] ++ Array.replicate 8 "piece:8192"
      ok := (← checkEq
        s!"{label}: the source log at the snapshot has only open and 8 pieces (65536 bytes, no 9th pull or end)"
        expectedSnapshot observed.sourceLogBefore) && ok
      ok := (← checkStatus s!"{label}: completed response status" 200 observed.response) && ok
      ok := (← checkEq
        s!"{label}: completed response regular fields match the constructed headers"
        contractHeaderPairs observed.response.fields) && ok
      ok := (← checkBody s!"{label}: completed response body equals the 12 concatenated pieces"
        expectedBody observed.response) && ok
      ok := (← checkUniformResponseFraming
        s!"{label}: completed response framing" observed.allFrames 1 expectedBody) && ok
      let expectedCompletedLog : Array String :=
        #["open"] ++ Array.replicate 12 "piece:8192" ++ #["end"]
      ok := (← checkEq
        s!"{label}: WINDOW_UPDATE releases credit and resumes pulls to the completed source log"
        expectedCompletedLog observed.sourceLogAfter) && ok
      pure ok

def runResetRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2K3 response-zero-window-reset-during-credit-wait ({dispatchLabel dispatch})"
  let headers ← buildContractHeaders
  let log ← PullLog.new
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2Route 1 (creditBoundHandler headers log) options
      (zeroWindowResetClient log) with
  | .error error => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        s!"{label}: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkHeadersOnlyZeroWindow
        s!"{label}: while the stream window is zero and the pump waits for credit"
        observed.framesBeforeReset 1) && ok
      let expectedSnapshot : Array String :=
        #["open"] ++ Array.replicate 8 "piece:8192"
      ok := (← checkEq
        s!"{label}: the source log before reset has only open and 8 pieces"
        expectedSnapshot observed.sourceLogBefore) && ok
      ok := (← checkStatus
        s!"{label}: sibling stream 3 completes after the reset" 204 observed.siblingResponse) && ok
      ok := (← checkEq
        s!"{label}: no response frame for the reset stream after RST_STREAM"
        0 (streamFramesFor observed.framesAfterReset 1).size) && ok
      ok := (← checkEq
        s!"{label}: no DATA frame is written anywhere after the reset stream is retired"
        0 ((observed.framesAfterReset.filter fun frame =>
          frame.frameType == .data).size)) && ok
      ok := (← checkEq
        s!"{label}: a later WINDOW_UPDATE for the reset stream still causes no further source pull"
        expectedSnapshot observed.sourceLogAfter) && ok
      ok := (← checkEq
        s!"{label}: the source log after reset equals the pre-reset snapshot"
        observed.sourceLogBefore observed.sourceLogAfter) && ok
      pure ok

def runStopRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2K4 response-zero-window-stop-during-credit-wait ({dispatchLabel dispatch})"
  let headers ← buildContractHeaders
  let log ← PullLog.new
  let stop ← newReadStop
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let options : HttpServerLeanin.H2Options :=
    { dispatch := dispatch, readControls := { stop? := some stop } }
  match ← withH2RouteObservingFailures 1 (creditBoundHandler headers log) failures options
      (zeroWindowStopClient stop log) with
  | .error error => do
      reportFailure s!"{label}: the route and client complete and close" (toString error)
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        s!"{label}: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkHeadersOnlyZeroWindow
        s!"{label}: while the stream window is zero and the pump waits for credit"
        observed.framesBeforeStop 1) && ok
      let expectedSnapshot : Array String :=
        #["open"] ++ Array.replicate 8 "piece:8192"
      ok := (← checkEq
        s!"{label}: the source log before stop has only open and 8 pieces"
        expectedSnapshot observed.sourceLogBefore) && ok
      ok := (← checkEq
        s!"{label}: no response frame for the stopped stream after the read-control stop"
        0 (streamFramesFor observed.framesAfterStop 1).size) && ok
      ok := (← checkTrue
        s!"{label}: the wire after stop carries only GOAWAY frames (no HEADERS or DATA)"
        (observed.framesAfterStop.all fun frame => frame.frameType == .goAway)) && ok
      ok := (← checkEqBytes
        s!"{label}: no unread partial frame bytes remain after close"
        ByteArray.empty observed.leftover) && ok
      ok := (← checkEq
        s!"{label}: no source pull occurs after the stop during the credit wait"
        expectedSnapshot observed.sourceLogAfter) && ok
      let failuresSnapshot ← snapshotFailures failures
      let expectedFailures : Array FailureObservation :=
        #[FailureObservation.stream 1 stopFailureDetail,
          FailureObservation.connection stopFailureDetail]
      ok := (← checkEq
        s!"{label}: the failure register records the active stream and the typed read-stopped connection failure"
        expectedFailures failuresSnapshot) && ok
      pure ok

def runControlRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2K5 response-normal-window-control ({dispatchLabel dispatch})"
  let headers ← buildContractHeaders
  let log ← PullLog.new
  let expectedBody := bytesOfSize 200 9
  let expectedHead := expectedResponseHeadFrame 1 { code := 200 } headers false
  let expectedFrames : Array Frame :=
    #[expectedHead, dataFrame 1 expectedBody false, dataFrame 1 ByteArray.empty true]
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2Route 1 (creditBoundHandler headers log) options
      (controlClient log) with
  | .error error => do
      reportFailure s!"{label}: the route and client complete" (toString error)
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        s!"{label}: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkStatus s!"{label}: response status" 200 observed.response) && ok
      ok := (← checkEq
        s!"{label}: parsed regular fields match the constructed headers"
        contractHeaderPairs observed.response.fields) && ok
      ok := (← checkBody s!"{label}: parsed body equals the constructed 200-octet piece"
        expectedBody observed.response) && ok
      ok := (← checkFrameArraysEq
        s!"{label}: response frames equal HEADERS, non-final body DATA, empty final DATA"
        expectedFrames (responseFramesFor observed.frames 1)) && ok
      ok := (← checkEq
        s!"{label}: the source log is open, one 200-octet piece, end"
        (#["open", "piece:200", "end"] : Array String) observed.sourceLog) && ok
      pure ok

def runCreditBoundRows : IO Bool := do
  let dispatches : Array H2Dispatch := #[.inline, .mailbox]
  let mut ok := true
  for dispatch in dispatches do
    ok := (← runBoundRow dispatch) && ok
    ok := (← runResetRow dispatch) && ok
    ok := (← runStopRow dispatch) && ok
    ok := (← runControlRow dispatch) && ok
  pure ok

/-! ## Streaming response sink credit-bound and reset-wait rows (Slice 2) -/

structure SinkEventLog where
  state : Std.Mutex (Array String)
  cv : Std.Condvar

def SinkEventLog.new : IO SinkEventLog := do
  let state ← Std.Mutex.new (#[] : Array String)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def SinkEventLog.record (log : SinkEventLog) (entry : String) : IO Unit :=
  log.state.atomically do
    modify fun entries => entries.push entry
    log.cv.notifyAll

def SinkEventLog.snapshot (log : SinkEventLog) : IO (Array String) :=
  log.state.atomically do pure (← get)

def SinkEventLog.waitAtLeast (log : SinkEventLog) (n : Nat) : IO Unit :=
  log.state.atomicallyOnce log.cv
    (pred := do return (← get).size >= n)
    (k := do pure ())

structure SinkCreditRecord where
  writeStatus? : Option Http.Server.ResponseSinkStatus := none
  statusAfter? : Option Http.Server.ResponseSinkStatus := none
  waitClosedStatus? : Option Http.Server.ResponseSinkStatus := none
  endStatus? : Option Http.Server.ResponseSinkStatus := none

structure SinkCreditObservations where
  firstFrame : Frame
  secondFrame : Frame
  headStatus : Option Nat
  headFields : Array (String × String)
  framesStage0 : Array Frame
  logStage0 : Array String
  framesStage1 : Array Frame
  logStage1 : Array String
  framesStage2 : Array Frame
  logStage2 : Array String
  framesStage3 : Array Frame
  logStage3 : Array String
  response : WireResponse
  allFrames : Array Frame
  producer : SinkCreditRecord
  finalLog : Array String

structure SinkResetObservations where
  firstFrame : Frame
  secondFrame : Frame
  framesBeforeReset : Array Frame
  logBeforeReset : Array String
  siblingResponse : WireResponse
  framesAfterReset : Array Frame
  producer : SinkCreditRecord
  finalLog : Array String

partial def sinkBarrierRead (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) (acc : Array Frame) :
    LeanIn.Task.EAsync IO.Error (ResponseBuild × Array Frame) := do
  let frame ← peer.nextFrame
  let acc := acc.push frame
  if isPingAck frame then
    pure (build, acc)
  else if frame.streamId == streamId then
    match feedFrameToResponse build frame with
    | .error message => throw (.userError message)
    | .ok next => sinkBarrierRead peer streamId next acc
  else
    sinkBarrierRead peer streamId build acc

def sinkBarrier (peer : PeerClient) (streamId : UInt32) (build : ResponseBuild)
    (update? : Option (UInt32 × Nat) := none) :
    LeanIn.Task.EAsync IO.Error (ResponseBuild × Array Frame) := do
  match update? with
  | some (updateStream, increment) =>
      peer.sendFrames #[windowUpdateFrame updateStream increment,
        windowUpdateFrame 0 increment, pingFrame]
  | none =>
      peer.sendFrames #[pingFrame]
  sinkBarrierRead peer streamId build #[]

partial def sinkReadHead (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) :
    LeanIn.Task.EAsync IO.Error ResponseBuild := do
  if build.status.isSome && build.pending.isNone then
    pure build
  else
    match ← PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the response head arrived")
    | some frame =>
        if frame.streamId == streamId then
          match feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => sinkReadHead peer streamId next
        else
          sinkReadHead peer streamId build

def withH2SinkCreditRoute {α : Type} (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (options : HttpServerLeanin.H2Options := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        serveH2CarrierGroupPinnedStreamingSink executor () 1 (LeanIn.Runtime.loopback 0)
          handler (fun _ => pure ()) options
          (count? := some connections)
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
      pure (.error error)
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
      | .error error => do
          try executor.stop catch _error => pure ()
          let _ ← IO.wait server
          LeanIn.Runtime.Io.stop
          pure (.error error)
      | .ok value => do
          let served : Except IO.Error Unit ← match ← IO.wait server with
            | .ok () => pure (.ok ())
            | .error error => pure (.error error)
          LeanIn.Runtime.Io.stop
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error error)

def sinkPayload : ByteArray := bytesOfSize 65600 5
def sinkCreditPath : String := "/sink-credit"
def sinkResetPath : String := "/sink-reset"
def sinkSiblingPath : String := "/sink-sibling"

def sinkCreditHandler (log : SinkEventLog) (recordRef : IO.Ref SinkCreditRecord) :
    H2ResponsePlanHandler Unit :=
  fun () request => do
    let path := request.head.path
    let head : Http.Server.StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    if path == sinkCreditPath then
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        monadLift ((log.record "write-start") : IO Unit)
        let written ← H2ResponseSink.write sink sinkPayload
        monadLift ((recordRef.modify fun r => { r with writeStatus? := some written }) : IO Unit)
        monadLift ((log.record "write-returned") : IO Unit)
        let ended ← H2ResponseSink.end sink
        monadLift ((recordRef.modify fun r => { r with endStatus? := some ended }) : IO Unit)
        monadLift ((log.record "end-returned") : IO Unit)
        pure ()
      pure (.streaming head { trailers := #[], produce := producer })
    else if path == sinkResetPath then
      let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := fun sink => do
        monadLift ((log.record "write-start") : IO Unit)
        let written ← H2ResponseSink.write sink sinkPayload
        monadLift ((recordRef.modify fun r => { r with writeStatus? := some written }) : IO Unit)
        monadLift ((log.record "write-returned") : IO Unit)
        let statusAfter ← H2ResponseSink.status sink
        monadLift ((recordRef.modify fun r => { r with statusAfter? := some statusAfter }) : IO Unit)
        let waitClosed ← H2ResponseSink.waitClosed sink
        monadLift ((recordRef.modify fun r => { r with waitClosedStatus? := some waitClosed }) : IO Unit)
        let ended ← H2ResponseSink.end sink
        monadLift ((recordRef.modify fun r => { r with endStatus? := some ended }) : IO Unit)
        monadLift ((log.record "done") : IO Unit)
        pure ()
      pure (.streaming head { trailers := #[], produce := producer })
    else if path == sinkSiblingPath then
      pure (.finite { head := { status := { code := 204 }, body := none }, trailers := #[] })
    else
      throw (.userError s!"the sink credit handler received an unexpected path {path}")

def sinkCreditSpec : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.credit-sink",
    path := sinkCreditPath }

def sinkResetSpec : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.credit-sink",
    path := sinkResetPath }

def sinkSiblingSpec : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.credit-sink",
    path := sinkSiblingPath }

def sinkCreditClient (log : SinkEventLog) (recordRef : IO.Ref SinkCreditRecord)
    (port : Nat) : LeanIn.Task.EAsync IO.Error SinkCreditObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake zeroWindowSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[sinkCreditSpec.frame true]
  let build ← sinkReadHead peer 1 {}
  eio (log.waitAtLeast 1)
  let (build0, framesStage0) ← sinkBarrier peer 1 build
  let logStage0 ← eio (log.snapshot)
  let (build1, framesStage1) ← sinkBarrier peer 1 build0 (some (1, 1000))
  let logStage1 ← eio (log.snapshot)
  let (build2, framesStage2) ← sinkBarrier peer 1 build1 (some (1, 8192))
  let logStage2 ← eio (log.snapshot)
  let (build3, framesStage3) ← sinkBarrier peer 1 build2 (some (1, 56408))
  let logStage3 ← eio (log.snapshot)
  let response ← readResponseFrom peer 1 build3
  eio (log.waitAtLeast 3)
  let allFrames ← eio peer.log.get
  let producer ← eio recordRef.get
  let finalLog ← eio (log.snapshot)
  try peer.close catch _error => pure ()
  let headStatus := build.status
  pure { firstFrame := firstFrame, secondFrame := secondFrame, headStatus := headStatus,
         headFields := build.fields, framesStage0 := framesStage0, logStage0 := logStage0,
         framesStage1 := framesStage1, logStage1 := logStage1,
         framesStage2 := framesStage2, logStage2 := logStage2,
         framesStage3 := framesStage3, logStage3 := logStage3,
         response := response, allFrames := allFrames, producer := producer,
         finalLog := finalLog }

def sinkResetClient (log : SinkEventLog) (recordRef : IO.Ref SinkCreditRecord)
    (port : Nat) : LeanIn.Task.EAsync IO.Error SinkResetObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake zeroWindowSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let requestIndex ← peer.logSize
  peer.sendFrames #[sinkResetSpec.frame true]
  let build ← sinkReadHead peer 1 {}
  eio (log.waitAtLeast 1)
  let (build0, _frames0) ← sinkBarrier peer 1 build
  let framesBeforeReset ← peer.framesSentSince requestIndex
  let logBeforeReset ← eio (log.snapshot)
  let resetIndex ← peer.logSize
  peer.sendFrames #[rstStreamFrame 1 8, sinkSiblingSpec.frame true]
  let siblingResponse ← readResponse peer 3
  let _ ← sinkBarrier peer 1 build0
  eio (log.waitAtLeast 3)
  let framesAfterReset ← peer.framesSentSince resetIndex
  let producer ← eio recordRef.get
  let finalLog ← eio (log.snapshot)
  try peer.close catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         framesBeforeReset := framesBeforeReset, logBeforeReset := logBeforeReset,
         siblingResponse := siblingResponse, framesAfterReset := framesAfterReset,
         producer := producer, finalLog := finalLog }

def checkSinkStatus (label : String) (expected : Http.Server.ResponseSinkStatus)
    (actual : Option Http.Server.ResponseSinkStatus) : IO Bool :=
  checkEq label (some expected) actual

def runSinkCreditBoundRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2K6 sink-response-zero-window-write-slices ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let log ← SinkEventLog.new
  let recordRef ← IO.mkRef ({} : SinkCreditRecord)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkCreditRoute 1 (sinkCreditHandler log recordRef) options
      (sinkCreditClient log recordRef) with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (toString error)
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkEq s!"{label}: response status" (some 200) observed.headStatus) && ok
      ok := (← checkEq s!"{label}: response regular fields" (#[] : Array (String × String))
        observed.headFields) && ok
      ok := (← checkEq s!"{label}: zero-window stage has no DATA frame"
        0 (dataFramesFor observed.framesStage0 1).size) && ok
      ok := (← checkEq s!"{label}: producer log at zero window shows only the blocked write"
        (#["write-start"] : Array String) observed.logStage0) && ok
      let prefix1 := sinkPayload.extract 0 1000
      let prefix2 := sinkPayload.extract 0 9192
      let slice2 := sinkPayload.extract 1000 9192
      let slice3 := sinkPayload.extract 9192 65600
      ok := (← checkEqBytes s!"{label}: the first WINDOW_UPDATE releases exactly the first 1000 bytes"
        prefix1 (responseDataBytesFor (observed.framesStage0 ++ observed.framesStage1) 1)) && ok
      ok := (← checkEqBytes s!"{label}: the second WINDOW_UPDATE releases exactly the next 8192 bytes"
        prefix2 (responseDataBytesFor (observed.framesStage0 ++ observed.framesStage1
          ++ observed.framesStage2) 1)) && ok
      ok := (← checkEqBytes s!"{label}: the third WINDOW_UPDATE releases the remaining bytes in order"
        sinkPayload (responseDataBytesFor (observed.framesStage0 ++ observed.framesStage1
          ++ observed.framesStage2 ++ observed.framesStage3) 1)) && ok
      ok := (← checkEqBytes s!"{label}: stage 2 new DATA equals the granted slice in order"
        slice2 (responseDataBytesFor observed.framesStage2 1)) && ok
      ok := (← checkEqBytes s!"{label}: stage 3 new DATA equals the granted slice in order"
        slice3 (responseDataBytesFor observed.framesStage3 1)) && ok
      ok := (← checkTrue s!"{label}: write does not return .ok while the zero-credit write is blocked"
        (!observed.logStage0.contains "write-returned")) && ok
      ok := (← checkTrue s!"{label}: the first WINDOW_UPDATE releases the blocked write"
        (observed.logStage1.contains "write-returned")) && ok
      ok := (← checkTrue s!"{label}: write stays completed after the second update"
        (observed.logStage2.contains "write-returned")) && ok
      ok := (← checkTrue s!"{label}: write stays completed after the third update"
        (observed.logStage3.contains "write-returned")) && ok
      ok := (← checkEqBytes s!"{label}: the completed response body equals the full payload"
        sinkPayload observed.response.body) && ok
      ok := (← checkEq s!"{label}: the completed response status" (some 200)
        observed.response.status) && ok
      ok := (← checkEq s!"{label}: the completed response fields"
        (#[] : Array (String × String)) observed.response.fields) && ok
      ok := (← checkEq s!"{label}: no DATA frame is written before the first WINDOW_UPDATE"
        0 (dataFramesFor observed.framesStage0 1).size) && ok
      let dataFrames := dataFramesFor observed.allFrames 1
      let finalFrame? := dataFrames.toList.getLast?
      let finalOk :=
        match finalFrame? with
        | some frame => hasEndStreamFlag frame
        | none => false
      let earlier :=
        if dataFrames.isEmpty then (#[] : Array Frame)
        else dataFrames.extract 0 (dataFrames.size - 1)
      let earlierOk := earlier.all fun frame => !hasEndStreamFlag frame && !frame.payload.isEmpty
      ok := (← checkTrue s!"{label}: final DATA carries END_STREAM and earlier body DATA is non-final"
        (finalOk && earlierOk)) && ok
      ok := (← checkEq s!"{label}: source log records one blocked write then completion"
        (#["write-start", "write-returned", "end-returned"] : Array String)
        observed.finalLog) && ok
      ok := (← checkSinkStatus s!"{label}: write returns .ok" .ok observed.producer.writeStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .ok" .ok observed.producer.endStatus?) && ok
      pure ok

def runSinkResetRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2K7 sink-response-rst-during-credit-wait ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let log ← SinkEventLog.new
  let recordRef ← IO.mkRef ({} : SinkCreditRecord)
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkCreditRoute 1 (sinkCreditHandler log recordRef) options
      (sinkResetClient log recordRef) with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (toString error)
      pure false
  | .ok observed => do
      let mut ok := true
      let beforeFrames := dataFramesFor observed.framesBeforeReset 1
      ok := (← checkEq s!"{label}: no DATA arrives under the zero stream window before reset"
        0 beforeFrames.size) && ok
      ok := (← checkEq s!"{label}: the write is still blocked at the pre-reset snapshot"
        (#["write-start"] : Array String) observed.logBeforeReset) && ok
      ok := (← checkEq s!"{label}: sibling stream completes after the reset"
        (some 204) observed.siblingResponse.status) && ok
      ok := (← checkEq s!"{label}: no late response frames for the reset stream after RST_STREAM"
        0 (responseFramesFor observed.framesAfterReset 1).size) && ok
      ok := (← checkEq s!"{label}: no DATA frame for the reset stream after RST_STREAM"
        0 (dataFramesFor observed.framesAfterReset 1).size) && ok
      ok := (← checkEq s!"{label}: the reset finishes the write and records no further pull"
        (#["write-start", "write-returned", "done"] : Array String) observed.finalLog) && ok
      ok := (← checkSinkStatus s!"{label}: pending write returns .closed after reset"
        .closed observed.producer.writeStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: status returns .closed after reset"
        .closed observed.producer.statusAfter?) && ok
      ok := (← checkSinkStatus s!"{label}: waitClosed returns .closed after reset"
        .closed observed.producer.waitClosedStatus?) && ok
      ok := (← checkSinkStatus s!"{label}: end returns .closed after reset"
        .closed observed.producer.endStatus?) && ok
      pure ok

def runSinkCreditRows : IO Bool := do
  let dispatches : Array H2Dispatch := #[.inline, .mailbox]
  let mut ok := true
  for dispatch in dispatches do
    ok := (← runSinkCreditBoundRow dispatch) && ok
    ok := (← runSinkResetRow dispatch) && ok
  pure ok

end H2CreditContract

open H2CreditContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv bodylessStageChildVariable with
    | some rowId => runStageChild rowId
    | none => do
        let existing ← run
        let bodylessSibling ← runBodylessK1
        let boundRows ← runCreditBoundRows
        let sinkRows ← runSinkCreditRows
        pure (existing && bodylessSibling && boundRows && sinkRows)
  if passed then do
    IO.println "H2C2 credit contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C2 credit contract: at least one assertion failed"
    pure 1

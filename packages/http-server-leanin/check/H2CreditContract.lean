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

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-credit-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-credit-contract'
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
          "H2K1 bodyless-sibling-bodyful-credit-withheld: stage crossing counts for request=1" path 1 4 3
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

end H2CreditContract

open H2CreditContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv bodylessStageChildVariable with
    | some rowId => runStageChild rowId
    | none => do
        let existing ← run
        let bodylessSibling ← runBodylessK1
        pure (existing && bodylessSibling)
  if passed then do
    IO.println "H2C2 credit contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C2 credit contract: at least one assertion failed"
    pure 1

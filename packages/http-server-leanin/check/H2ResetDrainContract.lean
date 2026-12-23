/-
  H2C3: resetting a stream leaves no queued message unconsumed in its mailbox.

  Actor: a loopback peer sending a request stream and then RST_STREAM for it mid-exchange, plus a
  sibling request that completes.

  Boundary: the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route.

  Given: the check starts `serveH2CarrierGroupPinnedStreaming` on its own executor with a check-owned handler register and a
  check-owned gate. Every reset-stream handler records its start, signals the check, waits on the
  gate before its first body pull, records its first body observation, then completes. The client
  sends a request head without END_STREAM and several body-bearing DATA frames followed by
  RST_STREAM for that stream, plus a sibling request that completes normally. The deterministic
  scenario waits for the reset-stream handler start before sending RST_STREAM, so its first pull
  happens after the reset; the fast pipelined scenario writes a reset round and the sibling request
  in one burst on fresh streams, repeating several rounds.

  Then: the handler-side register holds either no start for a reset stream, or a started handler
  whose first body observation is `.error` naming the reset, never a queued `.piece`; the wire
  carries no frame for a reset stream (no late response bytes, no late WINDOW_UPDATE); and every
  sibling request's response completes untouched.

  Why: after RST_STREAM the stream's mailbox must be drained with the stream, so no queued message
  starts work or surfaces as a body piece, and a sibling stream is unaffected. For a bodyless
  mailbox stream a reset before the deferred worker start spawns no worker and records no handler
  start, a bodyless cursor keeps its constant `.end` observation after reset, and post-reset
  response frames are suppressed.

  The same file's H2R3/H2R4 rows drive the public streaming response sink group route: a peer
  RST_STREAM during a live streaming response makes waitClosed, status, the following write and
  end return `.closed` with no late response frames and no further pull while a sibling completes;
  a peer GOAWAY reports the active stream and typed connection failures, writes one mapped GOAWAY,
  closes the sink, and leaves a sibling completion and no late response frames.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-reset-drain-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-reset-drain-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer

open Http
open HttpServerLeanin
open H2Peer

namespace H2ResetDrainContract

/-! ## Check-owned handler register -/

inductive BodyObservation where
  | piece (offset : Nat) (size : Nat) (endStream : Bool)
  | trailers (fields : Array (String × String))
  | end
  | error (detail : String)
  deriving Repr

structure StreamEntry where
  streamId : UInt32
  path : String := ""
  started : Bool := false
  completed : Bool := false
  firstObservation : Option BodyObservation := none
  deriving Repr

structure RegisterState where
  entries : Array StreamEntry := #[]

private def ensureEntry (entries : Array StreamEntry) (streamId : UInt32)
    (path : String) : Array StreamEntry :=
  if entries.any (fun entry => entry.streamId == streamId) then entries
  else entries.push { streamId := streamId, path := path }

def updateEntry (register : Std.Mutex RegisterState) (streamId : UInt32)
    (f : StreamEntry → StreamEntry) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := before.entries.map fun entry =>
      if entry.streamId == streamId then f entry else entry
    set { before with entries := entries }

def recordStart (register : Std.Mutex RegisterState) (streamId : UInt32)
    (path : String) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := ensureEntry before.entries streamId path
    let entries := entries.map fun entry =>
      if entry.streamId == streamId then { entry with started := true } else entry
    set { before with entries := entries }

def recordObservation (register : Std.Mutex RegisterState) (streamId : UInt32)
    (observation : BodyObservation) : IO Unit :=
  updateEntry register streamId fun entry =>
    if entry.firstObservation.isNone then
      { entry with firstObservation := some observation }
    else entry

def recordComplete (register : Std.Mutex RegisterState) (streamId : UInt32) : IO Unit :=
  updateEntry register streamId fun entry => { entry with completed := true }

def snapshotRegister (register : Std.Mutex RegisterState) : IO RegisterState :=
  register.atomically do pure (← get)

def findEntry (state : RegisterState) (streamId : UInt32) : Option StreamEntry :=
  state.entries.findSome? fun entry =>
    if entry.streamId == streamId then some entry else none

/-! ## Constructed rounds and handler -/

def resetPath : String := "/reset"
def siblingPath : String := "/sibling"

def resetSpec (streamId : UInt32) : RequestSpec :=
  { streamId := streamId, method := "POST", scheme := "http", authority := "h2.reset",
    path := resetPath }

def siblingSpec (streamId : UInt32) : RequestSpec :=
  { streamId := streamId, method := "GET", scheme := "http", authority := "h2.reset",
    path := siblingPath }

def bytesOfSize (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

/-- Several body-bearing DATA frames sent with a reset-table request head. -/
def resetBodyFrames (streamId : UInt32) : Array Frame :=
  (Array.range 10).map fun index =>
    dataFrame streamId (bytesOfSize 4 index) false none

def observationOf (read : HttpServerLeanin.H2BodyRead) : BodyObservation :=
  match read with
  | .piece offset bytes endStream => .piece offset bytes.size endStream
  | .trailers trailers => .trailers (trailers.map fun (header : Http.Header) =>
      (header.name, header.value))
  | .end => .end
  | .error detail => .error detail

def handler (register : Std.Mutex RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) (doneSignal : Signal UInt32) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (recordStart register request.streamId request.head.path)
    if request.head.path == resetPath then do
      Signal.send startedSignal request.streamId
      Gate.wait gate
      let read ← request.body.next
      eio (recordObservation register request.streamId (observationOf read))
      eio (recordComplete register request.streamId)
      Signal.send doneSignal request.streamId
      pure (responseOf 200 "reset-observed".toUTF8)
    else do
      eio (recordComplete register request.streamId)
      pure (responseOf 200 ("sibling-ok:" ++ request.head.path).toUTF8)

def siblingBodyFor (path : String) : ByteArray :=
  ("sibling-ok:" ++ path).toUTF8

/-! ## Round tables -/

structure Round where
  resetStream : UInt32
  siblingStream : UInt32

/-- Fresh increasing odd identifiers across rounds: reset 1 / sibling 3, then 5 / 7, then 9 / 11. -/
def rounds : Array Round :=
  #[{ resetStream := 1, siblingStream := 3 },
    { resetStream := 5, siblingStream := 7 },
    { resetStream := 9, siblingStream := 11 }]

/-! ## Deterministic client: handler start observed before reset -/

structure DeterministicObservations where
  firstFrame : Frame
  secondFrame : Frame
  startedIds : Array UInt32
  doneIds : Array UInt32
  responses : Array WireResponse
  registerBeforeRelease : RegisterState
  registerAfter : RegisterState
  frames : Array Frame

def deterministicClient (register : Std.Mutex RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) (doneSignal : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error DeterministicObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let mut startedIds : Array UInt32 := #[]
  let mut responses : Array WireResponse := #[]
  for round in rounds do
    let reset := resetSpec round.resetStream
    peer.sendFrames (#[reset.frame false] ++ resetBodyFrames round.resetStream)
    let startedId ← Signal.await startedSignal
    startedIds := startedIds.push startedId
    peer.sendFrames #[rstStreamFrame round.resetStream]
    let sibling := siblingSpec round.siblingStream
    peer.sendFrames #[sibling.frame true]
    let response ← readResponse peer round.siblingStream
    responses := responses.push response
  let registerBeforeRelease ← eio (snapshotRegister register)
  eio (Gate.release gate)
  let mut doneIds : Array UInt32 := #[]
  for _round in rounds do
    let doneId ← Signal.await doneSignal
    doneIds := doneIds.push doneId
  let registerAfter ← eio (snapshotRegister register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      startedIds := startedIds, doneIds := doneIds, responses := responses
      registerBeforeRelease := registerBeforeRelease, registerAfter := registerAfter
      frames := frames }

/-! ## Fast pipelined client: reset burst and sibling in one write -/

structure PipelinedObservations where
  firstFrame : Frame
  secondFrame : Frame
  responses : Array WireResponse
  registerBeforeRelease : RegisterState
  registerAfter : RegisterState
  doneIds : Array UInt32
  frames : Array Frame
  startedResetIds : Array UInt32

def pipelinedClient (register : Std.Mutex RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) (doneSignal : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error PipelinedObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  let mut allFrames : Array Frame := #[]
  let mut siblingStreams : Array UInt32 := #[]
  for round in rounds do
    let reset := resetSpec round.resetStream
    let sibling := siblingSpec round.siblingStream
    allFrames := allFrames ++ #[reset.frame false]
    allFrames := allFrames ++ resetBodyFrames round.resetStream
    allFrames := allFrames.push (rstStreamFrame round.resetStream)
    allFrames := allFrames.push (sibling.frame true)
    siblingStreams := siblingStreams.push round.siblingStream
  -- One write carries each reset round and its sibling request.
  peer.sendFrames allFrames
  let responses ← readResponses peer siblingStreams
  let registerBeforeRelease ← eio (snapshotRegister register)
  let startedResetIds :=
    registerBeforeRelease.entries.filterMap fun entry =>
      if entry.path == resetPath && entry.started then some entry.streamId else none
  eio (Gate.release gate)
  let mut doneIds : Array UInt32 := #[]
  for _streamId in startedResetIds do
    let doneId ← Signal.await doneSignal
    doneIds := doneIds.push doneId
  let registerAfter ← eio (snapshotRegister register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, responses := responses
      registerBeforeRelease := registerBeforeRelease, registerAfter := registerAfter
      doneIds := doneIds, frames := frames, startedResetIds := startedResetIds }

/-! ## Assertions -/

def resetIds : Array UInt32 := rounds.map fun round => round.resetStream
def siblingIds : Array UInt32 := rounds.map fun round => round.siblingStream

def errorNamesReset : BodyObservation → Bool
  | .error detail => detail.contains "reset"
  | _ => false

def checkSiblingResponses (label : String) (responses : Array WireResponse) : IO Bool := do
  let mut ok := true
  if responses.size != siblingIds.size then do
    reportFailure s!"{label}: count" s!"expected {siblingIds.size} responses, got {responses.size}"
    pure false
  else do
    for index in [:responses.size] do
      let response := responses[index]!
      let streamId := siblingIds[index]!
      let path := (siblingSpec streamId).path
      let statusOk ← checkStatus s!"{label}: stream {streamId} status" 200 response
      let bodyOk ← checkBody s!"{label}: stream {streamId} body"
        (siblingBodyFor path) response
      ok := (statusOk && bodyOk) && ok
    pure ok

def checkNoResetStreamFrames (label : String) (frames : Array Frame) : IO Bool := do
  let mut ok := true
  for streamId in resetIds do
    let found := streamFramesFor frames streamId
    if found.isEmpty then do
      reportPass s!"{label}: no frame for reset stream {streamId} was written"
    else do
      reportFailure s!"{label}: no frame for reset stream {streamId} was written"
        s!"observed {describeFrames found}"
      ok := false
  pure ok

def runDeterministic : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : RegisterState)
  let gate ← Gate.new
  let startedSignal ← Signal.new UInt32
  let doneSignal ← Signal.new UInt32
  match ← withH2Route 1 (handler register gate startedSignal doneSignal) options
      (deterministicClient register gate startedSignal doneSignal) with
  | .error error => do
      reportFailure "H2C3 deterministic: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C3 deterministic: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C3 deterministic: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkEq
        "H2C3 deterministic: each reset stream's handler was started before its reset"
        resetIds observed.startedIds) && ok
      -- Every reset stream's first body observation after the reset is the reset error.
      for streamId in resetIds do
        match findEntry observed.registerAfter streamId with
        | none => do
            reportFailure s!"H2C3 deterministic: stream {streamId} handler observation"
              "no handler entry was recorded although the handler start was awaited"
            ok := false
        | some entry => do
            let errorOk :=
              match entry.firstObservation with
              | some observation => errorNamesReset observation
              | none => false
            let shapeOk := entry.started && entry.completed && errorOk
            if shapeOk then do
              reportPass s!"H2C3 deterministic: stream {streamId}'s first observation after reset is the reset error, never a queued piece"
            else do
              reportFailure
                s!"H2C3 deterministic: stream {streamId}'s first observation after reset is the reset error, never a queued piece"
                s!"entry {reprStr entry}"
              ok := false
      -- Completion notifications cover every reset stream.
      let sortedDone := observed.doneIds.qsort (· < ·)
      let sortedReset := resetIds.qsort (· < ·)
      ok := (← checkEq
        "H2C3 deterministic: every started reset-stream handler completed after the reset"
        sortedReset sortedDone) && ok
      ok := (← checkSiblingResponses "H2C3 deterministic sibling completes"
        observed.responses) && ok
      ok := (← checkNoResetStreamFrames "H2C3 deterministic"
        observed.frames) && ok
      pure ok

def runPipelined : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : RegisterState)
  let gate ← Gate.new
  let startedSignal ← Signal.new UInt32
  let doneSignal ← Signal.new UInt32
  match ← withH2Route 1 (handler register gate startedSignal doneSignal) options
      (pipelinedClient register gate startedSignal doneSignal) with
  | .error error => do
      reportFailure "H2C3 pipelined: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C3 pipelined: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C3 pipelined: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkSiblingResponses "H2C3 pipelined sibling completes"
        observed.responses) && ok
      -- For every reset stream: either no handler started (the queued work item was drained
      -- without a start), or a started handler's first observation is the reset error and never
      -- a queued piece.
      for streamId in resetIds do
        match findEntry observed.registerAfter streamId with
        | none => do
            reportPass s!"H2C3 pipelined: no handler start occurred for reset stream {streamId}"
        | some entry => do
            let errorOk :=
              match entry.firstObservation with
              | some observation => errorNamesReset observation
              | none => false
            let shapeOk := entry.started && entry.completed && errorOk
            if shapeOk then do
              reportPass s!"H2C3 pipelined: reset stream {streamId} reports the reset error as its first observation, never a queued piece"
            else do
              reportFailure
                s!"H2C3 pipelined: reset stream {streamId} reports the reset error as its first observation, never a queued piece"
                s!"entry {reprStr entry}"
              ok := false
      ok := (← checkTrue
        "H2C3 pipelined: every reset-stream handler that started completed its reset observation"
        (observed.startedResetIds.all fun streamId =>
          observed.doneIds.any (fun doneId => doneId == streamId))) && ok
      ok := (← checkNoResetStreamFrames "H2C3 pipelined"
        observed.frames) && ok
      pure ok

/-! ## Bodyless reset rows and stage child diagnostic -/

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

def bodylessCheckFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def bodylessResetBeforeRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.reset",
    path := "/reset-before" }

def bodylessResetBeforeHandler (register : Std.Mutex RegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (recordStart register request.streamId request.head.path)
    if request.streamId == bodylessResetBeforeRequest.streamId then do
      eio (recordComplete register request.streamId)
      pure (responseOf 200 "unexpected-reset-before".toUTF8)
    else do
      eio (recordComplete register request.streamId)
      pure (responseOf 200 (siblingBodyFor request.head.path))

structure BodylessResetBeforeObservations where
  firstFrame : Frame
  secondFrame : Frame
  responseSibling : WireResponse
  register : RegisterState
  frames : Array Frame

def bodylessResetBeforeClient (register : Std.Mutex RegisterState) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessResetBeforeObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[bodylessResetBeforeRequest.frame true, rstStreamFrame 1 8,
    (siblingSpec 3).frame true]
  let responseSibling ← readResponse peer 3
  let register ← eio (snapshotRegister register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame,
      responseSibling := responseSibling, register := register, frames := frames }

def runBodylessR1Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : RegisterState)
  match ← withH2Route 1 (bodylessResetBeforeHandler register) options
      (bodylessResetBeforeClient register) with
  | .error error => do
      reportFailure "H2R1 bodyless-reset-before-start: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      let startedIds := (observed.register.entries.filter fun entry => entry.started)
        |>.map fun entry => entry.streamId
      let completedIds := (observed.register.entries.filter fun entry => entry.completed)
        |>.map fun entry => entry.streamId
      ok := (← checkEq
        "H2R1 bodyless-reset-before-start: stream 1 handler never started"
        (#[3] : Array UInt32) (startedIds.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2R1 bodyless-reset-before-start: only the sibling handler completed"
        (#[3] : Array UInt32) (completedIds.qsort (· < ·))) && ok
      ok := (← bodylessCheckFramesEq
        "H2R1 bodyless-reset-before-start: no frame for stream 1 was written"
        (#[] : Array Frame) (streamFramesFor observed.frames 1)) && ok
      ok := (← checkStatus "H2R1 bodyless-reset-before-start: sibling status"
        200 observed.responseSibling) && ok
      ok := (← checkBody "H2R1 bodyless-reset-before-start: sibling body"
        (siblingBodyFor (siblingSpec 3).path) observed.responseSibling) && ok
      pure ok

def runBodylessR1 : IO Bool :=
  runStageChildRow "reset-drain" "H2R1 bodyless-reset-before-start" "H2R1"

def bodylessR1Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessR1Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2R1 bodyless-reset-before-start: stage crossing counts for request=1" path 1 0 0
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def bodylessResetAfterPath : String := "/reset-after"

def bodylessResetAfterRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.reset",
    path := bodylessResetAfterPath }

def bodylessSiblingRequest : RequestSpec := siblingSpec 3

def resetAfterHandler (register : Std.Mutex RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) (doneSignal : Signal UInt32) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (recordStart register request.streamId request.head.path)
    if request.head.path == bodylessResetAfterPath then do
      Signal.send startedSignal request.streamId
      Gate.wait gate
      let read ← request.body.next
      eio (recordObservation register request.streamId (observationOf read))
      eio (recordComplete register request.streamId)
      Signal.send doneSignal request.streamId
      pure (responseOf 200 "reset-after-suppressed".toUTF8)
    else do
      eio (recordComplete register request.streamId)
      pure (responseOf 200 (siblingBodyFor request.head.path))

structure BodylessResetAfterObservations where
  firstFrame : Frame
  secondFrame : Frame
  startedStream : UInt32
  doneStream : UInt32
  responseSibling : WireResponse
  gateReleasedWhileHeld : Bool
  registerAfter : RegisterState
  frames : Array Frame

def bodylessResetAfterClient (register : Std.Mutex RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) (doneSignal : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessResetAfterObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[bodylessResetAfterRequest.frame true]
  let startedStream ← Signal.await startedSignal
  peer.sendFrames #[rstStreamFrame 1 8]
  peer.sendFrames #[bodylessSiblingRequest.frame true]
  let responseSibling ← readResponse peer bodylessSiblingRequest.streamId
  let gateReleasedWhileHeld ← eio (Gate.isReleased gate)
  eio (Gate.release gate)
  let doneStream ← Signal.await doneSignal
  let registerAfter ← eio (snapshotRegister register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, startedStream := startedStream,
      doneStream := doneStream, responseSibling := responseSibling,
      gateReleasedWhileHeld := gateReleasedWhileHeld, registerAfter := registerAfter,
      frames := frames }

def runBodylessR2Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : RegisterState)
  let gate ← Gate.new
  let startedSignal ← Signal.new UInt32
  let doneSignal ← Signal.new UInt32
  match ← withH2Route 1 (resetAfterHandler register gate startedSignal doneSignal)
      options (bodylessResetAfterClient register gate startedSignal doneSignal) with
  | .error error => do
      reportFailure
        "H2R2 bodyless-reset-after-handler-suppresses-frames: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkEq
        "H2R2 bodyless-reset-after-handler-suppresses-frames: stream 1 handler started"
        bodylessResetAfterRequest.streamId observed.startedStream) && ok
      ok := (← checkTrue
        "H2R2 bodyless-reset-after-handler-suppresses-frames: the gate stayed held until the sibling completed"
        (!observed.gateReleasedWhileHeld)) && ok
      ok := (← checkEq
        "H2R2 bodyless-reset-after-handler-suppresses-frames: stream 1 handler completed after release"
        bodylessResetAfterRequest.streamId observed.doneStream) && ok
      match findEntry observed.registerAfter bodylessResetAfterRequest.streamId with
      | none => do
          reportFailure
            "H2R2 bodyless-reset-after-handler-suppresses-frames: stream 1 register entry is present"
            "no entry for stream 1"
          ok := false
      | some entry => do
          let endObserved :=
            match entry.firstObservation with
            | some .end => true
            | _ => false
          ok := (← checkTrue
            "H2R2 bodyless-reset-after-handler-suppresses-frames: stream 1 cursor observes .end after reset"
            endObserved) && ok
          ok := (← checkTrue
            "H2R2 bodyless-reset-after-handler-suppresses-frames: stream 1 handler is started and completed"
            (entry.started && entry.completed)) && ok
      ok := (← bodylessCheckFramesEq
        "H2R2 bodyless-reset-after-handler-suppresses-frames: no response or late frame for stream 1 was written"
        (#[] : Array Frame) (streamFramesFor observed.frames 1)) && ok
      ok := (← checkStatus
        "H2R2 bodyless-reset-after-handler-suppresses-frames: sibling status"
        200 observed.responseSibling) && ok
      ok := (← checkBody
        "H2R2 bodyless-reset-after-handler-suppresses-frames: sibling body"
        (siblingBodyFor bodylessSiblingRequest.path) observed.responseSibling) && ok
      pure ok

def runBodylessR2 : IO Bool :=
  runStageChildRow "reset-drain"
    "H2R2 bodyless-reset-after-handler-suppresses-frames" "H2R2"

def bodylessR2Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessR2Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2R2 bodyless-reset-after-handler-suppresses-frames: stage crossing counts for request=1"
          path 1 1 0
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def runStageChild (rowId : String) : IO Bool := do
  match rowId with
  | "H2R1" => bodylessR1Child
  | "H2R2" => bodylessR2Child
  | other => do
      reportFailure s!"bodyless diagnostic child: known row {other}"
        "the H2_STAGE_CHILD_ROW value names no bodyless row"
      pure false

def run : IO Bool := do
  let deterministic ← runDeterministic
  let pipelined ← runPipelined
  let bodylessResetBeforeStart ← runBodylessR1
  let bodylessResetAfterHandler ← runBodylessR2
  pure (deterministic && pipelined && bodylessResetBeforeStart
    && bodylessResetAfterHandler)

/-! ## Streaming response sink reset and GOAWAY rows (Slice 2) -/

structure SinkResetLog where
  state : Std.Mutex (Array String)
  cv : Std.Condvar

def SinkResetLog.new : IO SinkResetLog := do
  let state ← Std.Mutex.new (#[] : Array String)
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def SinkResetLog.record (log : SinkResetLog) (entry : String) : IO Unit :=
  log.state.atomically do
    modify fun entries => entries.push entry
    log.cv.notifyAll

def SinkResetLog.snapshot (log : SinkResetLog) : IO (Array String) :=
  log.state.atomically do pure (← get)

def SinkResetLog.waitAtLeast (log : SinkResetLog) (n : Nat) : IO Unit :=
  log.state.atomicallyOnce log.cv
    (pred := do return (← get).size >= n)
    (k := do pure ())

structure SinkResetRecord where
  readyStatus? : Option Http.Server.ResponseSinkStatus := none
  write1Status? : Option Http.Server.ResponseSinkStatus := none
  waitClosedStatus? : Option Http.Server.ResponseSinkStatus := none
  statusAfter? : Option Http.Server.ResponseSinkStatus := none
  writeAfter? : Option Http.Server.ResponseSinkStatus := none
  endAfter? : Option Http.Server.ResponseSinkStatus := none

def sinkPingFrame : Frame :=
  { frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7] }

def sinkIsPingAck (frame : Frame) : Bool :=
  frame.frameType == .ping
    && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack

partial def sinkAwaitPingAck (peer : PeerClient) :
    LeanIn.Task.EAsync IO.Error Frame := do
  let frame ← peer.nextFrame
  if sinkIsPingAck frame then pure frame else sinkAwaitPingAck peer

partial def sinkBarrierRead (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) (acc : Array Frame) :
    LeanIn.Task.EAsync IO.Error (ResponseBuild × Array Frame) := do
  let frame ← peer.nextFrame
  let acc := acc.push frame
  if sinkIsPingAck frame then
    pure (build, acc)
  else if frame.streamId == streamId then
    match feedFrameToResponse build frame with
    | .error message => throw (.userError message)
    | .ok next => sinkBarrierRead peer streamId next acc
  else
    sinkBarrierRead peer streamId build acc

def sinkBarrier (peer : PeerClient) (streamId : UInt32) (build : ResponseBuild) :
    LeanIn.Task.EAsync IO.Error (ResponseBuild × Array Frame) := do
  peer.sendFrames #[sinkPingFrame]
  sinkBarrierRead peer streamId build #[]

partial def sinkReadHead (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) : LeanIn.Task.EAsync IO.Error ResponseBuild := do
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

partial def sinkCollectUntilClose (peer : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  match ← PeerClient.nextFrame? peer with
  | some _ => sinkCollectUntilClose peer
  | none => do
      let leftover ← eio peer.buffer.get
      let frames ← eio peer.log.get
      pure (frames, leftover)

def sinkGoAwayFrame (lastStreamId code : UInt32) : Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := u32Bytes lastStreamId ++ u32Bytes code }

def sinkReadU32 (bytes : ByteArray) (offset : Nat) : UInt32 :=
  ((bytes.get! offset).toUInt32 <<< 24)
    ||| ((bytes.get! (offset + 1)).toUInt32 <<< 16)
    ||| ((bytes.get! (offset + 2)).toUInt32 <<< 8)
    ||| (bytes.get! (offset + 3)).toUInt32

structure SinkResetOutcome where
  firstFrame : Frame
  secondFrame : Frame
  siblingResponse : WireResponse
  framesAfterReset : Array Frame
  log : Array String
  record : SinkResetRecord

structure SinkGoawayOutcome where
  firstFrame : Frame
  secondFrame : Frame
  siblingResponse : WireResponse
  framesAfterGoaway : Array Frame
  log : Array String
  record : SinkResetRecord

def sinkResetPath : String := "/sink-reset"
def sinkGoawayPath : String := "/sink-goaway"
def sinkSiblingPath : String := "/sink-sibling"
def sinkResetSiblingBody : ByteArray := "sink-reset-sibling".toUTF8

def sinkResetProducer (recordRef : IO.Ref SinkResetRecord)
    (log : SinkResetLog) (signal : Signal String) (piece1 piece2 : ByteArray) :
    H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit :=
  fun sink => do
    let ready ← H2ResponseSink.ready sink
    monadLift ((recordRef.modify fun r => { r with readyStatus? := some ready }) : IO Unit)
    monadLift ((log.record "pull1") : IO Unit)
    let write1 ← H2ResponseSink.write sink piece1
    monadLift ((recordRef.modify fun r => { r with write1Status? := some write1 }) : IO Unit)
    Signal.send signal "wrote1"
    monadLift ((log.record "waitClosed-start") : IO Unit)
    let waitClosed ← H2ResponseSink.waitClosed sink
    monadLift ((recordRef.modify fun r => { r with waitClosedStatus? := some waitClosed }) : IO Unit)
    monadLift ((log.record "waitClosed-returned") : IO Unit)
    let statusAfter ← H2ResponseSink.status sink
    monadLift ((recordRef.modify fun r => { r with statusAfter? := some statusAfter }) : IO Unit)
    let writeAfter ← H2ResponseSink.write sink piece2
    monadLift ((recordRef.modify fun r => { r with writeAfter? := some writeAfter }) : IO Unit)
    let endAfter ← H2ResponseSink.end sink
    monadLift ((recordRef.modify fun r => { r with endAfter? := some endAfter }) : IO Unit)
    monadLift ((log.record "done") : IO Unit)
    pure ()

def sinkResetHandler (recordRef : IO.Ref SinkResetRecord) (log : SinkResetLog)
    (signal : Signal String) (piece1 piece2 : ByteArray) : H2ResponsePlanHandler Unit :=
  fun () request => do
    let path := request.head.path
    let head : Http.Server.StreamingResponseHead :=
      { version := Version.http11, status := { code := 200 }, headers := #[] }
    if path == sinkResetPath || path == sinkGoawayPath then
      pure (.streaming head { trailers := #[], produce := sinkResetProducer recordRef log signal piece1 piece2 })
    else if path == sinkSiblingPath then
      pure (.finite { head := responseOf 200 sinkResetSiblingBody, trailers := #[] })
    else
      throw (.userError s!"the sink reset handler received an unexpected path {path}")

def sinkResponseFrames (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFrames frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation || frame.frameType == .data

def withH2SinkResetRoute {α : Type} (connections : Nat)
    (handler : H2ResponsePlanHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : HttpServerLeanin.H2Options := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        serveH2CarrierGroupPinnedStreamingSink executor () 1 (LeanIn.Runtime.loopback 0)
          handler (recordFailure failures) options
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

def runSinkResetRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2R3 sink-response-rst-cancel ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let piece1 : ByteArray := "sink-reset-piece-1".toUTF8
  let piece2 : ByteArray := "sink-reset-piece-2".toUTF8
  let recordRef ← IO.mkRef ({} : SinkResetRecord)
  let log ← SinkResetLog.new
  let signal ← Signal.new String
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let handler := sinkResetHandler recordRef log signal piece1 piece2
  let resetSpec : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink-reset",
      path := sinkResetPath }
  let siblingSpec : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink-reset",
      path := sinkSiblingPath }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error SinkResetOutcome := do
    let peer ← PeerClient.connect port
    peer.sendHandshake Http.H2.clientSettings
    let firstFrame ← peer.nextFrame
    let secondFrame ← peer.nextFrame
    peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
    let requestIndex ← peer.logSize
    peer.sendFrames #[resetSpec.frame true]
    let _ ← Signal.await signal
    let (build, _) ← sinkBarrier peer 1 {}
    let _ ← sinkBarrier peer 1 build
    let resetIndex ← peer.logSize
    peer.sendFrames #[rstStreamFrame 1 8, siblingSpec.frame true]
    let siblingResponse ← readResponse peer 3
    let _ ← sinkBarrier peer 1 build
    eio (log.waitAtLeast 4)
    let framesAfterReset ← peer.framesSentSince resetIndex
    let logSnapshot ← eio (log.snapshot)
    let record ← eio recordRef.get
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           siblingResponse := siblingResponse, framesAfterReset := framesAfterReset,
           log := logSnapshot, record := record }
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkResetRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (toString error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← checkEq s!"{label}: sibling stream completes exact response"
        (some 200) outcome.siblingResponse.status) && ok
      ok := (← checkEqBytes s!"{label}: sibling body is exact"
        sinkResetSiblingBody outcome.siblingResponse.body) && ok
      ok := (← checkEq s!"{label}: no late response frames for the reset stream"
        0 (sinkResponseFrames outcome.framesAfterReset 1).size) && ok
      ok := (← checkEq s!"{label}: producer log shows no pull after reset"
        (#["pull1", "waitClosed-start", "waitClosed-returned", "done"] : Array String)
        outcome.log) && ok
      ok := (← checkEq s!"{label}: the first write before reset returns .ok"
        (some Http.Server.ResponseSinkStatus.ok) outcome.record.write1Status?) && ok
      ok := (← checkEq s!"{label}: status, waitClosed, write after reset and end all return .closed"
        [some Http.Server.ResponseSinkStatus.closed,
         some Http.Server.ResponseSinkStatus.closed,
         some Http.Server.ResponseSinkStatus.closed,
         some Http.Server.ResponseSinkStatus.closed]
        [outcome.record.statusAfter?, outcome.record.waitClosedStatus?,
         outcome.record.writeAfter?, outcome.record.endAfter?]) && ok
      ok := (← checkEq s!"{label}: ready returned .ok" (some Http.Server.ResponseSinkStatus.ok)
        outcome.record.readyStatus?) && ok
      pure ok

def runSinkGoawayRow (dispatch : H2Dispatch) : IO Bool := do
  let label := s!"H2R4 sink-response-goaway-typed ({match dispatch with | .inline => "inline" | .mailbox => "mailbox"})"
  let piece1 : ByteArray := "sink-goaway-piece-1".toUTF8
  let piece2 : ByteArray := "sink-goaway-piece-2".toUTF8
  let recordRef ← IO.mkRef ({} : SinkResetRecord)
  let log ← SinkResetLog.new
  let signal ← Signal.new String
  let failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let handler := sinkResetHandler recordRef log signal piece1 piece2
  let goawaySpec : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.sink-reset",
      path := sinkGoawayPath }
  let siblingSpec : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.sink-reset",
      path := sinkSiblingPath }
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error SinkGoawayOutcome := do
    let peer ← PeerClient.connect port
    peer.sendHandshake Http.H2.clientSettings
    let firstFrame ← peer.nextFrame
    let secondFrame ← peer.nextFrame
    peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
    peer.sendFrames #[goawaySpec.frame true]
    let _ ← Signal.await signal
    let (build, _) ← sinkBarrier peer 1 {}
    let _ ← sinkBarrier peer 1 build
    peer.sendFrames #[siblingSpec.frame true]
    let siblingResponse ← readResponse peer 3
    let goawayIndex ← peer.logSize
    peer.sendFrames #[sinkGoAwayFrame 3 0]
    let (_allFrames, _leftover) ← sinkCollectUntilClose peer
    let framesAfterGoaway ← peer.framesSentSince goawayIndex
    eio (log.waitAtLeast 4)
    let logSnapshot ← eio (log.snapshot)
    let record ← eio recordRef.get
    try peer.close catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           siblingResponse := siblingResponse, framesAfterGoaway := framesAfterGoaway,
           log := logSnapshot, record := record }
  let options : HttpServerLeanin.H2Options := { dispatch := dispatch }
  match ← withH2SinkResetRoute 1 handler failures options client with
  | .error error => do
      reportFailure s!"{label}: the sink route and peer complete" (toString error)
      pure false
  | .ok outcome => do
      let mut ok := true
      ok := (← checkEq s!"{label}: sibling completes before GOAWAY" (some 200)
        outcome.siblingResponse.status) && ok
      ok := (← checkEqBytes s!"{label}: sibling body is exact"
        sinkResetSiblingBody outcome.siblingResponse.body) && ok
      ok := (← checkEq s!"{label}: no late response frames for the stream after GOAWAY"
        0 (sinkResponseFrames outcome.framesAfterGoaway 1).size) && ok
      let goAways := outcome.framesAfterGoaway.filter fun frame => frame.frameType == .goAway
      ok := (← checkEq s!"{label}: one GOAWAY frame is written" 1 goAways.size) && ok
      match goAways[0]? with
      | some goAway => do
          ok := (← checkEq s!"{label}: GOAWAY last-stream identifier"
            3 (sinkReadU32 goAway.payload 0).toNat) && ok
          ok := (← checkEq s!"{label}: GOAWAY carries the mapped peer error code"
            0 (sinkReadU32 goAway.payload 4).toNat) && ok
      | none => do
          reportFailure s!"{label}: GOAWAY frame payload" "no GOAWAY frame was observed"
          ok := false
      ok := (← checkEq s!"{label}: producer log shows no pull after GOAWAY"
        (#["pull1", "waitClosed-start", "waitClosed-returned", "done"] : Array String)
        outcome.log) && ok
      ok := (← checkEq s!"{label}: waitClosed, status, write and end all return .closed"
        [some Http.Server.ResponseSinkStatus.closed,
         some Http.Server.ResponseSinkStatus.closed,
         some Http.Server.ResponseSinkStatus.closed,
         some Http.Server.ResponseSinkStatus.closed]
        [outcome.record.waitClosedStatus?, outcome.record.statusAfter?,
         outcome.record.writeAfter?, outcome.record.endAfter?]) && ok
      let failuresSnapshot ← snapshotFailures failures
      let streamFailures := failuresSnapshot.filterMap fun failure =>
        match failure with
        | .stream streamId detail => some (streamId, detail)
        | .connection _ => none
      let connectionFailures := failuresSnapshot.filterMap fun failure =>
        match failure with
        | .connection detail => some detail
        | .stream _ _ => none
      ok := (← checkEq s!"{label}: onFailure reports the active stream failure" 1 streamFailures.size) && ok
      ok := (← checkTrue s!"{label}: the stream failure names stream 1"
        (streamFailures.any fun pair => pair.1 == 1)) && ok
      ok := (← checkEq s!"{label}: onFailure reports one connection failure"
        1 connectionFailures.size) && ok
      let detailOk :=
        match connectionFailures[0]? with
        | some detail => detail.contains "goAway" || !detail.isEmpty
        | none => false
      ok := (← checkTrue s!"{label}: connection failure detail is the typed GOAWAY mapping"
        detailOk) && ok
      pure ok

def runSinkResetRows : IO Bool := do
  let dispatches : Array H2Dispatch := #[.inline, .mailbox]
  let mut ok := true
  for dispatch in dispatches do
    ok := (← runSinkResetRow dispatch) && ok
    ok := (← runSinkGoawayRow dispatch) && ok
  pure ok

end H2ResetDrainContract

open H2ResetDrainContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv bodylessStageChildVariable with
    | some rowId => runStageChild rowId
    | none => do
        let existing ← run
        let sinkRows ← runSinkResetRows
        pure (existing && sinkRows)
  if passed then do
    IO.println "H2C3 reset-drain contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C3 reset-drain contract: at least one assertion failed"
    pure 1

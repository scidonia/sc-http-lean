/-
  H2C5: the HTTP/2 route's failure policy — no fabricated response, no silent teardown.

  Actor: a loopback peer speaking raw HTTP/2 to the public `serveH2CarrierGroupPinnedStreaming` route — one connection whose
  scripted handler fails before any response byte, two whose frames deliberately violate
  connection-level rules, and one whose mailbox is filled under a gated handler — plus the
  check-owned register that observes the route's required `onFailure` callback.

  Boundary: the public `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` route with its required typed failure callback
  bound on `127.0.0.1`; every exchange is a real loopback TCP exchange. The doubles are the
  scripted failing/gated handlers, the check-owned gates, and the callback register. No external
  network, model, clock, or file is used; the gated cases run under an outer `timeout`.

  Given: each scenario starts `serveH2CarrierGroupPinnedStreaming` on its own executor with default options and a check-owned
  failure register; requests, frame fragments, padding, trailers, and expected wire values are
  constructed by the check and the expected failure types are derived from the public pure server
  core by replaying the same constructed frames. The client's initial settings are the public
  `Http.H2.clientSettings` and the server's advertised limits come from the route's `H2Options`.

  When:
  1. Stream 1's handler raises a typed error before writing a response; sibling stream 3 and a
     third request on the same connection complete.
  2. One connection carries a flow-control-violating DATA frame past the advertised receive window
     while two streams are active; another carries a fragmented header block whose accumulated
     payload exceeds the core's header-list cap while two streams are active.
  3. Stream 1's handler is gated before its first body pull; the client fills the stream's receive
     window with fragmented padded DATA and sends a trailers block while the mailbox is full, then
     releases the gate; a sibling request completes during the stall.

  Then:
  1. The wire carries RST_STREAM(INTERNAL_ERROR) for stream 1 and no HEADERS or DATA for it; the
     sibling and third requests complete with their scripted responses; the callback observes
     exactly one stream-scoped failure with stream 1 and the handler's raised detail.
  2. Each connection-level refusal writes one GOAWAY carrying the failure's mapped RFC error code
     and the highest client stream opened, as the last frame before the connection closes; the
     callback observes one connection-scoped failure with the typed detail, one stream-scoped
     failure per active stream's `failAll` outcome, and nothing else.
  3. The handler observes every constructed body piece at contiguous offsets matching the sent
     application octets, the trailers block as `.trailers`, no error or premature end, and the
     sibling completes while the gate still holds.

  Why: a failure before any response byte must end only its stream visibly, a connection-level
  refusal must announce itself with GOAWAY and surface every stream outcome, and a full mailbox
  under backpressure must still deliver every piece and the trailing block without loss. Bodyless
  mailbox streams keep the typed stream failure, connection-refusal `failAll`, and peer-close
  callback rows while using the direct worker with no mailbox or drain crossings.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-failure-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-failure-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer

open Http
open HttpServerLeanin
open H2Peer

namespace H2FailureContract

/-! ## Shared wire and core derivation helpers -/

def checkFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def bytesOfSize (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

/-- The RFC 9113 §7 error codes this contract's failures map to. -/
def rfcInternalErrorCode : UInt32 := 2
def rfcFlowControlErrorCode : UInt32 := 3
def rfcCompressionErrorCode : UInt32 := 9

/-- The RFC 9113 §7 error code a typed core refusal maps to for the failures this contract drives. -/
def mappedGoAwayCode? (error : Http.H2.Server.ServerError) : Option UInt32 :=
  match error with
  | .protocol (.flowControl _) => some rfcFlowControlErrorCode
  | .hpack .headerListTooLarge => some rfcCompressionErrorCode
  | _ => none

structure FailureReplay where
  stateBefore : Http.H2.Server.State
  error : Http.H2.Server.ServerError

/-- Replay constructed frames through the public pure server core from the initial state until
the first refusal, returning the state before the refused frame and the typed refusal. -/
partial def replayUntilFailure (state : Http.H2.Server.State)
    (frames : List Frame) : Option FailureReplay :=
  match frames with
  | [] => none
  | frame :: rest =>
      match Http.H2.Server.step state (.frame frame) with
      | .error error => some { stateBefore := state, error := error }
      | .ok (next, _) => replayUntilFailure next rest

def deriveFailure (options : HttpServerLeanin.H2Options) (frames : Array Frame) :
    Option FailureReplay :=
  replayUntilFailure
    (Http.H2.Server.initialState options.serverSettings
      ({} : Http.H2.Server.ClientSettings)) frames.toList

def streamFailuresOf (failures : Array FailureObservation) :
    Array FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream streamId detail => some (.stream streamId detail)
    | .connection _ => none

def connectionFailuresOf (failures : Array FailureObservation) :
    Array FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream _ _ => none
    | .connection detail => some (.connection detail)

/-! ## Scenario 1 — stream-local failure before any response byte -/

structure Scenario1Entry where
  streamId : UInt32
  path : String := ""
  started : Bool := false
  completed : Bool := false
  deriving Repr

structure Scenario1RegisterState where
  entries : Array Scenario1Entry := #[]

def s1RecordStart (register : Std.Mutex Scenario1RegisterState) (streamId : UInt32)
    (path : String) : IO Unit :=
  register.atomically do
    let before ← get
    let entries :=
      if before.entries.any (fun entry => entry.streamId == streamId) then before.entries
      else before.entries.push { streamId := streamId, path := path, started := true }
    let entries := entries.map fun entry =>
      if entry.streamId == streamId then { entry with started := true, path := path } else entry
    set { before with entries := entries }

def s1RecordComplete (register : Std.Mutex Scenario1RegisterState)
    (streamId : UInt32) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := before.entries.map fun entry =>
      if entry.streamId == streamId then { entry with completed := true } else entry
    set { before with entries := entries }

def s1Snapshot (register : Std.Mutex Scenario1RegisterState) :
    IO Scenario1RegisterState :=
  register.atomically do pure (← get)

def scenario1FailureMessage : String :=
  "scripted handler failure before any response byte"

def scenario1RaisedError : IO.Error := IO.userError scenario1FailureMessage

def scenario1RequestFailed : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/fails" }

def scenario1RequestSibling : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/sibling" }

def scenario1RequestThird : RequestSpec :=
  { streamId := 5, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/third" }

/-- The scripted response body for a request path; the handler and the wire assertion both derive
from this rule and the path each request carried. -/
def scenario1BodyFor (path : String) : ByteArray :=
  ("response-for:" ++ path).toUTF8

def scenario1Handler (register : Std.Mutex Scenario1RegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (s1RecordStart register request.streamId request.head.path)
    if request.streamId == scenario1RequestFailed.streamId then
      throw scenario1RaisedError
    else do
      eio (s1RecordComplete register request.streamId)
      pure (responseOf 200 (scenario1BodyFor request.head.path))

structure Scenario1Observations where
  firstFrame : Frame
  secondFrame : Frame
  failureFrame : Frame
  responseSibling : WireResponse
  responseThird : WireResponse
  register : Scenario1RegisterState
  failures : Array FailureObservation
  frames : Array Frame

def scenario1Client (register : Std.Mutex Scenario1RegisterState)
    (failuresRegister : Std.Mutex (Array FailureObservation)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Scenario1Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[scenario1RequestFailed.frame true]
  let failureFrame ← peer.nextFrame
  peer.sendFrames #[scenario1RequestSibling.frame true]
  let responseSibling ← readResponse peer scenario1RequestSibling.streamId
  peer.sendFrames #[scenario1RequestThird.frame true]
  let responseThird ← readResponse peer scenario1RequestThird.streamId
  let failures ← eio (snapshotFailures failuresRegister)
  let register ← eio (s1Snapshot register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, failureFrame := failureFrame
      responseSibling := responseSibling, responseThird := responseThird
      register := register, failures := failures, frames := frames }

def runScenario1 : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : Scenario1RegisterState)
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withH2RouteObservingFailures 1 (scenario1Handler register) failuresRegister options
      (scenario1Client register failuresRegister) with
  | .error error => do
      reportFailure "H2C5 stream-local: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C5 stream-local: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C5 stream-local: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      let stream1Frames := streamFramesFor observed.frames scenario1RequestFailed.streamId
      ok := (← checkFramesEq
        "H2C5 stream-local: the failed stream's only wire frame is RST_STREAM carrying INTERNAL_ERROR"
        #[rstStreamFrame scenario1RequestFailed.streamId rfcInternalErrorCode] stream1Frames) && ok
      let responseFrames := stream1Frames.filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq
        "H2C5 stream-local: no HEADERS or DATA response bytes are written for the failed stream"
        0 responseFrames.size) && ok
      ok := (← checkTrue
        "H2C5 stream-local: no fabricated response of any status is written for the failed stream"
        (stream1Frames.all fun frame => frame.frameType != .headers)) && ok
      -- Sibling and third requests complete with their scripted responses.
      ok := (← checkStatus "H2C5 stream-local: sibling stream 3 response status"
        200 observed.responseSibling) && ok
      ok := (← checkBody "H2C5 stream-local: sibling stream 3 response body"
        (scenario1BodyFor scenario1RequestSibling.path) observed.responseSibling) && ok
      ok := (← checkStatus "H2C5 stream-local: the connection keeps serving a third request"
        200 observed.responseThird) && ok
      ok := (← checkBody "H2C5 stream-local: third request response body"
        (scenario1BodyFor scenario1RequestThird.path) observed.responseThird) && ok
      -- Handler register: the failed stream started and did not complete; the others did.
      let startedIds := (observed.register.entries.filter fun entry => entry.started)
        |>.map fun entry => entry.streamId
      let completedIds := (observed.register.entries.filter fun entry => entry.completed)
        |>.map fun entry => entry.streamId
      ok := (← checkEq
        "H2C5 stream-local: the failed handler and both succeeding handlers started"
        #[scenario1RequestFailed.streamId, scenario1RequestSibling.streamId,
          scenario1RequestThird.streamId] (startedIds.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2C5 stream-local: only the sibling and third handlers completed"
        #[scenario1RequestSibling.streamId, scenario1RequestThird.streamId]
        (completedIds.qsort (· < ·))) && ok
      -- Callback: exactly one stream-scoped failure for the failed stream with the raised detail.
      let expectedFailures : Array FailureObservation :=
        #[FailureObservation.stream scenario1RequestFailed.streamId
            (toString scenario1RaisedError)]
      ok := (← checkEq
        "H2C5 stream-local: the callback observes exactly one stream-scoped failure with the failed stream's identifier and the handler's detail"
        expectedFailures (streamFailuresOf observed.failures)) && ok
      pure ok

/-! ## Scenario 2 — connection-level refusal: flow control and oversized header block -/

def activeRequest1 : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := "h2.failure",
    path := "/active-one" }

def activeRequest3 : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/active-three" }

def activeStreamIds : Array UInt32 := #[activeRequest1.streamId, activeRequest3.streamId]

def gatedHandler (gate : Gate) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ _request => do
    Gate.wait gate
    pure (responseOf 200 "gated".toUTF8)

/-- DATA frames whose wire payloads reach one octet past the advertised stream receive window. -/
def overflowingDataFrames (window maxFrame : Nat) (streamId : UInt32) : Array Frame :=
  Id.run do
    let total := window + 1
    let mut frames : Array Frame := #[]
    let mut remaining := total
    let mut index := 0
    while remaining > 0 do
      let chunk := Nat.min maxFrame remaining
      frames := frames.push (dataFrame streamId (bytesOfSize chunk index) false none)
      remaining := remaining - chunk
      index := index + 1
    return frames

def byteChunks (bytes : ByteArray) (size : Nat) : Array ByteArray :=
  Id.run do
    let mut out : Array ByteArray := #[]
    let mut offset := 0
    while offset < bytes.size do
      let stop := Nat.min (offset + size) bytes.size
      out := out.push (bytes.extract offset stop)
      offset := stop
    return out

/-- A valid HPACK header block whose decoded field list exceeds the core's header-list cap,
split across HEADERS and CONTINUATION fragments of at most the advertised frame size; the final
CONTINUATION carries END_HEADERS. The core refuses the accumulated block as
`HpackError.headerListTooLarge`, at assembly for a fragmented block and at decode for an
already joined block. -/
def oversizedHeaderFrames (cap maxFrame : Nat) (streamId : UInt32) : Array Frame :=
  let value := bytesOfSize (cap + 4096) 3
  let fields : Array Http.H2.Codec.Hpack.HeaderField :=
    #[⟨"x-big".toUTF8, value⟩]
  let block := (Http.H2.Codec.Hpack.encodeHeaderList fields
    Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  let fragments := byteChunks block maxFrame
  Id.run do
    let mut frames : Array Frame := #[]
    for index in [:fragments.size] do
      let last := index + 1 == fragments.size
      let frameType :=
        if index == 0 then Http.H2.Codec.FrameType.headers
        else Http.H2.Codec.FrameType.continuation
      let flags :=
        if last then Http.H2.Codec.Flags.endHeaders else Http.H2.Codec.Flags.none
      frames := frames.push
        ({ frameType := frameType, flags := flags, streamId := streamId,
           payload := fragments[index]! } : Frame)
    return frames

def flowControlFrames (options : HttpServerLeanin.H2Options) : Array Frame :=
  #[activeRequest1.frame false, activeRequest3.frame true]
    ++ overflowingDataFrames options.serverSettings.initialWindowSize
        options.serverSettings.maxFrameSize activeRequest1.streamId

def oversizedHeadFrames (options : HttpServerLeanin.H2Options) : Array Frame :=
  #[activeRequest1.frame true, activeRequest3.frame true]
    ++ oversizedHeaderFrames Http.H2.maxHeaderListSize options.serverSettings.maxFrameSize 5

partial def drainAllFrames (peer : PeerClient) (acc : Array Frame := #[]) :
    LeanIn.Task.EAsync IO.Error (Array Frame) := do
  match ← PeerClient.nextFrame? peer with
  | none => pure acc
  | some frame => drainAllFrames peer (acc.push frame)

structure ConnectionFailureObservations where
  firstFrame : Frame
  secondFrame : Frame
  frames : Array Frame
  failures : Array FailureObservation

def connectionFailureClient (gate : Gate)
    (failuresRegister : Std.Mutex (Array FailureObservation))
    (requestFrames : Array Frame) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ConnectionFailureObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames requestFrames
  let frames ← drainAllFrames peer #[]
  let failures ← eio (snapshotFailures failuresRegister)
  eio (Gate.release gate)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, frames := frames
      failures := failures }

def checkConnectionRefusal (label : String) (options : HttpServerLeanin.H2Options)
    (activeIds : Array UInt32) (requestFrames : Array Frame)
    (observed : ConnectionFailureObservations) : IO Bool := do
  let mut ok := true
  ok := (← checkServerSettingsFrame
    s!"{label}: the server's SETTINGS frame carries exactly the advertised settings"
    options observed.firstFrame) && ok
  ok := (← checkSettingsAckFrame
    s!"{label}: the server acknowledges the client's SETTINGS"
    observed.secondFrame) && ok
  match deriveFailure options requestFrames with
  | none => do
      reportFailure s!"{label}: the pure core refuses the scripted connection frames"
        "replaying the constructed frames on the public Server core produced no refusal"
      pure false
  | some replay => do
      let error := replay.error
      let (_, outcomes) := Http.H2.Server.failAll replay.stateBefore error
      let expectedStreamFailures := outcomes.filterMap fun entry =>
        match entry.2 with
        | .error streamError =>
            some (FailureObservation.stream entry.1 (reprStr streamError))
        | .ok () => none
      ok := (← checkTrue
        s!"{label}: the constructed streams are active at failure time"
        (outcomes.size == activeIds.size &&
          outcomes.all fun entry => activeIds.contains entry.1)) && ok
      match mappedGoAwayCode? error with
      | none => do
          reportFailure s!"{label}: the refusal maps to an RFC 9113 error code"
            s!"the typed core refusal {reprStr error} is outside this contract's mapping"
          ok := false
      | some expectedCode => do
          let goAwayFrames := observed.frames.filter fun frame =>
            frame.frameType == Http.H2.Codec.FrameType.goAway
          ok := (← checkEq
            s!"{label}: the server writes exactly one GOAWAY frame before closing"
            1 goAwayFrames.size) && ok
          let lastFrameType :=
            observed.frames.toList.getLast?.map fun frame => frame.frameType
          ok := (← checkTrue
            s!"{label}: the GOAWAY is the last frame observed before the connection closes"
            (goAwayFrames.size == 1 &&
              lastFrameType == some Http.H2.Codec.FrameType.goAway)) && ok
          match goAwayFrames[0]? with
          | none => pure ()
          | some goAway => do
            ok := (← checkTrue
              s!"{label}: the GOAWAY targets stream 0 with the fixed 8-octet payload"
              (goAway.streamId == 0 && goAway.payload.size == 8)) && ok
            if goAway.payload.size >= 8 then do
              let lastStreamId := Http.H2.readUInt32 goAway.payload 0
              let errorCode := Http.H2.readUInt32 goAway.payload 4
              ok := (← checkEq
                s!"{label}: the GOAWAY last-stream identifier is the highest client stream opened"
                (UInt32.ofNat replay.stateBefore.highestClientStreamId) lastStreamId) && ok
              ok := (← checkEq
                s!"{label}: the GOAWAY carries the failure's mapped RFC error code"
                expectedCode errorCode) && ok
      -- The failAll outcomes for the active streams and the connection failure reach the callback.
      ok := (← checkEq
        s!"{label}: the callback receives one stream-scoped outcome per active stream from failAll"
        expectedStreamFailures (streamFailuresOf observed.failures)) && ok
      ok := (← checkEq
        s!"{label}: the callback receives one connection-scoped failure with the typed detail"
        #[FailureObservation.connection (reprStr error)]
        (connectionFailuresOf observed.failures)) && ok
      ok := (← checkEq
        s!"{label}: the callback observes every failure exactly once and nothing else"
        (expectedStreamFailures.size + 1) observed.failures.size) && ok
      pure ok

def runConnectionRefusalCase (label : String) (options : HttpServerLeanin.H2Options)
    (requestFrames : Array Frame) (activeIds : Array UInt32) : IO Bool := do
  let gate ← Gate.new
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withH2RouteObservingFailures 1 (gatedHandler gate) failuresRegister options
      (connectionFailureClient gate failuresRegister requestFrames) with
  | .error error => do
      reportFailure s!"{label}: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed =>
      checkConnectionRefusal label options activeIds requestFrames observed

def runScenario2 : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let flowOk ← runConnectionRefusalCase
    "H2C5 connection refusal (flow control)"
    options (flowControlFrames options) activeStreamIds
  let oversizeOk ← runConnectionRefusalCase
    "H2C5 connection refusal (oversized head block)"
    options (oversizedHeadFrames options) activeStreamIds
  pure (flowOk && oversizeOk)

/-! ## Scenario 3 — backpressure completeness under a full mailbox -/

inductive BodyObservation where
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (fields : Array (String × String))
  | end
  | error (detail : String)
  deriving Inhabited

structure BodyEntry where
  streamId : UInt32
  path : String := ""
  started : Bool := false
  completed : Bool := false
  observations : Array BodyObservation := #[]

structure BodyRegisterState where
  entries : Array BodyEntry := #[]

def bodyUpdate (register : Std.Mutex BodyRegisterState) (streamId : UInt32)
    (f : BodyEntry → BodyEntry) : IO Unit :=
  register.atomically do
    let before ← get
    let entries := before.entries.map fun entry =>
      if entry.streamId == streamId then f entry else entry
    set { before with entries := entries }

def bodyRecordStart (register : Std.Mutex BodyRegisterState) (streamId : UInt32)
    (path : String) : IO Unit :=
  register.atomically do
    let before ← get
    let entries :=
      if before.entries.any (fun entry => entry.streamId == streamId) then before.entries
      else before.entries.push { streamId := streamId, path := path, started := true }
    let entries := entries.map fun entry =>
      if entry.streamId == streamId then { entry with started := true, path := path } else entry
    set { before with entries := entries }

def bodyRecordComplete (register : Std.Mutex BodyRegisterState)
    (streamId : UInt32) : IO Unit :=
  bodyUpdate register streamId fun entry => { entry with completed := true }

def bodyRecordObservations (register : Std.Mutex BodyRegisterState) (streamId : UInt32)
    (observations : Array BodyObservation) : IO Unit :=
  bodyUpdate register streamId fun entry =>
    { entry with observations := observations, completed := true, started := true }

def bodySnapshot (register : Std.Mutex BodyRegisterState) : IO BodyRegisterState :=
  register.atomically do pure (← get)

def bodyFindEntry (state : BodyRegisterState) (streamId : UInt32) : Option BodyEntry :=
  state.entries.findSome? fun entry =>
    if entry.streamId == streamId then some entry else none

def scenario3StalledPath : String := "/stalled"
def scenario3SiblingPath : String := "/sibling"

def scenario3RequestStalled : RequestSpec :=
  { streamId := 1, method := "POST", scheme := "http", authority := "h2.failure",
    path := scenario3StalledPath }

def scenario3RequestSibling : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.failure",
    path := scenario3SiblingPath }

def scenario3TrailerPairs : Array (String × String) :=
  #[("x-trailer", "done"), ("x-extra", "value")]

def scenario3TrailersFrame (streamId : UInt32) : Frame :=
  headersFrame streamId
    (scenario3TrailerPairs.map fun pair => headerField pair.1 pair.2) true

/-- Fragmented padded and unpadded DATA frames whose wire payloads fill the advertised stream
receive window exactly, with more fragments than the mailbox queue holds so a trailers block
arrives while the mailbox is full. -/
def dataFramesFillingWindow (window maxFrame : Nat) (streamId : UInt32) : Array Frame :=
  Id.run do
    let frameCount := Nat.max 12 ((window + maxFrame - 1) / maxFrame)
    let base := window / frameCount
    let remainder := window % frameCount
    let mut frames : Array Frame := #[]
    for index in [:frameCount] do
      let chunk := base + (if index < remainder then 1 else 0)
      let seed := index * 31
      if index % 2 == 0 && chunk >= 4 then
        let pad := 2
        let appSize := chunk - 1 - pad
        frames := frames.push (dataFrame streamId (bytesOfSize appSize seed) false (some pad))
      else
        frames := frames.push (dataFrame streamId (bytesOfSize chunk seed) false none)
    return frames

def applicationSegments (frames : Array Frame) : Except String (Array ByteArray) := do
  let mut out : Array ByteArray := #[]
  for frame in frames do
    match Http.H2.Codec.applicationPayload? frame with
    | .ok bytes => out := out.push bytes
    | .error error => throw s!"constructed DATA frame was refused: {reprStr error}"
  return out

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

def scenario3Handler (register : Std.Mutex BodyRegisterState) (gate : Gate)
    (gateEntered : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (bodyRecordStart register request.streamId request.head.path)
    if request.head.path == scenario3StalledPath then do
      Signal.send gateEntered request.streamId
      Gate.wait gate
      let (_bytes, observations) ← pullAllBody request.body
      eio (bodyRecordObservations register request.streamId observations)
      pure (responseOf 200 ("stalled-complete:" ++ request.head.path).toUTF8)
    else do
      eio (bodyRecordComplete register request.streamId)
      pure (responseOf 200 ("sibling:" ++ request.head.path).toUTF8)

structure Scenario3Observations where
  firstFrame : Frame
  secondFrame : Frame
  gateStartedStream : UInt32
  responseSibling : WireResponse
  gateReleasedWhileStalled : Bool
  framesWhileStalled : Array Frame
  responseStalled : WireResponse
  registerAfter : BodyRegisterState
  expectedSegments : Array ByteArray

def scenario3Client (options : HttpServerLeanin.H2Options)
    (register : Std.Mutex BodyRegisterState) (gate : Gate)
    (gateEntered : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Scenario3Observations := do
  let dataFrames := dataFramesFillingWindow options.serverSettings.initialWindowSize
    options.serverSettings.maxFrameSize scenario3RequestStalled.streamId
  let expectedSegments ← match applicationSegments dataFrames with
    | .ok segments => pure segments
    | .error message => throw (.userError message)
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[scenario3RequestStalled.frame false]
  let gateStartedStream ← Signal.await gateEntered
  let stalledFrames := dataFrames
    ++ #[scenario3TrailersFrame scenario3RequestStalled.streamId]
    ++ #[scenario3RequestSibling.frame true]
  peer.sendFrames stalledFrames
  let responseSibling ← readResponse peer scenario3RequestSibling.streamId
  let gateReleasedWhileStalled ← eio (Gate.isReleased gate)
  let framesSoFar ← eio peer.log.get
  let framesWhileStalled := framesSoFar.filter fun frame =>
    frame.streamId == scenario3RequestStalled.streamId
  eio (Gate.release gate)
  let responseStalled ← readResponse peer scenario3RequestStalled.streamId
  let registerAfter ← eio (bodySnapshot register)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame
      gateStartedStream := gateStartedStream, responseSibling := responseSibling
      gateReleasedWhileStalled := gateReleasedWhileStalled
      framesWhileStalled := framesWhileStalled, responseStalled := responseStalled
      registerAfter := registerAfter, expectedSegments := expectedSegments }

def piecesOf (observations : Array BodyObservation) :
    Array (Nat × ByteArray × Bool) :=
  observations.filterMap fun observation =>
    match observation with
    | .piece offset bytes endStream => some (offset, bytes, endStream)
    | _ => none

def lastObservation? (observations : Array BodyObservation) : Option BodyObservation :=
  if observations.size == 0 then none else some observations[observations.size - 1]!

def expectedOffsets (segments : Array ByteArray) : Array (Nat × Nat) :=
  Id.run do
    let mut out : Array (Nat × Nat) := #[]
    let mut offset := 0
    for segment in segments do
      out := out.push (offset, segment.size)
      offset := offset + segment.size
    return out

/-- Assert the stalled stream's observations: every constructed body piece at contiguous offsets
with the exact application octets, no piece ending the request, no error or stray end, and the
trailers block as the final observation. -/
def checkStalledBody (label : String) (segments : Array ByteArray)
    (trailerFields : Array (String × String))
    (observations : Array BodyObservation) : IO Bool := do
  let pieces := piecesOf observations
  let expected := expectedOffsets segments
  let mut ok := true
  ok := (← checkEq s!"{label}: piece count matches the constructed DATA frames"
    segments.size pieces.size) && ok
  ok := (← checkTrue s!"{label}: the first piece's offset is 0"
    (pieces.size != 0 && pieces[0]!.1 == 0)) && ok
  let mut contiguous := pieces.size != 0
  let mut index := 1
  while index < pieces.size do
    let previous := pieces[index - 1]!
    let current := pieces[index]!
    if current.1 != previous.1 + previous.2.1.size then contiguous := false
    index := index + 1
  ok := (← checkTrue
    s!"{label}: each piece's offset continues the previous offset plus its length" contiguous) && ok
  let mut segmentsMatch := pieces.size == expected.size
  if segmentsMatch then
    for pieceIndex in [:pieces.size] do
      let piece := pieces[pieceIndex]!
      let want := expected[pieceIndex]!
      let segment := segments[pieceIndex]!
      if piece.1 != want.1 || piece.2.1 != segment || piece.2.1.size != want.2 then
        segmentsMatch := false
  ok := (← checkTrue
    s!"{label}: every piece matches its constructed segment in order with padding stripped"
    segmentsMatch) && ok
  let mut noEndStream := pieces.size != 0
  for piece in pieces do
    if piece.2.2 then noEndStream := false
  ok := (← checkTrue s!"{label}: no body piece carries END_STREAM before the trailers block"
    noEndStream) && ok
  let expectedBody := segments.foldl (· ++ ·) ByteArray.empty
  let assembled := pieces.foldl (fun acc piece => acc ++ piece.2.1) ByteArray.empty
  ok := (← checkEqBytes s!"{label}: the assembled body equals the sent application octets"
    expectedBody assembled) && ok
  let observationShapeOk :=
    observations.all fun observation =>
      match observation with
      | .piece _ _ _ => true
      | .trailers _ => true
      | .end => false
      | .error _ => false
  ok := (← checkTrue
    s!"{label}: no body observation is an error or an early end" observationShapeOk) && ok
  ok := (← checkEq s!"{label}: the observations are the body pieces followed by the trailers block"
    (segments.size + 1) observations.size) && ok
  match lastObservation? observations with
  | some (.trailers fields) =>
      ok := (← checkEq s!"{label}: the final observation is .trailers with the sent fields"
        trailerFields fields) && ok
  | _ => do
      reportFailure s!"{label}: the final observation is .trailers with the sent fields"
        "the final body observation was not the trailers block"
      ok := false
  pure ok

def runScenario3 : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : BodyRegisterState)
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  let gate ← Gate.new
  let gateEntered ← Signal.new UInt32
  match ← withH2RouteObservingFailures 1
      (scenario3Handler register gate gateEntered) failuresRegister
      options (scenario3Client options register gate gateEntered) with
  | .error error => do
      reportFailure "H2C5 backpressure: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2C5 backpressure: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2C5 backpressure: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      ok := (← checkEq
        "H2C5 backpressure: the stalled handler reached the gate"
        scenario3RequestStalled.streamId observed.gateStartedStream) && ok
      ok := (← checkTrue
        "H2C5 backpressure: the gate was still held when the sibling response was observed"
        (!observed.gateReleasedWhileStalled)) && ok
      ok := (← checkEq
        "H2C5 backpressure: no frame for the stalled stream is written while the mailbox is full"
        0 observed.framesWhileStalled.size) && ok
      ok := (← checkStatus "H2C5 backpressure: sibling stream 3 response status"
        200 observed.responseSibling) && ok
      ok := (← checkBody "H2C5 backpressure: sibling stream 3 completes during the stall"
        (("sibling:" ++ scenario3SiblingPath).toUTF8) observed.responseSibling) && ok
      match bodyFindEntry observed.registerAfter scenario3RequestSibling.streamId with
      | none => do
          reportFailure "H2C5 backpressure: the sibling handler completed during the stall"
            "no handler entry was recorded for stream 3"
          ok := false
      | some entry =>
          ok := (← checkTrue "H2C5 backpressure: the sibling handler completed during the stall"
            (entry.started && entry.completed)) && ok
      match bodyFindEntry observed.registerAfter scenario3RequestStalled.streamId with
      | none => do
          reportFailure "H2C5 backpressure: the stalled handler record is present"
            "no handler entry was recorded for stream 1"
          ok := false
      | some entry => do
          ok := (← checkTrue "H2C5 backpressure: the stalled handler completed after release"
            (entry.started && entry.completed)) && ok
          ok := (← checkStalledBody "H2C5 backpressure stalled stream"
            observed.expectedSegments scenario3TrailerPairs entry.observations) && ok
      ok := (← checkStatus "H2C5 backpressure: the stalled stream response status"
        200 observed.responseStalled) && ok
      ok := (← checkBody "H2C5 backpressure: the stalled stream response body"
        (("stalled-complete:" ++ scenario3StalledPath).toUTF8) observed.responseStalled) && ok
      pure ok

/-! ## Bodyless failure rows and stage child diagnostic -/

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

def bodylessCleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def bodylessStateAfterFrames (state : Http.H2.Server.State) (frames : List Frame) :
    Http.H2.Server.State :=
  match frames with
  | [] => state
  | frame :: rest =>
      match Http.H2.Server.step state (.frame frame) with
      | .ok (next, _) => bodylessStateAfterFrames next rest
      | .error _ => state

def bodylessFailureMessage : String :=
  "bodyless handler failure before any response byte"

def bodylessFailureError : IO.Error := IO.userError bodylessFailureMessage

def bodylessFailRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/bodyless-fails" }

def bodylessOkRequest : RequestSpec :=
  { streamId := 3, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/bodyless-ok" }

def bodylessOkBody : ByteArray := "bodyless-sibling-ok".toUTF8

def bodylessFailureHandler (register : Std.Mutex Scenario1RegisterState) :
    HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (s1RecordStart register request.streamId request.head.path)
    if request.streamId == bodylessFailRequest.streamId then
      throw bodylessFailureError
    else do
      eio (s1RecordComplete register request.streamId)
      pure (responseOf 200 bodylessOkBody)

structure BodylessF4Observations where
  firstFrame : Frame
  secondFrame : Frame
  failureFrame : Frame
  responseSibling : WireResponse
  register : Scenario1RegisterState
  failures : Array FailureObservation
  frames : Array Frame

def bodylessF4Client (register : Std.Mutex Scenario1RegisterState)
    (failuresRegister : Std.Mutex (Array FailureObservation)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessF4Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[bodylessFailRequest.frame true]
  let failureFrame ← peer.nextFrame
  peer.sendFrames #[bodylessOkRequest.frame true]
  let responseSibling ← readResponse peer bodylessOkRequest.streamId
  let failures ← eio (snapshotFailures failuresRegister)
  let register ← eio (s1Snapshot register)
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, failureFrame := failureFrame,
      responseSibling := responseSibling, register := register, failures := failures,
      frames := frames }

def runBodylessF4Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := { dispatch := .mailbox }
  let register ← Std.Mutex.new ({} : Scenario1RegisterState)
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  match ← withH2RouteObservingFailures 1 (bodylessFailureHandler register)
      failuresRegister options (bodylessF4Client register failuresRegister) with
  | .error error => do
      reportFailure "H2F4 bodyless-typed-handler-failure: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkServerSettingsFrame
        "H2F4 bodyless-typed-handler-failure: the server's SETTINGS frame carries exactly the advertised settings"
        options observed.firstFrame) && ok
      ok := (← checkSettingsAckFrame
        "H2F4 bodyless-typed-handler-failure: the server acknowledges the client's SETTINGS"
        observed.secondFrame) && ok
      let stream1Frames := streamFramesFor observed.frames bodylessFailRequest.streamId
      ok := (← checkFramesEq
        "H2F4 bodyless-typed-handler-failure: the failed stream's only wire frame is RST_STREAM carrying INTERNAL_ERROR"
        #[rstStreamFrame bodylessFailRequest.streamId rfcInternalErrorCode] stream1Frames) && ok
      let responseFrames := stream1Frames.filter fun frame =>
        frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq
        "H2F4 bodyless-typed-handler-failure: no HEADERS or DATA response bytes are written for the failed stream"
        0 responseFrames.size) && ok
      let startedIds := (observed.register.entries.filter fun entry => entry.started)
        |>.map fun entry => entry.streamId
      let completedIds := (observed.register.entries.filter fun entry => entry.completed)
        |>.map fun entry => entry.streamId
      ok := (← checkEq
        "H2F4 bodyless-typed-handler-failure: the failed handler and sibling handler started"
        (#[1, 3] : Array UInt32) (startedIds.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2F4 bodyless-typed-handler-failure: only the sibling handler completed"
        (#[3] : Array UInt32) (completedIds.qsort (· < ·))) && ok
      ok := (← checkEq
        "H2F4 bodyless-typed-handler-failure: the pre-close failure register holds exactly the stream-scoped failure"
        (#[FailureObservation.stream bodylessFailRequest.streamId
            (toString bodylessFailureError)] : Array FailureObservation)
        observed.failures) && ok
      ok := (← checkStatus "H2F4 bodyless-typed-handler-failure: sibling status"
        200 observed.responseSibling) && ok
      ok := (← checkEqBytes "H2F4 bodyless-typed-handler-failure: sibling body"
        bodylessOkBody observed.responseSibling.body) && ok
      pure ok

def runBodylessF4 : IO Bool :=
  runStageChildRow "failure" "H2F4 bodyless-typed-handler-failure" "H2F4"

def bodylessF4Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessF4Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2F4 bodyless-typed-handler-failure: stage crossing counts for request=1" path 1 1 1
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def F5BodylessRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/active-bodyless" }

def F5BodyfulRequest : RequestSpec :=
  { streamId := 3, method := "POST", scheme := "http", authority := "h2.failure",
    path := "/active-bodyful" }

def bodylessF5Handler (register : Std.Mutex Scenario1RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (s1RecordStart register request.streamId request.head.path)
    if request.streamId == F5BodylessRequest.streamId then
      Signal.send startedSignal request.streamId
    Gate.wait gate
    pure (responseOf 200 "gated".toUTF8)

def bodylessF5Client (gate : Gate) (startedSignal : Signal UInt32)
    (failuresRegister : Std.Mutex (Array FailureObservation))
    (overflowFrames : Array Frame) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ConnectionFailureObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[F5BodylessRequest.frame true, F5BodyfulRequest.frame false]
  let _started ← Signal.await startedSignal
  peer.sendFrames overflowFrames
  let frames ← drainAllFrames peer #[]
  let failures ← eio (snapshotFailures failuresRegister)
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, frames := frames,
      failures := failures }

def runBodylessF5Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let gate ← Gate.new
  let register ← Std.Mutex.new ({} : Scenario1RegisterState)
  let startedSignal ← Signal.new UInt32
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  let overflowFrames := overflowingDataFrames options.serverSettings.initialWindowSize
    options.serverSettings.maxFrameSize F5BodyfulRequest.streamId
  let requestFrames :=
    #[F5BodylessRequest.frame true, F5BodyfulRequest.frame false] ++ overflowFrames
  let outcome ← withH2RouteObservingFailures 1
    (bodylessF5Handler register gate startedSignal) failuresRegister options
    (bodylessF5Client gate startedSignal failuresRegister overflowFrames)
  Gate.release gate
  match outcome with
  | .error error => do
      reportFailure "H2F5 bodyless-connection-refusal-failall: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      ok := (← checkConnectionRefusal "H2F5 bodyless-connection-refusal-failall" options
        #[F5BodylessRequest.streamId, F5BodyfulRequest.streamId] requestFrames observed) && ok
      let registerState ← s1Snapshot register
      let stream1Started := registerState.entries.any fun entry =>
        entry.streamId == F5BodylessRequest.streamId && entry.started
      ok := (← checkTrue
        "H2F5 bodyless-connection-refusal-failall: the bodyless stream 1 handler started"
        stream1Started) && ok
      pure ok

def runBodylessF5 : IO Bool :=
  runStageChildRow "failure" "H2F5 bodyless-connection-refusal-failall" "H2F5"

def bodylessF5Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessF5Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2F5 bodyless-connection-refusal-failall: stage crossing counts for request=1" path 1 1 0
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def bodylessF6Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.failure",
    path := "/peer-close-bodyless" }

def bodylessF6Handler (register : Std.Mutex Scenario1RegisterState) (gate : Gate)
    (startedSignal : Signal UInt32) : HttpServerLeanin.H2StreamingHandler Unit :=
  fun _ request => do
    eio (s1RecordStart register request.streamId request.head.path)
    Signal.send startedSignal request.streamId
    Gate.wait gate
    pure (responseOf 200 "late-bodyless".toUTF8)

structure BodylessF6Observations where
  firstFrame : Frame
  secondFrame : Frame
  startedStream : UInt32
  frames : Array Frame

def bodylessF6Client (startedSignal : Signal UInt32) (port : Nat) :
    LeanIn.Task.EAsync IO.Error BodylessF6Observations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[bodylessF6Request.frame true]
  let startedStream ← Signal.await startedSignal
  let frames ← eio peer.log.get
  peer.close
  pure
    { firstFrame := firstFrame, secondFrame := secondFrame, startedStream := startedStream,
      frames := frames }

def runBodylessF6Arm : IO Bool := do
  let options : HttpServerLeanin.H2Options := {}
  let register ← Std.Mutex.new ({} : Scenario1RegisterState)
  let gate ← Gate.new
  let startedSignal ← Signal.new UInt32
  let failuresRegister ← Std.Mutex.new (#[] : Array FailureObservation)
  let outcome ← withH2RouteObservingFailures 1
    (bodylessF6Handler register gate startedSignal) failuresRegister options
    (bodylessF6Client startedSignal)
  Gate.release gate
  let failures ← snapshotFailures failuresRegister
  match outcome with
  | .error error => do
      reportFailure "H2F6 bodyless-peer-close-failall: the route serves the loopback peer"
        s!"the route or client failed: {error}"
      pure false
  | .ok observed => do
      let mut ok := true
      let error : Http.H2.Server.ServerError := .transport .closed
      let initialState := Http.H2.Server.initialState options.serverSettings
        ({} : Http.H2.Server.ClientSettings)
      let stateBefore := bodylessStateAfterFrames initialState [bodylessF6Request.frame true]
      let (_, outcomes) := Http.H2.Server.failAll stateBefore error
      let expectedStreamFailures := outcomes.filterMap fun entry =>
        match entry.2 with
        | .error streamError =>
            some (FailureObservation.stream entry.1 (reprStr streamError))
        | .ok () => none
      ok := (← checkEq
        "H2F6 bodyless-peer-close-failall: the callback receives one stream-scoped transport-closed outcome for stream 1"
        expectedStreamFailures (streamFailuresOf failures)) && ok
      ok := (← checkEq
        "H2F6 bodyless-peer-close-failall: the callback receives one connection-scoped transport-closed failure"
        (#[FailureObservation.connection bodylessCleanCloseDetail] : Array FailureObservation)
        (connectionFailuresOf failures)) && ok
      ok := (← checkEq
        "H2F6 bodyless-peer-close-failall: the callback observes every failure exactly once and nothing else"
        (expectedStreamFailures.size + 1) failures.size) && ok
      ok := (← checkEq
        "H2F6 bodyless-peer-close-failall: stream 1 handler started"
        bodylessF6Request.streamId observed.startedStream) && ok
      let responseFrames := (streamFramesFor observed.frames bodylessF6Request.streamId).filter
        fun frame => frame.frameType == .headers || frame.frameType == .data
      ok := (← checkEq
        "H2F6 bodyless-peer-close-failall: no stream 1 response frames were written before close"
        0 responseFrames.size) && ok
      let registerState ← s1Snapshot register
      let stream1Started := registerState.entries.any fun entry =>
        entry.streamId == bodylessF6Request.streamId && entry.started
      ok := (← checkTrue
        "H2F6 bodyless-peer-close-failall: the stream 1 register records the handler start"
        stream1Started) && ok
      pure ok

def runBodylessF6 : IO Bool :=
  runStageChildRow "failure" "H2F6 bodyless-peer-close-failall" "H2F6"

def bodylessF6Child : IO Bool := do
  let dumpPath ← getStageDumpPath
  let armOk ← runBodylessF6Arm
  let stageOk ← match dumpPath with
    | "" => pure false
    | path => do
        let ok ← checkStageCounts
          "H2F6 bodyless-peer-close-failall: stage crossing counts for request=1" path 1 1 0
        removeStageDump path
        pure ok
  pure (armOk && stageOk)

def runStageChild (rowId : String) : IO Bool := do
  match rowId with
  | "H2F4" => bodylessF4Child
  | "H2F5" => bodylessF5Child
  | "H2F6" => bodylessF6Child
  | other => do
      reportFailure s!"bodyless diagnostic child: known row {other}"
        "the H2_STAGE_CHILD_ROW value names no bodyless row"
      pure false

def run : IO Bool := do
  let streamLocal ← runScenario1
  let connectionLevel ← runScenario2
  let backpressure ← runScenario3
  let bodylessTypedFailure ← runBodylessF4
  let bodylessConnectionRefusal ← runBodylessF5
  let bodylessPeerClose ← runBodylessF6
  pure (streamLocal && connectionLevel && backpressure && bodylessTypedFailure
    && bodylessConnectionRefusal && bodylessPeerClose)

end H2FailureContract

open H2FailureContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv bodylessStageChildVariable with
    | some rowId => runStageChild rowId
    | none => run
  if passed then do
    IO.println "H2C5 failure contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C5 failure contract: at least one assertion failed"
    pure 1

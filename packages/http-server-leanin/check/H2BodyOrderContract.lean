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
  independent of frame fragmentation and padding.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-body-order-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-body-order-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer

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
      pure ok

end H2BodyOrderContract

open H2BodyOrderContract

def main : IO UInt32 := do
  let passed ← run
  if passed then do
    IO.println "H2C4 body-order contract: all assertions passed"
    pure 0
  else do
    IO.println "H2C4 body-order contract: at least one assertion failed"
    pure 1

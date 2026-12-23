/-
  Check: the pure server and multiplexer connection cores keep their public action order,
  flow-control accounting, stream activation and terminal outcome order while maintaining
  indexed stream state and draining affected streams.

  Actor: a pure caller driving one public `Http.H2.Server` or `Http.H2.Multiplexer` state at a
  time with events constructed from the public codec. Every input is an in-memory value; no
  socket, clock, random source, file or other external system is involved.

  Given: each case builds its own `ServerSettings`/`ClientSettings` and initial state; no case
  depends on another's state.

  When: the cases drive multi-stream response and upload interleaving, stream and connection
  WINDOW_UPDATE grants under zero credit, SETTINGS INITIAL_WINDOW_SIZE and MAX_FRAME_SIZE changes,
  SETTINGS overflow refusal, queued admission after cancellation, reset, or a raised
  concurrent-stream limit, body offset and credit accounting, and failAll outcome ordering.

  Then: each case asserts its own exact action sequence, frame payloads/flags/stream identifiers,
  accessor values, and typed errors.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/StreamIndexedDrainParityCheck.lean
-/
import Http.H2

open Http
open Http.H2
open Http.H2.Server

namespace H2StreamIndexedDrainParityCheck

/-! ## Reporting -/

def passRow (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def failRow (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then passRow label
  else failRow label "the condition did not hold"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {reprStr expected}, got {reprStr actual}"

/-! ## Pure frame and action construction -/

def headerField (name value : String) : Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def encodeBlock (fields : Array Codec.Hpack.HeaderField) : ByteArray :=
  (Codec.Hpack.encodeHeaderList fields Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

def basicRequestFields (path : String) : Array Codec.Hpack.HeaderField :=
  #[headerField ":method" "GET", headerField ":scheme" "https",
    headerField ":authority" "h2.test", headerField ":path" path]

def responseHeadFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":status" "200"]

def headersFrame (streamId : UInt32) (block : ByteArray) (endStream endHeaders : Bool) :
    Codec.Frame :=
  let flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
  let flags := if endHeaders then Codec.Flags.union flags Codec.Flags.endHeaders else flags
  { frameType := .headers, flags, streamId, payload := block }

def dataFrame (streamId : UInt32) (bytes : ByteArray) (endStream : Bool) : Codec.Frame :=
  { frameType := .data
    flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
    streamId
    payload := bytes }

def paddedDataFrame (streamId : UInt32) (bytes : ByteArray) (padLength : Nat)
    (endStream : Bool) : Codec.Frame :=
  let padding := ByteArray.mk (Array.replicate padLength (0 : UInt8))
  let flags :=
    let base := Codec.Flags.padded
    if endStream then Codec.Flags.union base Codec.Flags.endStream else base
  { frameType := .data
    flags
    streamId
    payload := ByteArray.mk #[padLength.toUInt8] ++ bytes ++ padding }

def rstStreamFrame (streamId : UInt32) (code : UInt32) : Codec.Frame :=
  { frameType := .rstStream
    flags := Codec.Flags.none
    streamId
    payload := ByteArray.mk
      #[(code >>> 24).toUInt8, (code >>> 16).toUInt8,
        (code >>> 8).toUInt8, code.toUInt8] }

def windowUpdateFrame (streamId : UInt32) (increment : Nat) : Codec.Frame :=
  let n : UInt32 := UInt32.ofNat increment
  { frameType := .windowUpdate
    flags := Codec.Flags.none
    streamId
    payload := ByteArray.mk
      #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8] }

def setting (id : Codec.Settings.SettingId) (value : Nat) : Codec.Settings.Setting :=
  { id, value := UInt32.ofNat value }

def settingsFrame? (settings : Array Codec.Settings.Setting) :
    Option Codec.Frame :=
  match Codec.Settings.frame settings with
  | .ok frame => some frame
  | .error _ => none

def settingsFrame (settings : Array Codec.Settings.Setting) : IO Codec.Frame := do
  match settingsFrame? settings with
  | some frame => pure frame
  | none => throw (IO.userError "the test SETTINGS values did not encode")

def stubRequestBlock : ByteArray := ByteArray.mk #[0x82]

/-! ## Deterministic action rendering -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun byte =>
    [hexDigit (byte.toNat / 16), hexDigit (byte.toNat % 16)])

def frameTag (frame : Codec.Frame) : String :=
  s!"{frame.frameType.toCode.toNat}:{frame.flags.raw.toNat}:{frame.streamId.toNat}:{hex frame.payload}"

def serverOutcomeTag : Except ServerError Unit → String
  | .ok () => "ok"
  | .error error => "error:" ++ reprStr error

def serverActionTag : Server.Action → String
  | .writeFrame frame => "write:" ++ frameTag frame
  | .publish id outcome => s!"publish:{id.toNat}:{serverOutcomeTag outcome}"
  | .deliverHead id head endStream =>
      s!"head:{id.toNat}:{head.method.toString}:{head.scheme}:{head.authority}:{head.path}:{endStream}"
  | .deliverBody id offset bytes endStream =>
      s!"body:{id.toNat}:{offset}:{hex bytes}:{endStream}"
  | .deliverTrailers id trailers => s!"trailers:{id.toNat}:{trailers.size}"

def serverWriteTag (frame : Codec.Frame) : String :=
  "write:" ++ frameTag frame

def serverPublishTag (id : UInt32) (outcome : Except ServerError Unit) : String :=
  s!"publish:{id.toNat}:{serverOutcomeTag outcome}"

def serverBodyTag (id : UInt32) (offset : Nat) (bytes : ByteArray) (endStream : Bool) : String :=
  s!"body:{id.toNat}:{offset}:{hex bytes}:{endStream}"

def muxOutcomeTag : Except StreamError Result → String
  | .ok result =>
      s!"ok:{result.status.code}:{result.headers.size}:{hex result.body}:{result.trailers.size}"
  | .error error => "error:" ++ reprStr error

def muxActionTag : Multiplexer.Action → String
  | .writeFrame frame => "write:" ++ frameTag frame
  | .publish id outcome => s!"publish:{id.toNat}:{muxOutcomeTag outcome}"

def muxWriteTag (frame : Codec.Frame) : String :=
  "write:" ++ frameTag frame

def muxPublishTag (id : UInt32) (outcome : Except StreamError Result) : String :=
  s!"publish:{id.toNat}:{muxOutcomeTag outcome}"

def checkServerActions (label : String) (expected : Array String)
    (actions : Array Server.Action) : IO Bool :=
  checkEq label expected (actions.map serverActionTag)

def checkMuxActions (label : String) (expected : Array String)
    (actions : Array Multiplexer.Action) : IO Bool :=
  checkEq label expected (actions.map muxActionTag)

/-! ## Step helpers -/

def serverStep (label : String) (state : Server.State) (event : Server.Event) :
    IO (Server.State × Array Server.Action) := do
  match Server.step state event with
  | .ok result => pure result
  | .error error =>
      throw (IO.userError s!"{label}: unexpected server error {reprStr error}")

def muxStep (label : String) (state : Multiplexer.State)
    (event : Multiplexer.Event) :
    IO (Multiplexer.State × Array Multiplexer.Action) := do
  match Multiplexer.step state event with
  | .ok result => pure result
  | .error error =>
      throw (IO.userError s!"{label}: unexpected multiplexer error {reprStr error}")

def openServerStream (label : String) (state : Server.State) (id : UInt32)
    (path : String) (endStream : Bool) : IO Server.State := do
  let block := encodeBlock (basicRequestFields path)
  let (next, _) ←
    serverStep label state (.frame (headersFrame id block endStream true))
  pure next

def openResponse (label : String) (state : Server.State) (id : UInt32)
    (status : Http.Status) (endStream : Bool) : IO Server.State := do
  let (next, _) ← serverStep label state (.responseHead id status #[] endStream)
  pure next

def muxSubmitBody (label : String) (state : Multiplexer.State) (body : ByteArray)
    (endStream : Bool := false) : IO (Multiplexer.State × Array Multiplexer.Action) :=
  muxStep label state (.submit stubRequestBlock endStream body none)

/-! ## Server cases -/

def serverSettingsWindowFrameSizeCase : IO Bool := do
  let label := "server SETTINGS window and frame-size drain"
  let client : ClientSettings := { maxFrameSize := 16384, initialWindowSize := 0 }
  let state0 := Server.initialState {} client
  let s1 ← openServerStream label state0 1 "/one" true
  let opened ← openServerStream label s1 3 "/three" true
  let status : Http.Status := { code := 200 }
  let s2 ← openResponse label opened 1 status false
  let (s3, aChunk1) ← serverStep label s2 (.responseChunk 1 (ByteArray.mk (Array.replicate 70000 (65 : UInt8))) true)
  let a1 ← checkServerActions
    (label ++ ": a buffered response chunk under zero stream credit emits no DATA")
    #[] aChunk1
  let s4 ← openResponse label s3 3 status false
  let (s5, aChunk3) ← serverStep label s4 (.responseChunk 3 "CC".toUTF8 true)
  let a2 ← checkServerActions
    (label ++ ": the second buffered response chunk under zero stream credit emits no DATA")
    #[] aChunk3
  let settings ← settingsFrame
    #[setting .maxFrameSize 20000, setting .initialWindowSize 70000]
  let (s6, aSettings) ← serverStep label s5 (.frame settings)
  let body1 := ByteArray.mk (Array.replicate 70000 (65 : UInt8))
  let expectedSettings : Array String := #[
    serverWriteTag Codec.Settings.ackFrame,
    serverWriteTag (dataFrame 1 (body1.extract 0 20000) false),
    serverWriteTag (dataFrame 1 (body1.extract 20000 40000) false),
    serverWriteTag (dataFrame 1 (body1.extract 40000 60000) false),
    serverWriteTag (dataFrame 1 (body1.extract 60000 65535) false)]
  let a3 ← checkServerActions
    (label ++ ": SETTINGS delta drains every active stream in ascending identifier order under the new frame size")
    expectedSettings aSettings
  let (s7, aStreamUpdate) ← serverStep label s6 (.frame (windowUpdateFrame 1 1))
  let a4 ← checkServerActions
    (label ++ ": a stream WINDOW_UPDATE emits nothing while the connection window is zero")
    #[] aStreamUpdate
  let (s8, aConnUpdate) ← serverStep label s7 (.frame (windowUpdateFrame 0 4467))
  let expectedConn : Array String := #[
    serverWriteTag (dataFrame 1 (body1.extract 65535 70000) true),
    serverPublishTag 1 (.ok ()),
    serverWriteTag (dataFrame 3 "CC".toUTF8 true),
    serverPublishTag 3 (.ok ())]
  let a5 ← checkServerActions
    (label ++ ": a connection WINDOW_UPDATE drains buffered streams in ascending identifier order")
    expectedConn aConnUpdate
  let a6 ← checkTrue
    (label ++ ": both completed streams are retired")
    (!s8.streamActive 1 && !s8.streamActive 3)
  pure (a1 && a2 && a3 && a4 && a5 && a6)

def serverStreamWindowCase : IO Bool := do
  let label := "server stream WINDOW_UPDATE affects only its stream"
  let client : ClientSettings := { initialWindowSize := 0 }
  let state0 := Server.initialState {} client
  let s1 ← openServerStream label state0 1 "/one" true
  let opened ← openServerStream label s1 3 "/three" true
  let status : Http.Status := { code := 200 }
  let s2 ← openResponse label opened 1 status false
  let s3 ← openResponse label s2 3 status false
  let (s4, _) ← serverStep label s3 (.responseChunk 1 "AAAAA".toUTF8 true)
  let (s5, _) ← serverStep label s4 (.responseChunk 3 "BBBBB".toUTF8 true)
  let (s6, a3) ← serverStep label s5 (.frame (windowUpdateFrame 3 5))
  let expected3 : Array String := #[
    serverWriteTag (dataFrame 3 "BBBBB".toUTF8 true),
    serverPublishTag 3 (.ok ())]
  let a1 ← checkServerActions
    (label ++ ": the granted stream drains and the stalled sibling does not")
    expected3 a3
  let a2 ← checkTrue
    (label ++ ": the ungranted stream stays active")
    (s6.streamActive 1 && !s6.streamActive 3)
  let (s7, a1actions) ← serverStep label s6 (.frame (windowUpdateFrame 1 5))
  let expected1 : Array String := #[
    serverWriteTag (dataFrame 1 "AAAAA".toUTF8 true),
    serverPublishTag 1 (.ok ())]
  let a3' ← checkServerActions
    (label ++ ": the second stream is granted separately")
    expected1 a1actions
  let a4 ← checkTrue
    (label ++ ": the second stream retires after its final DATA")
    (!s7.streamActive 1)
  pure (a1 && a2 && a3' && a4)

def serverBodyCreditCase : IO Bool := do
  let label := "server body offset and receive credit"
  let state0 := Server.initialState {} {}
  let s1 ← openServerStream label state0 1 "/body" false
  let (s2, aData1) ← serverStep label s1 (.frame (dataFrame 1 "abc".toUTF8 false))
  let a1 ← checkServerActions
    (label ++ ": first DATA delivers at offset zero")
    #[serverBodyTag 1 0 "abc".toUTF8 false] aData1
  let a2 ← checkEq
    (label ++ ": withheld credit and unconsumed octets match the wire payload")
    (3, 3) (s2.withheldReceiveCredit 1, s2.unconsumedBodyOctets 1)
  let (s3, aConsumed1) ← serverStep label s2 (.bodyConsumed 1 2)
  let a3 ← checkServerActions
    (label ++ ": partial consumption releases stream and connection credit")
    #[
      serverWriteTag (windowUpdateFrame 1 2),
      serverWriteTag (windowUpdateFrame 0 2)]
    aConsumed1
  let a4 ← checkEq
    (label ++ ": partial consumption leaves one octet withheld and unconsumed")
    (1, 1) (s3.withheldReceiveCredit 1, s3.unconsumedBodyOctets 1)
  let (s4, aData2) ← serverStep label s3 (.frame (dataFrame 1 "de".toUTF8 true))
  let a5 ← checkServerActions
    (label ++ ": the next DATA piece continues the cumulative offset")
    #[serverBodyTag 1 3 "de".toUTF8 true] aData2
  let a6 ← checkEq
    (label ++ ": unconsumed and withheld counts accumulate across DATA frames")
    (3, 3) (s4.withheldReceiveCredit 1, s4.unconsumedBodyOctets 1)
  let (s5, aConsumed2) ← serverStep label s4 (.bodyConsumed 1 3)
  let a7 ← checkServerActions
    (label ++ ": full consumption releases the remaining credit")
    #[
      serverWriteTag (windowUpdateFrame 1 3),
      serverWriteTag (windowUpdateFrame 0 3)]
    aConsumed2
  let a8 ← checkEq
    (label ++ ": full consumption clears both counters")
    (0, 0) (s5.withheldReceiveCredit 1, s5.unconsumedBodyOctets 1)
  pure (a1 && a2 && a3 && a4 && a5 && a6 && a7 && a8)

def serverFailAllCase : IO Bool := do
  let label := "server retire and failAll outcome order"
  let state0 := Server.initialState {} {}
  let s1 ← openServerStream label state0 1 "/one" false
  let s2 ← openServerStream label s1 3 "/three" false
  let s3 ← openServerStream label s2 5 "/five" false
  let (s4, retireActions) ← serverStep label s3 (.frame (rstStreamFrame 3 8))
  let resetError : ServerError := .protocol (.reset 8)
  let a1 ← checkServerActions
    (label ++ ": RST_STREAM publishes the retired stream's reset outcome")
    #[serverPublishTag 3 (.error resetError)] retireActions
  let a2 ← checkTrue
    (label ++ ": the reset stream is absent while its siblings remain active")
    (!s4.streamActive 3 && s4.streamActive 1 && s4.streamActive 5)
  let failure : ServerError := .protocol (.flowControl "test connection failure")
  let (closed, outcomes) := Server.failAll s4 failure
  let outcomeTags (entries : Array (UInt32 × Except ServerError Unit)) : Array String :=
    entries.map fun entry => s!"{entry.1.toNat}:{serverOutcomeTag entry.2}"
  let expected : Array String := #[
    s!"1:{serverOutcomeTag (.error failure)}",
    s!"5:{serverOutcomeTag (.error failure)}"]
  let a3 ← checkEq
    (label ++ ": failAll outcomes follow ascending active stream identifiers, once each")
    expected (outcomeTags outcomes)
  let a4 ← checkTrue
    (label ++ ": failAll closes the connection and clears the active streams")
    (closed.isClosed && !closed.streamActive 1 && !closed.streamActive 5)
  let (_, again) := Server.failAll closed failure
  let a5 ← checkEq
    (label ++ ": a second failAll emits no further outcome")
    (#[] : Array String) (outcomeTags again)
  pure (a1 && a2 && a3 && a4 && a5)

def serverSettingsOverflowCase : IO Bool := do
  let label := "server SETTINGS window overflow"
  let client : ClientSettings := { initialWindowSize := 0 }
  let state := Server.initialState {} client
  let s1 ← openServerStream label state 1 "/one" true
  let (s2, _) ← serverStep label s1 (.frame (windowUpdateFrame 1 Codec.maxStreamId.toNat))
  let settings ← settingsFrame #[setting .initialWindowSize 1]
  match Server.step s2 (.frame settings) with
  | .error error =>
      checkEq
        (label ++ ": a delta above the send-window maximum is refused without changing state")
        (ServerError.protocol (.flowControl
          "a SETTINGS INITIAL_WINDOW_SIZE change overflowed an active stream's send window"))
        error
  | .ok _ => failRow (label ++ ": overflow is refused") "the SETTINGS frame was accepted"

/-! ## Multiplexer cases -/

def muxSettingsWindowFrameSizeCase : IO Bool := do
  let label := "multiplexer SETTINGS window and frame-size drain"
  let server : ServerSettings := { maxFrameSize := 16384, initialWindowSize := 0 }
  let state0 := Multiplexer.initialState server
  let body1 := ByteArray.mk (Array.replicate 65536 (65 : UInt8))
  let (s1, aSubmit1) ← muxSubmitBody label state0 body1
  let e1 ← checkMuxActions
    (label ++ ": first submission emits only its HEADERS frame under zero stream credit")
    #[muxWriteTag (headersFrame 1 stubRequestBlock false true)] aSubmit1
  let settings ← settingsFrame
    #[setting .maxFrameSize 20000, setting .initialWindowSize 70000]
  let (s2, aSettings) ← muxStep label s1 (.frame settings)
  let expectedSettings : Array String := #[
    muxWriteTag Codec.Settings.ackFrame,
    muxWriteTag (dataFrame 1 (body1.extract 0 20000) false),
    muxWriteTag (dataFrame 1 (body1.extract 20000 40000) false),
    muxWriteTag (dataFrame 1 (body1.extract 40000 60000) false),
    muxWriteTag (dataFrame 1 (body1.extract 60000 65535) false)]
  let e2 ← checkMuxActions
    (label ++ ": SETTINGS drains active uploads with the new frame size as connection credit allows")
    expectedSettings aSettings
  let (s3, aSubmit3) ← muxSubmitBody label s2 "CC".toUTF8
  let e3 ← checkMuxActions
    (label ++ ": the next submission emits HEADERS but no DATA while connection credit is zero")
    #[muxWriteTag (headersFrame 3 stubRequestBlock false true)] aSubmit3
  let (s4, aConn) ← muxStep label s3 (.frame (windowUpdateFrame 0 3))
  let expectedConn : Array String := #[
    muxWriteTag (dataFrame 1 (body1.extract 65535 65536) true),
    muxWriteTag (dataFrame 3 "CC".toUTF8 true)]
  let e4 ← checkMuxActions
    (label ++ ": a connection WINDOW_UPDATE drains affected uploads in ascending stream order")
    expectedConn aConn
  let e5 ← checkTrue
    (label ++ ": upload completion leaves both streams active without a queue entry")
    (s4.streamActive 1 && s4.streamActive 3 && !s4.streamQueued 1 && !s4.streamQueued 3)
  pure (e1 && e2 && e3 && e4 && e5)

def muxStreamWindowCase : IO Bool := do
  let label := "multiplexer stream WINDOW_UPDATE affects only its stream"
  let server : ServerSettings := { initialWindowSize := 0 }
  let state0 := Multiplexer.initialState server
  let (s1, _) ← muxSubmitBody label state0 "A".toUTF8
  let (s2, _) ← muxSubmitBody label s1 "B".toUTF8
  let (s3, a3) ← muxStep label s2 (.frame (windowUpdateFrame 3 1))
  let e1 ← checkMuxActions
    (label ++ ": granting stream 3 emits only stream 3's DATA frame")
    #[muxWriteTag (dataFrame 3 "B".toUTF8 true)] a3
  let e2 ← checkTrue
    (label ++ ": stream 1 stays stalled and active")
    (s3.streamActive 1 && s3.streamActive 3)
  let (_, a1) ← muxStep label s3 (.frame (windowUpdateFrame 1 1))
  let e3 ← checkMuxActions
    (label ++ ": granting stream 1 emits only stream 1's DATA frame")
    #[muxWriteTag (dataFrame 1 "A".toUTF8 true)] a1
  pure (e1 && e2 && e3)

def muxQueuedAdmissionCase : IO Bool := do
  let label := "multiplexer queued admission after cancel and reset"
  let server : ServerSettings := { maxConcurrentStreams := some 1 }
  let state0 := Multiplexer.initialState server
  let (s1, a1) ← muxSubmitBody label state0 "A".toUTF8
  let e1 ← checkMuxActions
    (label ++ ": the first admitted submission emits HEADERS then DATA")
    #[
      muxWriteTag (headersFrame 1 stubRequestBlock false true),
      muxWriteTag (dataFrame 1 "A".toUTF8 true)]
    a1
  let (s2, a2) ← muxSubmitBody label s1 "B".toUTF8
  let (s3, a3) ← muxSubmitBody label s2 "C".toUTF8
  let (s4, a4) ← muxSubmitBody label s3 "D".toUTF8
  let e2 ← checkEq
    (label ++ ": submissions beyond capacity wait without emitting frames")
    (#[] : Array String)
    ((a2.map muxActionTag) ++ (a3.map muxActionTag) ++ (a4.map muxActionTag))
  let e3 ← checkTrue
    (label ++ ": only stream 1 is active and 3, 5, 7 are queued")
    (s4.streamActive 1 && s4.streamQueued 3 && s4.streamQueued 5 && s4.streamQueued 7)
  let (s5, a5) ← muxStep label s4 (.cancel 5)
  let e4 ← checkMuxActions
    (label ++ ": cancelling a queued submission publishes only its outcome and admits nothing")
    #[muxPublishTag 5 (.error .cancelled)] a5
  let e5 ← checkTrue
    (label ++ ": the cancelled queued submission is removed")
    (!s5.streamQueued 5 && s5.streamQueued 3 && s5.streamQueued 7)
  let (s6, a6) ← muxStep label s5 (.cancel 1)
  let e6 ← checkMuxActions
    (label ++ ": cancelling an active stream resets it, publishes, then admits and drains the next queued stream")
    #[
      muxWriteTag (rstStreamFrame 1 8),
      muxPublishTag 1 (.error .cancelled),
      muxWriteTag (headersFrame 3 stubRequestBlock false true),
      muxWriteTag (dataFrame 3 "B".toUTF8 true)]
    a6
  let e7 ← checkTrue
    (label ++ ": stream 3 becomes active while stream 7 remains queued")
    (s6.streamActive 3 && !s6.streamActive 1 && s6.streamQueued 7)
  let (s7, a7) ← muxStep label s6 (.cancel 3)
  let e8 ← checkMuxActions
    (label ++ ": the next cancellation admits stream 7 in submission order")
    #[
      muxWriteTag (rstStreamFrame 3 8),
      muxPublishTag 3 (.error .cancelled),
      muxWriteTag (headersFrame 7 stubRequestBlock false true),
      muxWriteTag (dataFrame 7 "D".toUTF8 true)]
    a7
  let (_, a8) ← muxStep label s7 (.cancel 7)
  let e9 ← checkMuxActions
    (label ++ ": cancelling the final active stream emits no admission")
    #[
      muxWriteTag (rstStreamFrame 7 8),
      muxPublishTag 7 (.error .cancelled)]
    a8
  pure (e1 && e2 && e3 && e4 && e5 && e6 && e7 && e8 && e9)

def muxResetAdmissionCase : IO Bool := do
  let label := "multiplexer queued admission after peer reset"
  let server : ServerSettings := { maxConcurrentStreams := some 1 }
  let state0 := Multiplexer.initialState server
  let (s1, _) ← muxSubmitBody label state0 "A".toUTF8
  let (s2, _) ← muxSubmitBody label s1 "B".toUTF8
  let (_, actions) ← muxStep label s2 (.frame (rstStreamFrame 1 8))
  let resetOutcome : Except StreamError Result :=
    .error (.protocol (.reset 8))
  let expected : Array String := #[
    muxPublishTag 1 resetOutcome,
    muxWriteTag (headersFrame 3 stubRequestBlock false true),
    muxWriteTag (dataFrame 3 "B".toUTF8 true)]
  checkMuxActions
    (label ++ ": peer reset publishes first, then admits and drains the queued stream")
    expected actions

def muxSettingsIncreaseAdmissionCase : IO Bool := do
  let label := "multiplexer queued admission after raised concurrency limit"
  let server : ServerSettings := { maxConcurrentStreams := some 1, initialWindowSize := 0 }
  let state0 := Multiplexer.initialState server
  let (s1, _) ← muxSubmitBody label state0 "A".toUTF8
  let granted ← settingsFrame #[setting .initialWindowSize 10]
  let (s1', _) ← muxStep label s1 (.frame granted)
  let (s2, _) ← muxSubmitBody label s1' "B".toUTF8
  let (s3, _) ← muxSubmitBody label s2 "C".toUTF8
  let raised ← settingsFrame #[setting .maxConcurrentStreams 3]
  let (_, actions) ← muxStep label s3 (.frame raised)
  let expected : Array String := #[
    muxWriteTag Codec.Settings.ackFrame,
    muxWriteTag (headersFrame 3 stubRequestBlock false true),
    muxWriteTag (headersFrame 5 stubRequestBlock false true),
    muxWriteTag (dataFrame 3 "B".toUTF8 true),
    muxWriteTag (dataFrame 5 "C".toUTF8 true)]
  checkMuxActions
    (label ++ ": SETTINGS admits queued streams oldest first, then drains them in identifier order")
    expected actions

def muxBodyCreditCase : IO Bool := do
  let label := "multiplexer response body order and receive credit"
  let state0 := Multiplexer.initialState {}
  let (s1, aSubmit) ← muxStep label state0 (.submit stubRequestBlock true ByteArray.empty none)
  let e1 ← checkMuxActions
    (label ++ ": a bodyless submission emits one HEADERS frame with END_STREAM")
    #[muxWriteTag (headersFrame 1 stubRequestBlock true true)] aSubmit
  let responseHead := headersFrame 1 (encodeBlock responseHeadFields) false true
  let (s2, aHead) ← muxStep label s1 (.frame responseHead)
  let e2 ← checkMuxActions
    (label ++ ": a response head produces no action")
    #[] aHead
  let (s3, aData1) ← muxStep label s2 (.frame (paddedDataFrame 1 "hi".toUTF8 2 false))
  let e3 ← checkMuxActions
    (label ++ ": receive credit returns the full wire payload including padding")
    #[
      muxWriteTag (windowUpdateFrame 1 5),
      muxWriteTag (windowUpdateFrame 0 5)]
    aData1
  let (s4, aData2) ← muxStep label s3 (.frame (dataFrame 1 "!".toUTF8 true))
  let expectedOk : Except StreamError Result :=
    .ok { status := { code := 200 }
          headers := (#[] : Array Http.Header)
          body := "hi!".toUTF8
          trailers := (#[] : Array Http.Header) }
  let e4 ← checkMuxActions
    (label ++ ": the terminal DATA publishes the concatenated body before its WINDOW_UPDATEs")
    #[
      muxPublishTag 1 expectedOk,
      muxWriteTag (windowUpdateFrame 1 1),
      muxWriteTag (windowUpdateFrame 0 1)]
    aData2
  let e5 ← checkTrue
    (label ++ ": the completed response stream is retired")
    (!s4.streamActive 1)
  pure (e1 && e2 && e3 && e4 && e5)

def muxFailAllCase : IO Bool := do
  let label := "multiplexer failAll active then queued outcome order"
  let server : ServerSettings := { maxConcurrentStreams := some 2 }
  let state0 := Multiplexer.initialState server
  let s1 ← do
    let (next, _) ← muxStep label state0 (.submit stubRequestBlock true ByteArray.empty none)
    pure next
  let s2 ← do
    let (next, _) ← muxStep label s1 (.submit stubRequestBlock true ByteArray.empty none)
    pure next
  let s3 ← do
    let (next, _) ← muxStep label s2 (.submit stubRequestBlock true ByteArray.empty none)
    pure next
  let failure : StreamError := .cancelled
  let (closed, outcomes) := Multiplexer.failAll s3 failure
  let tags := outcomes.map fun entry => s!"{entry.1.toNat}:{muxOutcomeTag entry.2}"
  let expected : Array String := #[
    s!"1:{muxOutcomeTag (.error failure)}",
    s!"3:{muxOutcomeTag (.error failure)}",
    s!"5:{muxOutcomeTag (.error failure)}"]
  let a1 ← checkEq
    (label ++ ": active identifiers then queued identifiers each receive one outcome in order")
    expected tags
  let a2 ← checkTrue
    (label ++ ": failAll closes and clears active and queued streams")
    (closed.isClosed && !closed.streamActive 1 && !closed.streamActive 3
      && !closed.streamQueued 5)
  let (_, again) := Multiplexer.failAll closed failure
  let a3 ← checkEq
    (label ++ ": a second failAll emits no further outcome")
    (#[] : Array String)
    (again.map fun entry => s!"{entry.1.toNat}:{muxOutcomeTag entry.2}")
  pure (a1 && a2 && a3)

def muxSettingsOverflowCase : IO Bool := do
  let label := "multiplexer SETTINGS window overflow"
  let server : ServerSettings := { initialWindowSize := 0 }
  let state0 := Multiplexer.initialState server
  let (s1, _) ← muxStep label state0 (.submit stubRequestBlock true ByteArray.empty none)
  let (s2, _) ← muxStep label s1 (.frame (windowUpdateFrame 1 Codec.maxStreamId.toNat))
  let settings ← settingsFrame #[setting .initialWindowSize 1]
  match Multiplexer.step s2 (.frame settings) with
  | .error error =>
      let a1 ← checkEq
        (label ++ ": a delta above the send-window maximum is refused")
        (StreamError.protocol (.flowControl
          "a SETTINGS INITIAL_WINDOW_SIZE change overflowed an active stream's send window"))
        error
      let a2 ← checkTrue
        (label ++ ": the refused transition leaves the stream active in the prior state")
        (s2.streamActive 1)
      pure (a1 && a2)
  | .ok _ => failRow (label ++ ": overflow is refused") "the SETTINGS frame was accepted"

end H2StreamIndexedDrainParityCheck

open H2StreamIndexedDrainParityCheck

def main : IO Unit := do
  let mut ok := true
  ok := (← serverSettingsWindowFrameSizeCase) && ok
  ok := (← serverStreamWindowCase) && ok
  ok := (← serverBodyCreditCase) && ok
  ok := (← serverFailAllCase) && ok
  ok := (← serverSettingsOverflowCase) && ok
  ok := (← muxSettingsWindowFrameSizeCase) && ok
  ok := (← muxStreamWindowCase) && ok
  ok := (← muxQueuedAdmissionCase) && ok
  ok := (← muxResetAdmissionCase) && ok
  ok := (← muxSettingsIncreaseAdmissionCase) && ok
  ok := (← muxBodyCreditCase) && ok
  ok := (← muxFailAllCase) && ok
  ok := (← muxSettingsOverflowCase) && ok
  if ok then
    IO.println "http/2 stream indexed drain parity check: all assertions passed"
  else
    throw (IO.userError "http/2 stream indexed drain parity check: at least one assertion failed")

/-
  Contract: the pure HTTP/3 client connection engine over in-memory State/Event/Action values.

  Actor: an HTTP/3 client application driving `Http.H3.Connection.step` and a server peer
  feeding stream bytes and events back over in-memory ByteArray values.

  Boundary: the public `Http.H3.Connection` and `Http.H3.Request` entries, invoked as pure
  values. No socket, clock, external process, or public network is used.

  Outcome: connection start and SETTINGS, control and push stream handling, critical stream
  errors, request head validation and body framing, response delivery rules, incremental frame
  reassembly and dynamic QPACK blocked-response integration (H3N1); cancellation, deadline,
  peer stream terminals, GOAWAY scoping, connection and transport failures, close and all
  RequestOutcome code mappings (H3N2). Every assertion prints `PASS <label>` or
  `FAIL <label>: detail`; the process exits nonzero when any assertion fails.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h3/ConnectionContract.lean
-/
import Http.H3

set_option maxRecDepth 10000

open Http.H3

namespace ConnectionContract

/-! ## Values and reporting -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def repeatByte (n : Nat) (byte : UInt8) : ByteArray :=
  ByteArray.mk (Array.mk (List.replicate n byte))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkCode (label : String) (actual expected : Error.Code) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def checkActions (label : String) (actual expected : Array Connection.Action) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def checkOutcome (label : String) (actual expected : Request.RequestOutcome) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def checkOutcomeCode (label : String) (outcome : Request.RequestOutcome)
    (expected : Option Error.Code) : IO Bool :=
  let actual := Request.RequestOutcome.h3Code? outcome
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def checkStateEq (label : String) (actual expected : Connection.State) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

def mkField (name value : String) : Field := ⟨name.toUTF8, value.toUTF8⟩

def getRequest : Request.Request :=
  { method := "GET", scheme := "https", authority := "www.example.com", path := "/" }

def statusField (status : Nat) : Field :=
  ⟨":status".toUTF8, (toString status).toUTF8⟩

def resp200Fields : Array Field := #[statusField 200, mkField "content-type" "text/plain"]

def resp200Regular : Array Field := #[mkField "content-type" "text/plain"]

/-! ## Wire-building helpers over the public codecs -/

def typeBytes (value : Nat) : ByteArray :=
  match VarInt.encode value with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def frameBytes (frame : Frame.Frame)
    (maxFrameSize : Nat := Frame.defaultMaxFrameSize) : ByteArray :=
  match Frame.encode frame maxFrameSize with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def rawFrame (frameType : Nat) (payload : ByteArray) : ByteArray :=
  typeBytes frameType ++ typeBytes payload.size ++ payload

def qpackSection (fields : Array Field) : ByteArray :=
  match Qpack.Encoder.encodeFieldSection fields with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def headersFrameBytes (fields : Array Field)
    (maxFrameSize : Nat := Frame.defaultMaxFrameSize) : ByteArray :=
  frameBytes (Frame.headers (qpackSection fields)) maxFrameSize

def dataFrameBytes (payload : ByteArray)
    (maxFrameSize : Nat := Frame.defaultMaxFrameSize) : ByteArray :=
  frameBytes (Frame.data payload) maxFrameSize

def settingsFrameBytes (settings : Array Settings.Setting) : ByteArray :=
  match Frame.settingsFrame settings with
  | .ok frame => frameBytes frame
  | .error _ => ByteArray.empty

def goAwayBytes (streamId : Nat) : ByteArray :=
  match Frame.goAwayFrame streamId with
  | .ok frame => frameBytes frame
  | .error _ => ByteArray.empty

def cancelPushBytes (pushId : Nat) : ByteArray :=
  match Frame.cancelPushFrame pushId with
  | .ok frame => frameBytes frame
  | .error _ => ByteArray.empty

def maxPushIdBytes (pushId : Nat) : ByteArray :=
  match Frame.maxPushIdFrame pushId with
  | .ok frame => frameBytes frame
  | .error _ => ByteArray.empty

def pushPromiseBytes (pushId : Nat) (fieldSection : ByteArray) : ByteArray :=
  match Frame.pushPromiseFrame pushId fieldSection with
  | .ok frame => frameBytes frame
  | .error _ => ByteArray.empty

def encSetCapacity (capacity : Nat) : ByteArray :=
  match Qpack.Encoder.encodeSetCapacity capacity with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def encInsertNoName (name value : String) : ByteArray :=
  match Qpack.Encoder.encodeInsertWithoutNameReference name.toUTF8 value.toUTF8 with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def encInsertNameRef (isStatic : Bool) (nameIndex : Nat) (value : String) : ByteArray :=
  match Qpack.Encoder.encodeInsertWithNameReference isStatic nameIndex value.toUTF8 with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def encSectionAck (streamId : Nat) : ByteArray :=
  match Qpack.Decoder.encodeSectionAcknowledgment streamId with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def encStreamCancel (streamId : Nat) : ByteArray :=
  match Qpack.Decoder.encodeStreamCancellation streamId with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

def encInsertIncrement (increment : Nat) : ByteArray :=
  match Qpack.Decoder.encodeInsertCountIncrement increment with
  | .ok bytes => bytes
  | .error _ => ByteArray.empty

/-! ## State helpers -/

def started (config : Connection.Config := {}) : Connection.State :=
  match Connection.step (Connection.initial config) .start with
  | .ok (state, _) => state
  | .error _ => Connection.initial config

def submitOn (state : Connection.State) (request : Request.Request) : Connection.State :=
  match Connection.step state (.submit request) with
  | .ok (next, _) => next
  | .error _ => state

def submitMany (state : Connection.State) (requests : List Request.Request) : Connection.State :=
  requests.foldl (fun current request => submitOn current request) state

def submitted (config : Connection.Config := {})
    (request : Request.Request := getRequest) : Connection.State :=
  submitOn (started config) request

def twoRequests (config : Connection.Config := {}) : Connection.State :=
  submitMany (started config) [getRequest, getRequest]

def peerSettingsState (config : Connection.Config := {})
    (settings : Array Settings.Setting := #[]) : Connection.State :=
  match Connection.step (started config)
      (.streamData 3 (octets [0x00] ++ settingsFrameBytes settings) false) with
  | .ok (next, _) => next
  | .error _ => started config

def peerEncoderTypeState (config : Connection.Config := {}) : Connection.State :=
  match Connection.step (peerSettingsState config) (.streamData 7 (octets [0x02]) false) with
  | .ok (next, _) => next
  | .error _ => peerSettingsState config

def peerDecoderTypeState (config : Connection.Config := {}) : Connection.State :=
  match Connection.step (started config) (.streamData 11 (octets [0x03]) false) with
  | .ok (next, _) => next
  | .error _ => started config

def encoderStreamState : Connection.State :=
  match Connection.step (started {}) (.streamData 7 (octets [0x02]) false) with
  | .ok (next, _) => next
  | .error _ => started {}

def controlTypeState : Connection.State :=
  match Connection.step (started {}) (.streamData 3 (octets [0x00]) false) with
  | .ok (next, _) => next
  | .error _ => started {}

/-! ## Result-checking and action-inspection helpers -/

def actionAt? (actions : Array Connection.Action) (index : Nat) : Option Connection.Action :=
  if h : index < actions.size then some (actions[index]'h) else none

def findWriteOn (actions : Array Connection.Action) (streamId : Nat) :
    Option (ByteArray × Bool) :=
  let rec go (items : List Connection.Action) : Option (ByteArray × Bool) :=
    match items with
    | [] => none
    | action :: rest =>
      match action with
      | .writeStream id bytes fin =>
        if id == streamId then some (bytes, fin) else go rest
      | _ => go rest
  go actions.toList

def decodeHeadFields (action : Connection.Action) : Option (Array Field) :=
  match action with
  | .writeStream _ bytes _ =>
    match Frame.decode bytes 0 Frame.defaultMaxFrameSize with
    | .ok (frame, _) =>
      match frame.frameType with
      | .headers =>
        match Qpack.Decoder.decodeFieldSection (Qpack.Decoder.new 0 0 none) 0 frame.payload with
        | .ok result => if result.blocked then none else some result.fields
        | .error _ => none
      | _ => none
    | .error _ => none
  | _ => none

def checkLocalError (label : String)
    (result : Except Error.ProtocolError (Connection.State × Array Connection.Action))
    (expected : Error.Code) : IO Bool :=
  match result with
  | .error error =>
    if error.code == expected then pass label
    else fail label s!"expected local error {expected.name}, got {error.code.name}: {error.detail}"
  | .ok (_, actions) =>
    fail label s!"expected local error {expected.name}, got ok with {reprStr actions}"

def checkConnError (label : String)
    (result : Except Error.ProtocolError (Connection.State × Array Connection.Action))
    (expected : Error.Code) : IO Bool :=
  match result with
  | .error error =>
    fail label s!"expected connection error {expected.name}, got local error {error.code.name}: {error.detail}"
  | .ok (state, actions) =>
    let closedOk := state.closed
      && (match state.connectionError with
          | some error => error.code == expected
          | none => false)
    let closeOk := match actionAt? actions 0 with
      | some (.closeConnection code _) => code == expected
      | _ => false
    if closedOk && closeOk then pass label
    else fail label s!"closed={state.closed}, connectionError={reprStr state.connectionError}, actions={reprStr actions}"

def expectOkActions (label : String)
    (result : Except Error.ProtocolError (Connection.State × Array Connection.Action))
    (expected : Array Connection.Action) : IO (Option Connection.State) := do
  match result with
  | .error error =>
    let _ ← fail label s!"expected ok with {reprStr expected}, got local error {error.code.name}: {error.detail}"
    pure none
  | .ok (state, actions) =>
    if actions == expected then
      let _ ← pass label
      pure (some state)
    else
      let _ ← fail label s!"expected {reprStr expected}, got {reprStr actions}"
      pure none

def expectOkNoActions (label : String)
    (result : Except Error.ProtocolError (Connection.State × Array Connection.Action))
    : IO (Option Connection.State) := do
  match result with
  | .error error =>
    let _ ← fail label s!"expected ok, got local error {error.code.name}: {error.detail}"
    pure none
  | .ok (state, actions) =>
    if actions.isEmpty then
      let _ ← pass label
      pure (some state)
    else
      let _ ← fail label s!"expected no actions, got {reprStr actions}"
      pure none

def expectOkUnchanged (label : String) (state : Connection.State)
    (result : Except Error.ProtocolError (Connection.State × Array Connection.Action)) : IO Bool :=
  match result with
  | .error error => fail label s!"expected ok, got local error {error.code.name}: {error.detail}"
  | .ok (next, actions) =>
    if actions.isEmpty && next == state then pass label
    else fail label s!"expected unchanged state and no actions, got state={reprStr next}, actions={reprStr actions}"

def runEvents (state : Connection.State)
    (steps : List (String × Connection.Event × Array Connection.Action)) :
    IO (Option Connection.State) := do
  let mut current := state
  let mut good := true
  for (label, event, expected) in steps do
    match Connection.step current event with
    | .ok (next, actions) =>
      if actions == expected then
        let _ ← pass label
        current := next
      else
        let _ ← fail label s!"expected {reprStr expected}, got {reprStr actions}"
        current := next
        good := false
    | .error error =>
      let _ ← fail label s!"expected ok, got local error {error.code.name}: {error.detail}"
      good := false
  pure (if good then some current else none)

/-! ## H3N1: start, config, and events before start -/

def expectedStartActions (config : Connection.Config) : Array Connection.Action :=
  match Frame.settingsFrame (Connection.advertisedSettings config) with
  | .error _ => #[]
  | .ok settingsFrame =>
    match Frame.encode settingsFrame config.maxFrameSize with
    | .error _ => #[]
    | .ok settingsBytes =>
      #[
        Connection.Action.openUniStream .control 2,
        Connection.Action.writeStream 2 (typeBytes 0x00 ++ settingsBytes) false,
        Connection.Action.openUniStream .qpackEncoder 6,
        Connection.Action.writeStream 6 (typeBytes 0x02) false,
        Connection.Action.openUniStream .qpackDecoder 10,
        Connection.Action.writeStream 10 (typeBytes 0x03) false ]

def checkStartAndConfig : IO Bool := do
  let mut ok := true
  let invalidConfigs : List (String × Connection.Config × Error.Code) := [
    ("start refuses QPACK_MAX_TABLE_CAPACITY above the limit",
      { localSettings := { qpackMaxTableCapacity := Settings.qpackMaxTableCapacityLimit + 1 } },
      .h3SettingsError),
    ("start refuses QPACK_BLOCKED_STREAMS above the limit",
      { localSettings := { qpackBlockedStreams := Settings.qpackBlockedStreamsLimit + 1 } },
      .h3SettingsError),
    ("start refuses MAX_FIELD_SECTION_SIZE above the varint range",
      { localSettings := { maxFieldSectionSize := some (VarInt.maxValue + 1) } },
      .h3SettingsError),
    ("start refuses maxFrameSize zero",
      { maxFrameSize := 0 },
      .h3InternalError) ]
  for (label, config, expected) in invalidConfigs do
    let initial := Connection.initial config
    let result := Connection.step initial .start
    ok := (← checkLocalError label result expected) && ok
    ok := (← checkTrue s!"{label} leaves the unstarted state unchanged"
      (!initial.started && !initial.closed && initial.nextBidi == 0 && initial.nextUni == 2)
      s!"state={reprStr initial}") && ok
  let defaultConfig : Connection.Config := {}
  match Connection.step (Connection.initial defaultConfig) .start with
  | .error error =>
    ok := (← fail "start emits the three critical streams and SETTINGS" s!"local error {error.code.name}: {error.detail}") && ok
  | .ok (state, actions) =>
    let mut inner := true
    inner := (← checkActions "start emits the three critical streams and SETTINGS in order"
      actions (expectedStartActions defaultConfig)) && inner
    inner := (← checkTrue "start state records started, local ids 2/6/10, nextUni 14 and nextBidi 0"
      (state.started && state.localControlId == some 2 && state.localQpackEncoderId == some 6
        && state.localQpackDecoderId == some 10 && state.nextUni == 14 && state.nextBidi == 0)
      s!"state={reprStr state}") && inner
    match findWriteOn actions 2 with
    | none => inner := (← fail "start writes SETTINGS on control stream 2" "no writeStream 2 action") && inner
    | some (bytes, fin) =>
      inner := (← checkTrue "start prefixes control stream 2 with type 0x00 and fin false"
        (!fin && bytes.size > 1 && bytes.get! 0 == 0x00)
        s!"fin={fin}, bytes=[{hex bytes}]") && inner
      let settingsBytes := bytes.extract 1 bytes.size
      match Frame.decode settingsBytes 0 defaultConfig.maxFrameSize with
      | .error error =>
        inner := (← fail "start SETTINGS frame decodes" s!"frame error {Frame.Error.describe error}") && inner
      | .ok (frame, _) =>
        match Frame.decodeSettings frame with
        | .error error =>
          inner := (← fail "start SETTINGS payload decodes" s!"frame error {Frame.Error.describe error}") && inner
        | .ok settings =>
          let mut content := true
          content := (← checkTrue "start default SETTINGS advertises 4096/16 and no field-section size"
            (Settings.value? settings .qpackMaxTableCapacity == some 4096
              && Settings.value? settings .qpackBlockedStreams == some 16
              && Settings.value? settings .maxFieldSectionSize == none)
            s!"settings={reprStr settings}") && content
          inner := content && inner
    inner := (← checkTrue "start emits type 0x02 on QPACK encoder stream 6 and type 0x03 on decoder stream 10"
      (match findWriteOn actions 6, findWriteOn actions 10 with
        | some (encoderBytes, false), some (decoderBytes, false) =>
          encoderBytes == typeBytes 0x02 && decoderBytes == typeBytes 0x03
        | _, _ => false)
      s!"actions={reprStr actions}") && inner
    ok := inner && ok
  let customConfig : Connection.Config := { localSettings := { maxFieldSectionSize := some 2048 } }
  match Connection.step (Connection.initial customConfig) .start with
  | .error error =>
    ok := (← fail "start with configured MAX_FIELD_SECTION_SIZE advertises it" s!"local error {error.code.name}: {error.detail}") && ok
  | .ok (_, actions) =>
    let mut inner := true
    inner := (← checkActions "start with configured MAX_FIELD_SECTION_SIZE emits expected actions"
      actions (expectedStartActions customConfig)) && inner
    match findWriteOn actions 2 with
    | none => inner := (← fail "start with configured MAX_FIELD_SECTION_SIZE writes SETTINGS" "no writeStream 2 action") && inner
    | some (bytes, _) =>
      let settingsBytes := bytes.extract 1 bytes.size
      match Frame.decode settingsBytes 0 customConfig.maxFrameSize with
      | .error error =>
        inner := (← fail "start custom SETTINGS frame decodes" s!"frame error {Frame.Error.describe error}") && inner
      | .ok (frame, _) =>
        match Frame.decodeSettings frame with
        | .error error =>
          inner := (← fail "start custom SETTINGS payload decodes" s!"frame error {Frame.Error.describe error}") && inner
        | .ok settings =>
          inner := (← checkTrue "start custom SETTINGS records MAX_FIELD_SECTION_SIZE 2048"
            (Settings.value? settings .maxFieldSectionSize == some 2048)
            s!"settings={reprStr settings}") && inner
    ok := inner && ok
  let startState := started defaultConfig
  ok := (← checkTrue "started state can be built through Event.start"
    (startState.started && startState.localControlId == some 2) s!"state={reprStr startState}") && ok
  ok := (← expectOkUnchanged "a second start is accepted as a no-op"
    startState (Connection.step startState .start)) && ok
  let beforeEvents : List (String × Connection.Event) := [
    ("submit", .submit getRequest),
    ("sendBody", .sendBody 0 (octets [0x61]) false),
    ("streamOpened", .streamOpened 3),
    ("streamData", .streamData 3 (octets [0x00]) false),
    ("streamFin", .streamFin 3),
    ("streamClosed", .streamClosed 3),
    ("streamReset", .streamReset 3 0),
    ("stopSending", .stopSending 3 0),
    ("cancel", .cancel 0),
    ("deadline", .deadline 0) ]
  for (label, event) in beforeEvents do
    let initial := Connection.initial defaultConfig
    ok := (← checkLocalError s!"event before start returns H3_INTERNAL_ERROR ({label})"
      (Connection.step initial event) .h3InternalError) && ok
  pure ok

/-! ## H3N1: peer control stream, SETTINGS and GOAWAY-before-SETTINGS -/

def checkPeerSettingsAndControl : IO Bool := do
  let mut ok := true
  let base := started {}
  let firstGoAway := Connection.step base (.streamData 3 (octets [0x00] ++ goAwayBytes 0) false)
  ok := (← checkConnError "first non-SETTINGS frame on peer control stream is H3_MISSING_SETTINGS"
    firstGoAway .h3MissingSettings) && ok
  let settingsState := peerSettingsState {} #[]
  ok := (← checkTrue "valid peer SETTINGS sets peerSettingsReceived"
    settingsState.peerSettingsReceived s!"state={reprStr settingsState}") && ok
  let secondSettings := Connection.step settingsState (.streamData 3 (settingsFrameBytes #[]) false)
  ok := (← checkConnError "second SETTINGS frame on peer control stream is H3_FRAME_UNEXPECTED"
    secondSettings .h3FrameUnexpected) && ok
  let rawSettings : Array Settings.Setting := #[
    { id := .unknown 0x21, value := 0 },
    { id := .qpackMaxTableCapacity, value := 100 },
    { id := .maxFieldSectionSize, value := 2048 },
    { id := .unknown 0x40, value := 7 },
    { id := .qpackBlockedStreams, value := 8 },
    { id := .enableConnectProtocol, value := 1 },
    { id := .h3Datagram, value := 1 } ]
  let mixedState := peerSettingsState {} rawSettings
  let mut inner := true
  inner := (← checkTrue "valid SETTINGS records peer QPACK and field-section limits"
    (mixedState.peerSettingsReceived
      && mixedState.peerQpackMaxTableCapacity == 100
      && mixedState.peerQpackBlockedStreams == 8
      && mixedState.peerMaxFieldSectionSize == some 2048
      && mixedState.peerEnableConnectProtocol
      && mixedState.peerH3Datagram)
    s!"state={reprStr mixedState}") && inner
  inner := (← checkTrue "unknown and GREASE SETTINGS identifiers are omitted from recorded settings"
    (mixedState.peerSettings.size == 5
      && mixedState.peerSettings.all (fun setting =>
          match setting.id with
          | .unknown _ => false
          | _ => true))
    s!"settings={reprStr mixedState.peerSettings}") && inner
  ok := inner && ok
  let reservedFrame := rawFrame 0x04 (octets [0x00, 0x00])
  ok := (← checkConnError "reserved HTTP/2 SETTINGS identifier is H3_SETTINGS_ERROR"
    (Connection.step base (.streamData 3 (octets [0x00] ++ reservedFrame) false))
    .h3SettingsError) && ok
  let duplicateFrame := rawFrame 0x04 (octets [0x01, 0x05, 0x01, 0x05])
  ok := (← checkConnError "duplicate SETTINGS identifier is H3_SETTINGS_ERROR"
    (Connection.step base (.streamData 3 (octets [0x00] ++ duplicateFrame) false))
    .h3SettingsError) && ok
  let outOfRangeFrame := rawFrame 0x04 (octets [0x08, 0x02])
  ok := (← checkConnError "out-of-range defined SETTINGS value is H3_SETTINGS_ERROR"
    (Connection.step base (.streamData 3 (octets [0x00] ++ outOfRangeFrame) false))
    .h3SettingsError) && ok
  let malformedFrame := rawFrame 0x04 (octets [0x01])
  ok := (← checkConnError "malformed SETTINGS payload is H3_FRAME_ERROR"
    (Connection.step base (.streamData 3 (octets [0x00] ++ malformedFrame) false))
    .h3FrameError) && ok
  pure ok

/-! ## H3N1: push refusal, unknown streams, varint type splitting -/

def checkPushUnknownStreams : IO Bool := do
  let mut ok := true
  let base := started {}
  ok := (← checkConnError "peer push stream type 0x01 is H3_ID_ERROR"
    (Connection.step base (.streamData 7 (octets [0x01]) false)) .h3IdError) && ok
  let reqState := submitted {}
  let pushPromise := pushPromiseBytes 0 (qpackSection #[mkField "x-pp" "v"])
  ok := (← checkConnError "PUSH_PROMISE on a request stream is H3_ID_ERROR"
    (Connection.step reqState (.streamData 0 pushPromise false)) .h3IdError) && ok
  let controlState := peerSettingsState {} #[]
  ok := (← checkConnError "CANCEL_PUSH on peer control stream is H3_FRAME_UNEXPECTED"
    (Connection.step controlState (.streamData 3 (cancelPushBytes 0) false))
    .h3FrameUnexpected) && ok
  ok := (← checkConnError "MAX_PUSH_ID on peer control stream is H3_FRAME_UNEXPECTED"
    (Connection.step controlState (.streamData 3 (maxPushIdBytes 0) false))
    .h3FrameUnexpected) && ok
  let unknownTypes : List (String × Nat) := [("0x21", 0x21), ("0x33", 0x33)]
  for (label, typeNat) in unknownTypes do
    let mut state := base
    match Connection.step state (.streamData 15 (typeBytes typeNat) false) with
    | .ok (next, actions) =>
      let tracked := next.inboundUni.any (fun stream =>
        stream.streamId == 15 && stream.role == .ignored && stream.typeDecoded)
      ok := (← checkTrue s!"unknown peer stream type {label} is tracked as ignored"
        (tracked && actions.isEmpty) s!"state={reprStr next}, actions={reprStr actions}") && ok
      state := next
    | .error error =>
      ok := (← fail s!"unknown peer stream type {label} is tracked as ignored" s!"local error {error.code.name}") && ok
    let events : List (String × Connection.Event) := [
      ("data", .streamData 15 (octets [0x61, 0x62]) false),
      ("reset", .streamReset 15 0x123),
      ("stop", .stopSending 15 0x123),
      ("fin", .streamFin 15) ]
    for (eventLabel, event) in events do
      match Connection.step state event with
      | .ok (next, actions) =>
        ok := (← checkTrue s!"ignored peer stream {label} {eventLabel} emits no actions"
          (actions.isEmpty && !next.closed) s!"closed={next.closed}, actions={reprStr actions}") && ok
        state := next
      | .error error =>
        ok := (← fail s!"ignored peer stream {label} {eventLabel} emits no actions"
          s!"local error {error.code.name}") && ok
  let splitType := typeBytes 0x100
  ok := (← checkTrue "split-type fixture has a multi-byte stream type varint"
    (splitType.size > 1) s!"bytes=[{hex splitType}]") && ok
  let firstByte := splitType.extract 0 1
  let restBytes := splitType.extract 1 splitType.size
  match Connection.step base (.streamData 15 firstByte false) with
  | .ok (pending, actions) =>
    let pendingRole := pending.inboundUni.any (fun stream =>
      stream.streamId == 15 && stream.role == .pending && !stream.typeDecoded
        && stream.typeBytes == firstByte)
    let mut inner := true
    inner := (← checkTrue "peer stream type varint split across chunks remains pending"
      (pendingRole && actions.isEmpty) s!"state={reprStr pending}, actions={reprStr actions}") && inner
    match Connection.step pending (.streamData 15 restBytes false) with
    | .ok (resolved, actions2) =>
      let resolvedRole := resolved.inboundUni.any (fun stream =>
        stream.streamId == 15 && stream.role == .ignored && stream.typeDecoded)
      inner := (← checkTrue "peer stream type varint completes across chunks and resolves"
        (resolvedRole && actions2.isEmpty) s!"state={reprStr resolved}, actions={reprStr actions2}") && inner
    | .error error =>
      inner := (← fail "peer stream type varint completes across chunks and resolves" s!"local error {error.code.name}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "peer stream type varint split across chunks remains pending" s!"local error {error.code.name}") && ok
  ok := (← checkConnError "peer unidirectional stream ending before its type completes is H3_STREAM_CREATION_ERROR"
    (Connection.step base (.streamData 15 firstByte true)) .h3StreamCreationError) && ok
  ok := (← checkConnError "empty peer unidirectional stream ended at FIN is H3_STREAM_CREATION_ERROR"
    (Connection.step base (.streamData 15 ByteArray.empty true)) .h3StreamCreationError) && ok
  pure ok

/-! ## H3N1: critical streams, wrong stream classes, frames and frame-size bounds -/

def checkCriticalAndStreams : IO Bool := do
  let mut ok := true
  let base := started {}
  ok := (← checkConnError "second peer control stream is H3_STREAM_CREATION_ERROR"
    (Connection.step controlTypeState (.streamData 7 (octets [0x00]) false))
    .h3StreamCreationError) && ok
  ok := (← checkConnError "second peer QPACK encoder stream is H3_STREAM_CREATION_ERROR"
    (Connection.step encoderStreamState (.streamData 11 (octets [0x02]) false))
    .h3StreamCreationError) && ok
  ok := (← checkConnError "second peer QPACK decoder stream is H3_STREAM_CREATION_ERROR"
    (Connection.step peerDecoderTypeState (.streamData 7 (octets [0x03]) false))
    .h3StreamCreationError) && ok
  let criticalPeers : List (String × Connection.State × Nat) := [
    ("peer control", peerSettingsState {} #[], 3),
    ("peer QPACK encoder", encoderStreamState, 7),
    ("peer QPACK decoder", peerDecoderTypeState, 11) ]
  for (label, state, streamId) in criticalPeers do
    ok := (← checkConnError s!"closing {label} stream is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step state (.streamFin streamId)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"streamClosed on {label} stream is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step state (.streamClosed streamId)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"reset on {label} stream is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step state (.streamReset streamId 0x100)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"STOP_SENDING on {label} stream is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step state (.stopSending streamId 0x100)) .h3ClosedCriticalStream) && ok
  for streamId in [2, 6, 10] do
    ok := (← checkConnError s!"peer data on local critical stream {streamId} is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step base (.streamData streamId (octets [0x00]) false)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"streamFin on local critical stream {streamId} is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step base (.streamFin streamId)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"streamClosed on local critical stream {streamId} is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step base (.streamClosed streamId)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"reset on local critical stream {streamId} is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step base (.streamReset streamId 0x100)) .h3ClosedCriticalStream) && ok
    ok := (← checkConnError s!"STOP_SENDING on local critical stream {streamId} is H3_CLOSED_CRITICAL_STREAM"
      (Connection.step base (.stopSending streamId 0x100)) .h3ClosedCriticalStream) && ok
  ok := (← checkConnError "server-initiated bidirectional stream open is H3_STREAM_CREATION_ERROR"
    (Connection.step base (.streamOpened 1)) .h3StreamCreationError) && ok
  ok := (← checkConnError "server-initiated bidirectional stream data is H3_STREAM_CREATION_ERROR"
    (Connection.step base (.streamData 1 (octets [0x00]) false)) .h3StreamCreationError) && ok
  ok := (← checkConnError "peer data on noncritical client unidirectional stream is H3_STREAM_CREATION_ERROR"
    (Connection.step base (.streamData 14 (octets [0x00]) false)) .h3StreamCreationError) && ok
  let unknownFrame := rawFrame 0x21 (octets [0x01, 0x02])
  let reqState := submitted {}
  match Connection.step reqState (.streamData 0 unknownFrame false) with
  | .ok (next, actions) =>
    ok := (← checkTrue "unknown frame type on request stream is ignored"
      (actions.isEmpty && !next.closed && (next.request? 0).isSome)
      s!"state={reprStr next}, actions={reprStr actions}") && ok
  | .error error =>
    ok := (← fail "unknown frame type on request stream is ignored" s!"local error {error.code.name}") && ok
  let controlState := peerSettingsState {} #[]
  match Connection.step controlState (.streamData 3 unknownFrame false) with
  | .ok (next, actions) =>
    ok := (← checkTrue "unknown frame type on peer control stream is ignored"
      (actions.isEmpty && !next.closed) s!"state={reprStr next}, actions={reprStr actions}") && ok
  | .error error =>
    ok := (← fail "unknown frame type on peer control stream is ignored" s!"local error {error.code.name}") && ok
  ok := (← checkConnError "reserved HTTP/2 frame type is H3_FRAME_UNEXPECTED"
    (Connection.step reqState (.streamData 0 (rawFrame 0x02 ByteArray.empty) false))
    .h3FrameUnexpected) && ok
  ok := (← checkConnError "GOAWAY frame on a request stream is H3_FRAME_UNEXPECTED"
    (Connection.step reqState (.streamData 0 (goAwayBytes 0) false))
    .h3FrameUnexpected) && ok
  ok := (← checkConnError "DATA frame on peer control stream is H3_FRAME_UNEXPECTED"
    (Connection.step controlState (.streamData 3 (rawFrame 0x00 ByteArray.empty) false))
    .h3FrameUnexpected) && ok
  let oversizedHeader := typeBytes 0x00 ++ typeBytes (Frame.defaultMaxFrameSize + 1)
  ok := (← checkConnError "frame payload above maxFrameSize is H3_EXCESSIVE_LOAD"
    (Connection.step reqState (.streamData 0 oversizedHeader false))
    .h3ExcessiveLoad) && ok
  pure ok

/-! ## H3N1: request submission, validation, body framing and CONNECT -/

def checkRequestSubmission : IO Bool := do
  let mut ok := true
  let base := started {}
  let mut state := base
  for (index, expectedId) in [(0, 0), (1, 4), (2, 8)] do
    match Connection.step state (.submit getRequest) with
    | .ok (next, actions) =>
      let expected := #[
        Connection.Action.openBidiStream expectedId,
        Connection.Action.writeStream expectedId (headersFrameBytes (Request.toFields getRequest)) true ]
      ok := (← checkActions s!"submit allocates stream {expectedId} as bodyless HEADERS fin"
        actions expected) && ok
      state := next
    | .error error =>
      ok := (← fail s!"submit allocates stream {expectedId} as bodyless HEADERS fin"
        s!"local error {error.code.name}: {error.detail}") && ok
  ok := (← checkTrue "three submissions allocate 0, 4, 8 and advance nextBidi to 12"
    (state.activeStreamIds == #[0, 4, 8] && state.nextBidi == 12)
    s!"state={reprStr state}") && ok
  let invalidRequests : List (String × Request.Request × Error.Code) := [
    ("missing :method pseudo-header", { getRequest with method := "" }, .h3MessageError),
    ("duplicate :method pseudo-header",
      { getRequest with headers := #[mkField ":method" "GET"] }, .h3MessageError),
    ("unknown pseudo-header",
      { getRequest with headers := #[mkField ":unknown" "x"] }, .h3MessageError),
    ("forbidden :scheme on CONNECT",
      { method := "CONNECT", scheme := "https", authority := "www.example.com", path := "" },
      .h3MessageError),
    ("forbidden :path on CONNECT",
      { method := "CONNECT", scheme := "", authority := "www.example.com", path := "/" },
      .h3MessageError),
    ("uppercase field name",
      { getRequest with headers := #[mkField "Host" "x"] }, .h3MessageError),
    ("invalid field name",
      { getRequest with headers := #[mkField "bad name" "x"] }, .h3MessageError),
    ("connection-specific field",
      { getRequest with headers := #[mkField "connection" "close"] }, .h3MessageError),
    ("te other than trailers",
      { getRequest with headers := #[mkField "te" "gzip"] }, .h3MessageError),
    ("invalid method",
      { getRequest with method := "GET POST" }, .h3MessageError),
    ("invalid scheme",
      { getRequest with scheme := "1bad" }, .h3MessageError),
    ("invalid authority",
      { getRequest with authority := "bad authority" }, .h3MessageError),
    ("invalid path",
      { getRequest with path := "no-slash" }, .h3MessageError) ]
  for (label, request, expectedCode) in invalidRequests do
    let startState := started {}
    let result := Connection.step startState (.submit request)
    ok := (← checkLocalError s!"invalid request head ({label}) is refused locally" result expectedCode) && ok
    ok := (← checkTrue s!"invalid request head ({label}) leaves state unchanged"
      (startState.nextBidi == 0 && startState.activeStreamIds.isEmpty)
      s!"state={reprStr startState}") && ok
  match Connection.step base (.submit { getRequest with headers := #[mkField "Host" "x"] }) with
  | .error _ =>
    match Connection.step base (.submit getRequest) with
    | .ok (_, actions) =>
      ok := (← checkTrue "state after a refused request still allocates stream 0"
        (match actionAt? actions 0 with
          | some (.openBidiStream id) => id == 0
          | _ => false) s!"actions={reprStr actions}") && ok
    | .error error =>
      ok := (← fail "state after a refused request still allocates stream 0" s!"local error {error.code.name}") && ok
  | .ok (_, actions) =>
    ok := (← fail "state after a refused request still allocates stream 0"
      s!"unknown-header request was accepted: {reprStr actions}") && ok
  let limitedState := peerSettingsState {} #[{ id := .maxFieldSectionSize, value := 10 }]
  let bigRequest := { getRequest with headers := #[mkField "x-long" "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"] }
  ok := (← checkLocalError "request field section above peer MAX_FIELD_SECTION_SIZE is H3_EXCESSIVE_LOAD"
    (Connection.step limitedState (.submit bigRequest)) .h3ExcessiveLoad) && ok
  ok := (← checkTrue "refused oversized request leaves state and nextBidi unchanged"
    (limitedState.nextBidi == 0 && limitedState.activeStreamIds.isEmpty)
    s!"state={reprStr limitedState}") && ok
  match Connection.step base (.submit getRequest) with
  | .error error =>
    ok := (← fail "valid bodyless request emits HEADERS with fin true" s!"local error {error.code.name}") && ok
  | .ok (next, actions) =>
    let mut inner := true
    inner := (← checkTrue "valid bodyless request allocates stream 0 and records it active"
      (next.activeStreamIds == #[0] && next.nextBidi == 4
        && (match next.request? 0 with
            | some request => request.phase == .awaitingHead && request.requestFinSent
            | none => false)) s!"state={reprStr next}") && inner
    match actionAt? actions 1 with
    | none => inner := (← fail "valid bodyless request writes HEADERS on stream 0" "missing write action") && inner
    | some action =>
      match decodeHeadFields action with
      | none => inner := (← fail "request HEADERS field section decodes to the request fields" "decode failed") && inner
      | some fields =>
        let mut sub := true
        sub := (← checkTrue "request HEADERS field section round-trips to Request.toFields"
          (fields == Request.toFields getRequest) s!"fields={reprStr fields}") && sub
        inner := sub && inner
      match actionAt? actions 1 with
      | some (.writeStream _ bytes _) =>
        match Frame.decode bytes 0 Frame.defaultMaxFrameSize with
        | .ok (frame, _) =>
          let prefixZero := frame.payload.size >= 2
            && frame.payload.get! 0 == 0x00 && frame.payload.get! 1 == 0x00
          inner := (← checkTrue "request field section prefix has Required Insert Count 0 and Delta Base 0"
            prefixZero s!"payload=[{hex frame.payload}]") && inner
        | .error _ =>
          inner := (← fail "request field section prefix has Required Insert Count 0 and Delta Base 0" "frame decode failed") && inner
      | _ =>
        inner := (← fail "request field section prefix has Required Insert Count 0 and Delta Base 0" "unexpected action") && inner
    ok := inner && ok
  let chunkConfig : Connection.Config := { maxFrameSize := 64 }
  let body := repeatByte 150 (0x61 : UInt8)
  let chunk1 := body.extract 0 64
  let chunk2 := body.extract 64 128
  let chunk3 := body.extract 128 150
  let wholeRequest := { getRequest with body := some body }
  match Connection.step (started chunkConfig) (.submit wholeRequest) with
  | .error error =>
    ok := (← fail "whole-body request chunks DATA by maxFrameSize with final fin"
      s!"local error {error.code.name}: {error.detail}") && ok
  | .ok (next, actions) =>
    let expected := #[
      Connection.Action.openBidiStream 0,
      Connection.Action.writeStream 0 (headersFrameBytes (Request.toFields wholeRequest) 64) false,
      Connection.Action.writeStream 0 (dataFrameBytes chunk1 64) false,
      Connection.Action.writeStream 0 (dataFrameBytes chunk2 64) false,
      Connection.Action.writeStream 0 (dataFrameBytes chunk3 64) true ]
    let mut inner := true
    inner := (← checkActions "whole-body request emits HEADERS then maxFrameSize DATA chunks with final fin"
      actions expected) && inner
    inner := (← checkTrue "whole-body request records requestFinSent true"
      (match next.request? 0 with
        | some request => request.requestFinSent
        | none => false) s!"state={reprStr next}") && inner
    ok := inner && ok
  let incRequest := { getRequest with body := some "ab".toUTF8, incrementalBody := true }
  match Connection.step (started {}) (.submit incRequest) with
  | .error error =>
    ok := (← fail "incremental request emits non-final HEADERS and initial DATA" s!"local error {error.code.name}: {error.detail}") && ok
  | .ok (incState, actions) =>
    let expected := #[
      Connection.Action.openBidiStream 0,
      Connection.Action.writeStream 0 (headersFrameBytes (Request.toFields incRequest)) false,
      Connection.Action.writeStream 0 (dataFrameBytes "ab".toUTF8) false ]
    let mut inner := true
    inner := (← checkActions "incremental request emits HEADERS fin=false then non-final initial DATA"
      actions expected) && inner
    match Connection.step incState (.sendBody 0 "cde".toUTF8 false) with
    | .ok (s1, a1) =>
      inner := (← checkActions "sendBody emits a non-final DATA chunk"
        a1 #[Connection.Action.writeStream 0 (dataFrameBytes "cde".toUTF8) false]) && inner
      match Connection.step s1 (.sendBody 0 "f".toUTF8 true) with
      | .ok (s2, a2) =>
        inner := (← checkActions "sendBody final writes DATA with fin=true"
          a2 #[Connection.Action.writeStream 0 (dataFrameBytes "f".toUTF8) true]) && inner
        inner := (← checkLocalError "sendBody after the final chunk is local H3_MESSAGE_ERROR"
          (Connection.step s2 (.sendBody 0 "g".toUTF8 false)) .h3MessageError) && inner
        inner := (← checkTrue "sendBody after final leaves the ended request active and unchanged"
          (match s2.request? 0 with
            | some request => request.requestFinSent
            | none => false) s!"state={reprStr s2}") && inner
        inner := (← checkLocalError "sendBody on an unknown stream is local H3_MESSAGE_ERROR"
          (Connection.step s2 (.sendBody 99 "g".toUTF8 false)) .h3MessageError) && inner
      | .error error =>
        inner := (← fail "sendBody final writes DATA with fin=true" s!"local error {error.code.name}: {error.detail}") && inner
    | .error error =>
      inner := (← fail "sendBody emits a non-final DATA chunk" s!"local error {error.code.name}: {error.detail}") && inner
    ok := inner && ok
  let incNoBody := { getRequest with incrementalBody := true }
  match Connection.step (started {}) (.submit incNoBody) with
  | .ok (_, actions) =>
    let expected := #[
      Connection.Action.openBidiStream 0,
      Connection.Action.writeStream 0 (headersFrameBytes (Request.toFields incNoBody)) false ]
    ok := (← checkActions "incremental request without initial body emits only HEADERS fin=false"
      actions expected) && ok
  | .error error =>
    ok := (← fail "incremental request without initial body emits only HEADERS fin=false"
      s!"local error {error.code.name}: {error.detail}") && ok
  let connectRequest : Request.Request :=
    { method := "CONNECT", scheme := "", authority := "example.com:443", path := "" }
  match Connection.step base (.submit connectRequest) with
  | .ok (_, actions) =>
    match actionAt? actions 1 with
    | some action =>
      match decodeHeadFields action with
      | some fields =>
        let noSchemePath := fields.all (fun field =>
          field.name != ":scheme".toUTF8 && field.name != ":path".toUTF8)
        let mut inner := true
        inner := (← checkTrue "valid CONNECT omits empty :scheme and :path pseudo-headers"
          (fields == Request.toFields connectRequest && noSchemePath)
          s!"fields={reprStr fields}") && inner
        ok := inner && ok
      | none => ok := (← fail "valid CONNECT omits empty :scheme and :path pseudo-headers" "decode failed") && ok
    | none => ok := (← fail "valid CONNECT omits empty :scheme and :path pseudo-headers" "missing write action") && ok
  | .error error =>
    ok := (← fail "valid CONNECT omits empty :scheme and :path pseudo-headers"
      s!"local error {error.code.name}: {error.detail}") && ok
  let badConnectScheme := { method := "CONNECT", scheme := "https", authority := "example.com:443", path := "" }
  ok := (← checkLocalError "CONNECT with nonempty :scheme is local H3_MESSAGE_ERROR"
    (Connection.step base (.submit badConnectScheme)) .h3MessageError) && ok
  let badConnectPath := { method := "CONNECT", scheme := "", authority := "example.com:443", path := "/" }
  ok := (← checkLocalError "CONNECT with nonempty :path is local H3_MESSAGE_ERROR"
    (Connection.step base (.submit badConnectPath)) .h3MessageError) && ok
  pure ok

/-! ## H3N1: response delivery and framing rules -/

def checkResponseDelivery : IO Bool := do
  let mut ok := true
  let trailerFields : Array Field := #[mkField "x-trail" "v"]
  let fullSteps : List (String × Connection.Event × Array Connection.Action) := [
    ("response HEADERS emits responseHead",
      .streamData 0 (headersFrameBytes resp200Fields) false,
      #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]),
    ("nonempty response DATA emits data",
      .streamData 0 (dataFrameBytes "hello".toUTF8) false,
      #[Connection.Action.responseEvent 0 (.data "hello".toUTF8)]),
    ("empty response DATA is ignored",
      .streamData 0 (dataFrameBytes ByteArray.empty) false, #[]),
    ("trailing HEADERS validates and emits trailers",
      .streamData 0 (headersFrameBytes trailerFields) false,
      #[Connection.Action.responseEvent 0 (.trailers trailerFields)]),
    ("response FIN emits completed then requestComplete",
      .streamFin 0,
      #[Connection.Action.responseEvent 0 .completed,
        Connection.Action.requestComplete 0 .completed]) ]
  match ← runEvents (submitted {}) fullSteps with
  | some final =>
    let mut inner := true
    inner := (← checkTrue "completed response removes the request and leaves the connection open"
      ((final.request? 0).isNone && final.activeStreamIds.isEmpty && !final.closed)
      s!"state={reprStr final}") && inner
    inner := (← expectOkUnchanged "a completed request emits no second terminal on cancel"
      final (Connection.step final (.cancel 0))) && inner
    inner := (← expectOkUnchanged "a completed request emits no second terminal on streamFin"
      final (Connection.step final (.streamFin 0))) && inner
    ok := inner && ok
  | none => ok := false
  let infoFields : Array Field := #[statusField 103, mkField "link" "</x>"]
  let infoSteps : List (String × Connection.Event × Array Connection.Action) := [
    ("informational 103 head is validated and skipped",
      .streamData 0 (headersFrameBytes infoFields) false, #[]),
    ("final 200 head after 103 emits responseHead",
      .streamData 0 (headersFrameBytes resp200Fields) false,
      #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]),
    ("FIN after 1xx then final head completes",
      .streamFin 0,
      #[Connection.Action.responseEvent 0 .completed,
        Connection.Action.requestComplete 0 .completed]) ]
  match ← runEvents (submitted {}) infoSteps with
  | some final =>
    ok := (← checkTrue "informational 1xx sequence leaves no active request"
      final.activeStreamIds.isEmpty s!"state={reprStr final}") && ok
  | none => ok := false
  ok := (← checkConnError "101 response head is H3_MESSAGE_ERROR"
    (Connection.step (submitted {}) (.streamData 0 (headersFrameBytes #[statusField 101]) false))
    .h3MessageError) && ok
  ok := (← checkConnError "DATA before final response head is H3_MESSAGE_ERROR"
    (Connection.step (submitted {}) (.streamData 0 (dataFrameBytes "x".toUTF8) false))
    .h3MessageError) && ok
  match ← runEvents (submitted {}) [
      ("response head before trailers control",
        .streamData 0 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]),
      ("trailers before later invalid frames control",
        .streamData 0 (headersFrameBytes trailerFields) false,
        #[Connection.Action.responseEvent 0 (.trailers trailerFields)]) ] with
  | some afterTrailers =>
    let mut inner := true
    inner := (← checkConnError "DATA after trailers is H3_MESSAGE_ERROR"
      (Connection.step afterTrailers (.streamData 0 (dataFrameBytes "x".toUTF8) false))
      .h3MessageError) && inner
    inner := (← checkConnError "HEADERS after trailers is H3_MESSAGE_ERROR"
      (Connection.step afterTrailers (.streamData 0 (headersFrameBytes resp200Fields) false))
      .h3MessageError) && inner
    ok := inner && ok
  | none => ok := false
  ok := (← checkConnError "stream FIN before a final response head is H3_MESSAGE_ERROR"
    (Connection.step (submitted {}) (.streamFin 0)) .h3MessageError) && ok
  let headMethodReq : Request.Request := { getRequest with method := "HEAD" }
  let noBodyCases : List (String × Request.Request × Nat × Array Field) := [
    ("HEAD", headMethodReq, 200, resp200Fields),
    ("204", getRequest, 204, #[statusField 204]),
    ("304", getRequest, 304, #[statusField 304]) ]
  for (label, request, status, fields) in noBodyCases do
    let regular : Array Field := fields.filter (fun field => field.name != ":status".toUTF8)
    match ← runEvents (submitted {} request) [
        (s!"{label} response head emits responseHead",
          .streamData 0 (headersFrameBytes fields) false,
          #[Connection.Action.responseEvent 0 (.responseHead status regular)]),
        (s!"empty DATA on {label} is allowed",
          .streamData 0 (dataFrameBytes ByteArray.empty) false, #[]),
        (s!"FIN completes {label} response",
          .streamFin 0,
          #[Connection.Action.responseEvent 0 .completed,
            Connection.Action.requestComplete 0 .completed]) ] with
    | some _ => ok := (← pass s!"{label} empty DATA response sequence passes") && ok
    | none => ok := false
    match Connection.step (submitted {} request) (.streamData 0 (headersFrameBytes fields) false) with
    | .ok (afterHead, _) =>
      ok := (← checkConnError s!"nonempty DATA on {label} response is H3_MESSAGE_ERROR"
        (Connection.step afterHead (.streamData 0 (dataFrameBytes "x".toUTF8) false))
        .h3MessageError) && ok
    | .error error =>
      ok := (← fail s!"nonempty DATA on {label} response is H3_MESSAGE_ERROR"
        s!"local error {error.code.name}") && ok
  let invalidHeads : List (String × Array Field) := [
    ("missing :status", #[mkField "content-type" "x"]),
    ("uppercase response field name", #[statusField 200, mkField "Bad" "x"]),
    ("invalid :status value", #[mkField ":status" "99"]) ]
  for (label, fields) in invalidHeads do
    ok := (← checkConnError s!"invalid response head ({label}) is H3_MESSAGE_ERROR"
      (Connection.step (submitted {}) (.streamData 0 (headersFrameBytes fields) false))
      .h3MessageError) && ok
  match ← runEvents (submitted {}) [
      ("response head before invalid-trailers control",
        .streamData 0 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]) ] with
  | some afterHead =>
    ok := (← checkConnError "invalid trailers carrying a pseudo-header is H3_MESSAGE_ERROR"
      (Connection.step afterHead (.streamData 0 (headersFrameBytes #[statusField 200]) false))
      .h3MessageError) && ok
  | none => ok := false
  ok := (← checkConnError "malformed QPACK field-section prefix in response is QPACK_DECOMPRESSION_FAILED"
    (Connection.step (submitted {}) (.streamData 0 (rawFrame 0x01 (octets [0x00])) false))
    .qpackDecompressionFailed) && ok
  let partialHeader := typeBytes 0x01 ++ typeBytes 2 ++ octets [0x00]
  ok := (← checkConnError "response request stream ending mid-frame is H3_FRAME_ERROR"
    (Connection.step (submitted {}) (.streamData 0 partialHeader true))
    .h3FrameError) && ok
  let two := twoRequests {}
  match ← runEvents two [
      ("interleaved stream 0 head",
        .streamData 0 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]),
      ("interleaved stream 4 head",
        .streamData 4 (headersFrameBytes #[statusField 201, mkField "x-b" "b"]) false,
        #[Connection.Action.responseEvent 4 (.responseHead 201 #[mkField "x-b" "b"])]),
      ("interleaved stream 0 data",
        .streamData 0 (dataFrameBytes "a".toUTF8) false,
        #[Connection.Action.responseEvent 0 (.data "a".toUTF8)]),
      ("interleaved stream 4 data",
        .streamData 4 (dataFrameBytes "b".toUTF8) false,
        #[Connection.Action.responseEvent 4 (.data "b".toUTF8)]),
      ("interleaved stream 0 completes",
        .streamFin 0,
        #[Connection.Action.responseEvent 0 .completed,
          Connection.Action.requestComplete 0 .completed]) ] with
  | some afterZero =>
    let mut inner := true
    inner := (← checkTrue "interleaving leaves sibling request 4 active"
      (afterZero.activeStreamIds == #[4] && (afterZero.request? 4).isSome)
      s!"state={reprStr afterZero}") && inner
    match Connection.step afterZero (.streamFin 4) with
    | .ok (final, actions) =>
      inner := (← checkActions "interleaved stream 4 completes independently" actions
        #[Connection.Action.responseEvent 4 .completed,
          Connection.Action.requestComplete 4 .completed]) && inner
      inner := (← checkTrue "interleaved completion removes all requests"
        final.activeStreamIds.isEmpty s!"state={reprStr final}") && inner
    | .error error =>
      inner := (← fail "interleaved stream 4 completes independently" s!"local error {error.code.name}") && inner
    ok := inner && ok
  | none => ok := false
  pure ok

/-! ## H3N1: incremental framing and dynamic QPACK blocked responses -/

def dynamicAuthorityPathState : Connection.State :=
  let s0 := peerEncoderTypeState {}
  let ins := encSetCapacity 220
    ++ encInsertNameRef true 0 "www.example.com"
    ++ encInsertNameRef true 1 "/sample/path"
  match Connection.step s0 (.streamData 7 ins false) with
  | .ok (next, _) => next
  | .error _ => s0

def checkIncrementalAndDynamicQpack : IO Bool := do
  let mut ok := true
  let base := submitted {}
  let headFrame := headersFrameBytes resp200Fields
  let bigData := repeatByte 100 (0x62 : UInt8)
  let dataFrame := dataFrameBytes bigData
  -- Split a response HEADERS frame byte by byte.
  match Connection.step base (.streamData 0 ByteArray.empty false) with
  | .ok (initial, _) =>
    let mut state := initial
    let mut earlyActions := false
    let mut lastActions : Array Connection.Action := #[]
    let mut failed := false
    for i in [:headFrame.size] do
      match Connection.step state (.streamData 0 (headFrame.extract i (i + 1)) false) with
      | .ok (next, actions) =>
        if i + 1 < headFrame.size && !actions.isEmpty then earlyActions := true
        state := next
        lastActions := actions
      | .error _ => failed := true
    let expected := #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]
    ok := (← checkTrue "response HEADERS frame split across chunks reassembles once complete"
      (!failed && !earlyActions && lastActions == expected)
      s!"failed={failed}, early={earlyActions}, last={reprStr lastActions}") && ok
    -- Split a longer DATA frame (multi-byte length prefix) byte by byte.
    let mut earlyData := false
    let mut lastData : Array Connection.Action := #[]
    for i in [:dataFrame.size] do
      match Connection.step state (.streamData 0 (dataFrame.extract i (i + 1)) false) with
      | .ok (next, actions) =>
        if i + 1 < dataFrame.size && !actions.isEmpty then earlyData := true
        state := next
        lastData := actions
      | .error _ => failed := true
    ok := (← checkTrue "response DATA frame with multi-byte length split across chunks reassembles"
      (!failed && !earlyData && lastData == #[Connection.Action.responseEvent 0 (.data bigData)])
      s!"failed={failed}, early={earlyData}, last={reprStr lastData}") && ok
  | .error error =>
    ok := (← fail "response HEADERS frame split across chunks reassembles once complete"
      s!"local error {error.code.name}") && ok
  ok := (← checkConnError "request stream ending in the middle of a frame is H3_FRAME_ERROR"
    (Connection.step base (.streamData 0 (headFrame.extract 0 2) true)) .h3FrameError) && ok
  -- Peer control SETTINGS frame split byte by byte after a separate type byte.
  let settingsBytes := settingsFrameBytes #[{ id := .qpackMaxTableCapacity, value := 123 }]
  match Connection.step (started {}) (.streamData 3 (octets [0x00]) false) with
  | .ok (controlReady, _) =>
    let mut state := controlReady
    let mut earlyReceived := false
    let mut failed := false
    for i in [:settingsBytes.size] do
      match Connection.step state (.streamData 3 (settingsBytes.extract i (i + 1)) false) with
      | .ok (next, _) =>
        if i + 1 < settingsBytes.size && next.peerSettingsReceived then earlyReceived := true
        state := next
      | .error _ => failed := true
    ok := (← checkTrue "peer control SETTINGS frame split across chunks reassembles once complete"
      (!failed && !earlyReceived && state.peerSettingsReceived
        && state.peerQpackMaxTableCapacity == 123)
      s!"failed={failed}, early={earlyReceived}, state={reprStr state}") && ok
  | .error error =>
    ok := (← fail "peer control SETTINGS frame split across chunks reassembles once complete"
      s!"local error {error.code.name}") && ok
  -- Decision-record blocked response: response field section 03 81 10 11 ahead of inserts.
  let decisionSection := octets [0x03, 0x81, 0x10, 0x11]
  let encType := peerEncoderTypeState {}
  match Connection.step (submitMany encType [getRequest, getRequest])
      (.streamData 4 (rawFrame 0x01 decisionSection) false) with
  | .ok (blocked, actions) =>
    let blockedOk := actions.isEmpty
      && (match blocked.request? 4 with
          | some request => request.blockedKind == some .head && request.deferredFrames.isEmpty
          | none => false)
    ok := (← checkTrue "blocked response field section 03 81 10 11 is stored without responseEvent"
      blockedOk s!"state={reprStr blocked}, actions={reprStr actions}") && ok
    match Connection.step blocked (.streamData 4 (dataFrameBytes "hello".toUTF8) false) with
    | .ok (deferred, dactions) =>
      let deferredOk := dactions.isEmpty
        && (match deferred.request? 4 with
            | some request => request.deferredFrames.size == 1
            | none => false)
      ok := (← checkTrue "DATA after a blocked response head is deferred with no actions"
        deferredOk s!"state={reprStr deferred}, actions={reprStr dactions}") && ok
      let ins := encSetCapacity 220
        ++ encInsertNoName ":status" "200"
        ++ encInsertNoName "x-test" "ok"
      match Connection.step deferred (.streamData 7 ins false) with
      | .ok (resolved, ractions) =>
        let expectedPrefix : Array Connection.Action := #[
          Connection.Action.responseEvent 4 (.responseHead 200 #[mkField "x-test" "ok"]),
          Connection.Action.responseEvent 4 (.data "hello".toUTF8) ]
        let decoderWrite := match findWriteOn ractions 10 with
          | some (bytes, fin) =>
            match Qpack.Encoder.decodeDecoderInstructions bytes 0 with
            | .ok instructions =>
              !fin
                && instructions.any (fun instruction => instruction == .sectionAcknowledgment 4)
                && instructions.any (fun instruction => instruction == .insertCountIncrement 2)
            | .error _ => false
          | none => false
        let openOk := !resolved.closed
          && resolved.activeStreamIds == #[0, 4]
          && (resolved.request? 0).isSome
        ok := (← checkTrue "decision-record blocked response resolves to responseHead, data and decoder-stream instructions"
          (ractions.size >= 2 && (ractions.extract 0 2) == expectedPrefix
            && decoderWrite && openOk)
          s!"actions={reprStr ractions}, state={reprStr resolved}") && ok
      | .error error =>
        ok := (← fail "decision-record blocked response resolves to responseHead, data and decoder-stream instructions"
          s!"local error {error.code.name}: {error.detail}") && ok
    | .error error =>
      ok := (← fail "DATA after a blocked response head is deferred with no actions" s!"local error {error.code.name}") && ok
  | .error error =>
    ok := (← fail "blocked response field section 03 81 10 11 is stored without responseEvent"
      s!"local error {error.code.name}: {error.detail}") && ok
  -- Valid blocked-response control using the same section bytes with response-valid inserted fields.
  let validEncType := peerEncoderTypeState {}
  match Connection.step (submitMany validEncType [getRequest, getRequest])
      (.streamData 4 (rawFrame 0x01 decisionSection) false) with
  | .ok (blocked, actions) =>
    let mut inner := true
    inner := (← checkTrue "valid blocked response head is stored without responseEvent"
      (actions.isEmpty && (match blocked.request? 4 with
        | some request => request.blockedKind == some .head
        | none => false)) s!"state={reprStr blocked}, actions={reprStr actions}") && inner
    match Connection.step blocked (.streamData 4 (dataFrameBytes "hello".toUTF8) false) with
    | .ok (deferred, dactions) =>
      inner := (← checkTrue "valid blocked response DATA is deferred"
        dactions.isEmpty s!"actions={reprStr dactions}") && inner
      let ins := encSetCapacity 220
        ++ encInsertNoName ":status" "200"
        ++ encInsertNoName "x-test" "ok"
      match Connection.step deferred (.streamData 7 ins false) with
      | .ok (resolved, ractions) =>
        let expectedPrefix : Array Connection.Action := #[
          Connection.Action.responseEvent 4 (.responseHead 200 #[mkField "x-test" "ok"]),
          Connection.Action.responseEvent 4 (.data "hello".toUTF8) ]
        let decoderWrite := match findWriteOn ractions 10 with
          | some (bytes, fin) =>
            match Qpack.Encoder.decodeDecoderInstructions bytes 0 with
            | .ok instructions =>
              !fin
                && instructions.any (fun instruction => instruction == .sectionAcknowledgment 4)
                && instructions.any (fun instruction => instruction == .insertCountIncrement 2)
            | .error _ => false
          | none => false
        inner := (← checkTrue "valid blocked response resolves head then deferred DATA with decoder instructions"
          (ractions.size >= 2
            && (ractions.extract 0 2) == expectedPrefix && decoderWrite)
          s!"actions={reprStr ractions}") && inner
        inner := (← checkTrue "resolved blocked request remains open for FIN"
          (!resolved.closed && (resolved.request? 4).isSome) s!"state={reprStr resolved}") && inner
        match Connection.step resolved (.streamFin 4) with
        | .ok (final, factions) =>
          inner := (← checkActions "FIN after resolution emits completed and requestComplete"
            factions #[Connection.Action.responseEvent 4 .completed,
              Connection.Action.requestComplete 4 .completed]) && inner
          inner := (← checkTrue "FIN after resolution removes request 4 but keeps sibling 0"
            (final.activeStreamIds == #[0]) s!"state={reprStr final}") && inner
        | .error error =>
          inner := (← fail "FIN after resolution emits completed and requestComplete" s!"local error {error.code.name}: {error.detail}") && inner
      | .error error =>
        inner := (← fail "valid blocked response resolves head then deferred DATA with decoder instructions"
          s!"local error {error.code.name}: {error.detail}") && inner
    | .error error =>
      inner := (← fail "valid blocked response DATA is deferred" s!"local error {error.code.name}: {error.detail}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "valid blocked response head is stored without responseEvent" s!"local error {error.code.name}: {error.detail}") && ok
  -- Blocked-stream limit refusal.
  let zeroBlockedConfig : Connection.Config := { localSettings := { qpackBlockedStreams := 0 } }
  ok := (← checkConnError "blocked response above local blocked-stream limit is QPACK_DECOMPRESSION_FAILED"
    (Connection.step (submitted zeroBlockedConfig)
      (.streamData 0 (rawFrame 0x01 decisionSection) false))
    .qpackDecompressionFailed) && ok
  -- Local maxFieldSectionSize refusal on a response head.
  let smallFieldConfig : Connection.Config := { localSettings := { maxFieldSectionSize := some 10 } }
  let bigResponseFields : Array Field := #[statusField 200, mkField "x-long" "0123456789abcdefghijklmnop"]
  ok := (← checkConnError "response field section above local MAX_FIELD_SECTION_SIZE is H3_EXCESSIVE_LOAD"
    (Connection.step (submitted smallFieldConfig)
      (.streamData 0 (headersFrameBytes bigResponseFields) false))
    .h3ExcessiveLoad) && ok
  -- Invalid dynamic references, Delta Base and encoded insert count.
  let dynBase := submitMany dynamicAuthorityPathState [getRequest]
  let badSections : List (String × ByteArray) := [
    ("invalid post-base reference", octets [0x03, 0x80, 0x11]),
    ("invalid negative Delta Base", octets [0x03, 0x82]),
    ("invalid encoded insert count zero", octets [0x01, 0x00]) ]
  for (label, payload) in badSections do
    ok := (← checkConnError s!"{label} in response field section is QPACK_DECOMPRESSION_FAILED"
      (Connection.step dynBase (.streamData 0 (rawFrame 0x01 payload) false))
      .qpackDecompressionFailed) && ok
  -- Peer QPACK decoder stream validation.
  let decState := peerDecoderTypeState {}
  let ack300 := encSectionAck 300
  ok := (← checkTrue "Section Acknowledgment fixture has a multi-byte stream identifier"
    (ack300.size > 1) s!"bytes=[{hex ack300}]") && ok
  match Connection.step decState (.streamData 11 (ack300.extract 0 1) false) with
  | .ok (partialStream, actions) =>
    let buffered := partialStream.inboundUni.any (fun stream =>
      stream.streamId == 11 && stream.decoderBuffer == ack300.extract 0 1)
    let mut inner := true
    inner := (← checkTrue "partial peer decoder-stream instruction is buffered across chunks"
      (actions.isEmpty && buffered && !partialStream.closed) s!"state={reprStr partialStream}") && inner
    let rest := ack300.extract 1 ack300.size ++ encStreamCancel 4 ++ encInsertIncrement 2
    match Connection.step partialStream (.streamData 11 rest false) with
    | .ok (done, actions2) =>
      let drained := done.inboundUni.any (fun stream =>
        stream.streamId == 11 && stream.decoderBuffer.isEmpty)
      inner := (← checkTrue "valid peer decoder-stream instructions complete across chunks"
        (actions2.isEmpty && drained && !done.closed) s!"state={reprStr done}, actions={reprStr actions2}") && inner
    | .error error =>
      inner := (← fail "valid peer decoder-stream instructions complete across chunks"
        s!"local error {error.code.name}: {error.detail}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "partial peer decoder-stream instruction is buffered across chunks"
      s!"local error {error.code.name}: {error.detail}") && ok
  let decoderErrors : List (String × List Nat) := [
    ("zero Insert Count Increment", [0x00]),
    ("Section Acknowledgment overflow", [0xff] ++ List.replicate 10 0xff),
    ("Stream Cancellation overflow", [0x7f] ++ List.replicate 10 0xff),
    ("Insert Count Increment overflow", [0x3f] ++ List.replicate 10 0xff) ]
  for (label, bytes) in decoderErrors do
    ok := (← checkConnError s!"peer decoder-stream {label} is QPACK_DECODER_STREAM_ERROR"
      (Connection.step decState (.streamData 11 (octets bytes) false))
      .qpackDecoderStreamError) && ok
  pure ok

/-! ## H3N2: cancel and deadline -/

def checkCancelDeadline : IO Bool := do
  let mut ok := true
  let base := twoRequests {}
  ok := (← checkActions "cancel emits reset, STOP_SENDING and requestComplete cancelled"
    (match Connection.step base (.cancel 0) with
      | .ok (_, actions) => actions
      | .error _ => #[])
    #[Connection.Action.resetStream 0 .h3RequestCancelled,
      Connection.Action.stopSending 0 .h3RequestCancelled,
      Connection.Action.requestComplete 0 .cancelled]) && ok
  match Connection.step base (.cancel 0) with
  | .ok (next, actions) =>
    let mut inner := true
    inner := (← checkTrue "cancel removes only the cancelled request and keeps the connection open"
      (next.activeStreamIds == #[4] && (next.request? 0).isNone && !next.closed)
      s!"state={reprStr next}") && inner
    inner := (← checkTrue "cancel on an unknown QPACK stream emits no decoder write"
      (actions.all fun action => match action with | .writeStream 10 _ _ => false | _ => true)
      s!"actions={reprStr actions}") && inner
    match ← runEvents next [
        ("sibling after cancel receives response head",
          .streamData 4 (headersFrameBytes resp200Fields) false,
          #[Connection.Action.responseEvent 4 (.responseHead 200 resp200Regular)]),
        ("sibling after cancel completes",
          .streamFin 4,
          #[Connection.Action.responseEvent 4 .completed,
            Connection.Action.requestComplete 4 .completed]) ] with
    | some final =>
      inner := (← checkTrue "cancel leaves sibling request completing normally"
        final.activeStreamIds.isEmpty s!"state={reprStr final}") && inner
    | none => inner := false
    ok := inner && ok
  | .error error =>
    ok := (← fail "cancel removes only the cancelled request and keeps the connection open"
      s!"local error {error.code.name}: {error.detail}") && ok
  ok := (← checkActions "deadline emits reset, STOP_SENDING and requestComplete deadline"
    (match Connection.step base (.deadline 4) with
      | .ok (_, actions) => actions
      | .error _ => #[])
    #[Connection.Action.resetStream 4 .h3RequestCancelled,
      Connection.Action.stopSending 4 .h3RequestCancelled,
      Connection.Action.requestComplete 4 .deadline]) && ok
  match Connection.step base (.deadline 4) with
  | .ok (next, _) =>
    ok := (← checkTrue "deadline removes only that request and keeps connection open"
      (next.activeStreamIds == #[0] && !next.closed) s!"state={reprStr next}") && ok
  | .error error =>
    ok := (← fail "deadline removes only that request and keeps connection open"
      s!"local error {error.code.name}: {error.detail}") && ok
  -- Known QPACK stream: cancel queues Stream Cancellation on local decoder stream 10.
  match ← runEvents (submitted {}) [
      ("response head marks stream 0 known to QPACK decoder",
        .streamData 0 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]) ] with
  | some known =>
    match Connection.step known (.cancel 0) with
    | .ok (next, actions) =>
      ok := (← checkActions "cancel of a QPACK-known stream emits Stream Cancellation on stream 10"
        actions
        #[Connection.Action.resetStream 0 .h3RequestCancelled,
          Connection.Action.stopSending 0 .h3RequestCancelled,
          Connection.Action.requestComplete 0 .cancelled,
          Connection.Action.writeStream 10 (encStreamCancel 0) false]) && ok
      ok := (← checkTrue "cancel of a QPACK-known stream closes no connection and removes request"
        (!next.closed && next.activeStreamIds.isEmpty) s!"state={reprStr next}") && ok
    | .error error =>
      ok := (← fail "cancel of a QPACK-known stream emits Stream Cancellation on stream 10"
        s!"local error {error.code.name}: {error.detail}") && ok
  | none => ok := false
  match ← runEvents (twoRequests {}) [
      ("response head on stream 4 marks it known to QPACK decoder",
        .streamData 4 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 4 (.responseHead 200 resp200Regular)]) ] with
  | some known4 =>
    match Connection.step known4 (.deadline 4) with
    | .ok (next, actions) =>
      let mut inner := true
      inner := (← checkActions "deadline of a QPACK-known stream emits Stream Cancellation on stream 10"
        actions
        #[Connection.Action.resetStream 4 .h3RequestCancelled,
          Connection.Action.stopSending 4 .h3RequestCancelled,
          Connection.Action.requestComplete 4 .deadline,
          Connection.Action.writeStream 10 (encStreamCancel 4) false]) && inner
      inner := (← checkTrue "deadline of a QPACK-known stream leaves sibling active and open"
        (next.activeStreamIds == #[0] && !next.closed) s!"state={reprStr next}") && inner
      ok := inner && ok
    | .error error =>
      ok := (← fail "deadline of a QPACK-known stream emits Stream Cancellation on stream 10"
        s!"local error {error.code.name}: {error.detail}") && ok
  | none => ok := false
  ok := (← expectOkUnchanged "cancel on an unknown stream is a no-op"
    base (Connection.step base (.cancel 99))) && ok
  ok := (← expectOkUnchanged "deadline on an unknown stream is a no-op"
    base (Connection.step base (.deadline 99))) && ok
  match ← runEvents (submitted {}) [
      ("complete request before terminal cancel control",
        .streamData 0 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]),
      ("FIN completes request before terminal cancel control",
        .streamFin 0,
        #[Connection.Action.responseEvent 0 .completed,
          Connection.Action.requestComplete 0 .completed]) ] with
  | some done =>
    let mut inner := true
    inner := (← expectOkUnchanged "cancel on an already-terminal stream is a no-op"
      done (Connection.step done (.cancel 0))) && inner
    inner := (← expectOkUnchanged "deadline on an already-terminal stream is a no-op"
      done (Connection.step done (.deadline 0))) && inner
    inner := (← checkTrue "cancel/deadline no-op leaves connection open" (!done.closed)
      s!"state={reprStr done}") && inner
    ok := inner && ok
  | none => ok := false
  pure ok

/-! ## H3N2: peer stream terminals and code mapping -/

def checkPeerStreamTerminals : IO Bool := do
  let mut ok := true
  let base := submitted {}
  match Connection.step base (.streamReset 0 0x10c) with
  | .ok (next, actions) =>
    let mut inner := true
    inner := (← checkActions "peer streamReset 0x10c emits streamReset H3_REQUEST_CANCELLED"
      actions #[Connection.Action.requestComplete 0 (.streamReset .h3RequestCancelled)]) && inner
    inner := (← checkTrue "peer streamReset removes only that request and keeps connection open"
      (next.activeStreamIds.isEmpty && !next.closed) s!"state={reprStr next}") && inner
    inner := (← checkOutcomeCode "streamReset outcome h3Code? is the reset code"
      (.streamReset .h3RequestCancelled) (some .h3RequestCancelled)) && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "peer streamReset 0x10c emits streamReset H3_REQUEST_CANCELLED"
      s!"local error {error.code.name}: {error.detail}") && ok
  ok := (← checkActions "peer stopSending 0x105 emits stopSending H3_FRAME_UNEXPECTED"
    (match Connection.step base (.stopSending 0 0x105) with
      | .ok (_, actions) => actions
      | .error _ => #[])
    #[Connection.Action.requestComplete 0 (.stopSending .h3FrameUnexpected)]) && ok
  match Connection.step base (.streamReset 0 0x1ab) with
  | .ok (_, actions) =>
    let mut inner := true
    inner := (← checkActions "peer streamReset unknown code maps to .unknown code"
      actions #[Connection.Action.requestComplete 0 (.streamReset (.unknown 0x1ab))]) && inner
    inner := (← checkCode "Code.ofNat maps unknown 0x1ab to .unknown" (Error.Code.ofNat 0x1ab) (.unknown 0x1ab)) && inner
    inner := (← checkCode "Code.ofNat maps 0x10c to H3_REQUEST_CANCELLED" (Error.Code.ofNat 0x10c) .h3RequestCancelled) && inner
    inner := (← checkCode "Code.ofNat maps 0x105 to H3_FRAME_UNEXPECTED" (Error.Code.ofNat 0x105) .h3FrameUnexpected) && inner
    inner := (← checkOutcomeCode "unknown streamReset outcome h3Code? matches .unknown code"
      (.streamReset (.unknown 0x1ab)) (some (.unknown 0x1ab))) && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "peer streamReset unknown code maps to .unknown code"
      s!"local error {error.code.name}: {error.detail}") && ok
  -- QPACK stream cancellation on reset of a known stream.
  match ← runEvents (submitted {}) [
      ("response head marks stream 0 known before reset",
        .streamData 0 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 0 (.responseHead 200 resp200Regular)]) ] with
  | some known =>
    ok := (← checkActions "peer streamReset of a QPACK-known request emits Stream Cancellation"
      (match Connection.step known (.streamReset 0 0x10c) with
        | .ok (_, actions) => actions
        | .error _ => #[])
      #[Connection.Action.requestComplete 0 (.streamReset .h3RequestCancelled),
        Connection.Action.writeStream 10 (encStreamCancel 0) false]) && ok
  | none => ok := false
  -- Sibling continues after peer reset.
  match Connection.step (twoRequests {}) (.streamReset 0 0x10c) with
  | .ok (next, _) =>
    ok := (← checkTrue "peer streamReset leaves sibling request active and connection open"
      (next.activeStreamIds == #[4] && !next.closed) s!"state={reprStr next}") && ok
  | .error error =>
    ok := (← fail "peer streamReset leaves sibling request active and connection open"
      s!"local error {error.code.name}") && ok
  -- Critical stream resets and STOP_SENDING.
  ok := (← checkConnError "peer reset of peer control stream is H3_CLOSED_CRITICAL_STREAM"
    (Connection.step (peerSettingsState {} #[]) (.streamReset 3 0x100))
    .h3ClosedCriticalStream) && ok
  ok := (← checkConnError "STOP_SENDING on peer control stream is H3_CLOSED_CRITICAL_STREAM"
    (Connection.step (peerSettingsState {} #[]) (.stopSending 3 0x100))
    .h3ClosedCriticalStream) && ok
  ok := (← checkConnError "reset on local control stream 2 is H3_CLOSED_CRITICAL_STREAM"
    (Connection.step (started {}) (.streamReset 2 0x100)) .h3ClosedCriticalStream) && ok
  ok := (← checkConnError "STOP_SENDING on local QPACK encoder stream 6 is H3_CLOSED_CRITICAL_STREAM"
    (Connection.step (started {}) (.stopSending 6 0x100)) .h3ClosedCriticalStream) && ok
  ok := (← checkConnError "reset on peer QPACK encoder stream 7 is H3_CLOSED_CRITICAL_STREAM"
    (Connection.step encoderStreamState (.streamReset 7 0x100)) .h3ClosedCriticalStream) && ok
  -- Unknown/unopened request streams are no-ops.
  let startedBase := started {}
  ok := (← expectOkUnchanged "reset on an unknown request stream is a no-op"
    startedBase (Connection.step startedBase (.streamReset 0 0x100))) && ok
  ok := (← expectOkUnchanged "STOP_SENDING on an unknown request stream is a no-op"
    startedBase (Connection.step startedBase (.stopSending 0 0x100))) && ok
  ok := (← expectOkUnchanged "reset on an unopened request stream 8 is a no-op"
    base (Connection.step base (.streamReset 8 0x100))) && ok
  -- Ignored peer unidirectional stream reset/STOP_SENDING do not error.
  match Connection.step startedBase (.streamData 15 (typeBytes 0x21) false) with
  | .ok (ignored, _) =>
    let mut inner := true
    match Connection.step ignored (.streamReset 15 0x100) with
    | .ok (next, actions) =>
      inner := (← checkTrue "reset on an ignored peer stream does not error"
        (actions.isEmpty && !next.closed) s!"state={reprStr next}, actions={reprStr actions}") && inner
    | .error error =>
      inner := (← fail "reset on an ignored peer stream does not error" s!"local error {error.code.name}") && inner
    match Connection.step ignored (.stopSending 15 0x101) with
    | .ok (next, actions) =>
      inner := (← checkTrue "STOP_SENDING on an ignored peer stream does not error"
        (actions.isEmpty && !next.closed) s!"state={reprStr next}, actions={reprStr actions}") && inner
    | .error error =>
      inner := (← fail "STOP_SENDING on an ignored peer stream does not error" s!"local error {error.code.name}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "ignored peer stream setup for reset/STOP_SENDING" s!"local error {error.code.name}") && ok
  pure ok

/-! ## H3N2: GOAWAY scoping and regression -/

def checkGoAway : IO Bool := do
  let mut ok := true
  let threeBase := submitMany (peerSettingsState {} #[]) [getRequest, getRequest, getRequest]
  match ← runEvents threeBase [
      ("response head on stream 4 before GOAWAY",
        .streamData 4 (headersFrameBytes resp200Fields) false,
        #[Connection.Action.responseEvent 4 (.responseHead 200 resp200Regular)]) ] with
  | some ready =>
    match Connection.step ready (.streamData 3 (goAwayBytes 0) false) with
    | .ok (next, actions) =>
      let expected := #[
        Connection.Action.requestComplete 4 (.goAwayUnprocessed 0),
        Connection.Action.requestComplete 8 (.goAwayUnprocessed 0),
        Connection.Action.writeStream 10 (encStreamCancel 4) false ]
      let mut inner := true
      inner := (← checkActions "GOAWAY 0 ends requests above 0 and cancels their QPACK streams"
        actions expected) && inner
      inner := (← checkTrue "GOAWAY 0 leaves request 0 active and connection open"
        (next.activeStreamIds == #[0] && next.peerGoAwayId == some 0 && !next.closed)
        s!"state={reprStr next}") && inner
      inner := (← checkOutcomeCode "goAwayUnprocessed h3Code? is H3_REQUEST_REJECTED"
        (.goAwayUnprocessed 0) (some .h3RequestRejected)) && inner
      ok := inner && ok
    | .error error =>
      ok := (← fail "GOAWAY 0 ends requests above 0 and cancels their QPACK streams"
        s!"local error {error.code.name}: {error.detail}") && ok
  | none => ok := false
  let twoBase := submitMany (peerSettingsState {} #[]) [getRequest, getRequest]
  ok := (← checkActions "GOAWAY 0 without QPACK-known streams emits only requestComplete"
    (match Connection.step twoBase (.streamData 3 (goAwayBytes 0) false) with
      | .ok (_, actions) => actions
      | .error _ => #[])
    #[Connection.Action.requestComplete 4 (.goAwayUnprocessed 0)]) && ok
  let threeBase2 := submitMany (peerSettingsState {} #[]) [getRequest, getRequest, getRequest]
  let lowerSteps : List (String × Connection.Event × Array Connection.Action) := [
    ("first GOAWAY 4 ends request 8 as unprocessed",
      .streamData 3 (goAwayBytes 4) false,
      #[Connection.Action.requestComplete 8 (.goAwayUnprocessed 4)]),
    ("later lower GOAWAY 0 ends newly uncovered request 4",
      .streamData 3 (goAwayBytes 0) false,
      #[Connection.Action.requestComplete 4 (.goAwayUnprocessed 0)]) ]
  match ← runEvents threeBase2 lowerSteps with
  | some final =>
    ok := (← checkTrue "lower GOAWAY sequence leaves request 0 active with last id 0"
      (final.activeStreamIds == #[0] && final.peerGoAwayId == some 0 && !final.closed)
      s!"state={reprStr final}") && ok
  | none => ok := false
  match Connection.step twoBase (.streamData 3 (goAwayBytes 0) false) with
  | .ok (afterGoAway, _) =>
    ok := (← checkConnError "increasing GOAWAY identifier is H3_ID_ERROR"
      (Connection.step afterGoAway (.streamData 3 (goAwayBytes 4) false)) .h3IdError) && ok
  | .error error =>
    ok := (← fail "increasing GOAWAY identifier is H3_ID_ERROR" s!"local error {error.code.name}") && ok
  let badGoAway := rawFrame 0x07 (typeBytes 2)
  ok := (← checkConnError "GOAWAY identifier not a multiple of four is H3_ID_ERROR"
    (Connection.step (peerSettingsState {} #[]) (.streamData 3 badGoAway false))
    .h3IdError) && ok
  match ← runEvents threeBase [
      ("GOAWAY 0 before submit-above-last control",
        .streamData 3 (goAwayBytes 0) false,
        #[Connection.Action.requestComplete 4 (.goAwayUnprocessed 0),
          Connection.Action.requestComplete 8 (.goAwayUnprocessed 0)]) ] with
  | some gated =>
    let mut inner := true
    inner := (← checkLocalError "submit above last GOAWAY identifier is local H3_REQUEST_REJECTED"
      (Connection.step gated (.submit getRequest)) .h3RequestRejected) && inner
    inner := (← checkTrue "refused submit above GOAWAY leaves state and nextBidi unchanged"
      (gated.nextBidi == 12 && gated.activeStreamIds == #[0])
      s!"state={reprStr gated}") && inner
    ok := inner && ok
  | none => ok := false
  let oneBase := submitMany (peerSettingsState {} #[]) [getRequest]
  match Connection.step oneBase (.streamData 3 (goAwayBytes 4) false) with
  | .ok (afterFour, _) =>
    let mut inner := true
    inner := (← checkTrue "GOAWAY 4 leaves request 0 and nextBidi 4"
      (afterFour.activeStreamIds == #[0] && afterFour.nextBidi == 4
        && afterFour.peerGoAwayId == some 4) s!"state={reprStr afterFour}") && inner
    match Connection.step afterFour (.submit getRequest) with
    | .ok (next, actions) =>
      let expected := #[
        Connection.Action.openBidiStream 4,
        Connection.Action.writeStream 4 (headersFrameBytes (Request.toFields getRequest)) true ]
      inner := (← checkActions "submit at the last GOAWAY identifier continues normally"
        actions expected) && inner
      inner := (← checkTrue "submit at the last GOAWAY identifier advances active streams"
        (next.activeStreamIds == #[0, 4] && next.nextBidi == 8) s!"state={reprStr next}") && inner
    | .error error =>
      inner := (← fail "submit at the last GOAWAY identifier continues normally"
        s!"local error {error.code.name}: {error.detail}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "GOAWAY 4 leaves request 0 and nextBidi 4" s!"local error {error.code.name}") && ok
  ok := (← checkConnError "GOAWAY before SETTINGS on peer control stream is H3_MISSING_SETTINGS"
    (Connection.step (started {}) (.streamData 3 (octets [0x00] ++ goAwayBytes 0) false))
    .h3MissingSettings) && ok
  pure ok

/-! ## H3N2: connection failure, close, failAll and outcome codes -/

def checkConnectionFailure : IO Bool := do
  let mut ok := true
  let base := submitMany (peerSettingsState {} #[]) [getRequest, getRequest]
  let errGeneral : Error.ProtocolError := { code := .h3GeneralProtocolError, detail := "boom" }
  match Connection.step base (.connectionError .h3GeneralProtocolError "boom") with
  | .ok (next, actions) =>
    let expected := #[
      Connection.Action.closeConnection .h3GeneralProtocolError "boom",
      Connection.Action.requestComplete 0 (.connectionClosed errGeneral),
      Connection.Action.requestComplete 4 (.connectionClosed errGeneral) ]
    let mut inner := true
    inner := (← checkActions "connectionError emits closeConnection then terminals in allocation order"
      actions expected) && inner
    inner := (← checkTrue "connectionError closes state and clears active tables"
      (next.closed && next.connectionError == some errGeneral
        && next.requests.isEmpty && next.inboundUni.isEmpty) s!"state={reprStr next}") && inner
    -- Later events on the closed state are no-ops.
    let lateEvents : List Connection.Event := [
      .start, .submit getRequest, .sendBody 0 (octets [0x61]) false, .streamOpened 3,
      .streamData 0 (octets [0x00]) false, .streamFin 0, .streamReset 0 0,
      .stopSending 0 0, .cancel 0, .deadline 0,
      .connectionError .h3InternalError "late", .transportClosed .h3InternalError "late", .close ]
    for event in lateEvents do
      inner := (← expectOkUnchanged s!"closed state ignores later event {reprStr event}"
        next (Connection.step next event)) && inner
    -- failAll matches the closed-state transition.
    let (failed, failActions) := Connection.failAll base errGeneral
    inner := (← checkActions "failAll emits one terminal per active request in allocation order"
      failActions #[Connection.Action.requestComplete 0 (.connectionClosed errGeneral),
        Connection.Action.requestComplete 4 (.connectionClosed errGeneral)]) && inner
    inner := (← checkStateEq "failAll state equals connectionError closed state" failed next) && inner
    let (_, secondActions) := Connection.failAll failed errGeneral
    inner := (← checkTrue "failAll on an already closed state emits no terminals"
      secondActions.isEmpty s!"actions={reprStr secondActions}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "connectionError emits closeConnection then terminals in allocation order"
      s!"local error {error.code.name}: {error.detail}") && ok
  let errTransport : Error.ProtocolError := { code := .h3NoError, detail := "transport lost" }
  match Connection.step base (.transportClosed .h3NoError "transport lost") with
  | .ok (next, actions) =>
    let mut inner := true
    inner := (← checkActions "transportClosed fails all without closeConnection"
      actions #[Connection.Action.requestComplete 0 (.connectionClosed errTransport),
        Connection.Action.requestComplete 4 (.connectionClosed errTransport)]) && inner
    inner := (← checkTrue "transportClosed closes state with the supplied error"
      (next.closed && next.connectionError == some errTransport && next.requests.isEmpty)
      s!"state={reprStr next}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "transportClosed fails all without closeConnection"
      s!"local error {error.code.name}: {error.detail}") && ok
  match Connection.step base .close with
  | .ok (next, actions) =>
    let mut inner := true
    match actionAt? actions 0 with
    | some (.closeConnection code detail) =>
      let errClose : Error.ProtocolError := { code := code, detail := detail }
      inner := (← checkCode "close emits closeConnection H3_NO_ERROR" code .h3NoError) && inner
      inner := (← checkActions "close emits connectionClosed H3_NO_ERROR terminals in allocation order"
        (actions.extract 1 actions.size)
        #[Connection.Action.requestComplete 0 (.connectionClosed errClose),
          Connection.Action.requestComplete 4 (.connectionClosed errClose)]) && inner
      inner := (← checkTrue "close closes state with H3_NO_ERROR and clears active tables"
        (next.closed && next.connectionError == some errClose && next.requests.isEmpty)
        s!"state={reprStr next}") && inner
    | _ =>
      inner := (← fail "close emits closeConnection H3_NO_ERROR" s!"actions={reprStr actions}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "close emits closeConnection H3_NO_ERROR" s!"local error {error.code.name}") && ok
  -- Peer protocol error with active requests: closeConnection plus exactly one terminal per request.
  let two := twoRequests {}
  match Connection.step two (.streamData 0 (dataFrameBytes "x".toUTF8) false) with
  | .ok (next, actions) =>
    let mut inner := true
    match actionAt? actions 0 with
    | some (.closeConnection code detail) =>
      let err := { code := code, detail := detail }
      inner := (← checkCode "peer protocol violation emits closeConnection with H3_MESSAGE_ERROR"
        code .h3MessageError) && inner
      inner := (← checkActions "peer protocol violation emits one terminal per active request"
        (actions.extract 1 actions.size)
        #[Connection.Action.requestComplete 0 (.connectionClosed err),
          Connection.Action.requestComplete 4 (.connectionClosed err)]) && inner
      inner := (← checkTrue "peer protocol violation clears active request table"
        (next.closed && next.requests.isEmpty) s!"state={reprStr next}") && inner
    | _ =>
      inner := (← fail "peer protocol violation emits closeConnection with H3_MESSAGE_ERROR"
        s!"actions={reprStr actions}") && inner
    ok := inner && ok
  | .error error =>
    ok := (← fail "peer protocol violation emits closeConnection with H3_MESSAGE_ERROR"
      s!"local error {error.code.name}: {error.detail}") && ok
  -- RequestOutcome.h3Code? for every constructor.
  let outcomeCases : List (String × Request.RequestOutcome × Option Error.Code) := [
    ("completed h3Code? is none", .completed, none),
    ("cancelled h3Code? is H3_REQUEST_CANCELLED", .cancelled, some .h3RequestCancelled),
    ("deadline h3Code? is H3_REQUEST_CANCELLED", .deadline, some .h3RequestCancelled),
    ("goAwayUnprocessed h3Code? is H3_REQUEST_REJECTED",
      .goAwayUnprocessed 0, some .h3RequestRejected),
    ("streamReset h3Code? is the reset code",
      .streamReset .h3FrameUnexpected, some .h3FrameUnexpected),
    ("stopSending h3Code? is the stop code",
      .stopSending (.unknown 0x1ab), some (.unknown 0x1ab)),
    ("connectionClosed h3Code? is the connection error code",
      .connectionClosed { code := .h3MessageError, detail := "x" }, some .h3MessageError) ]
  for (label, outcome, expected) in outcomeCases do
    ok := (← checkOutcomeCode label outcome expected) && ok
  ok := (← checkCode "Code.ofNat maps 0 to NO_ERROR" (Error.Code.ofNat 0) .noError) && ok
  ok := (← checkCode "Code.ofNat maps 0x100 to H3_NO_ERROR" (Error.Code.ofNat 0x100) .h3NoError) && ok
  pure ok

end ConnectionContract

open ConnectionContract

def main : IO Unit := do
  let mut ok := true
  ok := (← checkStartAndConfig) && ok
  ok := (← checkPeerSettingsAndControl) && ok
  ok := (← checkPushUnknownStreams) && ok
  ok := (← checkCriticalAndStreams) && ok
  ok := (← checkRequestSubmission) && ok
  ok := (← checkResponseDelivery) && ok
  ok := (← checkIncrementalAndDynamicQpack) && ok
  ok := (← checkCancelDeadline) && ok
  ok := (← checkPeerStreamTerminals) && ok
  ok := (← checkGoAway) && ok
  ok := (← checkConnectionFailure) && ok
  if ok then
    IO.println "ConnectionContract: all assertions passed"
  else
    throw (IO.userError "ConnectionContract: at least one assertion failed")

/-
  Contract: the pure HTTP/2 connection core offers an opt-in non-retaining response mode
  through the public `Http.H2.Multiplexer` state machine, with incremental per-DATA payload
  observations, withheld stream receive credit acknowledged explicitly, and the retaining and
  per-stream scoping controls preserved.

  Actor: a pure Lean caller holding public `Http.H2.Multiplexer` `State`, `Event`, `Action`,
  `Observation`, and `Http.H2.Codec` frame and HPACK values, feeding deterministic in-memory
  events and reading the returned state, actions, observations, terminal results and typed
  errors. No socket, driver, carrier, clock, randomness, filesystem or other external system is
  involved.

  Boundary: the public `Http.H2.Multiplexer` API only — `initialState`, `stepObserved` and
  `step`, the public `State` accessors, the public `Event`/`Observation`/`Action` constructors,
  the public `Codec.Frame`/`Flags`/`Hpack` encoders and `Codec.applicationPayload?`, and the
  public constants `defaultInitialWindowSize`, `maxFramesPerStreamResponse` and
  `Codec.maxStreamId`.

  Given/When/Then per scenario:
  - nonretain-core-no-accumulation: Given a fresh multiplexer state and a non-retaining stream
    with its response head, when 1025 DATA frames are fed and acknowledged one by one and then
    trailing HEADERS end the stream, then each nonempty DATA frame yields exactly one
    `Observation.responseData` with that frame's exact application payload and wire credit, only
    a connection `WINDOW_UPDATE` is emitted before acknowledgement, an acknowledgement emits one
    stream `WINDOW_UPDATE`, and the terminal result has an empty body with the exact trailers.
  - nonretain-core-credit-gating: Given non-retaining streams, when padded, empty and
    padding-only DATA frames, no-op acknowledgements, withheld-window frames and an overflowing
    acknowledgement are driven, then padding is excluded from the observed payload and included
    in credit, empty/padding-only frames restore both windows immediately with no observation, a
    DATA frame beyond the withheld stream window is refused with `.protocol (.flowControl _)`,
    and an overflowing acknowledgement retires only that stream with `RST_STREAM` and a published
    flow-control error.
  - nonretain-core-retaining-control: Given the default retaining `.submit` mode, when the same
    scripted response is driven, then no `responseData` observation is emitted, dual immediate
    window updates restore credit, the terminal result carries the assembled body, and the
    1024-frame response budget still refuses the next DATA frame with
    `.protocol (.tooManyFrames maxFramesPerStreamResponse)`.
  - nonretain-core-scoping-control: Given two non-retaining streams, when one is reset by the
    peer and the other ends with trailers, and when separate streams are cancelled and expired,
    then each terminal event affects only its own stream, retired-stream acknowledgement writes
    nothing, and `step` matches `stepObserved` in state views and actions.

  Why: the non-retaining mode must deliver response DATA incrementally without accumulating a
  body, gate stream credit on consumer acknowledgement while keeping connection credit flowing,
  and preserve the default retaining and per-stream scoping behavior.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/NonRetainingCoreContract.lean
-/
import Http.H2

open Http
open Http.H2
open Http.H2.Multiplexer

namespace H2NonRetainingCoreContract

/-! ## Reporting -/

def reportFail (fails : IO.Ref (Array String)) (detail : String) : IO Unit := do
  let current ← fails.get
  fails.set (current.push detail)

def require (fails : IO.Ref (Array String)) (what : String) (condition : Bool) : IO Unit :=
  if condition then pure () else reportFail fails what

def requireEq {α : Type} [BEq α] [Repr α] (fails : IO.Ref (Array String))
    (what : String) (expected actual : α) : IO Unit :=
  if expected == actual then pure ()
  else reportFail fails s!"{what}: expected {reprStr expected}, got {reprStr actual}"

def stepObservedOk (what : String) (state : State) (event : Event) :
    IO (State × Array Action × Array Observation) := do
  match stepObserved state event with
  | .ok result => pure result
  | .error error =>
    throw (IO.userError s!"{what}: unexpected stepObserved error {reprStr error}")

def stepOk (what : String) (state : State) (event : Event) :
    IO (State × Array Action) := do
  match step state event with
  | .ok result => pure result
  | .error error =>
    throw (IO.userError s!"{what}: unexpected step error {reprStr error}")

/-! ## Diagnostic rendering and structural comparison -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def bytesHex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun byte =>
    [hexDigit (byte.toNat / 16), hexDigit (byte.toNat % 16)])

def bytesEq (a b : ByteArray) : Bool := a.toList == b.toList

def headersEq (a b : Array Http.Header) : Bool :=
  a.toList.map (fun h => (h.name, h.value)) == b.toList.map (fun h => (h.name, h.value))

def headersTag (headers : Array Http.Header) : String :=
  String.intercalate "," (headers.toList.map fun h => s!"{h.name}={h.value}")

def frameTag (frame : Codec.Frame) : String :=
  s!"(type={frame.frameType.toCode.toNat},flags={frame.flags.raw.toNat},"
    ++ s!"stream={frame.streamId.toNat},payload={bytesHex frame.payload})"

def outcomeTag : Except StreamError Result → String
  | .error error => s!"error({reprStr error})"
  | .ok result =>
    let headers := headersTag result.headers
    let trailers := headersTag result.trailers
    s!"ok(status={result.status.code},headers=[{headers}],"
      ++ s!"body={bytesHex result.body},trailers=[{trailers}])"

def actionTag : Action → String
  | .writeFrame frame => s!"write{frameTag frame}"
  | .publish id outcome => s!"publish({id.toNat},{outcomeTag outcome})"

def observationTag : Observation → String
  | .responseHead id response =>
    s!"head({id.toNat},status={response.status.code},version={reprStr response.version},"
      ++ s!"headers=[{headersTag response.headers}])"
  | .responseData id payload credit =>
    s!"data({id.toNat},{bytesHex payload},{credit})"

def actionsTag (actions : Array Action) : String :=
  "[" ++ String.intercalate "; " (actions.toList.map actionTag) ++ "]"

def observationsTag (observations : Array Observation) : String :=
  "[" ++ String.intercalate "; " (observations.toList.map observationTag) ++ "]"

structure StateView where
  closed : Bool
  nextStreamId : Nat
  maxFrameSize : Nat
  maxConcurrent : Option Nat
  active : List Bool
  deriving BEq, Repr

def stateView (ids : List UInt32) (state : State) : StateView :=
  { closed := state.isClosed
    nextStreamId := state.nextClientStreamId
    maxFrameSize := state.maxFrameSize
    maxConcurrent := state.maxConcurrentStreams?
    active := ids.map fun id => state.streamActive id }

def checkNoActions (fails : IO.Ref (Array String)) (what : String)
    (actions : Array Action) : IO Unit :=
  if actions.isEmpty then pure ()
  else reportFail fails s!"{what}: expected no actions, got {actionsTag actions}"

def checkNoObservations (fails : IO.Ref (Array String)) (what : String)
    (observations : Array Observation) : IO Unit :=
  if observations.isEmpty then pure ()
  else reportFail fails
    s!"{what}: expected no observations, got {observationsTag observations}"

def checkWriteFrames (fails : IO.Ref (Array String)) (what : String)
    (expected : Array Codec.Frame) (actions : Array Action) : IO Unit := do
  if actions.size != expected.size then
    let expectedText := String.intercalate "; " (expected.toList.map frameTag)
    reportFail fails
      (s!"{what}: expected {expected.size} writeFrame action(s) [{expectedText}], "
        ++ s!"got {actions.size} action(s) {actionsTag actions}")
  else
    let mut index := 0
    for (action, frame) in actions.toList.zip expected.toList do
      match action with
      | .writeFrame actual =>
        if actual != frame then
          reportFail fails
            (s!"{what}: action {index} frame mismatch: expected {frameTag frame}, "
              ++ s!"got {frameTag actual}")
      | other =>
        reportFail fails
          s!"{what}: action {index} expected writeFrame {frameTag frame}, got {actionTag other}"
      index := index + 1

def checkSingleHead (fails : IO.Ref (Array String)) (what : String)
    (observations : Array Observation) (streamId : UInt32) (statusCode : Nat)
    (expectedHeaders : Array Http.Header) : IO Unit := do
  match observations.toList with
  | [Observation.responseHead id response] => do
    requireEq fails s!"{what}: stream id" streamId id
    requireEq fails s!"{what}: version major" 2 response.version.major
    requireEq fails s!"{what}: status" statusCode response.status.code
    require fails
      (s!"{what}: headers expected [{headersTag expectedHeaders}], "
        ++ s!"got [{headersTag response.headers}]")
      (headersEq expectedHeaders response.headers)
  | _ =>
    reportFail fails
      s!"{what}: expected one responseHead observation, got {observationsTag observations}"

def checkSingleData (fails : IO.Ref (Array String)) (what : String)
    (observations : Array Observation) (streamId : UInt32) (expectedPayload : ByteArray)
    (expectedCredit : Nat) : IO Unit := do
  match observations.toList with
  | [Observation.responseData id payload credit] => do
    requireEq fails s!"{what}: stream id" streamId id
    require fails
      s!"{what}: payload expected {bytesHex expectedPayload}, got {bytesHex payload}"
      (bytesEq expectedPayload payload)
    requireEq fails s!"{what}: credit" expectedCredit credit
  | _ =>
    reportFail fails
      s!"{what}: expected one responseData observation, got {observationsTag observations}"

def checkSinglePublishOk (fails : IO.Ref (Array String)) (what : String)
    (streamId : UInt32) (expected : Result) (actions : Array Action) : IO Unit := do
  match actions.toList with
  | [Action.publish id (.ok result)] => do
    requireEq fails s!"{what}: publish stream id" streamId id
    requireEq fails s!"{what}: status" expected.status result.status
    require fails
      (s!"{what}: headers expected [{headersTag expected.headers}], "
        ++ s!"got [{headersTag result.headers}]")
      (headersEq expected.headers result.headers)
    require fails
      s!"{what}: body expected {bytesHex expected.body}, got {bytesHex result.body}"
      (bytesEq expected.body result.body)
    require fails
      (s!"{what}: trailers expected [{headersTag expected.trailers}], "
        ++ s!"got [{headersTag result.trailers}]")
      (headersEq expected.trailers result.trailers)
  | _ => reportFail fails s!"{what}: expected one publish ok result, got {actionsTag actions}"

def checkPublishMatches (fails : IO.Ref (Array String)) (what : String)
    (streamId : UInt32) (description : String)
    (predicate : Except StreamError Result → Bool) (actions : Array Action) : IO Unit := do
  match actions.toList with
  | [Action.publish id outcome] => do
    requireEq fails s!"{what}: publish stream id" streamId id
    require fails s!"{what}: expected outcome {description}, got {outcomeTag outcome}"
      (predicate outcome)
  | _ => reportFail fails s!"{what}: expected one publish, got {actionsTag actions}"

def checkResetPublish (fails : IO.Ref (Array String)) (what : String)
    (expectedFrame : Codec.Frame) (streamId : UInt32) (description : String)
    (predicate : Except StreamError Result → Bool) (actions : Array Action) : IO Unit := do
  match actions.toList with
  | [Action.writeFrame frame, Action.publish id outcome] => do
    require fails
      s!"{what}: RST_STREAM frame expected {frameTag expectedFrame}, got {frameTag frame}"
      (frame == expectedFrame)
    requireEq fails s!"{what}: publish stream id" streamId id
    require fails s!"{what}: expected outcome {description}, got {outcomeTag outcome}"
      (predicate outcome)
  | _ =>
    reportFail fails
      s!"{what}: expected a RST_STREAM write followed by a publish, got {actionsTag actions}"

/-! ## Public frame and HPACK fixture construction -/

def headerField (name value : String) : Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def encodeBlock (fields : Array Codec.Hpack.HeaderField) : ByteArray :=
  (Codec.Hpack.encodeHeaderList fields Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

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

def requestFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":method" "GET", headerField ":scheme" "https",
    headerField ":authority" "h2.test", headerField ":path" "/nonretaining"]

def requestBlock : ByteArray := encodeBlock requestFields

def okHeadFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":status" "200", headerField "content-type" "text/event-stream"]

def trailerFields : Array Codec.Hpack.HeaderField :=
  #[headerField "usage" "123", headerField "done" "yes"]

/-- Derive the expected regular `Http.Header` values from the same HPACK fields that are
encoded into a fixture HEADERS block, skipping pseudo-header fields. -/
def expectedHeadersFor (fields : Array Codec.Hpack.HeaderField) : IO (Array Http.Header) := do
  let mut headers := #[]
  for field in fields do
    let name ← match String.fromUTF8? field.name with
      | some text => pure text
      | none => throw (IO.userError "fixture header name is not UTF-8")
    if !name.startsWith ":" then
      let value ← match String.fromUTF8? field.value with
        | some text => pure text
        | none => throw (IO.userError "fixture header value is not UTF-8")
      match Http.Header.ofText? name value with
      | .ok header => headers := headers.push header
      | .error error =>
        throw (IO.userError s!"fixture header {name} did not validate: {reprStr error}")
  pure headers

/-- A deterministic 8-octet payload unique per frame index. -/
def payloadFor (k : Nat) : ByteArray :=
  let n := UInt32.ofNat k
  ByteArray.mk #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8,
    (n &&& 0xff).toUInt8, ((n >>> 8) &&& 0xff).toUInt8,
    ((n >>> 16) &&& 0xff).toUInt8, ((n >>> 24) &&& 0xff).toUInt8]

/-! ## Shared setup helpers -/

def submitNonRetaining (what : String) (state : State) : IO State := do
  let (next, _, _) ←
    stepObservedOk what state (.submitNonRetaining requestBlock true ByteArray.empty none)
  pure next

def feedResponseHead (what : String) (state : State) (streamId : UInt32) : IO State := do
  let frame := headersFrame streamId (encodeBlock okHeadFields) false true
  let (next, _, _) ← stepObservedOk what state (.frame frame)
  pure next

def isFlowControl : Except StreamError Result → Bool
  | .error (.protocol (.flowControl _)) => true
  | _ => false

def isReset (code : UInt32) : Except StreamError Result → Bool
  | .error (.protocol (.reset actual)) => actual == code
  | _ => false

/-! ## Row 1 — nonretain-core-no-accumulation -/

def rowNoAccumulation : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let expectedHeadHeaders ← expectedHeadersFor okHeadFields
  let expectedTrailers ← expectedHeadersFor trailerFields
  let state0 := initialState ({} : ServerSettings)

  -- 1. Non-retaining bodyless submission writes one HEADERS frame and activates stream 1.
  let (state1, submitActions, submitObservations) ←
    stepObservedOk "row1 submit" state0
      (.submitNonRetaining requestBlock true ByteArray.empty none)
  checkNoObservations fails "row1 submit observations" submitObservations
  let requestFrame : Codec.Frame :=
    { frameType := .headers
      flags := Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders
      streamId := 1
      payload := requestBlock }
  checkWriteFrames fails "row1 submit actions" #[requestFrame] submitActions
  require fails "row1 submit activates stream 1" (state1.streamActive 1)

  -- 2. Response HEADERS 200 reports the response head observation and no action.
  let headFrame := headersFrame 1 (encodeBlock okHeadFields) false true
  let (state2, headActions, headObservations) ←
    stepObservedOk "row1 response head" state1 (.frame headFrame)
  checkNoActions fails "row1 response head actions" headActions
  checkSingleHead fails "row1 response head observation" headObservations 1 200
    expectedHeadHeaders
  require fails "row1 response head leaves stream 1 active" (state2.streamActive 1)

  -- 3. Feed 1025 DATA frames, each acknowledged, beyond the 1024 retaining frame cap.
  let n := maxFramesPerStreamResponse + 1
  let stop := n + 1
  let mut state := state2
  let mut delivered := ByteArray.empty
  let mut expectedConcatenation := ByteArray.empty
  for k in [1:stop] do
    let payload := payloadFor k
    let (next, actions, observations) ←
      stepObservedOk s!"row1 data frame {k}" state
        (.frame (dataFrame 1 payload false))
    checkSingleData fails s!"row1 data frame {k} observation" observations 1 payload 8
    checkWriteFrames fails s!"row1 data frame {k} actions" #[windowUpdateFrame 0 8] actions
    require fails s!"row1 data frame {k} leaves stream 1 active" (next.streamActive 1)
    let (acked, ackActions, ackObservations) ←
      stepObservedOk s!"row1 ack {k}" next (.ackResponseData 1 8)
    checkWriteFrames fails s!"row1 ack {k} actions" #[windowUpdateFrame 1 8] ackActions
    checkNoObservations fails s!"row1 ack {k} observations" ackObservations
    requireEq fails s!"row1 ack {k} state unchanged otherwise"
      (stateView [1] next) (stateView [1] acked)
    delivered := delivered ++ payload
    expectedConcatenation := expectedConcatenation ++ payloadFor k
    state := acked

  -- 4. Incremental exact delivery: concatenation equals the concatenation of all payloads.
  require fails
    s!"row1 concatenated payload length: expected {expectedConcatenation.size}, got {delivered.size}"
    (delivered.size == expectedConcatenation.size)
  require fails "row1 concatenated payload bytes equal every frame payload in order"
    (bytesEq delivered expectedConcatenation)

  -- 5. Trailing HEADERS retire with an empty body and exact trailers.
  let trailersFrame := headersFrame 1 (encodeBlock trailerFields) true true
  let (final, trailerActions, trailerObservations) ←
    stepObservedOk "row1 trailers" state (.frame trailersFrame)
  checkNoObservations fails "row1 trailers observations" trailerObservations
  let expectedResult : Result :=
    { status := { code := 200 }
      headers := expectedHeadHeaders
      body := ByteArray.empty
      trailers := expectedTrailers }
  checkSinglePublishOk fails "row1 trailers actions" 1 expectedResult trailerActions
  require fails "row1 trailers retire stream 1" (!final.streamActive 1)
  fails.get

/-! ## Row 2 — nonretain-core-credit-gating -/

def rowCreditGating : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)

  -- 2.1 Padded DATA: payload excludes padding, credit includes the wire length.
  let state0 := initialState ({} : ServerSettings)
  let s1 ← submitNonRetaining "row2 padded submit" state0
  let s2 ← feedResponseHead "row2 padded head" s1 1
  let padded := paddedDataFrame 1 "abcd".toUTF8 3 false
  match Codec.applicationPayload? padded with
  | .ok bytes =>
    require fails "row2 padded fixture application payload is abcd"
      (bytesEq bytes "abcd".toUTF8)
  | .error error =>
    reportFail fails s!"row2 padded fixture payload failed: {reprStr error}"
  requireEq fails "row2 padded fixture wire size" 8 padded.payload.size
  let (s3, paddedActions, paddedObservations) ←
    stepObservedOk "row2 padded data" s2 (.frame padded)
  checkSingleData fails "row2 padded observation" paddedObservations 1 "abcd".toUTF8 8
  checkWriteFrames fails "row2 padded actions" #[windowUpdateFrame 0 8] paddedActions
  require fails "row2 padded leaves stream 1 active" (s3.streamActive 1)
  let (s4, paddedAckActions, paddedAckObservations) ←
    stepObservedOk "row2 padded ack" s3 (.ackResponseData 1 8)
  checkWriteFrames fails "row2 padded ack actions" #[windowUpdateFrame 1 8] paddedAckActions
  checkNoObservations fails "row2 padded ack observations" paddedAckObservations

  -- 2.2 Empty and padding-only DATA restore both windows immediately with no observation.
  let (s5, emptyActions, emptyObservations) ←
    stepObservedOk "row2 empty data" s4 (.frame (dataFrame 1 ByteArray.empty false))
  checkNoObservations fails "row2 empty data observations" emptyObservations
  checkNoActions fails "row2 empty data actions" emptyActions
  let paddingOnly := paddedDataFrame 1 ByteArray.empty 5 false
  requireEq fails "row2 padding-only fixture wire size" 6 paddingOnly.payload.size
  let (s6, padOnlyActions, padOnlyObservations) ←
    stepObservedOk "row2 padding-only data" s5 (.frame paddingOnly)
  checkNoObservations fails "row2 padding-only data observations" padOnlyObservations
  checkWriteFrames fails "row2 padding-only data actions"
    #[windowUpdateFrame 1 6, windowUpdateFrame 0 6] padOnlyActions
  require fails "row2 padding-only leaves stream 1 active" (s6.streamActive 1)

  -- 2.3 No-op acknowledgements: zero and an absent stream write no frame.
  let (s7, zeroAckActions, zeroAckObservations) ←
    stepObservedOk "row2 zero ack" s6 (.ackResponseData 1 0)
  checkNoActions fails "row2 zero ack actions" zeroAckActions
  checkNoObservations fails "row2 zero ack observations" zeroAckObservations
  requireEq fails "row2 zero ack state unchanged" (stateView [1] s6) (stateView [1] s7)
  let (_, absentAckActions, absentAckObservations) ←
    stepObservedOk "row2 absent stream ack" s7 (.ackResponseData 3 10)
  checkNoActions fails "row2 absent stream ack actions" absentAckActions
  checkNoObservations fails "row2 absent stream ack observations" absentAckObservations

  -- 2.4 Withheld stream receive window enforcement.
  let w0 := initialState ({} : ServerSettings)
  let w1 ← submitNonRetaining "row2 withheld submit" w0
  let w2 ← feedResponseHead "row2 withheld head" w1 1
  let mut wState := w2
  for i in [0:4] do
    let payload := ByteArray.mk (Array.replicate 16000 ((65 + i).toUInt8))
    let (next, actions, observations) ←
      stepObservedOk s!"row2 withheld frame {i}" wState
        (.frame (dataFrame 1 payload false))
    checkSingleData fails s!"row2 withheld frame {i} observation"
      observations 1 payload 16000
    checkWriteFrames fails s!"row2 withheld frame {i} actions"
      #[windowUpdateFrame 0 16000] actions
    require fails s!"row2 withheld frame {i} leaves stream 1 active" (next.streamActive 1)
    wState := next
  let remainingPayload := ByteArray.mk (Array.replicate 1535 (97 : UInt8))
  let (wAfter, remainingActions, remainingObservations) ←
    stepObservedOk "row2 remaining window 1535" wState
      (.frame (dataFrame 1 remainingPayload false))
  checkSingleData fails "row2 remaining window 1535 observation"
    remainingObservations 1 remainingPayload 1535
  checkWriteFrames fails "row2 remaining window 1535 actions"
    #[windowUpdateFrame 0 1535] remainingActions
  let overPayload := ByteArray.mk (Array.replicate 1600 (98 : UInt8))
  match stepObserved wAfter (.frame (dataFrame 1 overPayload false)) with
  | .error (.protocol (.flowControl _)) => pure ()
  | .error error =>
    reportFail fails
      s!"row2 over-window 1600: expected .protocol (.flowControl _), got {reprStr error}"
  | .ok _ =>
    reportFail fails "row2 over-window 1600: expected .protocol (.flowControl _), got ok"

  -- 2.5 Acknowledgement overflow retires only the affected stream.
  let g0 := initialState ({} : ServerSettings)
  let g1 ← submitNonRetaining "row2 overflow submit 1" g0
  let g2 ← submitNonRetaining "row2 overflow submit 3" g1
  let g3 ← submitNonRetaining "row2 overflow submit 5" g2
  let g4 ← feedResponseHead "row2 overflow head 5" g3 5
  let overflow := Codec.maxStreamId.toNat
  let (g5, overflowActions, overflowObservations) ←
    stepObservedOk "row2 overflow ack" g4 (.ackResponseData 5 overflow)
  checkNoObservations fails "row2 overflow observations" overflowObservations
  checkResetPublish fails "row2 overflow ack" (rstStreamFrame 5 3) 5
    "(.protocol (.flowControl _))" isFlowControl overflowActions
  require fails "row2 overflow retires stream 5" (!g5.streamActive 5)
  require fails "row2 overflow keeps stream 1 active" (g5.streamActive 1)
  require fails "row2 overflow keeps stream 3 active" (g5.streamActive 3)
  require fails "row2 overflow keeps the connection open" (!g5.isClosed)
  fails.get

/-! ## Row 3 — nonretain-core-retaining-control -/

def rowRetainingControl : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let expectedHeadHeaders ← expectedHeadersFor okHeadFields
  let expectedTrailers ← expectedHeadersFor trailerFields

  -- 1. Default retaining submission.
  let state0 := initialState ({} : ServerSettings)
  let (s1, submitActions, submitObservations) ←
    stepObservedOk "row3 submit" state0 (.submit requestBlock true ByteArray.empty none)
  checkNoObservations fails "row3 submit observations" submitObservations
  let requestFrame : Codec.Frame :=
    { frameType := .headers
      flags := Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders
      streamId := 1
      payload := requestBlock }
  checkWriteFrames fails "row3 submit actions" #[requestFrame] submitActions
  require fails "row3 submit activates stream 1" (s1.streamActive 1)

  -- 2. Response HEADERS 200.
  let headFrame := headersFrame 1 (encodeBlock okHeadFields) false true
  let (s2, headActions, headObservations) ←
    stepObservedOk "row3 response head" s1 (.frame headFrame)
  checkNoActions fails "row3 response head actions" headActions
  checkSingleHead fails "row3 response head observation" headObservations 1 200
    expectedHeadHeaders
  require fails "row3 response head leaves stream 1 active" (s2.streamActive 1)

  -- 3. Retaining DATA yields no observation and immediate dual window updates.
  let mut state := s2
  let chunks : List (ByteArray × Nat) :=
    [("ab".toUTF8, 2), ("cd".toUTF8, 2), ("ef".toUTF8, 2)]
  let mut index := 0
  for (chunk, size) in chunks do
    let (next, actions, observations) ←
      stepObservedOk s!"row3 data {index}" state (.frame (dataFrame 1 chunk false))
    checkNoObservations fails s!"row3 data {index} observations" observations
    checkWriteFrames fails s!"row3 data {index} actions"
      #[windowUpdateFrame 1 size, windowUpdateFrame 0 size] actions
    require fails s!"row3 data {index} leaves stream 1 active" (next.streamActive 1)
    state := next
    index := index + 1

  -- 4. Trailing HEADERS retire with the assembled retained body.
  let trailersFrame := headersFrame 1 (encodeBlock trailerFields) true true
  let (final, trailerActions, trailerObservations) ←
    stepObservedOk "row3 trailers" state (.frame trailersFrame)
  checkNoObservations fails "row3 trailers observations" trailerObservations
  let expectedResult : Result :=
    { status := { code := 200 }
      headers := expectedHeadHeaders
      body := "abcdef".toUTF8
      trailers := expectedTrailers }
  checkSinglePublishOk fails "row3 trailers actions" 1 expectedResult trailerActions
  require fails "row3 trailers retire stream 1" (!final.streamActive 1)

  -- 5. Retaining frame budget unchanged: HEADERS consumes 1, 1023 DATA accepted, next refused.
  let b0 := initialState ({} : ServerSettings)
  let (b1, _, _) ←
    stepObservedOk "row3 budget submit" b0 (.submit requestBlock true ByteArray.empty none)
  let b2 ← feedResponseHead "row3 budget head" b1 1
  let mut budgetState := b2
  let one := "x".toUTF8
  for i in [0:1023] do
    let (next, actions, observations) ←
      stepObservedOk s!"row3 budget data {i}" budgetState
        (.frame (dataFrame 1 one false))
    checkNoObservations fails s!"row3 budget data {i} observations" observations
    checkWriteFrames fails s!"row3 budget data {i} actions"
      #[windowUpdateFrame 1 1, windowUpdateFrame 0 1] actions
    require fails s!"row3 budget data {i} leaves stream 1 active" (next.streamActive 1)
    budgetState := next
  match stepObserved budgetState (.frame (dataFrame 1 one false)) with
  | .error (.protocol (.tooManyFrames count)) =>
    requireEq fails "row3 budget refusal frame count" maxFramesPerStreamResponse count
    requireEq fails "row3 maxFramesPerStreamResponse is 1024" 1024 maxFramesPerStreamResponse
  | .error error =>
    reportFail fails
      (s!"row3 budget refusal: expected .protocol (.tooManyFrames {maxFramesPerStreamResponse}), "
        ++ s!"got {reprStr error}")
  | .ok _ =>
    reportFail fails
      s!"row3 budget refusal: expected .protocol (.tooManyFrames {maxFramesPerStreamResponse}), got ok"
  fails.get

/-! ## Row 4 — nonretain-core-scoping-control -/

def rowScopingControl : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let expectedHeadHeaders ← expectedHeadersFor okHeadFields
  let expectedTrailers ← expectedHeadersFor trailerFields

  -- 1. Two non-retaining streams each observe their own exact payload and credit.
  let s0 := initialState ({} : ServerSettings)
  let s1 ← submitNonRetaining "row4 submit 1" s0
  let s3 ← submitNonRetaining "row4 submit 3" s1
  require fails "row4 streams 1 and 3 active after submit"
    (s3.streamActive 1 && s3.streamActive 3)
  let h1 ← feedResponseHead "row4 head 1" s3 1
  let h3 ← feedResponseHead "row4 head 3" h1 3
  let payload1 := "one".toUTF8
  let (d1, actions1, observations1) ←
    stepObservedOk "row4 data 1" h3 (.frame (dataFrame 1 payload1 false))
  checkSingleData fails "row4 data 1 observation" observations1 1 payload1 payload1.size
  checkWriteFrames fails "row4 data 1 actions"
    #[windowUpdateFrame 0 payload1.size] actions1
  require fails "row4 after data 1 both streams active"
    (d1.streamActive 1 && d1.streamActive 3)
  let payload3 := "three".toUTF8
  let (d3, actions3, observations3) ←
    stepObservedOk "row4 data 3" d1 (.frame (dataFrame 3 payload3 false))
  checkSingleData fails "row4 data 3 observation" observations3 3 payload3 payload3.size
  checkWriteFrames fails "row4 data 3 actions"
    #[windowUpdateFrame 0 payload3.size] actions3
  require fails "row4 after data 3 both streams active"
    (d3.streamActive 1 && d3.streamActive 3)

  -- 2. Peer RST_STREAM scopes to stream 1; stream 3 still retires normally.
  let (r1, resetActions, resetObservations) ←
    stepObservedOk "row4 peer reset" d3 (.frame (rstStreamFrame 1 8))
  checkNoObservations fails "row4 peer reset observations" resetObservations
  checkPublishMatches fails "row4 peer reset actions" 1 "(.error (.protocol (.reset 8)))"
    (isReset 8) resetActions
  require fails "row4 peer reset retires stream 1 only"
    (!r1.streamActive 1 && r1.streamActive 3)
  let trailersFrame := headersFrame 3 (encodeBlock trailerFields) true true
  let (r3, trailerActions, trailerObservations) ←
    stepObservedOk "row4 stream 3 trailers" r1 (.frame trailersFrame)
  checkNoObservations fails "row4 stream 3 trailers observations" trailerObservations
  let expectedResult : Result :=
    { status := { code := 200 }
      headers := expectedHeadHeaders
      body := ByteArray.empty
      trailers := expectedTrailers }
  checkSinglePublishOk fails "row4 stream 3 trailers actions" 3 expectedResult trailerActions
  require fails "row4 stream 3 retires normally" (!r3.streamActive 3)
  let (_, retiredAckActions, retiredAckObservations) ←
    stepObservedOk "row4 retired stream ack" r3 (.ackResponseData 1 5)
  checkNoActions fails "row4 retired stream ack actions" retiredAckActions
  checkNoObservations fails "row4 retired stream ack observations" retiredAckObservations

  -- 3. Cancel retires stream 5; deadline retires stream 7, each with RST_STREAM CANCEL.
  let c0 := initialState ({} : ServerSettings)
  let c1 ← submitNonRetaining "row4 cancel submit 1" c0
  let c2 ← submitNonRetaining "row4 cancel submit 3" c1
  let c3 ← submitNonRetaining "row4 cancel submit 5" c2
  let c4 ← feedResponseHead "row4 cancel head 5" c3 5
  let (c5, cancelActions, cancelObservations) ←
    stepObservedOk "row4 cancel" c4 (.cancel 5)
  checkNoObservations fails "row4 cancel observations" cancelObservations
  checkResetPublish fails "row4 cancel actions" (rstStreamFrame 5 8) 5 "(.error .cancelled)"
    (fun outcome => match outcome with | .error .cancelled => true | _ => false)
    cancelActions
  require fails "row4 cancel retires stream 5" (!c5.streamActive 5)

  let e0 := initialState ({} : ServerSettings)
  let e1 ← submitNonRetaining "row4 deadline submit 1" e0
  let e2 ← submitNonRetaining "row4 deadline submit 3" e1
  let e3 ← submitNonRetaining "row4 deadline submit 5" e2
  let e4 ← submitNonRetaining "row4 deadline submit 7" e3
  let e5 ← feedResponseHead "row4 deadline head 7" e4 7
  let (e6, deadlineActions, deadlineObservations) ←
    stepObservedOk "row4 deadline" e5 (.deadline 7)
  checkNoObservations fails "row4 deadline observations" deadlineObservations
  checkResetPublish fails "row4 deadline actions" (rstStreamFrame 7 8) 7 "(.error .deadline)"
    (fun outcome => match outcome with | .error .deadline => true | _ => false)
    deadlineActions
  require fails "row4 deadline retires stream 7" (!e6.streamActive 7)

  -- 4. Equivalence: `step` matches `stepObserved` in state views and actions.
  let events : List Event :=
    [.submitNonRetaining requestBlock true ByteArray.empty none,
     .frame (headersFrame 1 (encodeBlock okHeadFields) false true),
     .frame (dataFrame 1 "xy".toUTF8 false),
     .ackResponseData 1 2,
     .cancel 1]
  let mut observedState := initialState ({} : ServerSettings)
  let mut steppedState := initialState ({} : ServerSettings)
  let mut eventIndex := 0
  for event in events do
    let (observedNext, observedActions, _) ←
      stepObservedOk s!"row4 equivalence observed {eventIndex}" observedState event
    let (steppedNext, steppedActions) ←
      stepOk s!"row4 equivalence step {eventIndex}" steppedState event
    require fails s!"row4 equivalence event {eventIndex} actions match"
      (observedActions.toList.map actionTag == steppedActions.toList.map actionTag)
    requireEq fails s!"row4 equivalence event {eventIndex} state view matches"
      (stateView [1, 3] observedNext) (stateView [1, 3] steppedNext)
    observedState := observedNext
    steppedState := steppedNext
    eventIndex := eventIndex + 1
  fails.get

/-! ## Entry point -/

def runRow (id : String) (row : IO (Array String)) : IO Bool := do
  let failures ←
    try row
    catch error => pure #[s!"harness error: {error}"]
  if failures.isEmpty then
    IO.println s!"PASS {id}"
    pure true
  else
    IO.println s!"FAIL {id}: {String.intercalate "; " failures.toList}"
    pure false

def main : IO Unit := do
  let ok1 ← runRow "nonretain-core-no-accumulation" rowNoAccumulation
  let ok2 ← runRow "nonretain-core-credit-gating" rowCreditGating
  let ok3 ← runRow "nonretain-core-retaining-control" rowRetainingControl
  let ok4 ← runRow "nonretain-core-scoping-control" rowScopingControl
  if ok1 && ok2 && ok3 && ok4 then
    IO.println "NonRetainingCoreContract: all assertions passed"
  else
    throw (IO.userError "NonRetainingCoreContract: at least one assertion failed")

end H2NonRetainingCoreContract

open H2NonRetainingCoreContract

def main : IO Unit := H2NonRetainingCoreContract.main

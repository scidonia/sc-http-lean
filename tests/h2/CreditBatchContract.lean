/-
  Contract: the pure HTTP/2 client core returns response receive credit immediately under the
  default threshold, batches stream and connection credit under a configured threshold with the
  documented flush rule, withholds non-retaining stream credit until acknowledgement, restores
  empty and padding-only stream credit immediately, discards unflushed stream credit on stream
  retirement, and keeps all returned credit bounded by the received wire credit.

  Actor: a pure Lean caller holding public `Http.H2.ReceiveWindowSettings`,
  `Http.H2.Multiplexer` `State`, `Codec` frames and the public event/action/observation
  constructors, feeding deterministic in-memory events and reading the next state, actions and
  observations. No socket, driver, carrier, clock, randomness, filesystem or other external
  system is involved.

  Boundary: the public `Http.H2.Multiplexer` core (`initialState`, `initialStateWith`,
  `stepObserved`, the public `State` accessors and the public event/action/observation
  constructors) and `Http.H2.ReceiveWindowSettings`.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `credit-batch-default-immediate`: threshold 0 emits the base retaining dual immediate
    updates and the base non-retaining connection update plus ack stream update, matching
    `initialState` actions exactly.
  * `credit-batch-retaining-threshold`: retaining DATA batches until the pending credit reaches
    the threshold or the visible window is at most the threshold, then flushes stream then
    connection for the exact pending amount, with returned credit bounded by received credit.
  * `credit-batch-nonretaining-withhold`: non-retaining DATA never emits a stream update before
    acknowledgement, acknowledgements batch stream credit until pending reaches the threshold or
    the visible window is at most the threshold, a frame beyond the withheld stream window is
    refused `.protocol (.flowControl _)`, and an overflowing acknowledgement retires only that
    stream with RST_STREAM code 3 and a published flow-control error.
  * `credit-batch-empty-padding-retire`: empty/padding-only non-retaining DATA restores stream
    credit immediately; END_STREAM, cancel and peer reset discard pending stream credit while
    connection pending credit still flushes under the rule; no stream WINDOW_UPDATE is emitted
    for a retired stream id.

  Why: batching must not restore non-retaining stream credit before consumption, must not lose
  or exceed credit, must keep siblings alive on a stream-scoped overflow, and must preserve the
  default threshold-0 action sequence.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/CreditBatchContract.lean
-/
import Http.H2

open Http
open Http.H2
open Http.H2.Multiplexer

namespace H2CreditBatchContract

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

/-! ## Diagnostics and helpers -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def bytesHex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun byte =>
    [hexDigit (byte.toNat / 16), hexDigit (byte.toNat % 16)])

def bytesEq (a b : ByteArray) : Bool := a.toList == b.toList

def frameTag (frame : Codec.Frame) : String :=
  s!"(type={frame.frameType.toCode.toNat},flags={frame.flags.raw.toNat},"
    ++ s!"stream={frame.streamId.toNat},payload={bytesHex frame.payload})"

def outcomeTag : Except StreamError Result → String
  | .error error => s!"error({reprStr error})"
  | .ok result => s!"ok(status={result.status.code},body={bytesHex result.body})"

def actionTag : Action → String
  | .writeFrame frame => s!"write{frameTag frame}"
  | .publish id outcome => s!"publish({id.toNat},{outcomeTag outcome})"

def observationsTag (observations : Array Observation) : String :=
  "[" ++ String.intercalate "; " (observations.toList.map fun
    | .responseHead id response => s!"head({id.toNat},{response.status.code})"
    | .responseData id payload credit =>
        s!"data({id.toNat},{payload.size},{credit},{bytesHex payload})") ++ "]"

def actionsTag (actions : Array Action) : String :=
  "[" ++ String.intercalate "; " (actions.toList.map actionTag) ++ "]"

def checkNoActions (fails : IO.Ref (Array String)) (what : String)
    (actions : Array Action) : IO Unit :=
  if actions.isEmpty then pure ()
  else reportFail fails s!"{what}: expected no actions, got {actionsTag actions}"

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

def checkSingleData (fails : IO.Ref (Array String)) (what : String)
    (observations : Array Observation) (streamId : UInt32) (expectedPayload : ByteArray)
    (expectedCredit : Nat) : IO Unit := do
  match observations.toList with
  | [Observation.responseData id payload credit] => do
    requireEq fails s!"{what}: stream id" streamId id
    require fails
      (s!"{what}: payload expected {bytesHex expectedPayload} ({expectedPayload.size}), "
        ++ s!"got {bytesHex payload} ({payload.size})")
      (bytesEq expectedPayload payload)
    requireEq fails s!"{what}: credit" expectedCredit credit
  | _ =>
    reportFail fails
      s!"{what}: expected one responseData observation, got {observationsTag observations}"

def checkNoObservations (fails : IO.Ref (Array String)) (what : String)
    (observations : Array Observation) : IO Unit :=
  if observations.isEmpty then pure ()
  else reportFail fails
    s!"{what}: expected no observations, got {observationsTag observations}"

def isFlowControl : Except StreamError Result → Bool
  | .error (.protocol (.flowControl _)) => true
  | _ => false

def rstStreamPayload (code : UInt32) : ByteArray :=
  ByteArray.mk #[(code >>> 24).toUInt8, (code >>> 16).toUInt8,
    (code >>> 8).toUInt8, code.toUInt8]

def hasResetPublish (streamId : UInt32) (code : UInt32)
    (actions : Array Action) : Bool :=
  let expected := rstStreamPayload code
  actions.any fun action => match action with
    | .writeFrame frame =>
      frame.frameType == .rstStream && frame.streamId == streamId && frame.payload == expected
    | .publish id outcome =>
      id == streamId && isFlowControl outcome

def hasWindowUpdateFor (streamId : UInt32) (actions : Array Action) : Bool :=
  actions.any fun action => match action with
    | .writeFrame frame =>
      frame.frameType == .windowUpdate && frame.streamId == streamId
    | _ => false

def windowUpdateIncrementTotal (streamId : Option UInt32) (actions : Array Action) : Nat :=
  actions.foldl (fun total action => match action with
    | .writeFrame frame =>
      if frame.frameType == .windowUpdate
          && (match streamId with | none => true | some id => frame.streamId == id)
          && frame.payload.size == 4 then
        total + (readUInt32 frame.payload 0).toNat
      else total
    | _ => total) 0

def checkStreamCreditBound (fails : IO.Ref (Array String)) (what : String)
    (received returned : Nat) : IO Unit :=
  if returned <= received then pure ()
  else reportFail fails
    s!"{what}: returned stream credit {returned} exceeds received wire credit {received}"

/-! ## Public frame and fixture construction -/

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
    headerField ":authority" "h2.test", headerField ":path" "/credit-batch"]

def requestBlock : ByteArray := encodeBlock requestFields

def okHeadFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":status" "200", headerField "content-type" "application/octet-stream"]

def headBlock : ByteArray := encodeBlock okHeadFields

def trailerFields : Array Codec.Hpack.HeaderField :=
  #[headerField "done" "yes"]

def settings (streamWindow connectionWindow threshold : Nat) : ReceiveWindowSettings :=
  { initialStreamWindowSize := streamWindow
    connectionReceiveWindow := connectionWindow
    windowUpdateThreshold := threshold }

def serverDefault : ServerSettings := {}

def submit (what : String) (nonRetaining : Bool) (state : State) : IO State := do
  let event :=
    if nonRetaining then
      Event.submitNonRetaining requestBlock true ByteArray.empty none
    else Event.submit requestBlock true ByteArray.empty none
  let (next, _, _) ← stepObservedOk what state event
  pure next

def feedHead (what : String) (state : State) (streamId : UInt32) : IO State := do
  let (next, _, _) ←
    stepObservedOk what state (.frame (headersFrame streamId headBlock false true))
  pure next

def filler (size : Nat) (byte : UInt8) : ByteArray :=
  ByteArray.mk (Array.replicate size byte)

/-! ## Row 1 — credit-batch-default-immediate -/

def rowDefaultImmediate : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let base0 := initialState serverDefault
  let tuned0 := initialStateWith defaultReceiveWindowSettings serverDefault

  -- Retaining DATA under threshold 0 emits stream then connection update and no observation.
  let base1 ← submit "default base submit" false base0
  let tuned1 ← submit "default tuned submit" false tuned0
  let base2 ← feedHead "default base head" base1 1
  let tuned2 ← feedHead "default tuned head" tuned1 1
  let payload := "abcdef".toUTF8
  let (base3, baseActions, baseObs) ←
    stepObservedOk "default base data" base2 (.frame (dataFrame 1 payload false))
  let (tuned3, tunedActions, tunedObs) ←
    stepObservedOk "default tuned data" tuned2 (.frame (dataFrame 1 payload false))
  checkWriteFrames fails "default immediate: retaining DATA emits stream then connection"
    #[windowUpdateFrame 1 payload.size, windowUpdateFrame 0 payload.size] tunedActions
  checkNoObservations fails "default immediate: retaining DATA has no observation" tunedObs
  require fails "default immediate: retaining actions match initialState"
    (baseActions.toList.map actionTag == tunedActions.toList.map actionTag)
  require fails "default immediate: retaining observations match initialState"
    (baseObs.size == tunedObs.size)
  require fails "default immediate: threshold 0 restores stream credit immediately"
    (windowUpdateIncrementTotal (some 1) tunedActions == payload.size)
  require fails "default immediate: threshold 0 restores connection credit immediately"
    (windowUpdateIncrementTotal (some 0) tunedActions == payload.size)

  -- Non-retaining DATA returns only connection credit and an observation; the ack returns the
  -- exact stream credit.
  let baseN1 ← submit "default base nr submit" true base0
  let tunedN1 ← submit "default tuned nr submit" true tuned0
  let baseN2 ← feedHead "default base nr head" baseN1 1
  let tunedN2 ← feedHead "default tuned nr head" tunedN1 1
  let nrPayload := "xyz".toUTF8
  let (baseN3, baseNRActions, baseNRObs) ←
    stepObservedOk "default base nr data" baseN2 (.frame (dataFrame 1 nrPayload false))
  let (tunedN3, tunedNRActions, tunedNRObs) ←
    stepObservedOk "default tuned nr data" tunedN2 (.frame (dataFrame 1 nrPayload false))
  checkWriteFrames fails "default immediate: non-retaining DATA restores connection only"
    #[windowUpdateFrame 0 nrPayload.size] tunedNRActions
  checkSingleData fails "default immediate: non-retaining DATA observation"
    tunedNRObs 1 nrPayload nrPayload.size
  require fails "default immediate: non-retaining actions match initialState"
    (baseNRActions.toList.map actionTag == tunedNRActions.toList.map actionTag)
  require fails "default immediate: non-retaining observations match initialState"
    (baseNRObs.size == 1 && tunedNRObs.size == 1)
  let (baseN4, baseAckActions, baseAckObs) ←
    stepObservedOk "default base nr ack" baseN3 (.ackResponseData 1 nrPayload.size)
  let (tunedN4, tunedAckActions, tunedAckObs) ←
    stepObservedOk "default tuned nr ack" tunedN3 (.ackResponseData 1 nrPayload.size)
  checkWriteFrames fails "default immediate: ack emits exact stream update"
    #[windowUpdateFrame 1 nrPayload.size] tunedAckActions
  checkNoObservations fails "default immediate: ack has no observation" tunedAckObs
  require fails "default immediate: ack actions match initialState"
    (baseAckActions.toList.map actionTag == tunedAckActions.toList.map actionTag)
  require fails "default immediate: ack observations match initialState"
    (baseAckObs.size == tunedAckObs.size)
  require fails "default immediate: ack returns exact octets"
    (windowUpdateIncrementTotal (some 1) tunedAckActions == nrPayload.size)
  fails.get

/-! ## Row 2 — credit-batch-retaining-threshold -/

def rowRetainingThreshold : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let rw := settings 131072 131072 32768
  let s0 := initialStateWith rw serverDefault
  let s1 ← submit "retaining threshold submit" false s0
  let s2 ← feedHead "retaining threshold head" s1 1
  let frameBytes := filler 16384 65
  let (s3, actions1, obs1) ←
    stepObservedOk "retaining threshold frame 1" s2 (.frame (dataFrame 1 frameBytes false))
  checkNoActions fails "retaining threshold: below threshold emits no update"
    actions1
  checkNoObservations fails "retaining threshold: retaining has no observation" obs1
  let (s4, actions2, obs2) ←
    stepObservedOk "retaining threshold frame 2" s3 (.frame (dataFrame 1 frameBytes false))
  checkWriteFrames fails "retaining threshold: reaching threshold flushes stream then connection"
    #[windowUpdateFrame 1 32768, windowUpdateFrame 0 32768] actions2
  checkNoObservations fails "retaining threshold: no observation on flush" obs2
  require fails "retaining threshold: both streams active"
    (s4.streamActive 1)
  -- Repeat two frames: the next pair behaves identically after the flush.
  let (s5, actions3, _) ←
    stepObservedOk "retaining threshold frame 3" s4 (.frame (dataFrame 1 frameBytes false))
  checkNoActions fails "retaining threshold: second pair below threshold" actions3
  let (s6, actions4, _) ←
    stepObservedOk "retaining threshold frame 4" s5 (.frame (dataFrame 1 frameBytes false))
  checkWriteFrames fails "retaining threshold: second pair flushes exact pending"
    #[windowUpdateFrame 1 32768, windowUpdateFrame 0 32768] actions4
  let received := 4 * 16384
  let streamReturned := windowUpdateIncrementTotal (some 1) (actions2 ++ actions4)
  let connReturned := windowUpdateIncrementTotal (some 0) (actions2 ++ actions4)
  checkStreamCreditBound fails "retaining threshold stream credit" received streamReturned
  checkStreamCreditBound fails "retaining threshold connection credit" received connReturned
  requireEq fails "retaining threshold: returned stream credit equals accepted batches"
    65536 streamReturned
  requireEq fails "retaining threshold: returned connection credit equals accepted batches"
    65536 connReturned

  -- Visible-window <= threshold arm: first 16,384 frame leaves visible window 49,152 <= 50,000.
  let small := settings 65536 65536 50000
  let v0 := initialStateWith small serverDefault
  let v1 ← submit "visible arm submit" false v0
  let v2 ← feedHead "visible arm head" v1 1
  let (v3, visible1, _) ←
    stepObservedOk "visible arm frame 1" v2 (.frame (dataFrame 1 frameBytes false))
  checkWriteFrames fails "visible arm: first frame flushes immediately for both windows"
    #[windowUpdateFrame 1 16384, windowUpdateFrame 0 16384] visible1
  let (v4, visible2, _) ←
    stepObservedOk "visible arm frame 2" v3 (.frame (dataFrame 1 frameBytes false))
  checkWriteFrames fails "visible arm: next frame also flushes immediately"
    #[windowUpdateFrame 1 16384, windowUpdateFrame 0 16384] visible2
  let visibleReceived := 2 * 16384
  checkStreamCreditBound fails "visible arm stream credit" visibleReceived
    (windowUpdateIncrementTotal (some 1) (visible1 ++ visible2) + 0)
  checkStreamCreditBound fails "visible arm connection credit" visibleReceived
    (windowUpdateIncrementTotal (some 0) (visible1 ++ visible2) + 0)
  -- A frame exactly at the configured maximum stream and connection window is accepted and
  -- flushed once.
  let big := settings 131072 131072 32768
  let b0 := initialStateWith big serverDefault
  let b1 ← submit "max window submit" false b0
  let b2 ← feedHead "max window head" b1 1
  let maxFrame := filler 131072 66
  let (b3, maxActions, _) ←
    stepObservedOk "visible arm max window frame" b2
      (.frame (dataFrame 1 maxFrame false))
  require fails "visible arm: configured maximum frame accepted"
    (b3.streamActive 1)
  checkWriteFrames fails "visible arm: max window frame flushes exact increment"
    #[windowUpdateFrame 1 131072, windowUpdateFrame 0 131072] maxActions
  checkStreamCreditBound fails "visible arm: max frame stream credit bounded"
    131072 (windowUpdateIncrementTotal (some 1) maxActions)
  checkStreamCreditBound fails "visible arm: max frame connection credit bounded"
    131072 (windowUpdateIncrementTotal (some 0) maxActions)
  fails.get

/-! ## Row 3 — credit-batch-nonretaining-withhold -/

def rowNonRetainingWithhold : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let rw := settings 131072 4194304 32768
  let frameBytes := filler 16384 67
  let s0 := initialStateWith rw serverDefault
  let s1 ← submit "withhold submit 1" true s0
  let s2 ← feedHead "withhold head 1" s1 1
  let (s3, actions1, obs1) ←
    stepObservedOk "withhold frame 1" s2 (.frame (dataFrame 1 frameBytes false))
  checkNoActions fails "withhold: first non-retaining frame restores no stream credit"
    actions1
  checkSingleData fails "withhold: frame 1 observation" obs1 1 frameBytes 16384
  let (s4, actions2, obs2) ←
    stepObservedOk "withhold frame 2" s3 (.frame (dataFrame 1 frameBytes false))
  checkWriteFrames fails "withhold: connection batches to threshold"
    #[windowUpdateFrame 0 32768] actions2
  checkSingleData fails "withhold: frame 2 observation" obs2 1 frameBytes 16384
  require fails "withhold: no stream update before ack"
    (!(hasWindowUpdateFor 1 actions1 || hasWindowUpdateFor 1 actions2))

  -- Acknowledgement accumulation: 10,000 + 10,000 withhold below threshold, next flush exact.
  let a0 := initialStateWith rw serverDefault
  let a1 ← submit "ack batch submit" true a0
  let a2 ← feedHead "ack batch head" a1 1
  let (a3, _, _) ← stepObservedOk "ack batch frame 1" a2
    (.frame (dataFrame 1 frameBytes false))
  let (a4, _, _) ← stepObservedOk "ack batch frame 2" a3
    (.frame (dataFrame 1 frameBytes false))
  let (a5, ack1, _) ← stepObservedOk "ack 10000" a4 (.ackResponseData 1 10000)
  checkNoActions fails "ack batch: first ack below threshold writes nothing" ack1
  let (a6, ack2, _) ← stepObservedOk "ack 20000" a5 (.ackResponseData 1 10000)
  checkNoActions fails "ack batch: second ack below threshold writes nothing" ack2
  let (a7, ack3, _) ← stepObservedOk "ack 32768" a6 (.ackResponseData 1 12768)
  checkWriteFrames fails "ack batch: reaching threshold emits one exact stream update"
    #[windowUpdateFrame 1 32768] ack3
  require fails "ack batch: acks returned exactly 32,768"
    (windowUpdateIncrementTotal (some 1) (ack1 ++ ack2 ++ ack3) == 32768)

  -- Visible-window <= threshold arm on ack: stream window 65,536, threshold 50,000, one frame
  -- leaves 49,152, so a small ack flushes immediately.
  let vrw := settings 65536 65536 50000
  let v0 := initialStateWith vrw serverDefault
  let v1 ← submit "visible ack submit" true v0
  let v2 ← feedHead "visible ack head" v1 1
  let (v3, _, _) ← stepObservedOk "visible ack frame" v2
    (.frame (dataFrame 1 frameBytes false))
  let (_, visibleAck, _) ←
    stepObservedOk "visible ack 100" v3 (.ackResponseData 1 100)
  checkWriteFrames fails "visible ack: visible window arm flushes small pending stream credit"
    #[windowUpdateFrame 1 100] visibleAck

  -- A DATA frame beyond the withheld stream window is refused with a flow-control error.
  let w0 := initialStateWith rw serverDefault
  let w1 ← submit "withheld window submit" true w0
  let w2 ← feedHead "withheld window head" w1 1
  let mut wState := w2
  for i in [0:8] do
    let (next, _, _) ← stepObservedOk s!"withheld window frame {i}" wState
      (.frame (dataFrame 1 frameBytes false))
    require fails s!"withheld window frame {i}: stream stays active"
      (next.streamActive 1)
    wState := next
  match stepObserved wState (.frame (dataFrame 1 (ByteArray.mk #[1]) false)) with
  | .error (.protocol (.flowControl _)) => pure ()
  | .error error =>
    reportFail fails
      s!"withheld window: expected .protocol (.flowControl _), got {reprStr error}"
  | .ok _ =>
    reportFail fails "withheld window: expected .protocol (.flowControl _), got ok"

  -- Ack overflow includes pending credit in the 31-bit check and retires only that stream.
  let o0 := initialStateWith rw serverDefault
  let o1 ← submit "overflow submit 1" true o0
  let o3a ← submit "overflow submit 3" true o1
  let o3b ← feedHead "overflow head 1" o3a 1
  let o3 ← feedHead "overflow head 3" o3b 3
  let (o4, _, obsData) ←
    stepObservedOk "overflow data 1" o3 (.frame (dataFrame 1 frameBytes false))
  checkSingleData fails "overflow data observation" obsData 1 frameBytes 16384
  let (o5, ackPending, _) ←
    stepObservedOk "overflow pending ack" o4 (.ackResponseData 1 16384)
  checkNoActions fails "overflow: pending ack below visible threshold writes nothing" ackPending
  let max := Codec.maxStreamId.toNat
  let overflowing := max - 131072 + 1
  let (o6, overflowActions, _) ←
    stepObservedOk "overflow ack" o5 (.ackResponseData 1 overflowing)
  require fails "overflow: RST_STREAM code 3 and published flow-control error for stream 1"
    (hasResetPublish 1 3 overflowActions)
  require fails "overflow: stream 1 retired" (!o6.streamActive 1)
  require fails "overflow: sibling stream 3 stays active" (o6.streamActive 3)
  require fails "overflow: connection stays open" (!o6.isClosed)
  require fails "overflow: no stream WINDOW_UPDATE emitted for the retired stream"
    (!hasWindowUpdateFor 1 overflowActions)
  fails.get

/-! ## Row 4 — credit-batch-empty-padding-retire -/

def rowEmptyPaddingRetire : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)

  -- Padding-only non-retaining DATA restores stream credit immediately even with threshold > 0.
  let rw := settings 131072 131072 32768
  let p0 := initialStateWith rw serverDefault
  let p1 ← submit "padding submit" true p0
  let p2 ← feedHead "padding head" p1 1
  let paddingOnly := paddedDataFrame 1 ByteArray.empty 5 false
  requireEq fails "padding fixture wire size" 6 paddingOnly.payload.size
  let (p3, paddingActions, paddingObs) ←
    stepObservedOk "padding-only data" p2 (.frame paddingOnly)
  checkNoObservations fails "padding-only: no observation" paddingObs
  checkWriteFrames fails "padding-only: stream credit restored immediately under threshold"
    #[windowUpdateFrame 1 6] paddingActions
  require fails "padding-only: stream remains active" (p3.streamActive 1)
  -- Second padding-only frame also restores stream credit immediately; connection pending has
  -- not reached 32,768 yet.
  let (p4, padding2, paddingObs2) ←
    stepObservedOk "padding-only data 2" p3 (.frame paddingOnly)
  checkNoObservations fails "padding-only: no observation 2" paddingObs2
  checkWriteFrames fails "padding-only: second immediate stream update"
    #[windowUpdateFrame 1 6] padding2
  require fails "empty/padding-only stream returned credit bounded by wire credit"
    (windowUpdateIncrementTotal (some 1) (paddingActions ++ padding2) <= 12)
  -- Empty DATA is a no-op.
  let (_, emptyActions, emptyObs) ←
    stepObservedOk "empty data" p4 (.frame (dataFrame 1 ByteArray.empty false))
  checkNoActions fails "empty DATA emits no action" emptyActions
  checkNoObservations fails "empty DATA emits no observation" emptyObs

  -- Threshold 0 control: padding-only restores stream then connection immediately.
  let d0 := initialStateWith defaultReceiveWindowSettings serverDefault
  let d1 ← submit "default padding submit" true d0
  let d2 ← feedHead "default padding head" d1 1
  let (_, defaultPadding, _) ←
    stepObservedOk "default padding-only" d2 (.frame paddingOnly)
  checkWriteFrames fails "padding-only default restores stream then connection"
    #[windowUpdateFrame 1 6, windowUpdateFrame 0 6] defaultPadding

  -- Retaining END_STREAM discards unflushed stream credit; connection pending remains and
  -- flushes when the threshold is reached by a sibling.
  let e0 := initialStateWith rw serverDefault
  let e1 ← submit "retire retaining submit 1" false e0
  let e3a ← submit "retire retaining submit 3" false e1
  let e3b ← feedHead "retire retaining head 1" e3a 1
  let e3 ← feedHead "retire retaining head 3" e3b 3
  let frameBytes := filler 16384 68
  let (e4, retainData, _) ←
    stepObservedOk "retire retaining data 1" e3 (.frame (dataFrame 1 frameBytes false))
  checkNoActions fails "retire retaining: pending below threshold emits nothing" retainData
  let trailing := "xy".toUTF8
  let (e5, retireActions, _) ←
    stepObservedOk "retire retaining END_STREAM 1" e4
      (.frame (dataFrame 1 trailing true))
  let requested := 16384 + trailing.size
  require fails "retire retaining: END_STREAM retires stream 1" (!e5.streamActive 1)
  require fails "retire retaining: publish for stream 1 present"
    (retireActions.any fun action => match action with
      | .publish id _ => id == 1
      | _ => false)
  require fails "retire retaining: no stream WINDOW_UPDATE emitted for retired stream 1"
    (!hasWindowUpdateFor 1 retireActions)
  checkStreamCreditBound fails "retire retaining stream credit" requested
    (windowUpdateIncrementTotal (some 1) retireActions)
  let (e6, siblingActions, _) ←
    stepObservedOk "retire retaining sibling data" e5
      (.frame (dataFrame 3 frameBytes false))
  -- Connection pending now holds 16,386 from stream 1 (retained) plus 16,384 from stream 3.
  checkWriteFrames fails "retire retaining: connection pending flushes including retired stream credit"
    #[windowUpdateFrame 0 (requested + 16384)] siblingActions
  require fails "retire retaining: sibling stream 3 remains active" (e6.streamActive 3)
  require fails "retire retaining: no stream update for sibling below threshold"
    (!hasWindowUpdateFor 3 siblingActions)
  require fails "retire retaining: no stream update for retired stream id"
    (!hasWindowUpdateFor 1 siblingActions)
  require fails "retire retaining: connection returned credit bounded"
    (windowUpdateIncrementTotal (some 0) siblingActions <= requested + 16384)

  -- Cancel discards pending stream credit and writes no stream update for the retired stream.
  let c0 := initialStateWith rw serverDefault
  let c1 ← submit "cancel submit" true c0
  let c2 ← feedHead "cancel head" c1 1
  let (c3, _, _) ← stepObservedOk "cancel data" c2 (.frame (dataFrame 1 frameBytes false))
  let (c4, cancelAck, _) ← stepObservedOk "cancel pending ack" c3 (.ackResponseData 1 10000)
  checkNoActions fails "cancel: pending ack below threshold writes nothing" cancelAck
  let (c5, cancelActions, _) ← stepObservedOk "cancel stream 1" c4 (.cancel 1)
  require fails "cancel: stream 1 retired and cancelled"
    (!c5.streamActive 1 && cancelActions.any fun action => match action with
      | .publish id outcome =>
        id == 1 && (match outcome with | .error .cancelled => true | _ => false)
      | _ => false)
  require fails "cancel: writes RST_STREAM CANCEL for stream 1"
    (cancelActions.any fun action => match action with
      | .writeFrame frame =>
        frame.frameType == .rstStream && frame.streamId == 1 && frame.payload == (ByteArray.mk #[0,0,0,8])
      | _ => false)
  require fails "cancel: no stream WINDOW_UPDATE for retired stream id"
    (!hasWindowUpdateFor 1 cancelActions)
  let (c6, cancelLateAck, _) ←
    stepObservedOk "cancel late ack" c5 (.ackResponseData 1 10000)
  checkNoActions fails "cancel: late ack on retired stream writes nothing" cancelLateAck
  checkStreamCreditBound fails "cancel stream credit discarded" 16384
    (windowUpdateIncrementTotal (some 1) (cancelAck ++ cancelActions ++ cancelLateAck))

  -- Peer RST_STREAM discards pending stream credit with no stream update.
  let r0 := initialStateWith rw serverDefault
  let r1 ← submit "reset submit" true r0
  let r2 ← feedHead "reset head" r1 1
  let (r3, _, _) ← stepObservedOk "reset data" r2 (.frame (dataFrame 1 frameBytes false))
  let (r4, resetAck, _) ← stepObservedOk "reset pending ack" r3 (.ackResponseData 1 10000)
  checkNoActions fails "reset: pending ack below threshold writes nothing" resetAck
  let (r5, resetActions, _) ←
    stepObservedOk "peer reset" r4 (.frame (rstStreamFrame 1 8))
  require fails "reset: stream 1 retired" (!r5.streamActive 1)
  require fails "reset: publishes reset outcome for stream 1"
    (resetActions.any fun action => match action with
      | .publish id outcome =>
        id == 1 && (match outcome with | .error (.protocol (.reset 8)) => true | _ => false)
      | _ => false)
  require fails "reset: no stream WINDOW_UPDATE for retired stream id"
    (!hasWindowUpdateFor 1 resetActions)
  let (_, resetLateAck, _) ←
    stepObservedOk "reset late ack" r5 (.ackResponseData 1 10000)
  checkNoActions fails "reset: late ack on retired stream writes nothing" resetLateAck
  checkStreamCreditBound fails "reset stream credit discarded" 16384
    (windowUpdateIncrementTotal (some 1) (resetAck ++ resetActions ++ resetLateAck))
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

end H2CreditBatchContract

open H2CreditBatchContract

def main : IO Unit := do
  let ok1 ← runRow "credit-batch-default-immediate" rowDefaultImmediate
  let ok2 ← runRow "credit-batch-retaining-threshold" rowRetainingThreshold
  let ok3 ← runRow "credit-batch-nonretaining-withhold" rowNonRetainingWithhold
  let ok4 ← runRow "credit-batch-empty-padding-retire" rowEmptyPaddingRetire
  if ok1 && ok2 && ok3 && ok4 then
    IO.println "CreditBatchContract: all assertions passed"
  else
    throw (IO.userError "CreditBatchContract: at least one assertion failed")

/-
  Contract: the pure HTTP/2 client core exposes an opt-in receive-window configuration through
  the public `Http.H2` and `Http.H2.Multiplexer` values, with accepted ranges validated, the
  advertised SETTINGS and initial connection WINDOW_UPDATE derived from the configured values,
  the configured stream and connection receive windows enforced on received DATA, and peer
  SETTINGS send-window adjustments and overflow refusal unchanged.

  Actor: a pure Lean caller holding public `Http.H2.ReceiveWindowSettings`, `ServerSettings`,
  `Http.H2.Codec` values and `Http.H2.Multiplexer` `State`, feeding deterministic in-memory
  events and reading the returned state, actions, observations and typed errors. No socket,
  driver, carrier, clock, randomness, filesystem or other external system is involved.

  Boundary: the public `Http.H2` receive-window API (`ReceiveWindowSettings`,
  `defaultReceiveWindowSettings`, `validate`, `clientSettingsFor`,
  `initialConnectionWindowUpdate?`), and the public `Http.H2.Multiplexer` core
  (`initialState`, `initialStateWith`, `stepObserved`, the public `State` accessors and the
  public event/action/observation constructors).

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `rw-config-defaults`: default settings validate, advertise exactly the base client SETTINGS
    with no INITIAL_WINDOW_SIZE and no stream-0 WINDOW_UPDATE, a default initial state behaves
    identically to `initialState` on retaining DATA actions, the default stream window accepts
    65,535 octets and refuses the next with a `.protocol (.flowControl _)` error, and the default
    connection window rejects a 65,536-octet connection frame the same way.
  * `rw-config-scaling`: tuned settings advertise INITIAL_WINDOW_SIZE and the exact stream-0
    connection WINDOW_UPDATE delta; a stream accepts DATA up to the configured stream receive
    window and refuses the next octet with `.protocol (.flowControl _)`; a frame above the
    configured connection receive window is refused the same way; a control within the remaining
    window succeeds.
  * `rw-config-validation`: each out-of-range field is refused with an error detail naming the
    field, its observed value, its accepted interval (`initialStreamWindowSize` 1..2147483647,
    `connectionReceiveWindow` 65535..2147483647, `windowUpdateThreshold` 0..2147483647) and,
    for `connectionReceiveWindow`, the cannot-shrink-below-65535 rule; the inclusive boundary
    values are accepted.
  * `rw-config-peer-settings`: with tuned receive settings, a peer SETTINGS
    INITIAL_WINDOW_SIZE change adjusts request send windows, and the 31-bit overflow refusal
    remains connection-level.

  Why: receive-window scaling must be deliberately validated, advertise what it configured, and
  enforce the configured receive windows without changing peer send-window semantics.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/ReceiveWindowConfigContract.lean
-/
import Http.H2

open Http
open Http.H2
open Http.H2.Multiplexer

namespace H2ReceiveWindowConfigContract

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

def actionsTag (actions : Array Action) : String :=
  "[" ++ String.intercalate "; " (actions.toList.map actionTag) ++ "]"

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
  else reportFail fails s!"{what}: expected no observations, got {observations.size}"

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

def containsSubstring (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

def validateOk (settings : ReceiveWindowSettings) : Bool :=
  match settings.validate with
  | .ok () => true
  | .error _ => false

def validateDetail? (settings : ReceiveWindowSettings) : Option String :=
  match settings.validate with
  | .ok () => none
  | .error detail => some detail

def hasFieldAndValue (detail field value : String) : Bool :=
  containsSubstring detail field && containsSubstring detail value

def expectFlowControl (fails : IO.Ref (Array String)) (what : String)
    (outcome : Except StreamError (State × Array Action × Array Observation)) : IO Unit :=
  match outcome with
  | .error (.protocol (.flowControl _)) => pure ()
  | .error error =>
    reportFail fails s!"{what}: expected .protocol (.flowControl _), got {reprStr error}"
  | .ok _ =>
    reportFail fails s!"{what}: expected .protocol (.flowControl _), got ok"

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

def windowUpdateFrame (streamId : UInt32) (increment : Nat) : Codec.Frame :=
  let n : UInt32 := UInt32.ofNat increment
  { frameType := .windowUpdate
    flags := Codec.Flags.none
    streamId
    payload := ByteArray.mk
      #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8] }

def settingsFrame (settings : Array Codec.Settings.Setting) : IO ByteArray := do
  match Codec.Settings.frame settings with
  | .error error =>
    throw (IO.userError s!"contract SETTINGS fixture did not encode: {reprStr error}")
  | .ok frame => match Codec.encode frame with
    | .error error =>
      throw (IO.userError s!"contract SETTINGS frame did not encode: {reprStr error}")
    | .ok bytes => pure bytes

def settingsFrameFor (settings : Array Codec.Settings.Setting) : IO Codec.Frame := do
  match Codec.Settings.frame settings with
  | .error error =>
    throw (IO.userError s!"contract SETTINGS fixture did not frame: {reprStr error}")
  | .ok frame => pure frame

def requestFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":method" "GET", headerField ":scheme" "https",
    headerField ":authority" "h2.test", headerField ":path" "/receive-window"]

def requestBlock : ByteArray := encodeBlock requestFields

def okHeadFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":status" "200", headerField "content-type" "application/octet-stream"]

def headBlock : ByteArray := encodeBlock okHeadFields

def defaultServer : ServerSettings := {}

def tunedSettings : ReceiveWindowSettings :=
  { initialStreamWindowSize := 262144
    connectionReceiveWindow := 4194304
    windowUpdateThreshold := 65536 }

def submitRetaining (what : String) (state : State) : IO State := do
  let (next, _, _) ←
    stepObservedOk what state (.submit requestBlock true ByteArray.empty none)
  pure next

def submitNonRetaining (what : String) (state : State) : IO State := do
  let (next, _, _) ←
    stepObservedOk what state (.submitNonRetaining requestBlock true ByteArray.empty none)
  pure next

def feedResponseHead (what : String) (state : State) (streamId : UInt32) : IO State := do
  let (next, _, _) ←
    stepObservedOk what state (.frame (headersFrame streamId headBlock false true))
  pure next

/-! ## Row 1 — rw-config-defaults -/

def rowDefaults : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let rw := defaultReceiveWindowSettings
  require fails "rw defaults: defaultReceiveWindowSettings validates"
    (validateOk rw)
  requireEq fails "rw defaults: empty record equals defaultReceiveWindowSettings"
    ({} : ReceiveWindowSettings) rw
  let advertised := clientSettingsFor rw
  requireEq fails "rw defaults: clientSettingsFor default equals base clientSettings"
    clientSettings advertised
  require fails "rw defaults: default advertisement carries no INITIAL_WINDOW_SIZE"
    (!(advertised.any fun setting => setting.id == .initialWindowSize))
  match initialConnectionWindowUpdate? rw with
  | none => pure ()
  | some frame =>
      reportFail fails
        s!"rw defaults: expected no initial connection WINDOW_UPDATE, got {frameTag frame}"

  -- Behavioral agreement with initialState: submitting and consuming retaining DATA produces
  -- the same actions and the same stream views.
  let base0 := initialState defaultServer
  let tuned0 := initialStateWith rw defaultServer
  requireEq fails "rw defaults: initial state view agrees with initialState"
    (stateView [1] base0) (stateView [1] tuned0)
  let (base1, baseSubmitActions, _) ←
    stepObservedOk "rw defaults base submit" base0
      (.submit requestBlock true ByteArray.empty none)
  let (tuned1, tunedSubmitActions, _) ←
    stepObservedOk "rw defaults tuned submit" tuned0
      (.submit requestBlock true ByteArray.empty none)
  require fails "rw defaults: submit actions equal initialState"
    (baseSubmitActions.toList.map actionTag == tunedSubmitActions.toList.map actionTag)
  let (base2, baseHeadActions, _) ←
    stepObservedOk "rw defaults base head" base1
      (.frame (headersFrame 1 headBlock false true))
  let (tuned2, tunedHeadActions, _) ←
    stepObservedOk "rw defaults tuned head" tuned1
      (.frame (headersFrame 1 headBlock false true))
  require fails "rw defaults: response head actions equal initialState"
    (baseHeadActions.toList.map actionTag == tunedHeadActions.toList.map actionTag)
  let payload := "default-window".toUTF8
  let (base3, baseDataActions, baseObs) ←
    stepObservedOk "rw defaults base data" base2
      (.frame (dataFrame 1 payload false))
  let (tuned3, tunedDataActions, tunedObs) ←
    stepObservedOk "rw defaults tuned data" tuned2
      (.frame (dataFrame 1 payload false))
  checkWriteFrames fails "rw defaults: default retaining DATA dual immediate updates"
    #[windowUpdateFrame 1 payload.size, windowUpdateFrame 0 payload.size] tunedDataActions
  require fails "rw defaults: retaining DATA actions equal initialState"
    (baseDataActions.toList.map actionTag == tunedDataActions.toList.map actionTag)
  require fails "rw defaults: retaining DATA observations equal initialState"
    (baseObs.size == tunedObs.size && tunedObs.isEmpty)
  requireEq fails "rw defaults: stream views agree after DATA"
    (stateView [1] base3) (stateView [1] tuned3)
  -- Default base stream window: a non-retaining stream accepts exactly the protocol's initial
  -- 65,535 octets and refuses the next with a typed flow-control error.
  let stream0 := initialStateWith rw defaultServer
  let stream1 ← submitNonRetaining "rw defaults stream submit" stream0
  let stream2 ← feedResponseHead "rw defaults stream head" stream1 1
  require fails "rw defaults: default stream starts active" (stream2.streamActive 1)
  let chunkSize := 16384
  let chunk := ByteArray.mk (Array.replicate chunkSize (65 : UInt8))
  let mut streamN := stream2
  for _ in [0:3] do
    let (next, _, _) ←
      stepObservedOk "rw defaults stream frame" streamN
        (.frame (dataFrame 1 chunk false))
    streamN := next
  let tailSize := defaultInitialWindowSize - 3 * chunkSize
  let tail := ByteArray.mk (Array.replicate tailSize (66 : UInt8))
  let (streamFull, _, _) ←
    stepObservedOk "rw defaults stream tail" streamN
      (.frame (dataFrame 1 tail false))
  require fails
    s!"rw defaults: default stream accepts {defaultInitialWindowSize} octets"
    (streamFull.streamActive 1)
  expectFlowControl fails "rw defaults: next octet beyond default stream window"
    (stepObserved streamFull (.frame (dataFrame 1 (ByteArray.mk #[1]) false)))

  -- Default base connection window: with the stream window raised, a frame one octet above the
  -- protocol initial connection window is refused for flow control.
  let connDefault : ReceiveWindowSettings := { initialStreamWindowSize := 262144 }
  requireEq fails "rw defaults: connection-only setting keeps the default connection window"
    defaultInitialWindowSize connDefault.connectionReceiveWindow
  let conn0 := initialStateWith connDefault defaultServer
  let conn1 ← submitRetaining "rw defaults conn submit" conn0
  let conn2 ← feedResponseHead "rw defaults conn head" conn1 1
  let huge := ByteArray.mk (Array.replicate (defaultInitialWindowSize + 1) (67 : UInt8))
  expectFlowControl fails
    s!"rw defaults: {defaultInitialWindowSize + 1}-octet frame refused by default connection window"
    (stepObserved conn2 (.frame (dataFrame 1 huge false)))
  fails.get

/-! ## Row 2 — rw-config-scaling -/

def feedDataUntil (what : String) (state : State) (streamId : UInt32)
    (payload : ByteArray) (count : Nat) : IO State := do
  let mut current := state
  for _ in [0:count] do
    let (next, _, _) ←
      stepObservedOk what current (.frame (dataFrame streamId payload false))
    current := next
  pure current

def rowScaling : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let rw := tunedSettings
  require fails "rw scaling: tuned settings validate" (validateOk rw)
  let advertised := clientSettingsFor rw
  let expectedEnablePush : Codec.Settings.Setting := { id := .enablePush, value := 0 }
  let expectedWindow : Codec.Settings.Setting :=
    { id := .initialWindowSize, value := 262144 }
  require fails "rw scaling: clientSettingsFor keeps ENABLE_PUSH 0"
    (advertised.contains expectedEnablePush)
  require fails "rw scaling: clientSettingsFor advertises INITIAL_WINDOW_SIZE 262144"
    (advertised.contains expectedWindow)
  requireEq fails "rw scaling: clientSettingsFor tuned equals base plus window setting"
    #[expectedEnablePush, expectedWindow] advertised
  match initialConnectionWindowUpdate? rw with
  | some frame =>
      if frame == windowUpdateFrame 0 (4194304 - 65535) then pure ()
      else
        reportFail fails
          (s!"rw scaling: stream-0 WINDOW_UPDATE expected "
            ++ s!"{frameTag (windowUpdateFrame 0 (4194304 - 65535))}, got {frameTag frame}")
  | none => reportFail fails "rw scaling: expected a stream-0 WINDOW_UPDATE"

  -- A non-retaining stream admits 262,144 octets across 16 frames of 16,384 and refuses the
  -- next octet beyond its configured receive window.
  let s0 := initialStateWith rw defaultServer
  let s1 ← submitNonRetaining "rw scaling submit" s0
  let s2 ← feedResponseHead "rw scaling head" s1 1
  require fails "rw scaling: configured stream starts active" (s2.streamActive 1)
  let framePayload := ByteArray.mk (Array.replicate 16384 (65 : UInt8))
  let s3 ← feedDataUntil "rw scaling 16 frames" s2 1 framePayload 16
  require fails "rw scaling: stream still active after exactly its receive window"
    (s3.streamActive 1)
  expectFlowControl fails "rw scaling: next DATA beyond configured stream window"
    (stepObserved s3 (.frame (dataFrame 1 (ByteArray.mk #[1]) false)))

  -- Control: a stream that consumes 262,143 octets still accepts the final 1 octet.
  let c0 := initialStateWith rw defaultServer
  let c1 ← submitNonRetaining "rw scaling control submit" c0
  let c2 ← feedResponseHead "rw scaling control head" c1 1
  let c3 ← feedDataUntil "rw scaling control 15 frames" c2 1 framePayload 15
  let prefixBytes := ByteArray.mk (Array.replicate 16383 (66 : UInt8))
  let (c4, _, _) ←
    stepObservedOk "rw scaling control 16383" c3 (.frame (dataFrame 1 prefixBytes false))
  let (c5, _, _) ←
    stepObservedOk "rw scaling control 1" c4
      (.frame (dataFrame 1 (ByteArray.mk #[7]) false))
  require fails "rw scaling control: stream remains active within its receive window"
    (c5.streamActive 1)
  -- The control is exhausted at the configured window too.
  expectFlowControl fails "rw scaling control: one further octet refused"
    (stepObserved c5 (.frame (dataFrame 1 (ByteArray.mk #[8]) false)))

  -- A DATA frame above the configured connection receive window is refused even when the
  -- stream window is large. Tuned connection window 65,535 rejects a 65,536-octet frame.
  let connSettings : ReceiveWindowSettings :=
    { initialStreamWindowSize := 262144
      connectionReceiveWindow := 65535
      windowUpdateThreshold := 0 }
  let k0 := initialStateWith connSettings defaultServer
  let k1 ← submitRetaining "rw scaling conn submit" k0
  let k2 ← feedResponseHead "rw scaling conn head" k1 1
  let huge := ByteArray.mk (Array.replicate 65536 (67 : UInt8))
  expectFlowControl fails "rw scaling: DATA above configured connection receive window"
    (stepObserved k2 (.frame (dataFrame 1 huge false)))
  fails.get

/-! ## Row 3 — rw-config-validation -/

def rowValidation : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)
  let cases :
      List (String × ReceiveWindowSettings × String × Nat × String × Option String) :=
    [("initialStreamWindowSize 0", { initialStreamWindowSize := 0 },
       "initialStreamWindowSize", 0, "1..2147483647", none),
     ("initialStreamWindowSize 2147483648",
       { initialStreamWindowSize := 2147483648 },
       "initialStreamWindowSize", 2147483648, "1..2147483647", none),
     ("connectionReceiveWindow 65534",
       { connectionReceiveWindow := 65534 },
       "connectionReceiveWindow", 65534, "65535..2147483647", some "cannot shrink below"),
     ("connectionReceiveWindow 2147483648",
       { connectionReceiveWindow := 2147483648 },
       "connectionReceiveWindow", 2147483648, "65535..2147483647", some "cannot shrink below"),
     ("windowUpdateThreshold 2147483648",
       { windowUpdateThreshold := 2147483648 },
       "windowUpdateThreshold", 2147483648, "0..2147483647", none)]
  for (label, settings, field, value, interval, extra?) in cases do
    match validateDetail? settings with
    | none => reportFail fails s!"rw validation: {label} was accepted"
    | some detail =>
      let namesFieldValue := hasFieldAndValue detail field (toString value)
      let namesInterval := containsSubstring detail interval
      let namesExtra :=
        match extra? with
        | none => true
        | some rule => containsSubstring detail rule
      let missing :=
        (if namesFieldValue then [] else [s!"field {field} and value {value}"])
        ++ (if namesInterval then [] else [s!"accepted interval {interval}"])
        ++ (match extra? with
            | none => []
            | some rule => if namesExtra then [] else [s!"rule {reprStr rule}"])
      if missing.isEmpty then pure ()
      else
        reportFail fails
          (s!"rw validation: {label} detail {reprStr detail} does not name "
            ++ s!"{String.intercalate ", " missing}")

  let accepted : List (String × ReceiveWindowSettings) :=
    [("stream min 1", { initialStreamWindowSize := 1 }),
     ("stream max 2147483647", { initialStreamWindowSize := 2147483647 }),
     ("connection min 65535", { connectionReceiveWindow := 65535 }),
     ("connection max 2147483647", { connectionReceiveWindow := 2147483647 }),
     ("threshold min 0", { windowUpdateThreshold := 0 }),
     ("threshold max 2147483647", { windowUpdateThreshold := 2147483647 }),
     ("all max", { initialStreamWindowSize := 2147483647
                   connectionReceiveWindow := 2147483647
                   windowUpdateThreshold := 2147483647 })]
  for (label, settings) in accepted do
    if validateOk settings then pure ()
    else
      match validateDetail? settings with
      | some detail => reportFail fails s!"rw validation: {label} refused: {detail}"
      | none => reportFail fails s!"rw validation: {label} refused without detail"
  fails.get

/-! ## Row 4 — rw-config-peer-settings -/

def findDataFrameFor (streamId : UInt32) (actions : Array Action) :
    Option Codec.Frame :=
  actions.findSome? fun action =>
    match action with
    | .writeFrame frame =>
      if frame.frameType == .data && frame.streamId == streamId then some frame else none
    | _ => none

def rowPeerSettings : IO (Array String) := do
  let fails ← IO.mkRef (#[] : Array String)

  -- Peer INITIAL_WINDOW_SIZE change adjusts the send window of an open body stream while the
  -- tuned receive settings stay fixed.
  let serverZero : ServerSettings := { initialWindowSize := 0 }
  let s0 := initialStateWith tunedSettings serverZero
  let s1 ← submitRetaining "rw peer submit 1" s0
  let body := "hello".toUTF8
  let (s3, bodySubmitActions, _) ←
    stepObservedOk "rw peer submit 3" s1
      (.submit requestBlock false body none)
  require fails "rw peer: body stream active" (s3.streamActive 3)
  require fails "rw peer: zero peer window withholds request DATA"
    ((findDataFrameFor 3 bodySubmitActions).isNone)
  let settings := #[{ id := .initialWindowSize, value := 5 }]
  let settingsFrame ← settingsFrameFor settings
  let (s4, settingsActions, _) ←
    stepObservedOk "rw peer SETTINGS 5" s3 (.frame settingsFrame)
  require fails "rw peer: SETTINGS change is acknowledged"
    (settingsActions.any fun action => match action with
      | .writeFrame frame =>
        frame.frameType == .settings && Codec.Flags.has frame.flags Codec.Flags.ack
      | _ => false)
  match findDataFrameFor 3 settingsActions with
  | none => reportFail fails "rw peer: SETTINGS increase did not release buffered request DATA"
  | some frame =>
    require fails s!"rw peer: released DATA payload mismatch: {frameTag frame}"
      (bytesEq frame.payload body)
    require fails "rw peer: released DATA ends stream 3"
      (Codec.Flags.has frame.flags Codec.Flags.endStream)
  require fails "rw peer: stream 3 stays active awaiting response" (s4.streamActive 3)

  -- The 31-bit overflow refusal on a peer INITIAL_WINDOW_SIZE change stays connection-level
  -- under tuned client receive settings.
  let o0 := initialStateWith tunedSettings serverZero
  let o1 ← submitRetaining "rw peer overflow submit 1" o0
  let o3 ← submitRetaining "rw peer overflow submit 3" o1
  let maxWindow := windowUpdateFrame 1 Codec.maxStreamId.toNat
  let (o4, updateActions, _) ←
    stepObservedOk "rw peer overflow WINDOW_UPDATE" o3 (.frame maxWindow)
  require fails "rw peer overflow: valid max WINDOW_UPDATE needs no action"
    updateActions.isEmpty
  require fails "rw peer overflow: both streams remain active"
    (o4.streamActive 1 && o4.streamActive 3)
  let overflowSettings := #[{ id := .initialWindowSize, value := 1 }]
  let overflowFrame ← settingsFrameFor overflowSettings
  match stepObserved o4 (.frame overflowFrame) with
  | .error (.protocol (.flowControl _)) => pure ()
  | .error error =>
    reportFail fails
      s!"rw peer overflow: expected connection-level .protocol (.flowControl _), got {reprStr error}"
  | .ok _ =>
    reportFail fails
      "rw peer overflow: expected connection-level .protocol (.flowControl _), got ok"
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

end H2ReceiveWindowConfigContract

open H2ReceiveWindowConfigContract

def main : IO Unit := do
  let ok1 ← runRow "rw-config-defaults" rowDefaults
  let ok2 ← runRow "rw-config-scaling" rowScaling
  let ok3 ← runRow "rw-config-validation" rowValidation
  let ok4 ← runRow "rw-config-peer-settings" rowPeerSettings
  if ok1 && ok2 && ok3 && ok4 then
    IO.println "ReceiveWindowConfigContract: all assertions passed"
  else
    throw (IO.userError "ReceiveWindowConfigContract: at least one assertion failed")

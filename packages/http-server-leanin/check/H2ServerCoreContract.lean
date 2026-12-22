/-
  H2S1: the pure HTTP/2 server connection core's public promises.

  Actor: the driver this core is written for, a consumer of `Http.H2.Server` that decides the
  handshake, feeds one frame or one handler event at a time through `step`, and reads the
  returned `Action`s and the observable state accessors.

  Boundary: the public `Http.H2.Server` entry points only: the stateless handshake and parse
  functions, the connection state machine (`initialState`, `step`, `failAll`, its accessors and
  `Event`/`Action`), and the typed errors. No private `State` field is read, no internal call is
  asserted, and no socket, runtime, clock, file, or double is involved: every input is a pure
  value encoded through the public codec entry points, and every expected frame or refusal is
  derived from those constructed values rather than retyped octets.

  Given: each case builds its own `ServerSettings`/`ClientSettings` and initial state; no case
  depends on another's side effects.

  When: the cases drive the six recorded scenario groups: the handshake answer and refusal,
  the request-head parser's accepted, refused, fragmented and trailers outcomes, DATA body
  delivery with offset contiguity and withheld receive credit, connection-level flow-control
  refusal and once-only `failAll` outcomes, the response send window's credit release and final
  DATA framing, and the bounded zero-window response pending buffer.

  Then: each case asserts its own exact relation — the expected settings, answer frames,
  RequestHead fields and typed RequestHeadError, body piece offsets/bytes and WINDOW_UPDATE
  increments derived from the wire sizes, `.protocol (.flowControl _)` and once-only terminal
  outcomes, the DATA payloads, flags and WINDOW_UPDATE increments under the peer's window, and
  the response pending accessors with typed `.invalidEvent` refusal above the 65536-octet bound.

  Why: the pure core's own promises — exact WINDOW_UPDATE increments, refusal typing, failAll
  once-only behavior, offset contiguity, and the bounded pending response buffer — are
  deterministic at this boundary and cannot be isolated through the route contracts.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-server-core-contract && lake exe http-server-leanin-h2-server-core-contract'
-/
import Lean
import Http.H2

open Http
open Http.H2
open Http.H2.Server

namespace H2ServerCoreContract

/-! ## Response accessor probe

  The slice-3 response accessors are absent at the pre-change revision, so a static reference
  there would be a compile failure rather than the assertion red the contract observes. This
  compile-time probe defines a snapshot function that reads the public accessors when the
  environment carries them and reports their absence otherwise; the same contract bytes compile
  and run against both revisions. -/

open Lean Elab Command in
elab "declare_response_accessor_snapshot" : command => do
  let env ← Lean.getEnv
  let present :=
    (env.find? `Http.H2.Server.maxResponsePendingBytes).isSome
      && (env.find? `Http.H2.Server.State.responsePendingBytes).isSome
      && (env.find? `Http.H2.Server.State.responseCredit).isSome
  let decl ←
    if present then
      `(command| def $(Lean.mkIdent `responseAccessorSnapshot)
          (state : Http.H2.Server.State) (id : UInt32) :
          Option (Nat × Nat × Nat) :=
          some (Http.H2.Server.maxResponsePendingBytes,
            Http.H2.Server.State.responsePendingBytes state id,
            Http.H2.Server.State.responseCredit state id))
    else
      `(command| def $(Lean.mkIdent `responseAccessorSnapshot)
          (_state : Http.H2.Server.State) (_id : UInt32) :
          Option (Nat × Nat × Nat) := none)
  elabCommand decl

declare_response_accessor_snapshot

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

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {describeBytes expected}, got {describeBytes actual}"

def describeFrame (frame : Codec.Frame) : String :=
  "frame(type=" ++ reprStr frame.frameType ++ ", flags=" ++ toString frame.flags.raw
    ++ ", streamId=" ++ toString frame.streamId
    ++ ", payload=" ++ describeBytes frame.payload ++ ")"

def describeFrames (frames : Array Codec.Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

def checkFramesEq (label : String) (expected actual : Array Codec.Frame) : IO Bool :=
  if expected == actual then passRow label
  else failRow label s!"expected {describeFrames expected}, got {describeFrames actual}"

def outcomeEq : Except ServerError Unit → Except ServerError Unit → Bool
  | .ok (), .ok () => true
  | .error expected, .error actual => expected == actual
  | _, _ => false

def outcomesEq (expected actual : List (UInt32 × Except ServerError Unit)) : Bool :=
  match expected, actual with
  | [], [] => true
  | e :: es, a :: as =>
      e.1 == a.1 && outcomeEq e.2 a.2 && outcomesEq es as
  | _, _ => false

def describeOutcome : Except ServerError Unit → String
  | .ok () => "ok ()"
  | .error error => "error " ++ reprStr error

def describeOutcomes (outcomes : Array (UInt32 × Except ServerError Unit)) : String :=
  "[" ++ String.intercalate ", "
    (outcomes.toList.map fun entry => s!"({entry.1}, {describeOutcome entry.2})") ++ "]"

def checkOutcomesEq (label : String)
    (expected actual : Array (UInt32 × Except ServerError Unit)) : IO Bool :=
  if outcomesEq expected.toList actual.toList then passRow label
  else failRow label s!"expected {describeOutcomes expected}, got {describeOutcomes actual}"

/-! ## Input construction through the public codec -/

def headerField (name value : String) : Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def pairsToFields (pairs : Array (String × String)) : Array Codec.Hpack.HeaderField :=
  pairs.map fun pair => headerField pair.1 pair.2

def encodeBlock (fields : Array Codec.Hpack.HeaderField) : ByteArray :=
  (Codec.Hpack.encodeHeaderList fields Codec.Hpack.DynamicTable.empty .withoutIndexing false).1

def headersFrame (streamId : UInt32) (block : ByteArray) (endStream endHeaders : Bool) :
    Codec.Frame :=
  let flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
  let flags := if endHeaders then Codec.Flags.union flags Codec.Flags.endHeaders else flags
  { frameType := .headers, flags := flags, streamId := streamId, payload := block }

def continuationFrame (streamId : UInt32) (block : ByteArray) (endHeaders : Bool) :
    Codec.Frame :=
  { frameType := .continuation
    flags := if endHeaders then Codec.Flags.endHeaders else Codec.Flags.none
    streamId := streamId
    payload := block }

def dataFrame (streamId : UInt32) (bytes : ByteArray) (endStream : Bool) : Codec.Frame :=
  { frameType := .data
    flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
    streamId := streamId
    payload := bytes }

def paddedDataFrame (streamId : UInt32) (bytes : ByteArray) (padLength : Nat)
    (endStream : Bool) : Codec.Frame :=
  let padding := ByteArray.mk (Array.replicate padLength (0 : UInt8))
  let base := Codec.Flags.padded
  let flags := if endStream then Codec.Flags.union base Codec.Flags.endStream else base
  { frameType := .data
    flags := flags
    streamId := streamId
    payload := ByteArray.mk #[padLength.toUInt8] ++ bytes ++ padding }

def rstStreamFrame (streamId : UInt32) (code : UInt32) : Codec.Frame :=
  { frameType := .rstStream
    flags := Codec.Flags.none
    streamId := streamId
    payload := ByteArray.mk
      #[(code >>> 24).toUInt8, (code >>> 16).toUInt8,
        (code >>> 8).toUInt8, code.toUInt8] }

def windowUpdateFrame (streamId : UInt32) (increment : Nat) : Codec.Frame :=
  let n : UInt32 := UInt32.ofNat increment
  { frameType := .windowUpdate
    flags := Codec.Flags.none
    streamId := streamId
    payload := ByteArray.mk
      #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8] }

def buildHeaders : List (String × String) → Except Http.HeaderError (Array Http.Header)
  | [] => .ok #[]
  | (name, value) :: rest => do
      let header ← Http.Header.of? name value
      let headers ← buildHeaders rest
      pure (#[header] ++ headers)

def defaultServer : ServerSettings := {}
def defaultClient : ClientSettings := {}

def basicRequestFields (path : String) : Array Codec.Hpack.HeaderField :=
  #[headerField ":method" "GET", headerField ":scheme" "https",
    headerField ":authority" "h2.test", headerField ":path" path]

def openStreamExcept (state : State) (streamId : UInt32) (block : ByteArray)
    (endStream : Bool) : Except ServerError (State × Array Action) :=
  step state (.frame (headersFrame streamId block endStream true))

/-! ## Action extraction -/

def deliverHeads (actions : Array Action) : Array (UInt32 × RequestHead × Bool) :=
  actions.filterMap fun action =>
    match action with
    | .deliverHead streamId head endStream => some (streamId, head, endStream)
    | _ => none

def deliverTrailersList (actions : Array Action) : Array (UInt32 × Array Http.Header) :=
  actions.filterMap fun action =>
    match action with
    | .deliverTrailers streamId trailers => some (streamId, trailers)
    | _ => none

def deliverBodies (actions : Array Action) : Array (UInt32 × Nat × ByteArray × Bool) :=
  actions.filterMap fun action =>
    match action with
    | .deliverBody streamId offset bytes endStream => some (streamId, offset, bytes, endStream)
    | _ => none

def publishes (actions : Array Action) : Array (UInt32 × Except ServerError Unit) :=
  actions.filterMap fun action =>
    match action with
    | .publish streamId outcome => some (streamId, outcome)
    | _ => none

def windowUpdates (actions : Array Action) : Array (UInt32 × Nat) :=
  actions.filterMap fun action =>
    match action with
    | .writeFrame frame =>
      if frame.frameType == .windowUpdate then
        some (frame.streamId,
          (Http.H2.readUInt32 frame.payload 0 &&& Codec.maxStreamId).toNat)
      else none
    | _ => none

def dataFrames (actions : Array Action) : Array Codec.Frame :=
  actions.filterMap fun action =>
    match action with
    | .writeFrame frame => if frame.frameType == .data then some frame else none
    | _ => none

def checkSingleBodyDelivery (label : String) (actions : Array Action)
    (expectedStream : UInt32) (expectedOffset : Nat) (expectedBytes : ByteArray)
    (expectedEndStream : Bool) : IO Bool := do
  match deliverBodies actions with
  | #[ (streamId, offset, bytes, endStream) ] =>
      let a ← checkEq (label ++ ": stream") expectedStream streamId
      let b ← checkEq (label ++ ": offset") expectedOffset offset
      let c ← checkEqBytes (label ++ ": bytes") expectedBytes bytes
      let d ← checkEq (label ++ ": END_STREAM") expectedEndStream endStream
      pure (a && b && c && d)
  | deliveries =>
      failRow label s!"expected one body delivery, got {deliveries.size}"

def checkSingleData (label : String) (actions : Array Action) (expectedStream : UInt32)
    (expectedPayload : ByteArray) (expectedEndStream : Bool) : IO Bool := do
  match dataFrames actions with
  | #[frame] =>
      let a ← checkEq (label ++ ": stream") expectedStream frame.streamId
      let b ← checkEqBytes (label ++ ": payload") expectedPayload frame.payload
      let expectedFlags :=
        if expectedEndStream then Codec.Flags.endStream else Codec.Flags.none
      let c ← checkEq (label ++ ": flags") expectedFlags frame.flags
      pure (a && b && c)
  | frames =>
      failRow label s!"expected exactly one DATA frame, got {frames.size}"

/-! ## Scenario 1 — handshake answer -/

def handshakeAdvertisedCase : IO Bool := do
  let frameSize := 20000
  let window := 1234
  let concurrency := 7
  let server : ServerSettings :=
    { maxFrameSize := frameSize, initialWindowSize := window,
      maxConcurrentStreams := some concurrency }
  let expected : Array Codec.Settings.Setting :=
    #[ { id := .maxFrameSize, value := UInt32.ofNat frameSize },
       { id := .initialWindowSize, value := UInt32.ofNat window },
       { id := .maxConcurrentStreams, value := UInt32.ofNat concurrency } ]
  let a ← checkEq
    "H2S1 handshake: advertisedSettings carries exactly the configured limits"
    expected (advertisedSettings server)
  let b ← checkTrue
    "H2S1 handshake: advertisedSettings never carries ENABLE_PUSH"
    (!(advertisedSettings server).any fun setting => setting.id == .enablePush)
  let serverNoLimit : ServerSettings :=
    { maxFrameSize := frameSize, initialWindowSize := window }
  let expectedNoLimit : Array Codec.Settings.Setting :=
    #[ { id := .maxFrameSize, value := UInt32.ofNat frameSize },
       { id := .initialWindowSize, value := UInt32.ofNat window } ]
  let c ← checkEq
    "H2S1 handshake: advertisedSettings omits MAX_CONCURRENT_STREAMS when unconfigured"
    expectedNoLimit (advertisedSettings serverNoLimit)
  pure (a && b && c)

def handshakeAcceptCase : IO Bool := do
  let frameSize := 20000
  let window := 1234
  let server : ServerSettings :=
    { maxFrameSize := frameSize, initialWindowSize := window }
  let clientFrameSize := 32768
  let clientWindow := 8192
  let clientInput : Array Codec.Settings.Setting :=
    #[ { id := .enablePush, value := 0 },
       { id := .initialWindowSize, value := UInt32.ofNat clientWindow },
       { id := .maxFrameSize, value := UInt32.ofNat clientFrameSize } ]
  match Codec.Settings.frame clientInput with
  | .error error =>
      failRow "H2S1 handshake: client initial SETTINGS encode" (reprStr error)
  | .ok initialFrame =>
      match Codec.Settings.frame (advertisedSettings server) with
      | .error error =>
          failRow "H2S1 handshake: server SETTINGS encode" (reprStr error)
      | .ok serverFrame =>
          let expectedClient : ClientSettings :=
            { maxFrameSize := clientFrameSize, initialWindowSize := clientWindow,
              maxConcurrentStreams := none }
          let expectedAnswer : Array Codec.Frame :=
            #[serverFrame, Codec.Settings.ackFrame]
          match handshakeAnswer server with
          | .error error =>
              failRow "H2S1 handshake: handshakeAnswer succeeds" (reprStr error)
          | .ok answer =>
              let a ← checkFramesEq
                "H2S1 handshake: handshakeAnswer emits the server SETTINGS then the client SETTINGS ACK"
                expectedAnswer answer
              match acceptClientHandshake server connectionPreface initialFrame with
              | .error error =>
                  failRow "H2S1 handshake: acceptClientHandshake accepts a valid client handshake"
                    (reprStr error)
              | .ok (client, acceptedAnswer) =>
                  let b ← checkEq
                    "H2S1 handshake: accepted client limits bind the peer's SETTINGS"
                    expectedClient client
                  let c ← checkFramesEq
                    "H2S1 handshake: acceptClientHandshake returns the server answer frames"
                    expectedAnswer acceptedAnswer
                  pure (a && b && c)

def handshakeRefusalCase : IO Bool := do
  let server : ServerSettings := {}
  let validFrameResult := Codec.Settings.frame #[{ id := .enablePush, value := 0 }]
  match validFrameResult with
  | .error error => failRow "H2S1 handshake: client SETTINGS encode" (reprStr error)
  | .ok initialFrame =>
      let wrongPreface := "PRI * HTTP/2.0\r\n\r\nSM\r\n\r".toUTF8
      let prefaceResult : Except ServerError Unit := validateClientPreface wrongPreface
      let a ←
        match prefaceResult with
        | .error .prefaceMismatch =>
            passRow "H2S1 handshake: a wrong preface is .prefaceMismatch"
        | .error other =>
            failRow "H2S1 handshake: a wrong preface is .prefaceMismatch"
              s!"got {reprStr other}"
        | .ok () =>
            failRow "H2S1 handshake: a wrong preface is .prefaceMismatch" "got an accepted preface"
      match acceptClientHandshake server wrongPreface initialFrame with
      | .error .prefaceMismatch =>
          let b ← passRow
            "H2S1 handshake: acceptClientHandshake refuses a wrong preface as .prefaceMismatch"
          let pingFrame : Codec.Frame :=
            { frameType := .ping, flags := Codec.Flags.none, streamId := 0,
              payload := ByteArray.mk (Array.replicate 8 (0 : UInt8)) }
          let c ←
            match validateInitialSettings pingFrame with
            | .error (.protocol (.unexpectedFrame frameType streamId)) => do
                let typeOk ← checkEq
                  "H2S1 handshake: a non-SETTINGS first frame is refused with its frame type"
                  Codec.FrameType.ping frameType
                let streamOk ← checkEq
                  "H2S1 handshake: a non-SETTINGS first frame is refused with its stream id"
                  (0 : UInt32) streamId
                pure (typeOk && streamOk)
            | .error other =>
                failRow "H2S1 handshake: a non-SETTINGS first frame is refused as unexpectedFrame"
                  s!"got {reprStr other}"
            | .ok _ =>
                failRow "H2S1 handshake: a non-SETTINGS first frame is refused as unexpectedFrame"
                  "got an accepted ClientSettings"
          let d ←
            match validateInitialSettings Codec.Settings.ackFrame with
            | .error (.protocol .unexpectedSettingsAck) =>
                passRow "H2S1 handshake: a SETTINGS ACK as the first frame is refused as unexpectedSettingsAck"
            | .error other =>
                failRow "H2S1 handshake: a SETTINGS ACK as the first frame is refused as unexpectedSettingsAck"
                  s!"got {reprStr other}"
            | .ok _ =>
                failRow "H2S1 handshake: a SETTINGS ACK as the first frame is refused as unexpectedSettingsAck"
                  "got an accepted ClientSettings"
          pure (a && b && c && d)
      | .error other =>
          let b ← failRow
            "H2S1 handshake: acceptClientHandshake refuses a wrong preface as .prefaceMismatch"
            s!"got {reprStr other}"
          pure (a && b)
      | .ok _ =>
          let b ← failRow
            "H2S1 handshake: acceptClientHandshake refuses a wrong preface as .prefaceMismatch"
            "got an accepted handshake"
          pure (a && b)

def handshakeAckStateCase : IO Bool := do
  let state0 := initialState defaultServer defaultClient
  let a ← checkTrue
    "H2S1 handshake: initialState starts with serverSettingsAcknowledged false"
    (!state0.serverSettingsAcknowledged)
  match step state0 (.frame Codec.Settings.ackFrame) with
  | .error error =>
      failRow "H2S1 handshake: a SETTINGS ACK frame is accepted" (reprStr error)
  | .ok (state1, _) =>
      let b ← checkTrue
        "H2S1 handshake: a SETTINGS ACK frame flips serverSettingsAcknowledged"
        state1.serverSettingsAcknowledged
      pure (a && b)

/-! ## Scenario 2 — request-head rules -/

def acceptedMethodText := "POST"
def acceptedScheme := "https"
def acceptedAuthority := "api.example.test:8443"
def acceptedPath := "/items?x=1"
def acceptedRegularPairs : Array (String × String) :=
  #[("x-one", "alpha"), ("te", "trailers"), ("x-two", "beta")]

def acceptedRequestFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":method" acceptedMethodText,
    headerField ":scheme" acceptedScheme,
    headerField ":authority" acceptedAuthority,
    headerField ":path" acceptedPath]
    ++ pairsToFields acceptedRegularPairs

def acceptedRequestHead : Except String RequestHead := do
  let method ←
    match Http.Method.ofString? acceptedMethodText with
    | some method => pure method
    | none => throw s!"invalid method fixture {acceptedMethodText}"
  let headers ←
    match buildHeaders acceptedRegularPairs.toList with
    | .ok headers => pure headers
    | .error error => throw s!"invalid header fixture {reprStr error}"
  pure
    { method := method, scheme := acceptedScheme, authority := acceptedAuthority,
      path := acceptedPath, headers := headers }

def requestHeadAcceptedCase : IO Bool := do
  match acceptedRequestHead with
  | .error detail => failRow "H2S1 request head: fixture builds" detail
  | .ok expectedHead =>
      let state := initialState defaultServer defaultClient
      let frame := headersFrame 1 (encodeBlock acceptedRequestFields) true true
      match step state (.frame frame) with
      | .error error => failRow "H2S1 request head: well-formed block accepted" (reprStr error)
      | .ok (_, actions) =>
          let a ← checkEq
            "H2S1 request head: a well-formed block delivers exactly one deliverHead"
            #[ (1, expectedHead, true) ] (deliverHeads actions)
          let ids ← checkEq
            "H2S1 request head: the delivered head binds pseudo-fields and regular wire order"
            (1 : UInt32) (match deliverHeads actions with | #[ (id, _, _) ] => id | _ => 0)
          let fields ← checkEq
            "H2S1 request head: the delivered head carries the constructed RequestHead"
            expectedHead (match deliverHeads actions with | #[ (_, head, _) ] => head | _ => expectedHead)
          pure (a && ids && fields)

def requestHeadRefusalCase (label : String) (fields : Array Codec.Hpack.HeaderField)
    (expected : RequestHeadError) : IO Bool := do
  let state := initialState defaultServer defaultClient
  let frame := headersFrame 1 (encodeBlock fields) true true
  match step state (.frame frame) with
  | .error (.requestHead error) => checkEq label expected error
  | .error other =>
      failRow label s!"expected .requestHead {reprStr expected}, got {reprStr other}"
  | .ok _ =>
      failRow label s!"expected .requestHead {reprStr expected}, got an accepted step"

def requestHeadRefusalsCase : IO Bool := do
  let afterName := ":scheme"
  let a ← requestHeadRefusalCase
    "H2S1 request head: a pseudo-header after a regular field is pseudoAfterRegular"
    #[headerField ":method" "GET", headerField "x-early" "1",
      headerField afterName "https", headerField ":authority" "a.test",
      headerField ":path" "/"]
    (.pseudoAfterRegular afterName)
  let dupName := ":method"
  let b ← requestHeadRefusalCase
    "H2S1 request head: a duplicate pseudo-header is duplicatePseudo"
    #[headerField dupName "GET", headerField dupName "POST",
      headerField ":scheme" "https", headerField ":authority" "a.test",
      headerField ":path" "/"]
    (.duplicatePseudo dupName)
  let unknownName := ":protocol"
  let c ← requestHeadRefusalCase
    "H2S1 request head: an unknown pseudo-header is unknownPseudo"
    (#[headerField ":method" "GET", headerField ":scheme" "https",
       headerField ":authority" "a.test", headerField ":path" "/",
       headerField unknownName "websocket"])
    (.unknownPseudo unknownName)
  let upperName := "X-Thing"
  let d ← requestHeadRefusalCase
    "H2S1 request head: an uppercase field name is uppercaseFieldName"
    (#[headerField ":method" "GET", headerField ":scheme" "https",
       headerField ":authority" "a.test", headerField ":path" "/",
       headerField upperName "value"])
    (.uppercaseFieldName upperName)
  let connName := "connection"
  let e ← requestHeadRefusalCase
    "H2S1 request head: a connection-specific field is connectionSpecificHeader"
    (#[headerField ":method" "GET", headerField ":scheme" "https",
       headerField ":authority" "a.test", headerField ":path" "/",
       headerField connName "close"])
    (.connectionSpecificHeader connName)
  let teName := "te"
  let teValue := "gzip"
  let f ← requestHeadRefusalCase
    "H2S1 request head: a te field other than trailers is teNotTrailers"
    (#[headerField ":method" "GET", headerField ":scheme" "https",
       headerField ":authority" "a.test", headerField ":path" "/",
       headerField teName teValue])
    (.teNotTrailers teValue)
  let forbiddenScheme := ":scheme"
  let g ← requestHeadRefusalCase
    "H2S1 request head: CONNECT carrying :scheme is forbiddenPseudo"
    #[headerField ":method" "CONNECT", headerField ":authority" "a.test:443",
      headerField forbiddenScheme "https"]
    (.forbiddenPseudo forbiddenScheme)
  let forbiddenPath := ":path"
  let h ← requestHeadRefusalCase
    "H2S1 request head: CONNECT carrying :path is forbiddenPseudo"
    #[headerField ":method" "CONNECT", headerField ":authority" "a.test:443",
      headerField forbiddenPath "/"]
    (.forbiddenPseudo forbiddenPath)
  let i ← requestHeadRefusalCase
    "H2S1 request head: a non-CONNECT request missing :method is missingPseudo"
    #[headerField ":scheme" "https", headerField ":authority" "a.test",
      headerField ":path" "/"]
    (.missingPseudo ":method")
  let j ← requestHeadRefusalCase
    "H2S1 request head: a non-CONNECT request missing :scheme is missingPseudo"
    #[headerField ":method" "GET", headerField ":authority" "a.test",
      headerField ":path" "/"]
    (.missingPseudo ":scheme")
  let k ← requestHeadRefusalCase
    "H2S1 request head: a non-CONNECT request missing :authority is missingPseudo"
    #[headerField ":method" "GET", headerField ":scheme" "https",
      headerField ":path" "/"]
    (.missingPseudo ":authority")
  let l ← requestHeadRefusalCase
    "H2S1 request head: a non-CONNECT request missing :path is missingPseudo"
    #[headerField ":method" "GET", headerField ":scheme" "https",
      headerField ":authority" "a.test"]
    (.missingPseudo ":path")
  let m ← do
    let connectAuthority := "a.test:443"
    let state := initialState defaultServer defaultClient
    let fields := #[headerField ":method" "CONNECT", headerField ":authority" connectAuthority]
    match step state (.frame (headersFrame 1 (encodeBlock fields) true true)) with
    | .error error =>
        failRow "H2S1 request head: a CONNECT with :method and :authority is accepted"
          (reprStr error)
    | .ok (_, actions) =>
        match deliverHeads actions with
        | #[ (_, head, true) ] => do
            let methodOk ←
              match Http.Method.ofString? "CONNECT" with
              | some method =>
                  checkEq "H2S1 request head: CONNECT binds :method to the extension method"
                    method head.method
              | none =>
                  failRow "H2S1 request head: CONNECT fixture method parses" "Method.ofString? refused"
            let authorityOk ← checkEq
              "H2S1 request head: CONNECT binds :authority"
              connectAuthority head.authority
            let schemeOk ← checkEq
              "H2S1 request head: CONNECT leaves :scheme empty"
              "" head.scheme
            let pathOk ← checkEq
              "H2S1 request head: CONNECT leaves :path empty"
              "" head.path
            pure (methodOk && authorityOk && schemeOk && pathOk)
        | _ =>
            failRow "H2S1 request head: a CONNECT with :method and :authority is accepted"
              "expected one deliverHead"
  pure (a && b && c && d && e && f && g && h && i && j && k && l && m)

def requestHeadFragmentedCase : IO Bool := do
  match acceptedRequestHead with
  | .error detail => failRow "H2S1 request head: fragmented fixture builds" detail
  | .ok expectedHead =>
      let block := encodeBlock acceptedRequestFields
      let split := block.size / 2
      if split == 0 || split >= block.size then
        failRow "H2S1 request head: fragmented block splits" s!"block size {block.size}"
      else
        let state := initialState defaultServer defaultClient
        let first := headersFrame 1 (block.extract 0 split) false false
        match step state (.frame first) with
        | .error error =>
            failRow "H2S1 request head: HEADERS fragment is accepted" (reprStr error)
        | .ok (state1, actions1) =>
            let a ← checkEq
              "H2S1 request head: an incomplete HEADERS block delivers no head yet"
              (#[] : Array (UInt32 × RequestHead × Bool)) (deliverHeads actions1)
            let second := continuationFrame 1 (block.extract split block.size) true
            match step state1 (.frame second) with
            | .error error =>
                failRow "H2S1 request head: final CONTINUATION is accepted" (reprStr error)
            | .ok (_, actions2) =>
                let b ← checkEq
                  "H2S1 request head: a fragmented HEADERS + CONTINUATION block delivers one head"
                  #[ (1, expectedHead, false) ] (deliverHeads actions2)
                pure (a && b)

def requestHeadTrailersCase : IO Bool := do
  let trailerPairs : Array (String × String) :=
    #[("x-trailer-one", "v1"), ("x-trailer-two", "v2")]
  let trailerFields := pairsToFields trailerPairs
  let trailerBlock := encodeBlock trailerFields
  let state := initialState defaultServer defaultClient
  match openStreamExcept state 1 (encodeBlock acceptedRequestFields) false with
  | .error error =>
      failRow "H2S1 request head: opening the stream for trailers succeeds" (reprStr error)
  | .ok (openState, _) =>
      match buildHeaders trailerPairs.toList with
      | .error error =>
          failRow "H2S1 request head: trailers fixture builds" (reprStr error)
      | .ok expectedTrailers =>
          let trailerFrame := headersFrame 1 trailerBlock true true
          match step openState (.frame trailerFrame) with
          | .error error =>
              failRow "H2S1 request head: END_STREAM trailers on an active stream are accepted"
                (reprStr error)
          | .ok (_, actions) =>
              let a ← checkEq
                "H2S1 request head: a second block on an active stream delivers deliverTrailers"
                #[ (1, expectedTrailers) ] (deliverTrailersList actions)
              let b ← checkEq
                "H2S1 request head: the trailers block delivers no second deliverHead"
                (#[] : Array (UInt32 × RequestHead × Bool)) (deliverHeads actions)
              let noEndFrame := headersFrame 1 trailerBlock false true
              let c ←
                match step openState (.frame noEndFrame) with
                | .error (.protocol .trailersWithoutEndStream) =>
                    passRow "H2S1 request head: a trailers block without END_STREAM is refused"
                | .error other =>
                    failRow "H2S1 request head: a trailers block without END_STREAM is refused"
                      s!"got {reprStr other}"
                | .ok _ =>
                    failRow "H2S1 request head: a trailers block without END_STREAM is refused"
                      "got an accepted step"
              let pseudoName := ":path"
              let pseudoFields := #[headerField pseudoName "/oops"]
              let pseudoFrame := headersFrame 1 (encodeBlock pseudoFields) true true
              let d ←
                match step openState (.frame pseudoFrame) with
                | .error (.protocol (.invalidPseudoField name)) => do
                    let got ← checkEq
                      "H2S1 request head: a pseudo-header in trailers is invalidPseudoField"
                      pseudoName name
                    pure got
                | .error other =>
                    failRow "H2S1 request head: a pseudo-header in trailers is invalidPseudoField"
                      s!"got {reprStr other}"
                | .ok _ =>
                    failRow "H2S1 request head: a pseudo-header in trailers is invalidPseudoField"
                      "got an accepted step"
              pure (a && b && c && d)

/-! ## Scenario 3 — offset contiguity and credit withholding -/

def bodyContiguityCase : IO Bool := do
  let state := initialState defaultServer defaultClient
  match openStreamExcept state 1 (encodeBlock (basicRequestFields "/body")) false with
  | .error error => failRow "H2S1 body: opening the request stream succeeds" (reprStr error)
  | .ok (openState, _) =>
      let firstBytes := "hello".toUTF8
      let secondBytes := "world!".toUTF8
      let padLength := 3
      let firstFrame := paddedDataFrame 1 firstBytes padLength false
      let secondFrame := dataFrame 1 secondBytes true
      let firstWire := 1 + firstBytes.size + padLength
      let secondWire := secondBytes.size
      match step openState (.frame firstFrame) with
      | .error error => failRow "H2S1 body: padded DATA is accepted" (reprStr error)
      | .ok (s1, a1) =>
          let a ← checkSingleBodyDelivery
            "H2S1 body: padded DATA delivers its application octets at offset 0"
            a1 1 0 firstBytes false
          let b ← checkEq
            "H2S1 body: a DATA step that charged credit emits no WINDOW_UPDATE write"
            (#[] : Array (UInt32 × Nat)) (windowUpdates a1)
          let c ← checkEq
            "H2S1 body: unconsumedBodyOctets counts delivered application octets"
            firstBytes.size (s1.unconsumedBodyOctets 1)
          let d ← checkEq
            "H2S1 body: withheldReceiveCredit counts the charged wire payload including padding"
            firstWire (s1.withheldReceiveCredit 1)
          match step s1 (.frame secondFrame) with
          | .error error => failRow "H2S1 body: unpadded DATA is accepted" (reprStr error)
          | .ok (s2, a2) =>
              let firstOffset := 0
              let firstLength := firstBytes.size
              let e ← checkSingleBodyDelivery
                "H2S1 body: the next DATA piece's offset is the previous offset plus its length"
                a2 1 (firstOffset + firstLength) secondBytes true
              let f ← checkEq
                "H2S1 body: the second DATA step emits no WINDOW_UPDATE write"
                (#[] : Array (UInt32 × Nat)) (windowUpdates a2)
              let g ← checkEq
                "H2S1 body: unconsumedBodyOctets accumulates delivered application octets"
                (firstBytes.size + secondBytes.size) (s2.unconsumedBodyOctets 1)
              let h ← checkEq
                "H2S1 body: withheldReceiveCredit accumulates the charged wire payload"
                (firstWire + secondWire) (s2.withheldReceiveCredit 1)
              let consumed := firstBytes.size + secondBytes.size
              let paddingReleased :=
                (firstWire - firstBytes.size) + (secondWire - secondBytes.size)
              let expectedGrant := consumed + paddingReleased
              match step s2 (.bodyConsumed 1 consumed) with
              | .error error =>
                  failRow "H2S1 body: bodyConsumed accepts the delivered octets" (reprStr error)
              | .ok (s3, a3) =>
                  let i ← checkEq
                    "H2S1 body: bodyConsumed emits one stream and one connection WINDOW_UPDATE with consumed octets plus released padding"
                    #[ (1, expectedGrant), (0, expectedGrant) ] (windowUpdates a3)
                  let j ← checkEq
                    "H2S1 body: unconsumedBodyOctets drops to zero after consumption"
                    0 (s3.unconsumedBodyOctets 1)
                  let k ← checkEq
                    "H2S1 body: withheldReceiveCredit drops to zero for the consumed amount"
                    0 (s3.withheldReceiveCredit 1)
                  pure (a && b && c && d && e && f && g && h && i && j && k)

/-! ## Scenario 4 — connection-level refusal and once-only outcomes -/

def windowRefusalCheck (label : String) (server : ServerSettings)
    (makeFrame : Unit → Codec.Frame) : IO Bool := do
  let state := initialState server defaultClient
  match openStreamExcept state 1 (encodeBlock (basicRequestFields "/window")) false with
  | .error error => failRow label s!"opening the request stream failed: {reprStr error}"
  | .ok (openState, _) =>
      match step openState (.frame (makeFrame ())) with
      | .ok _ =>
          failRow label "expected a connection-level flow-control refusal, got an accepted step"
      | .error error =>
          match error with
          | .protocol (.flowControl _) =>
              let a ← passRow
                s!"{label}: DATA above a receive window is refused as .protocol (.flowControl _)"
              let (closed, outcomes) := failAll openState error
              let b ← checkTrue
                s!"{label}: failAll marks the connection closed"
                closed.isClosed
              let expectedOutcomes : Array (UInt32 × Except ServerError Unit) :=
                #[ (1, .error error) ]
              let c ← checkOutcomesEq
                s!"{label}: failAll publishes the same typed error for the active stream"
                expectedOutcomes outcomes
              let (closedAgain, more) := failAll closed error
              let d ← checkTrue
                s!"{label}: a second failAll on the closed state publishes nothing more"
                (more.isEmpty && closedAgain.isClosed)
              pure (a && b && c && d)
          | other =>
              failRow label s!"expected .protocol (.flowControl _), got {reprStr other}"

def streamWindowRefusalCase : IO Bool := do
  let window := 4
  let server : ServerSettings := { initialWindowSize := window }
  let over := window + 1
  let payload := ByteArray.mk (Array.replicate over (0 : UInt8))
  windowRefusalCheck
    "H2S1 refusal (stream window)"
    server
    (fun _ => dataFrame 1 payload false)

def connectionWindowRefusalCase : IO Bool := do
  let connectionWindow := defaultInitialWindowSize
  let over := connectionWindow + 1
  let server : ServerSettings :=
    { maxFrameSize := over + 10, initialWindowSize := over + 10 }
  let payload := ByteArray.mk (Array.replicate over (0 : UInt8))
  windowRefusalCheck
    "H2S1 refusal (connection window)"
    server
    (fun _ => dataFrame 1 payload false)

def openTwoStreamsExcept : Except ServerError State := do
  let state0 := initialState defaultServer defaultClient
  let (s1, _) ← openStreamExcept state0 1 (encodeBlock (basicRequestFields "/one")) false
  let (s3, _) ← openStreamExcept s1 3 (encodeBlock (basicRequestFields "/three")) false
  pure s3

def failAllOutcomesCase : IO Bool := do
  match openTwoStreamsExcept with
  | .error error => failRow "H2S1 failAll: opening two streams succeeds" (reprStr error)
  | .ok state =>
      let failure : ServerError := .protocol (.flowControl "test connection failure")
      let (closed, outcomes) := failAll state failure
      let a ← checkTrue "H2S1 failAll: two active streams are both active before failAll"
        (state.streamActive 1 && state.streamActive 3)
      let b ← checkTrue "H2S1 failAll: the connection is closed" closed.isClosed
      let expectedBoth : Array (UInt32 × Except ServerError Unit) :=
        #[ (1, .error failure), (3, .error failure) ]
      let c ← checkOutcomesEq
        "H2S1 failAll: two active streams publish exactly one terminal outcome each with the same typed error"
        expectedBoth outcomes
      let resetCode : UInt32 := 8
      match step state (.frame (rstStreamFrame 1 resetCode)) with
      | .error error =>
          failRow "H2S1 failAll: RST_STREAM retires stream 1" (reprStr error)
      | .ok (retiredState, retireActions) =>
          let expectedReset : Array (UInt32 × Except ServerError Unit) :=
            #[ (1, .error (.protocol (.reset resetCode))) ]
          let d ← checkOutcomesEq
            "H2S1 failAll: RST_STREAM publishes stream 1's reset outcome once"
            expectedReset (publishes retireActions)
          let e ← checkTrue
            "H2S1 failAll: the reset stream is retired while its sibling stays active"
            (!retiredState.streamActive 1 && retiredState.streamActive 3)
          let (_, remainingOutcomes) := failAll retiredState failure
          let expectedRemaining : Array (UInt32 × Except ServerError Unit) :=
            #[ (3, .error failure) ]
          let f ← checkOutcomesEq
            "H2S1 failAll: a stream already retired never receives a second outcome"
            expectedRemaining remainingOutcomes
          pure (a && b && c && d && e && f)

/-! ## Scenario 5 — response send window -/

def readyForResponse (client : ClientSettings) : Except ServerError State := do
  let state0 := initialState defaultServer client
  let (s1, _) ← openStreamExcept state0 1 (encodeBlock (basicRequestFields "/response")) true
  let status : Http.Status := { code := 200 }
  let (s2, _) ← step s1 (.responseHead 1 status #[] false)
  pure s2

def responseBytesOfSize (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

def checkResponseAccessors (label : String) (state : State) (id : UInt32)
    (expectedPending expectedCredit : Nat) : IO Bool := do
  match responseAccessorSnapshot state id with
  | some (maxPending, pending, credit) =>
      let a ← checkEq (label ++ ": maxResponsePendingBytes") 65536 maxPending
      let b ← checkEq (label ++ ": responsePendingBytes") expectedPending pending
      let c ← checkEq (label ++ ": responseCredit") expectedCredit credit
      pure (a && b && c)
  | none =>
      failRow (label ++ ": public response accessors are present")
        "maxResponsePendingBytes/State.responsePendingBytes/State.responseCredit are absent at this revision (new surface)"

def checkInvalidEventRefusal (label : String)
    (result : Except ServerError (State × Array Action)) : IO Bool :=
  match result with
  | .error (.invalidEvent _) => passRow label
  | .error other =>
      failRow label s!"expected .error (.invalidEvent _), got .error {reprStr other}"
  | .ok _ =>
      failRow label "expected .error (.invalidEvent _), got an accepted step"

def responsePendingBoundCase : IO Bool := do
  let bound := 65536
  let zeroWindow : ClientSettings := { initialWindowSize := 0 }
  let mut ok := true
  match readyForResponse zeroWindow with
  | .error error =>
      let _ ← failRow "H2S1 pending bound: request stream is ready" (reprStr error)
      pure false
  | .ok ready =>
      -- Initial accessors: no buffered body, full bound available.
      ok := (← checkResponseAccessors "H2S1 pending bound: initially"
        ready 1 0 bound) && ok
      -- In-bound chunks totaling exactly the bound are accepted while the stream window is zero.
      let firstHalf := responseBytesOfSize 32768 1
      let secondHalf := responseBytesOfSize 32768 2
      match step ready (.responseChunk 1 firstHalf false) with
      | .error error =>
          ok := (← failRow "H2S1 pending bound: first half at the bound is accepted"
            (reprStr error)) && ok
      | .ok (s1, a1) =>
          ok := (← checkFramesEq "H2S1 pending bound: a zero-window chunk emits no DATA action"
            (#[] : Array Codec.Frame) (dataFrames a1)) && ok
          ok := (← checkResponseAccessors "H2S1 pending bound: after 32768 buffered"
            s1 1 32768 (bound - 32768)) && ok
          match step s1 (.responseChunk 1 secondHalf false) with
          | .error error =>
              ok := (← failRow "H2S1 pending bound: second half reaches exactly the bound"
                (reprStr error)) && ok
          | .ok (s2, a2) =>
              ok := (← checkFramesEq "H2S1 pending bound: reaching the bound emits no DATA action"
                (#[] : Array Codec.Frame) (dataFrames a2)) && ok
              ok := (← checkResponseAccessors "H2S1 pending bound: at exactly the bound"
                s2 1 bound 0) && ok
              -- One octet beyond the bound is refused as a typed local event refusal.
              let overOne := responseBytesOfSize 1 3
              let refused := step s2 (.responseChunk 1 overOne false)
              ok := (← checkInvalidEventRefusal
                "H2S1 pending bound: one octet beyond the bound is refused as .invalidEvent"
                refused) && ok
              ok := (← checkResponseAccessors
                "H2S1 pending bound: the refused chunk is not buffered and the bound stays full"
                s2 1 bound 0) && ok
      -- An over-bound first chunk from an empty pending buffer is refused, not buffered.
      let overFirst := responseBytesOfSize (bound + 1) 4
      let refusedFirst := step ready (.responseChunk 1 overFirst false)
      ok := (← checkInvalidEventRefusal
        "H2S1 pending bound: an over-bound first chunk is refused as .invalidEvent"
        refusedFirst) && ok
      ok := (← checkResponseAccessors
        "H2S1 pending bound: the refused first chunk leaves pending at zero"
        ready 1 0 bound) && ok
      -- A partial fill accepted, then the exact remainder accepted to reach the bound.
      let partialChunk := responseBytesOfSize 100 5
      match step ready (.responseChunk 1 partialChunk false) with
      | .error error =>
          ok := (← failRow "H2S1 pending bound: an in-bound partial chunk is accepted"
            (reprStr error)) && ok
      | .ok (s3, _) =>
          ok := (← checkResponseAccessors "H2S1 pending bound: partial fill accessors"
            s3 1 100 (bound - 100)) && ok
          let remainder := responseBytesOfSize (bound - 100) 6
          match step s3 (.responseChunk 1 remainder false) with
          | .error error =>
              ok := (← failRow "H2S1 pending bound: the remainder to the bound is accepted"
                (reprStr error)) && ok
          | .ok (s4, _) =>
              ok := (← checkResponseAccessors "H2S1 pending bound: exact remainder reaches the bound"
                s4 1 bound 0) && ok
              let refusedAgain := step s4 (.responseChunk 1 (responseBytesOfSize 1 7) false)
              ok := (← checkInvalidEventRefusal
                "H2S1 pending bound: another chunk after the exact remainder is refused as .invalidEvent"
                refusedAgain) && ok
      -- Existing send-window remainder is reflected by the accessors, and retirement reports 0.
      let creditWindow : ClientSettings := { initialWindowSize := 4 }
      match readyForResponse creditWindow with
      | .error error =>
          ok := (← failRow "H2S1 pending bound: windowed response stream is ready"
            (reprStr error)) && ok
      | .ok windowReady =>
          let body := "abcdef".toUTF8
          match step windowReady (.responseChunk 1 body true) with
          | .error error =>
              ok := (← failRow "H2S1 pending bound: windowed response chunk is accepted"
                (reprStr error)) && ok
          | .ok (w1, _) =>
              let firstLen := min body.size 4
              let remainder := body.size - firstLen
              ok := (← checkResponseAccessors
                "H2S1 pending bound: accessors report the buffered remainder above the window"
                w1 1 remainder (bound - remainder)) && ok
              match step w1 (.frame (windowUpdateFrame 1 1)) with
              | .error error =>
                  ok := (← failRow "H2S1 pending bound: WINDOW_UPDATE is accepted"
                    (reprStr error)) && ok
              | .ok (w2, _) =>
                  ok := (← checkResponseAccessors
                    "H2S1 pending bound: accessors shrink after a WINDOW_UPDATE drains one octet"
                    w2 1 (remainder - 1) (bound - (remainder - 1))) && ok
                  match step w2 (.frame (windowUpdateFrame 1 1)) with
                  | .error error =>
                      ok := (← failRow "H2S1 pending bound: final WINDOW_UPDATE is accepted"
                        (reprStr error)) && ok
                  | .ok (w3, _) =>
                      ok := (← checkResponseAccessors
                        "H2S1 pending bound: a completed retired stream reports pending and credit 0"
                        w3 1 0 0) && ok
      -- A reset stream reports pending and credit 0.
      match step ready (.frame (rstStreamFrame 1 8)) with
      | .error error =>
          ok := (← failRow "H2S1 pending bound: RST_STREAM retires the stream"
            (reprStr error)) && ok
      | .ok (retired, _) =>
          ok := (← checkResponseAccessors
            "H2S1 pending bound: a reset retired stream reports pending and credit 0"
            retired 1 0 0) && ok
      pure ok

def responseWindowPartialCase : IO Bool := do
  let credit := 4
  let client : ClientSettings := { initialWindowSize := credit }
  let body := "abcdef".toUTF8
  match readyForResponse client with
  | .error error => failRow "H2S1 send window: request stream is ready" (reprStr error)
  | .ok ready =>
      match step ready (.responseChunk 1 body true) with
      | .error error => failRow "H2S1 send window: response chunk is accepted" (reprStr error)
      | .ok (s3, a3) =>
          let firstLen := min body.size credit
          let firstPayload := body.extract 0 firstLen
          let a ← checkSingleData
            "H2S1 send window: a response above stream credit writes only the credit"
            a3 1 firstPayload false
          let b ← checkTrue
            "H2S1 send window: the buffered remainder keeps the stream active"
            (s3.streamActive 1)
          let firstIncrement := 1
          match step s3 (.frame (windowUpdateFrame 1 firstIncrement)) with
          | .error error =>
              failRow "H2S1 send window: a peer WINDOW_UPDATE is accepted" (reprStr error)
          | .ok (s4, a4) =>
              let secondLen := min (body.size - firstLen) firstIncrement
              let secondPayload := body.extract firstLen (firstLen + secondLen)
              let c ← checkSingleData
                "H2S1 send window: a WINDOW_UPDATE releases exactly the increment it grants"
                a4 1 secondPayload false
              let secondIncrement := 1
              match step s4 (.frame (windowUpdateFrame 1 secondIncrement)) with
              | .error error =>
                  failRow "H2S1 send window: the final WINDOW_UPDATE is accepted" (reprStr error)
              | .ok (s5, a5) =>
                  let thirdLen :=
                    min (body.size - firstLen - secondLen) secondIncrement
                  let thirdPayload :=
                    body.extract (firstLen + secondLen)
                      (firstLen + secondLen + thirdLen)
                  let d ← checkSingleData
                    "H2S1 send window: END_STREAM is placed on the final DATA frame"
                    a5 1 thirdPayload true
                  let expectedPublishes : Array (UInt32 × Except ServerError Unit) :=
                    #[ (1, .ok ()) ]
                  let e ← checkOutcomesEq
                    "H2S1 send window: the completed exchange publishes .ok ()"
                    expectedPublishes (publishes a5)
                  let f ← checkTrue
                    "H2S1 send window: the completed stream is retired"
                    (!s5.streamActive 1)
                  pure (a && b && c && d && e && f)

def responseEmptyFinalCase : IO Bool := do
  let credit := 5
  let client : ClientSettings := { initialWindowSize := credit }
  let body := ByteArray.mk (Array.replicate credit (65 : UInt8))
  match readyForResponse client with
  | .error error => failRow "H2S1 send window: request stream is ready" (reprStr error)
  | .ok ready =>
      match step ready (.responseChunk 1 body false) with
      | .error error => failRow "H2S1 send window: nonfinal response chunk is accepted" (reprStr error)
      | .ok (s3, a3) =>
          let a ← checkSingleData
            "H2S1 send window: a nonfinal chunk that exactly spends credit has no END_STREAM"
            a3 1 body false
          match step s3 (.responseChunk 1 ByteArray.empty true) with
          | .error error =>
              failRow "H2S1 send window: final empty response chunk is accepted" (reprStr error)
          | .ok (s4, a4) =>
              let b ← checkSingleData
                "H2S1 send window: an empty final DATA frame carries END_STREAM when the body ends without bytes"
                a4 1 ByteArray.empty true
              let expectedPublishes : Array (UInt32 × Except ServerError Unit) :=
                #[ (1, .ok ()) ]
              let c ← checkOutcomesEq
                "H2S1 send window: the empty-final response publishes .ok ()"
                expectedPublishes (publishes a4)
              let d ← checkTrue
                "H2S1 send window: the empty-final stream is retired"
                (!s4.streamActive 1)
              pure (a && b && c && d)

/-! ## Scenario 6 — response trailers -/

def writtenFrames (actions : Array Action) : Array Codec.Frame :=
  actions.filterMap fun action =>
    match action with
    | .writeFrame frame => some frame
    | _ => none

def headerFramesOf (frames : Array Codec.Frame) : Array Codec.Frame :=
  frames.filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation

def headerBlockOf (frames : Array Codec.Frame) : ByteArray :=
  (headerFramesOf frames).foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty

def decodedHeaderFields (block : ByteArray) : Except String (Array (String × String)) :=
  match Codec.Hpack.decodeHeaders (Codec.Bytes.Slice.ofByteArray block)
      (1 <<< 20) Codec.Hpack.DynamicTable.empty 4096 with
  | .error error => .error (reprStr error)
  | .ok (fields, _) =>
      .ok (fields.map fun field =>
        (match String.fromUTF8? field.name with
          | some text => text
          | none => describeBytes field.name,
         match String.fromUTF8? field.value with
          | some text => text
          | none => describeBytes field.value))

def hasEndStream (frame : Codec.Frame) : Bool :=
  Codec.Flags.has frame.flags Codec.Flags.endStream

def hasEndHeaders (frame : Codec.Frame) : Bool :=
  Codec.Flags.has frame.flags Codec.Flags.endHeaders

def checkTrailingHeadersBlock (label : String) (frames : Array Codec.Frame)
    (streamId : UInt32) (expectedFields : Array (String × String)) : IO Bool := do
  match frames with
  | #[frame] =>
      let a ← checkEq (label ++ ": frame type") Codec.FrameType.headers frame.frameType
      let b ← checkEq (label ++ ": stream") streamId frame.streamId
      let c ← checkTrue (label ++ ": carries END_STREAM")
        (hasEndStream frame && hasEndHeaders frame)
      let d ← match decodedHeaderFields frame.payload with
        | .error message => failRow (label ++ ": decoded fields") message
        | .ok fields => checkEq (label ++ ": decoded fields in wire order") expectedFields fields
      pure (a && b && c && d)
  | other =>
      failRow label
        s!"expected exactly one trailing HEADERS frame, got {describeFrames other}"

def trailerPairs : Array (String × String) :=
  #[("X-Trail-A", "one"), ("x-trail-b", "two")]

def expectedTrailerPairs : Array (String × String) :=
  #[("x-trail-a", "one"), ("x-trail-b", "two")]

def buildTrailerHeaders (pairs : Array (String × String)) : IO (Array Http.Header) := do
  match buildHeaders pairs.toList with
  | .ok headers => pure headers
  | .error error =>
      throw (IO.userError s!"the trailer fixture was refused: {reprStr error}")

def openResponseStreamWith (client : ClientSettings) (requestEndStream : Bool) :
    Except ServerError State := do
  let state0 := initialState defaultServer client
  let (s1, _) ← openStreamExcept state0 1
    (encodeBlock (basicRequestFields "/response-trailers")) requestEndStream
  pure s1

def readyForResponseWith (client : ClientSettings) (requestEndStream : Bool) :
    Except ServerError State := do
  let s1 ← openResponseStreamWith client requestEndStream
  let status : Http.Status := { code := 200 }
  let (s2, _) ← step s1 (.responseHead 1 status #[] false)
  pure s2

def responseTrailersValidPostBodyCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  match readyForResponse defaultClient with
  | .error error =>
      failRow "H2S1 response trailers: the response stream is ready" (reprStr error)
  | .ok ready =>
      match step ready (.responseChunk 1 "ab".toUTF8 false) with
      | .error error =>
          failRow "H2S1 response trailers: first body chunk is accepted" (reprStr error)
      | .ok (s1, a1) =>
          let a ← checkEqBytes "H2S1 response trailers: first body DATA is non-final"
            "ab".toUTF8 (match dataFrames a1 with | #[f] => f.payload | _ => ByteArray.empty)
          let aFlag ← checkTrue "H2S1 response trailers: first body DATA carries no END_STREAM"
            (match dataFrames a1 with | #[f] => !hasEndStream f | _ => false)
          match step s1 (.responseChunk 1 "cd".toUTF8 false) with
          | .error error =>
              failRow "H2S1 response trailers: second body chunk is accepted" (reprStr error)
          | .ok (s2, a2) =>
              let b ← checkTrue "H2S1 response trailers: second body DATA is non-final"
                (match dataFrames a2 with | #[f] => !hasEndStream f && f.payload == "cd".toUTF8 | _ => false)
              match step s2 (.responseTrailers 1 trailers) with
              | .error error =>
                  failRow "H2S1 response trailers: valid post-body trailers are accepted"
                    (reprStr error)
              | .ok (s3, a3) =>
                  let writes := writtenFrames a3
                  let c ← checkFramesEq "H2S1 response trailers: no empty final DATA frame is emitted"
                    (#[] : Array Codec.Frame) (dataFrames a3)
                  let d ← checkEq "H2S1 response trailers: only the trailing HEADERS block is written"
                    1 (headerFramesOf writes).size
                  let e ← checkTrailingHeadersBlock "H2S1 response trailers" (headerFramesOf writes)
                    1 expectedTrailerPairs
                  let f ← checkOutcomesEq "H2S1 response trailers: the completed exchange publishes .ok ()"
                    #[ (1, .ok ()) ] (publishes a3)
                  let g ← checkTrue "H2S1 response trailers: the stream retires"
                    (!s3.streamActive 1)
                  pure (a && aFlag && b && c && d && e && f && g)

def responseTrailersMultiFrameCase : IO Bool := do
  let maxFrame := 32
  let longValue := "01234567890123456789012345678901234567890123456789012345678901234567890123456789"
  let pairs : Array (String × String) := #[("X-Long-A", longValue), ("X-Long-B", longValue)]
  let expected : Array (String × String) :=
    #[("x-long-a", longValue), ("x-long-b", longValue)]
  let trailers ← buildTrailerHeaders pairs
  let blockSize := (Http.H2.Server.encodeResponseTrailers trailers).size
  let client : ClientSettings := { maxFrameSize := maxFrame }
  match readyForResponse client with
  | .error error =>
      failRow "H2S1 response trailers multi-frame: the response stream is ready" (reprStr error)
  | .ok ready =>
      let premise ← checkTrue
        "H2S1 response trailers multi-frame: the encoded trailer block exceeds the peer frame size"
        (blockSize > maxFrame)
      match step ready (.responseChunk 1 "body".toUTF8 false) with
      | .error error =>
          failRow "H2S1 response trailers multi-frame: the body chunk is accepted" (reprStr error)
      | .ok (s1, a1) =>
          let bodyBefore ← checkTrue "H2S1 response trailers multi-frame: body DATA precedes the trailing block"
            (match dataFrames a1 with
              | #[f] => f.payload == "body".toUTF8 && !hasEndStream f
              | _ => false)
          match step s1 (.responseTrailers 1 trailers) with
          | .error error =>
              failRow "H2S1 response trailers multi-frame: trailers are accepted" (reprStr error)
          | .ok (s2, a2) =>
              let frames := headerFramesOf (writtenFrames a2)
              let a ← checkFramesEq "H2S1 response trailers multi-frame: no empty final DATA frame is emitted"
                (#[] : Array Codec.Frame) (dataFrames a2)
              let b ← checkTrue "H2S1 response trailers multi-frame: the block is split into HEADERS plus CONTINUATION"
                (frames.size >= 2)
              let c ← match frames[0]? with
                | some first =>
                    checkTrue "H2S1 response trailers multi-frame: HEADERS carries END_STREAM without END_HEADERS"
                      (first.frameType == .headers && hasEndStream first && !hasEndHeaders first
                        && first.streamId == 1)
                | none => failRow "H2S1 response trailers multi-frame: HEADERS is present" "no frame"
              let lastOk :=
                match frames[frames.size - 1]? with
                | some last =>
                    last.frameType == .continuation && hasEndHeaders last && !hasEndStream last
                      && last.streamId == 1
                | none => false
              let d ← checkTrue
                "H2S1 response trailers multi-frame: the final CONTINUATION carries END_HEADERS and no END_STREAM"
                lastOk
              let middleOk := Id.run do
                let mut ok := true
                let mut index := 0
                while index < frames.size do
                  match frames[index]? with
                  | some frame =>
                    if frame.streamId != 1 then ok := false
                    if frame.payload.size > maxFrame then ok := false
                    if index + 1 == frames.size then
                      if hasEndStream frame then ok := false
                    else
                      if hasEndHeaders frame then ok := false
                    if index != 0 && hasEndStream frame then ok := false
                  | none => ok := false
                  index := index + 1
                return ok
              let e ← checkTrue
                "H2S1 response trailers multi-frame: only HEADERS carries END_STREAM and every frame obeys the peer max frame size"
                middleOk
              let f ← match decodedHeaderFields (headerBlockOf frames) with
                | .error message => failRow "H2S1 response trailers multi-frame: decoded fields" message
                | .ok fields =>
                    checkEq "H2S1 response trailers multi-frame: decoded fields in order"
                      expected fields
              let g ← checkOutcomesEq "H2S1 response trailers multi-frame: publishes .ok ()"
                #[ (1, .ok ()) ] (publishes a2)
              pure (premise && bodyBefore && a && b && c && d && e && f && g)

def responseTrailersZeroWindowCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  let client : ClientSettings := { initialWindowSize := 0 }
  match readyForResponse client with
  | .error error =>
      failRow "H2S1 response trailers zero-window: the response stream is ready" (reprStr error)
  | .ok ready =>
      match step ready (.responseChunk 1 "hello".toUTF8 false) with
      | .error error =>
          failRow "H2S1 response trailers zero-window: body chunk is buffered" (reprStr error)
      | .ok (s1, a1) =>
          let a ← checkFramesEq "H2S1 response trailers zero-window: buffered body emits no DATA"
            (#[] : Array Codec.Frame) (dataFrames a1)
          match step s1 (.responseTrailers 1 trailers) with
          | .error error =>
              failRow "H2S1 response trailers zero-window: trailers are accepted" (reprStr error)
          | .ok (s2, a2) =>
              let b ← checkFramesEq "H2S1 response trailers zero-window: no trailing HEADERS or END_STREAM is emitted while body is buffered"
                (#[] : Array Codec.Frame) (writtenFrames a2)
              let c ← checkEq "H2S1 response trailers zero-window: responsePendingBytes reflects the buffered body"
                5 (s2.responsePendingBytes 1)
              let d ← checkTrue "H2S1 response trailers zero-window: the stream stays active"
                (s2.streamActive 1)
              match step s2 (.frame (windowUpdateFrame 1 5)) with
              | .error error =>
                  failRow "H2S1 response trailers zero-window: WINDOW_UPDATE is accepted" (reprStr error)
              | .ok (s3, a3) =>
                  let frames := writtenFrames a3
                  let data := dataFrames a3
                  let e ← checkEq "H2S1 response trailers zero-window: exactly one body DATA frame drains"
                    1 data.size
                  let f ← checkTrue "H2S1 response trailers zero-window: the body DATA precedes the trailing block and is non-final"
                    (match data with
                      | #[frame] => frame.payload == "hello".toUTF8 && !hasEndStream frame
                        && match frames[frames.size - 1]? with
                            | some last => last.frameType == .headers
                            | none => false
                      | _ => false)
                  let g ← checkTrailingHeadersBlock "H2S1 response trailers zero-window"
                    (headerFramesOf frames) 1 expectedTrailerPairs
                  let h ← checkOutcomesEq "H2S1 response trailers zero-window: publishes .ok ()"
                    #[ (1, .ok ()) ] (publishes a3)
                  pure (a && b && c && d && e && f && g && h)

def responseTrailersBodylessCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  match readyForResponse defaultClient with
  | .error error =>
      failRow "H2S1 response trailers bodyless: the response stream is ready" (reprStr error)
  | .ok ready =>
      let a ←
        match step ready (.responseTrailers 1 trailers) with
        | .error error =>
            failRow "H2S1 response trailers bodyless: trailers after a bodyless head are accepted"
              (reprStr error)
        | .ok (s1, a1) =>
            let frames := writtenFrames a1
            let b1 ← checkFramesEq "H2S1 response trailers bodyless: no DATA frame is emitted"
              (#[] : Array Codec.Frame) (dataFrames a1)
            let b2 ← checkTrailingHeadersBlock "H2S1 response trailers bodyless"
              (headerFramesOf frames) 1 expectedTrailerPairs
            let b3 ← checkOutcomesEq "H2S1 response trailers bodyless: publishes .ok ()"
              #[ (1, .ok ()) ] (publishes a1)
            let b4 ← checkTrue "H2S1 response trailers bodyless: the stream retires"
              (!s1.streamActive 1)
            pure (b1 && b2 && b3 && b4)
      -- A final empty body chunk completes the response; trailers afterwards are refused as .invalidEvent.
      let c ← match readyForResponseWith defaultClient false with
        | .error error =>
            failRow "H2S1 response trailers final-chunk refusal: open stream is ready" (reprStr error)
        | .ok openReady =>
            match step openReady (.responseChunk 1 ByteArray.empty true) with
            | .error error =>
                failRow "H2S1 response trailers final-chunk refusal: empty final chunk is accepted"
                  (reprStr error)
            | .ok (s1, a1) =>
                let finalData ← checkTrue
                  "H2S1 response trailers final-chunk refusal: the empty final DATA frame completes the body"
                  (match dataFrames a1 with
                    | #[frame] => frame.payload.isEmpty && hasEndStream frame
                    | _ => false)
                let refused ← checkInvalidEventRefusal
                  "H2S1 response trailers final-chunk refusal: trailers after the final body chunk are refused as .invalidEvent"
                  (step s1 (.responseTrailers 1 trailers))
                let active ← checkTrue
                  "H2S1 response trailers final-chunk refusal: the stream stays active on the peer-open side"
                  (s1.streamActive 1)
                pure (finalData && refused && active)
      pure (a && c)

def responseTrailersRefusalCase (label : String) (badHeaders : Array Http.Header) : IO Bool := do
  let goodPairs : Array (String × String) := #[("X-Good", "keep"), ("x-ok", "yes")]
  let expectedGood : Array (String × String) := #[("x-good", "keep"), ("x-ok", "yes")]
  let goodTrailers ← buildTrailerHeaders goodPairs
  let client : ClientSettings := { initialWindowSize := 0 }
  match readyForResponse client with
  | .error error => failRow (label ++ ": the response stream is ready") (reprStr error)
  | .ok ready =>
      match step ready (.responseChunk 1 "ab".toUTF8 false) with
      | .error error => failRow (label ++ ": body chunk is buffered") (reprStr error)
      | .ok (s1, _) =>
          let refused ← checkInvalidEventRefusal
            (label ++ ": refused as typed .invalidEvent") (step s1 (.responseTrailers 1 badHeaders))
          let pending ← checkEq (label ++ ": buffered body is unaffected") 2 (s1.responsePendingBytes 1)
          let active ← checkTrue (label ++ ": the stream remains active") (s1.streamActive 1)
          let control ← match step s1 (.responseTrailers 1 goodTrailers) with
            | .error error =>
                failRow (label ++ ": valid trailer control succeeds") (reprStr error)
            | .ok (s2, a2) =>
                let noEarly ← checkFramesEq (label ++ ": valid control emits nothing under zero window")
                  (#[] : Array Codec.Frame) (writtenFrames a2)
                let pendingStill ← checkEq (label ++ ": valid control keeps the buffered body")
                  2 (s2.responsePendingBytes 1)
                match step s2 (.frame (windowUpdateFrame 1 2)) with
                | .error error =>
                    failRow (label ++ ": valid control drains on WINDOW_UPDATE") (reprStr error)
                | .ok (_, a3) =>
                    let drained ← checkTrue (label ++ ": valid control drains body DATA then trailing HEADERS")
                      (match dataFrames a3 with
                        | #[frame] => frame.payload == "ab".toUTF8 && !hasEndStream frame
                        | _ => false)
                    let blockOk ← checkTrailingHeadersBlock (label ++ ": valid control") 
                      (headerFramesOf (writtenFrames a3)) 1 expectedGood
                    let published ← checkOutcomesEq (label ++ ": valid control publishes .ok ()")
                      #[ (1, .ok ()) ] (publishes a3)
                    pure (noEarly && pendingStill && drained && blockOk && published)
          pure (refused && pending && active && control)

def responseTrailersBeforeHeadCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  let state0 := initialState defaultServer defaultClient
  match openStreamExcept state0 1 (encodeBlock (basicRequestFields "/before-head")) false with
  | .error error =>
      failRow "H2S1 response trailers before head: opening the stream succeeds" (reprStr error)
  | .ok (openState, _) =>
      let refused ← checkInvalidEventRefusal
        "H2S1 response trailers before head: trailers before the response head are refused as .invalidEvent"
        (step openState (.responseTrailers 1 trailers))
      let active ← checkTrue "H2S1 response trailers before head: the stream remains active"
        (openState.streamActive 1)
      let control ← match step openState (.responseHead 1 { code := 200 } #[] false) with
        | .error error =>
            failRow "H2S1 response trailers before head: valid head control is accepted" (reprStr error)
        | .ok (s1, _) =>
            match step s1 (.responseTrailers 1 trailers) with
            | .error error =>
                failRow "H2S1 response trailers before head: valid trailers control is accepted"
                  (reprStr error)
            | .ok (_, a2) =>
                checkTrailingHeadersBlock "H2S1 response trailers before head: valid control"
                  (headerFramesOf (writtenFrames a2)) 1 expectedTrailerPairs
      pure (refused && active && control)

def responseTrailersAfterLocalCloseCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  let a ← match openResponseStreamWith defaultClient false with
    | .error error =>
        failRow "H2S1 response trailers after local close: open stream is ready" (reprStr error)
    | .ok ready =>
        match step ready (.responseHead 1 { code := 200 } #[] true) with
        | .error error =>
            failRow "H2S1 response trailers after local close: endStream head control is accepted"
              (reprStr error)
        | .ok (closed, actions) =>
            let headOk ← checkTrue "H2S1 response trailers after local close: endStream head writes HEADERS with END_STREAM"
              (match headerFramesOf (writtenFrames actions) with
                | #[frame] => frame.frameType == .headers && hasEndStream frame
                | _ => false)
            let refused ← checkInvalidEventRefusal
              "H2S1 response trailers after local close: trailers after an endStream head are refused as .invalidEvent"
              (step closed (.responseTrailers 1 trailers))
            let active ← checkTrue "H2S1 response trailers after local close: stream stays active while remote is open"
              (closed.streamActive 1)
            pure (headOk && refused && active)
  -- Paired valid control: head non-final then trailers.
  let c ← match readyForResponseWith defaultClient false with
    | .error error =>
        failRow "H2S1 response trailers after local close: valid control stream is ready"
          (reprStr error)
    | .ok ready =>
        match step ready (.responseTrailers 1 trailers) with
        | .error error =>
            failRow "H2S1 response trailers after local close: valid control succeeds" (reprStr error)
        | .ok (_, actions) =>
            checkTrailingHeadersBlock
              "H2S1 response trailers after local close: valid control" 
              (headerFramesOf (writtenFrames actions)) 1 expectedTrailerPairs
  pure (a && c)

def responseTrailersDuplicateAndBodyAfterCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  let client : ClientSettings := { initialWindowSize := 0 }
  match readyForResponse client with
  | .error error =>
      failRow "H2S1 response trailers duplicate: the response stream is ready" (reprStr error)
  | .ok ready =>
      match step ready (.responseChunk 1 "ab".toUTF8 false) with
      | .error error => failRow "H2S1 response trailers duplicate: body buffered" (reprStr error)
      | .ok (s1, _) =>
          match step s1 (.responseTrailers 1 trailers) with
          | .error error =>
              failRow "H2S1 response trailers duplicate: first valid trailers accepted" (reprStr error)
          | .ok (s2, _) =>
              let dup ← checkInvalidEventRefusal
                "H2S1 response trailers duplicate: a second trailers event is refused as .invalidEvent"
                (step s2 (.responseTrailers 1 trailers))
              let bodyAfter ← checkInvalidEventRefusal
                "H2S1 response trailers duplicate: a body chunk after valid trailers is refused as .invalidEvent"
                (step s2 (.responseChunk 1 "cd".toUTF8 false))
              let pending ← checkEq "H2S1 response trailers duplicate: refused events leave pending unchanged"
                2 (s2.responsePendingBytes 1)
              let control ← match step s2 (.frame (windowUpdateFrame 1 2)) with
                | .error error =>
                    failRow "H2S1 response trailers duplicate: WINDOW_UPDATE control drains" (reprStr error)
                | .ok (_, a3) =>
                    let drained ← checkTrue
                      "H2S1 response trailers duplicate: valid control emits body DATA then trailing HEADERS"
                      (match dataFrames a3 with
                        | #[frame] => frame.payload == "ab".toUTF8 && !hasEndStream frame
                        | _ => false)
                    let blockOk ← checkTrailingHeadersBlock
                      "H2S1 response trailers duplicate: valid control"
                      (headerFramesOf (writtenFrames a3)) 1 expectedTrailerPairs
                    pure (drained && blockOk)
              pure (dup && bodyAfter && pending && control)

def responseTrailersFieldRefusalsCase : IO Bool := do
  let pseudoStatus ←
    match Http.Header.of? ":status" "200" with
    | .error (.nonTokenName _) =>
        passRow "H2S1 response trailers pseudo-header name :status is refused at the public Header construction boundary"
    | .ok _ =>
        failRow "H2S1 response trailers pseudo-header name :status is refused at the public Header construction boundary"
          "the header was accepted"
    | .error other =>
        failRow "H2S1 response trailers pseudo-header name :status is refused at the public Header construction boundary"
          (reprStr other)
  let pseudoPath ←
    match Http.Header.of? ":path" "/" with
    | .error (.nonTokenName _) =>
        passRow "H2S1 response trailers pseudo-header name :path is refused at the public Header construction boundary"
    | .ok _ =>
        failRow "H2S1 response trailers pseudo-header name :path is refused at the public Header construction boundary"
          "the header was accepted"
    | .error other =>
        failRow "H2S1 response trailers pseudo-header name :path is refused at the public Header construction boundary"
          (reprStr other)
  let cases : Array (String × Array (String × String)) :=
    #[ ("connection", #[("X-Good", "keep"), ("Connection", "close")]),
       ("keep-alive", #[("X-Good", "keep"), ("keep-alive", "timeout=5")]),
       ("proxy-connection", #[("X-Good", "keep"), ("Proxy-Connection", "keep-alive")]),
       ("transfer-encoding", #[("X-Good", "keep"), ("Transfer-Encoding", "chunked")]),
       ("upgrade", #[("X-Good", "keep"), ("UPGRADE", "h2c")]),
       ("te", #[("X-Good", "keep"), ("TE", "trailers")]) ]
  let mut ok := true
  for entry in cases do
    match buildHeaders entry.2.toList with
    | .error error =>
        ok := (← failRow s!"H2S1 response trailers field refusal ({entry.1}): fixture builds"
          (reprStr error)) && ok
    | .ok headers =>
        ok := (← responseTrailersRefusalCase
          s!"H2S1 response trailers field refusal ({entry.1})" headers) && ok
  pure (pseudoStatus && pseudoPath && ok)

def responseTrailersResetAndFailAllCase : IO Bool := do
  let trailers ← buildTrailerHeaders trailerPairs
  let client : ClientSettings := { initialWindowSize := 0 }
  let a ← match readyForResponse client with
    | .error error =>
        failRow "H2S1 response trailers reset: the response stream is ready" (reprStr error)
    | .ok ready =>
        match step ready (.responseChunk 1 "abc".toUTF8 false) with
        | .error error => failRow "H2S1 response trailers reset: body buffered" (reprStr error)
        | .ok (s1, _) =>
            match step s1 (.responseTrailers 1 trailers) with
            | .error error =>
                failRow "H2S1 response trailers reset: pending trailers accepted" (reprStr error)
            | .ok (s2, _) =>
                let resetCode : UInt32 := 8
                match step s2 (.frame (rstStreamFrame 1 resetCode)) with
                | .error error =>
                    failRow "H2S1 response trailers reset: RST_STREAM retires the stream" (reprStr error)
                | .ok (retired, a2) =>
                    let frames := writtenFrames a2
                    let noHeader ← checkEq "H2S1 response trailers reset: no trailing HEADERS is written on reset"
                      0 (headerFramesOf frames).size
                    let noEnd ← checkTrue "H2S1 response trailers reset: no END_STREAM frame is written on reset"
                      (!frames.any hasEndStream)
                    let published ← checkOutcomesEq
                      "H2S1 response trailers reset: the stream publishes its reset outcome"
                      #[ (1, .error (.protocol (.reset resetCode))) ] (publishes a2)
                    let inactive ← checkTrue "H2S1 response trailers reset: the stream is retired"
                      (!retired.streamActive 1)
                    let ignored ← match step retired (.responseTrailers 1 trailers) with
                      | .error error =>
                          failRow "H2S1 response trailers reset: retired stream ignores local events"
                            (reprStr error)
                      | .ok (_, a3) =>
                          checkFramesEq
                            "H2S1 response trailers reset: retired stream's trailers emit nothing"
                            (#[] : Array Codec.Frame) (writtenFrames a3)
                    pure (noHeader && noEnd && published && inactive && ignored)
  let b ← match readyForResponse client with
    | .error error =>
        failRow "H2S1 response trailers failAll: the response stream is ready" (reprStr error)
    | .ok ready =>
        match step ready (.responseChunk 1 "xy".toUTF8 false) with
        | .error error => failRow "H2S1 response trailers failAll: body buffered" (reprStr error)
        | .ok (s1, _) =>
            match step s1 (.responseTrailers 1 trailers) with
            | .error error =>
                failRow "H2S1 response trailers failAll: pending trailers accepted" (reprStr error)
            | .ok (s2, _) =>
                let failure : ServerError := .protocol (.flowControl "trailer failure")
                let (closed, outcomes) := failAll s2 failure
                let once ← checkOutcomesEq
                  "H2S1 response trailers failAll: failAll publishes the typed error once for the pending stream"
                  #[ (1, .error failure) ] outcomes
                let closedOk ← checkTrue "H2S1 response trailers failAll: connection is closed"
                  closed.isClosed
                let (_, again) := failAll closed failure
                let noMore ← checkOutcomesEq "H2S1 response trailers failAll: a second failAll publishes nothing"
                  #[] again
                let pendingZero ← checkEq
                  "H2S1 response trailers failAll: no pending trailer/body state survives the failed connection"
                  0 (closed.responsePendingBytes 1)
                pure (once && closedOk && noMore && pendingZero)
  pure (a && b)

def encodeResponseTrailersCase : IO Bool := do
  let pairs : Array (String × String) :=
    #[("X-Trail-A", "one"), ("Connection", "close"),
      ("x-trail-b", "two"), ("Te", "trailers")]
  let trailers ← buildTrailerHeaders pairs
  let block := Http.H2.Server.encodeResponseTrailers trailers
  let expected : Array (String × String) := #[("x-trail-a", "one"), ("x-trail-b", "two")]
  let a ← match decodedHeaderFields block with
    | .error message => failRow "H2S1 encodeResponseTrailers: decoded fields" message
    | .ok fields =>
        checkEq
          "H2S1 encodeResponseTrailers: lowercases names, preserves values and order, omits pseudo and connection-specific fields"
          expected fields
  let emptyBlock := Http.H2.Server.encodeResponseTrailers #[]
  let b ← checkEqBytes "H2S1 encodeResponseTrailers: an empty trailer list encodes to an empty block"
    ByteArray.empty emptyBlock
  pure (a && b)

def responseTrailersCase : IO Bool := do
  let a ← responseTrailersValidPostBodyCase
  let b ← responseTrailersMultiFrameCase
  let c ← responseTrailersZeroWindowCase
  let d ← responseTrailersBodylessCase
  let e ← responseTrailersBeforeHeadCase
  let f ← responseTrailersAfterLocalCloseCase
  let g ← responseTrailersDuplicateAndBodyAfterCase
  let h ← responseTrailersFieldRefusalsCase
  let i ← responseTrailersResetAndFailAllCase
  let j ← encodeResponseTrailersCase
  pure (a && b && c && d && e && f && g && h && i && j)

end H2ServerCoreContract

open H2ServerCoreContract

def main : IO UInt32 := do
  let mut ok := true
  ok := (← handshakeAdvertisedCase) && ok
  ok := (← handshakeAcceptCase) && ok
  ok := (← handshakeRefusalCase) && ok
  ok := (← handshakeAckStateCase) && ok
  ok := (← requestHeadAcceptedCase) && ok
  ok := (← requestHeadRefusalsCase) && ok
  ok := (← requestHeadFragmentedCase) && ok
  ok := (← requestHeadTrailersCase) && ok
  ok := (← bodyContiguityCase) && ok
  ok := (← streamWindowRefusalCase) && ok
  ok := (← connectionWindowRefusalCase) && ok
  ok := (← failAllOutcomesCase) && ok
  ok := (← responseWindowPartialCase) && ok
  ok := (← responseEmptyFinalCase) && ok
  ok := (← responsePendingBoundCase) && ok
  ok := (← responseTrailersCase) && ok
  if ok then do
    IO.println "H2S1 pure server connection core contract: all assertions passed"
    pure 0
  else do
    IO.println "H2S1 pure server connection core contract: at least one assertion failed"
    pure 1

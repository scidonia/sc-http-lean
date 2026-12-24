/-
  Pure streaming vocabulary and HTTP/2 early-head observation contract.

  Actor: a pure caller holding `Http.Session.StreamKind` and `Http.Session.StreamEvent`
  values, `Http.Response` values, and public `Http.H2.Multiplexer.State`, `Event`,
  `Codec.Frame` and `Codec.Hpack` values. No socket, clock, filesystem, model, or runtime
  effect is reached.

  Boundary: the public `Http.Session.StreamKind.streaming` constructor, the public
  `Http.Session.StreamEvent.head`/`.data`/`.trailers`/`.end` constructors, the defaulted
  `Http.Response.trailers` field, the public `Http.H2.Multiplexer.Observation.responseHead`
  observation, and the public `Http.H2.Multiplexer.stepObserved` and `step` transitions.

  Given/When/Then per scenario:
  - SS1: Given explicit stream kinds, stream events, response heads, and response values,
    when each is constructed and pattern-matched or read, then the new kind and event
    payloads round-trip exactly, a `Response` without a trailers field defaults to `#[]`,
    a `Response` with non-empty trailers preserves exact header name/value/order, and the
    existing `.piece`/`.message` events and `StreamResponse` values are unchanged.
  - SS2: Given a public multiplexer initial state and a valid public bodyless submission
    encoded through the public HPACK encoder, when a peer final response HEADERS frame, a
    DATA frame, an informational-then-final HEADERS sequence, and a trailing HEADERS block
    are driven through `stepObserved` and the same events are driven through `step`, then
    `Observation.responseHead` is reported exactly once with version major 2 and the encoded
    status/headers at the final non-informational, non-101 HEADERS transition and never on a
    DATA frame, an informational 1xx head, or trailing HEADERS, while `step` returns the
    same next state and actions; the same run includes an existing submit/body/cancel `step`
    control whose transitions match `stepObserved` with no observations.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/client/StreamContract.lean
-/
import Http.Value
import Http.Session
import Http.H2

open Http
open Http.Session
open Http.H2
open Http.H2.Multiplexer

namespace StreamContract

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then pass label
  else fail label "the condition was false"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

/-! ## Shared value comparison helpers -/

def bytesEq (a b : ByteArray) : Bool := a.toList == b.toList

def headersEq (a b : Array Http.Header) : Bool :=
  a.toList.map (fun h => (h.name, h.value)) == b.toList.map (fun h => (h.name, h.value))

def describeHeaders (headers : Array Http.Header) : String :=
  reprStr (headers.toList.map fun h => (h.name, h.value))

def headersEqual (label : String) (expected actual : Array Http.Header) : IO Bool :=
  if headersEq expected actual then pass label
  else fail label s!"expected {describeHeaders expected}, got {describeHeaders actual}"

/-! ## SS1: stream kind, stream events, and response trailers -/

def kindTag : Http.Session.StreamKind → String
  | .awaitOnly => "awaitOnly"
  | .duplex => "duplex"
  | .subscription => "subscription"
  | .streaming => "streaming"

def eventTag : Http.Session.StreamEvent → String
  | .piece _ => "piece"
  | .message _ => "message"
  | .head _ => "head"
  | .data _ => "data"
  | .trailers _ => "trailers"
  | .end => "end"

def ss1Vocabulary : IO Bool := do
  let kind : Http.Session.StreamKind := .streaming
  let okKindTag ← checkEq "SS1 streaming kind tag" "streaming" (kindTag kind)
  let okKindBeq ← checkTrue "SS1 streaming kind equals itself" (kind == .streaming && kind != .duplex)
  let controlKind ← checkEq "SS1 control existing duplex kind tag" "duplex" (kindTag .duplex)

  let headResponse : Http.StreamResponse :=
    { version := { major := 2 }
      status := { code := 201 }
      headers := #[Http.Header.ofValid "content-type" "text/plain" (by decide)] }
  let headEvent : Http.Session.StreamEvent := .head headResponse
  let okHeadTag ← checkEq "SS1 head event tag" "head" (eventTag headEvent)
  let okHeadPayload ← checkTrue "SS1 head event payload round-trips"
    (match headEvent with
     | .head response => response == headResponse
     | _ => false)

  let dataBytes := "chunk-one".toUTF8
  let dataEvent : Http.Session.StreamEvent := .data dataBytes
  let okDataTag ← checkEq "SS1 data event tag" "data" (eventTag dataEvent)
  let okDataPayload ← checkTrue "SS1 data event payload round-trips"
    (match dataEvent with
     | .data bytes => bytesEq bytes dataBytes
     | _ => false)

  let trailerFields : Array Http.Header :=
    #[Http.Header.ofValid "x-first" "one" (by decide),
      Http.Header.ofValid "X-Second" "two" (by decide)]
  let trailersEvent : Http.Session.StreamEvent := .trailers trailerFields
  let okTrailersTag ← checkEq "SS1 trailers event tag" "trailers" (eventTag trailersEvent)
  let okTrailersPayload ← checkTrue "SS1 trailers event payload round-trips"
    (match trailersEvent with
     | .trailers fields => headersEq fields trailerFields
     | _ => false)

  let endEvent : Http.Session.StreamEvent := .end
  let okEndTag ← checkEq "SS1 end event tag" "end" (eventTag endEvent)
  let okEndPayload ← checkTrue "SS1 end event matches the end constructor"
    (match endEvent with
     | .end => true
     | _ => false)

  let defaultResponse : Http.Response := { status := { code := 200 } }
  let okDefaultTrailers ← checkEq "SS1 response without trailers defaults empty"
    (#[] : Array Http.Header) defaultResponse.trailers
  let noTrailerResponse : Http.Response :=
    { status := { code := 200 }
      headers := #[Http.Header.ofValid "content-type" "text/plain" (by decide)]
      body := "ok".toUTF8 }
  let okNoTrailerField ← checkTrue "SS1 response literal without trailers keeps other fields"
    (noTrailerResponse.trailers.isEmpty && noTrailerResponse.status.code == 200
      && bytesEq noTrailerResponse.body "ok".toUTF8
      && headersEq noTrailerResponse.headers
        #[Http.Header.ofValid "content-type" "text/plain" (by decide)])

  let withTrailers : Http.Response :=
    { status := { code := 200 }
      trailers := trailerFields }
  let okExplicitTrailers ← headersEqual "SS1 response explicit trailers exact name/value/order"
    trailerFields withTrailers.trailers
  let okTrailerOrder ← checkEq "SS1 response explicit trailers preserve order"
    [("x-first", "one"), ("X-Second", "two")]
    (withTrailers.trailers.toList.map fun h => (h.name, h.value))

  let pieceEvent : Http.Session.StreamEvent := .piece (.data "piece-bytes".toUTF8)
  let okPieceTag ← checkEq "SS1 control existing piece event tag" "piece" (eventTag pieceEvent)
  let okPiecePayload ← checkTrue "SS1 control existing piece event payload"
    (match pieceEvent with
     | .piece (.data bytes) => bytesEq bytes "piece-bytes".toUTF8
     | _ => false)
  let pieceTrailersEvent : Http.Session.StreamEvent := .piece (.trailers trailerFields)
  let okPieceTrailers ← checkTrue "SS1 control existing piece trailers payload"
    (match pieceTrailersEvent with
     | .piece (.trailers fields) => headersEq fields trailerFields
     | _ => false)

  let messageEvent : Http.Session.StreamEvent := .message "message-bytes".toUTF8
  let okMessageTag ← checkEq "SS1 control existing message event tag" "message"
    (eventTag messageEvent)
  let okMessagePayload ← checkTrue "SS1 control existing message event payload"
    (match messageEvent with
     | .message payload => bytesEq payload "message-bytes".toUTF8
     | _ => false)

  let controlHead : Http.StreamResponse :=
    { version := { major := 1, minor := some 1 }
      status := { code := 200 }
      headers := #[Http.Header.ofValid "x-control" "unchanged" (by decide)] }
  let okControlHead ← checkTrue "SS1 control existing StreamResponse value unchanged"
    (controlHead ==
      { version := { major := 1, minor := some 1 }
        status := { code := 200 }
        headers := #[Http.Header.ofValid "x-control" "unchanged" (by decide)] })

  pure (okKindTag && okKindBeq && controlKind
    && okHeadTag && okHeadPayload
    && okDataTag && okDataPayload
    && okTrailersTag && okTrailersPayload
    && okEndTag && okEndPayload
    && okDefaultTrailers && okNoTrailerField
    && okExplicitTrailers && okTrailerOrder
    && okPieceTag && okPiecePayload && okPieceTrailers
    && okMessageTag && okMessagePayload
    && okControlHead)

/-! ## SS2 fixtures: public codec encoding and multiplexer transitions -/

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

def requestFields : Array Codec.Hpack.HeaderField :=
  #[headerField ":method" "GET", headerField ":scheme" "https",
    headerField ":authority" "h2.test", headerField ":path" "/stream"]

def requestBlock : ByteArray := encodeBlock requestFields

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

structure StateView where
  closed : Bool
  nextStreamId : Nat
  maxFrameSize : Nat
  maxConcurrent : Option Nat
  active : List Bool
  queued : List Bool
  deriving BEq, Repr

def viewOf (ids : List UInt32) (state : State) : StateView :=
  { closed := state.isClosed
    nextStreamId := state.nextClientStreamId
    maxFrameSize := state.maxFrameSize
    maxConcurrent := state.maxConcurrentStreams?
    active := ids.map fun id => state.streamActive id
    queued := ids.map fun id => state.streamQueued id }

def resultEq (a b : Http.H2.Result) : Bool :=
  a.status == b.status && headersEq a.headers b.headers
    && bytesEq a.body b.body && headersEq a.trailers b.trailers

def outcomeEq (a b : Except StreamError Http.H2.Result) : Bool :=
  match a, b with
  | .ok x, .ok y => resultEq x y
  | .error x, .error y => x == y
  | _, _ => false

def actionEq (a b : Action) : Bool :=
  match a, b with
  | .writeFrame x, .writeFrame y => x == y
  | .publish id x, .publish id' y => id == id' && outcomeEq x y
  | _, _ => false

def actionsEq (a b : Array Action) : Bool :=
  a.size == b.size && (a.toList.zip b.toList).all fun (x, y) => actionEq x y

def stepOk (label : String) (state : State) (event : Event) : IO (State × Array Action) := do
  match step state event with
  | .ok result => pure result
  | .error error => throw (IO.userError s!"{label}: step refused the event: {reprStr error}")

def stepObservedOk (label : String) (state : State) (event : Event) :
    IO (State × Array Action × Array Observation) := do
  match stepObserved state event with
  | .ok result => pure result
  | .error error =>
    throw (IO.userError s!"{label}: stepObserved refused the event: {reprStr error}")

def singleResponseHead? (observations : Array Observation) :
    Option (UInt32 × Http.StreamResponse) :=
  match observations.toList with
  | [Observation.responseHead streamId response] => some (streamId, response)
  | _ => none

def describeObservation (observation : Observation) : String :=
  match observation with
  | .responseHead streamId response =>
    s!"responseHead stream={streamId.toNat} status={response.status.code} versionMajor={response.version.major} headers={describeHeaders response.headers}"
  | .responseData streamId payload credit =>
    s!"responseData stream={streamId.toNat} bytes={payload.size} credit={credit}"

def describeObservations (observations : Array Observation) : String :=
  match observations.toList with
  | [] => "[]"
  | list => "[" ++ String.intercalate ", " (list.map describeObservation) ++ "]"

def checkNoObservations (label : String) (observations : Array Observation) : IO Bool :=
  if observations.isEmpty then pass label
  else fail label s!"expected no observations, got {describeObservations observations}"

def checkSingleHead (label : String) (observations : Array Observation)
    (expectedStreamId : UInt32) (expectedStatus : Nat)
    (expectedHeaders : Array Http.Header) : IO Bool := do
  match singleResponseHead? observations with
  | none => fail label s!"expected one responseHead observation, got {describeObservations observations}"
  | some (streamId, response) => do
      let okId ← checkEq s!"{label}: stream id" expectedStreamId streamId
      let okVersion ← checkEq s!"{label}: version major" 2 response.version.major
      let okStatus ← checkEq s!"{label}: status" expectedStatus response.status.code
      let okHeaders ← headersEqual s!"{label}: headers" expectedHeaders response.headers
      pure (okId && okVersion && okStatus && okHeaders)

def checkSameStateAndActions (label : String)
    (observedState : State) (observedActions : Array Action)
    (steppedState : State) (steppedActions : Array Action) : IO Bool := do
  let okState ← checkTrue s!"{label}: step and stepObserved same state view"
    (viewOf [1, 3, 5] observedState == viewOf [1, 3, 5] steppedState)
  let okActions ← checkTrue s!"{label}: step and stepObserved same actions"
    (actionsEq observedActions steppedActions)
  pure (okState && okActions)

/-! ## SS2: pure HTTP/2 early response-head observation -/

def ss2EarlyHead : IO Bool := do
  let label := "SS2"
  let state0 := initialState ({} : ServerSettings)
  let (state1, actions1, observations1) ←
    stepObservedOk label state0 (.submit requestBlock true ByteArray.empty none)
  let okSubmitNoObs ← checkNoObservations "SS2 submit produces no observation" observations1
  let okSubmitActive ← checkTrue "SS2 submit activates stream 1" (state1.streamActive 1)
  let okSubmitNext ← checkEq "SS2 submit allocates stream 1 and advances to 3" 3
    state1.nextClientStreamId
  let (stepState1, stepActions1) ←
    stepOk label state0 (.submit requestBlock true ByteArray.empty none)
  let okSubmitSame ← checkSameStateAndActions "SS2 submit" state1 actions1
    stepState1 stepActions1

  let headFields : Array Codec.Hpack.HeaderField :=
    #[headerField ":status" "200",
      headerField "content-type" "text/event-stream",
      headerField "x-trace" "alpha",
      headerField "cache-control" "no-cache"]
  let expectedHeadHeaders ← expectedHeadersFor headFields
  let headFrame := headersFrame 1 (encodeBlock headFields) false true
  let (state2, actions2, observations2) ← stepObservedOk label state1 (.frame headFrame)
  let okHeadObs ← checkSingleHead "SS2 final HEADERS observation" observations2 1 200
    expectedHeadHeaders
  let okHeadActive ← checkTrue "SS2 final HEADERS leaves stream 1 active" (state2.streamActive 1)
  let (stepState2, stepActions2) ← stepOk label state1 (.frame headFrame)
  let okHeadSame ← checkSameStateAndActions "SS2 final HEADERS" state2 actions2
    stepState2 stepActions2

  let dataFrameHello := dataFrame 1 "hello".toUTF8 false
  let (state3, actions3, observations3) ← stepObservedOk label state2 (.frame dataFrameHello)
  let okDataNoObs ← checkNoObservations "SS2 DATA produces no responseHead observation"
    observations3
  let (stepState3, stepActions3) ← stepOk label state2 (.frame dataFrameHello)
  let okDataSame ← checkSameStateAndActions "SS2 DATA" state3 actions3
    stepState3 stepActions3
  let (state4, actions4, observations4) ←
    stepObservedOk label state3 (.frame (dataFrame 1 "world".toUTF8 false))
  let okData2NoObs ← checkNoObservations "SS2 second DATA produces no observation" observations4
  let (stepState4, stepActions4) ←
    stepOk label state3 (.frame (dataFrame 1 "world".toUTF8 false))
  let okData2Same ← checkSameStateAndActions "SS2 second DATA" state4 actions4
    stepState4 stepActions4

  let trailerFields : Array Codec.Hpack.HeaderField :=
    #[headerField "x-trailer" "done", headerField "x-count" "2"]
  let expectedTrailerHeaders ← expectedHeadersFor trailerFields
  let trailersFrame := headersFrame 1 (encodeBlock trailerFields) true true
  let (state5, actions5, observations5) ← stepObservedOk label state4 (.frame trailersFrame)
  let okTrailersNoObs ← checkNoObservations "SS2 trailing HEADERS produces no observation"
    observations5
  let okTrailersRetired ← checkTrue "SS2 trailing HEADERS retires stream 1"
    (!state5.streamActive 1)
  let (stepState5, stepActions5) ← stepOk label state4 (.frame trailersFrame)
  let okTrailersSame ← checkSameStateAndActions "SS2 trailing HEADERS" state5 actions5
    stepState5 stepActions5
  let okTrailersPublished ← checkTrue "SS2 trailing HEADERS publishes exact result trailers"
    (match actions5.toList with
     | [Action.publish streamId (.ok result)] =>
         streamId == 1 && headersEq result.trailers expectedTrailerHeaders
     | _ => false)

  let (infoState0, _, obsInfo0) ←
    stepObservedOk label state0 (.submit requestBlock true ByteArray.empty none)
  let okInfoSubmit ← checkNoObservations "SS2 informational setup submit" obsInfo0
  let infoFields : Array Codec.Hpack.HeaderField :=
    #[headerField ":status" "103", headerField "link" "</style.css>; rel=preload"]
  let infoFrame := headersFrame 1 (encodeBlock infoFields) false true
  let (infoState1, actionsInfo1, obsInfo1) ← stepObservedOk label infoState0 (.frame infoFrame)
  let okInfoNoObs ← checkNoObservations "SS2 informational 1xx HEADERS produces no observation"
    obsInfo1
  let okInfoActive ← checkTrue "SS2 informational 1xx keeps stream 1 active"
    (infoState1.streamActive 1)
  let (stepInfoState1, stepInfoActions1) ← stepOk label infoState0 (.frame infoFrame)
  let okInfoSame ← checkSameStateAndActions "SS2 informational 1xx" infoState1 actionsInfo1
    stepInfoState1 stepInfoActions1

  let finalFields : Array Codec.Hpack.HeaderField :=
    #[headerField ":status" "200", headerField "content-type" "text/plain"]
  let expectedFinalHeaders ← expectedHeadersFor finalFields
  let finalFrame := headersFrame 1 (encodeBlock finalFields) false true
  let (infoState2, actionsInfo2, obsInfo2) ←
    stepObservedOk label infoState1 (.frame finalFrame)
  let okFinalObs ← checkSingleHead "SS2 final HEADERS after 103 observation" obsInfo2 1 200
    expectedFinalHeaders
  let (stepInfoState2, stepInfoActions2) ← stepOk label infoState1 (.frame finalFrame)
  let okFinalSame ← checkSameStateAndActions "SS2 final HEADERS after 103" infoState2 actionsInfo2
    stepInfoState2 stepInfoActions2

  pure (okSubmitNoObs && okSubmitActive && okSubmitNext && okSubmitSame
    && okHeadObs && okHeadActive && okHeadSame
    && okDataNoObs && okDataSame && okData2NoObs && okData2Same
    && okTrailersNoObs && okTrailersRetired && okTrailersSame && okTrailersPublished
    && okInfoSubmit && okInfoNoObs && okInfoActive && okInfoSame
    && okFinalObs && okFinalSame)

def ss2StepControl : IO Bool := do
  let label := "SS2-control"
  let state0 := initialState ({} : ServerSettings)
  let (state1, actions1, observations1) ←
    stepObservedOk label state0 (.submit requestBlock false ByteArray.empty none)
  let okSubmitNoObs ← checkNoObservations "SS2 control submit produces no observation"
    observations1
  let (stepState1, stepActions1) ←
    stepOk label state0 (.submit requestBlock false ByteArray.empty none)
  let okSubmitSame ← checkSameStateAndActions "SS2 control submit" state1 actions1
    stepState1 stepActions1

  let chunkEvent : Event := .bodyChunk 1 "body".toUTF8 true
  let (state2, actions2, observations2) ← stepObservedOk label state1 chunkEvent
  let okBodyNoObs ← checkNoObservations "SS2 control body chunk produces no observation"
    observations2
  let (stepState2, stepActions2) ← stepOk label state1 chunkEvent
  let okBodySame ← checkSameStateAndActions "SS2 control body chunk" state2 actions2
    stepState2 stepActions2

  let cancelEvent : Event := .cancel 1
  let (state3, actions3, observations3) ← stepObservedOk label state2 cancelEvent
  let okCancelNoObs ← checkNoObservations "SS2 control cancel produces no observation"
    observations3
  let (stepState3, stepActions3) ← stepOk label state2 cancelEvent
  let okCancelSame ← checkSameStateAndActions "SS2 control cancel" state3 actions3
    stepState3 stepActions3
  let okCancelPublished ← checkTrue "SS2 control cancel publishes typed cancelled outcome"
    (match actions3.toList with
     | [Action.writeFrame _, Action.publish streamId (.error .cancelled)] =>
         streamId == 1
     | _ => false)

  pure (okSubmitNoObs && okSubmitSame && okBodyNoObs && okBodySame
    && okCancelNoObs && okCancelSame && okCancelPublished)

/-! ## SS3: unified `.streaming` policy over in-memory raw fixtures -/

structure SS3Counters where
  nextCalls : IO.Ref Nat
  awaitCalls : IO.Ref Nat
  cancelCalls : IO.Ref Nat
  deadlineCalls : IO.Ref Nat
  completeCalls : IO.Ref Nat

def SS3Counters.new : IO SS3Counters := do
  let nextCalls ← IO.mkRef (0 : Nat)
  let awaitCalls ← IO.mkRef (0 : Nat)
  let cancelCalls ← IO.mkRef (0 : Nat)
  let deadlineCalls ← IO.mkRef (0 : Nat)
  let completeCalls ← IO.mkRef (0 : Nat)
  pure { nextCalls, awaitCalls, cancelCalls, deadlineCalls, completeCalls }

def ss3Raw (rc : SS3Counters)
    (events : Array Http.Session.StreamEvent)
    (awaitResult : Except (Http.Session.StreamPolicyFailure String) Http.Response)
    (streamId : Option UInt32 := some 1)
    (cancelResult : Except (Http.Session.StreamPolicyFailure String) Unit := .ok ())
    (deadlineResult : Except (Http.Session.StreamPolicyFailure String) Unit := .ok ())
    (hasNext : Bool := true)
    (completeResult? :
      Option (Except (Http.Session.StreamPolicyFailure String) Unit) := some (.ok ())) :
    IO (Http.Session.RawStream String) := do
  let index ← IO.mkRef (0 : Nat)
  let nextAction : Option (IO (Except (Http.Session.StreamPolicyFailure String)
      (Option Http.Session.StreamEvent))) :=
    if hasNext then
      some (do
        rc.nextCalls.modify (· + 1)
        let current ← index.get
        index.set (current + 1)
        match events[current]? with
        | some event => pure (.ok (some event))
        | none => pure (.ok none))
    else none
  pure
    { streamId? := pure (.ok streamId)
      await := do
        rc.awaitCalls.modify (· + 1)
        pure awaitResult
      next? := nextAction
      complete? :=
        match completeResult? with
        | some result => some (do
            rc.completeCalls.modify (· + 1)
            pure result)
        | none => none
      cancel := do
        rc.cancelCalls.modify (· + 1)
        pure cancelResult
      deadline := do
        rc.deadlineCalls.modify (· + 1)
        pure deadlineResult }

def ss3Transport
    (openPolicy : Http.Request → Http.Session.StreamKind →
      IO (Except (Http.Session.StreamPolicyFailure String)
        (Http.Session.RawStream String))) :
    Http.Session.Transport String :=
  { send := fun _ => pure (.error "whole-response send is not part of a stream fixture")
    openStreamPolicy? := some openPolicy }

def ss3Config
    (classify : String → Http.Session.RetryClass := fun _ => .permanent)
    (maxAttempts : Nat := 3)
    (sleeps : Option (IO.Ref (Array Nat)) := none) :
    Http.Session.Config String :=
  { classify := classify
    policy :=
      { maxAttempts := maxAttempts
        initialDelayMs := 25
        maxDelayMs := 1_000
        multiplier := 2
        jitterCapMs := 0 }
    sleep := fun ms =>
      match sleeps with
      | some ref => ref.modify (·.push ms)
      | none => pure () }

def ss3EventEq (a b : Http.Session.StreamEvent) : Bool :=
  match a, b with
  | .head x, .head y => x == y
  | .data x, .data y => bytesEq x y
  | .trailers x, .trailers y => headersEq x y
  | .end, .end => true
  | .message x, .message y => bytesEq x y
  | .piece (.data x), .piece (.data y) => bytesEq x y
  | .piece (.trailers x), .piece (.trailers y) => headersEq x y
  | _, _ => false

def ss3CheckNext (label : String) (expected : Option Http.Session.StreamEvent)
    (actual : Except (Http.Session.StreamPolicyFailure String)
      (Option Http.Session.StreamEvent)) : IO Bool :=
  match expected, actual with
  | none, .ok none => pass label
  | some expectedEvent, .ok (some actualEvent) =>
      checkTrue label (ss3EventEq expectedEvent actualEvent)
  | none, .ok (some actualEvent) =>
      fail label s!"expected .ok none, got some {eventTag actualEvent}"
  | some expectedEvent, .ok none =>
      fail label s!"expected some {eventTag expectedEvent}, got .ok none"
  | _, .error failure =>
      fail label s!"expected a stream event, got error {reprStr failure}"

def ss3CheckFailure {α : Type} (label : String)
    (expected : Http.Session.StreamPolicyFailure String)
    (actual : Except (Http.Session.StreamPolicyFailure String) α) : IO Bool :=
  match actual with
  | .error failure =>
      if failure == expected then pass label
      else fail label s!"expected error {reprStr expected}, got {reprStr failure}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got ok"

def ss3StreamingPolicy : IO Bool := do
  let req : Http.Request :=
    { method := .get, url := { scheme := "http", host := "origin.example", path := "/stream" } }
  let head : Http.StreamResponse :=
    { status := { code := 200 }
      headers := #[Http.Header.ofValid "content-type" "text/event-stream" (by decide)] }
  let trailerFields : Array Http.Header :=
    #[Http.Header.ofValid "x-tail" "done" (by decide)]
  let response : Http.Response :=
    { status := { code := 200 }
      headers := head.headers
      body := "tok1tok2".toUTF8
      trailers := trailerFields }

  -- Ordered head/data/trailers/end pass-through, terminal response, and streaming complete.
  let rcOrdered ← SS3Counters.new
  let rawOrdered ← ss3Raw rcOrdered
    #[.head head, .data "tok1".toUTF8, .data "tok2".toUTF8, .trailers trailerFields, .end]
    (.ok response)
  let orderedSession : Http.Session.Session String :=
    { config := ss3Config
      transport := ss3Transport fun _ _ => pure (.ok rawOrdered) }
  let orderedOk ←
    match ← Http.Session.Session.openStreamWith orderedSession req
        (kind := .streaming) (options := {}) with
    | .error failure => fail "SS3 ordered open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let mut eventsOk := true
        for expected in
            ([.head head, .data "tok1".toUTF8, .data "tok2".toUTF8,
              .trailers trailerFields, .end] : List Http.Session.StreamEvent) do
          let ok ← ss3CheckNext "SS3 ordered event" (some expected) (← stream.next?)
          eventsOk := eventsOk && ok
        let noneOk ← ss3CheckNext "SS3 ordered next? ends" none (← stream.next?)
        let awaitOk ←
          match ← stream.await with
          | .error failure => fail "SS3 ordered await" s!"got error {reprStr failure}"
          | .ok got =>
              if got.status.code == 200 && bytesEq got.body "tok1tok2".toUTF8
                  && headersEq got.trailers trailerFields then
                pass "SS3 ordered await response"
              else
                fail "SS3 ordered await response"
                  s!"status {got.status.code}, body {got.body.size} octets, trailers {describeHeaders got.trailers}"
        let completeOk ←
          match ← stream.complete with
          | .error failure => fail "SS3 ordered complete" s!"got error {reprStr failure}"
          | .ok () => pass "SS3 ordered complete ok"
        let callsOk ← checkTrue "SS3 ordered raw call counts"
          ((← rcOrdered.nextCalls.get) == 6 && (← rcOrdered.awaitCalls.get) == 1
            && (← rcOrdered.completeCalls.get) == 0)
        pure (eventsOk && noneOk && awaitOk && completeOk && callsOk)

  -- Running body bound counts `.data` octets: head passes, over-limit data refuses and cancels.
  let rcBound ← SS3Counters.new
  let rawBound ← ss3Raw rcBound
    #[.head head, .data "12345".toUTF8]
    (.ok response)
  let boundSession : Http.Session.Session String :=
    { config := ss3Config
      transport := ss3Transport fun _ _ => pure (.ok rawBound) }
  let boundOk ←
    match ← Http.Session.Session.openStreamWith boundSession req
        (kind := .streaming) (options := { maxBodyBytes := some 4 }) with
    | .error failure => fail "SS3 bound open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let headOk ← ss3CheckNext "SS3 bound head accepted" (some (.head head))
          (← stream.next?)
        let overOk ← ss3CheckFailure "SS3 bound data refusal"
          (.refusal (.bodyTooLarge 4)) (← stream.next?)
        let repeatOk ← ss3CheckFailure "SS3 bound repeat refusal"
          (.refusal (.bodyTooLarge 4)) (← stream.next?)
        let awaitOk ← ss3CheckFailure "SS3 bound await refusal"
          (.refusal (.bodyTooLarge 4)) (← stream.await)
        let callsOk ← checkTrue "SS3 bound cancels once and stops raw pulls"
          ((← rcBound.cancelCalls.get) == 1 && (← rcBound.nextCalls.get) == 2
            && (← rcBound.awaitCalls.get) == 0)
        pure (headOk && overOk && repeatOk && awaitOk && callsOk)

  -- Exactly-at-limit data is delivered; the next byte is refused.
  let rcLimit ← SS3Counters.new
  let rawLimit ← ss3Raw rcLimit
    #[.data "1234".toUTF8, .data "5".toUTF8]
    (.ok response)
  let limitSession : Http.Session.Session String :=
    { config := ss3Config
      transport := ss3Transport fun _ _ => pure (.ok rawLimit) }
  let limitOk ←
    match ← Http.Session.Session.openStreamWith limitSession req
        (kind := .streaming) (options := { maxBodyBytes := some 4 }) with
    | .error failure => fail "SS3 at-limit open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let atOk ← ss3CheckNext "SS3 at-limit data accepted" (some (.data "1234".toUTF8))
          (← stream.next?)
        let overOk ← ss3CheckFailure "SS3 at-limit next byte refused"
          (.refusal (.bodyTooLarge 4)) (← stream.next?)
        pure (atOk && overOk)

  -- Typed cancel and deadline pass through and prevent a pending replay before sleeping.
  let rcCancel ← SS3Counters.new
  let sleepsCancel ← IO.mkRef (#[] : Array Nat)
  let cancelOpenCount ← IO.mkRef (0 : Nat)
  let rawCancel ← ss3Raw rcCancel #[]
    (.error (.stream (.transport "transient")))
    (cancelResult := .error (.stream (.cancelled)))
  let cancelSession : Http.Session.Session String :=
    { config := ss3Config (fun _ => .retryable) 3 (some sleepsCancel)
      transport := ss3Transport fun _ _ => do
        cancelOpenCount.modify (· + 1)
        pure (.ok rawCancel) }
  let cancelOk ←
    match ← Http.Session.Session.openStreamWith cancelSession req
        (kind := .streaming) (options := {}) with
    | .error failure => fail "SS3 cancel open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let directOk ← ss3CheckFailure "SS3 cancel typed pass-through"
          (.stream (.cancelled)) (← stream.cancel)
        let awaitOk ← ss3CheckFailure "SS3 cancel await reports signal"
          (.stream (.cancelled)) (← stream.await)
        let callsOk ← checkTrue "SS3 cancel blocks replay before sleep"
          ((← cancelOpenCount.get) == 1 && (← sleepsCancel.get).isEmpty)
        pure (directOk && awaitOk && callsOk)

  let rcDeadline ← SS3Counters.new
  let sleepsDeadline ← IO.mkRef (#[] : Array Nat)
  let deadlineOpenCount ← IO.mkRef (0 : Nat)
  let rawDeadline ← ss3Raw rcDeadline #[]
    (.error (.stream (.transport "transient")))
    (deadlineResult := .error (.stream (.deadline)))
  let deadlineSession : Http.Session.Session String :=
    { config := ss3Config (fun _ => .retryable) 3 (some sleepsDeadline)
      transport := ss3Transport fun _ _ => do
        deadlineOpenCount.modify (· + 1)
        pure (.ok rawDeadline) }
  let deadlineOk ←
    match ← Http.Session.Session.openStreamWith deadlineSession req
        (kind := .streaming) (options := {}) with
    | .error failure => fail "SS3 deadline open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let directOk ← ss3CheckFailure "SS3 deadline typed pass-through"
          (.stream (.deadline)) (← stream.deadline)
        let awaitOk ← ss3CheckFailure "SS3 deadline await reports signal"
          (.stream (.deadline)) (← stream.await)
        let callsOk ← checkTrue "SS3 deadline blocks replay before sleep"
          ((← deadlineOpenCount.get) == 1 && (← sleepsDeadline.get).isEmpty)
        pure (directOk && awaitOk && callsOk)

  -- Missing raw next? refuses `.unsupportedKind .streaming` and cancels once.
  let rcMissing ← SS3Counters.new
  let rawMissing ← ss3Raw rcMissing #[] (.ok response) (hasNext := false)
  let missingSession : Http.Session.Session String :=
    { config := ss3Config
      transport := ss3Transport fun _ _ => pure (.ok rawMissing) }
  let missingOk ←
    match ← Http.Session.Session.openStreamWith missingSession req
        (kind := .streaming) (options := {}) with
    | .error failure => fail "SS3 missing next open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let refuseOk ← ss3CheckFailure "SS3 missing raw next refusal"
          (.refusal (.unsupportedKind .streaming)) (← stream.next?)
        let cancelOk ← checkTrue "SS3 missing raw next cancels once"
          ((← rcMissing.cancelCalls.get) == 1)
        pure (refuseOk && cancelOk)

  -- Delivering the head blocks redirect follow; without delivery the redirect follows.
  let redirectHead : Http.StreamResponse :=
    { status := { code := 302 }
      headers := #[Http.Header.ofValid "Location" "http://other.example/b" (by decide)] }
  let redirectResponse : Http.Response :=
    { status := { code := 302 }
      headers := redirectHead.headers }
  let followedResponse : Http.Response :=
    { status := { code := 200 }
      body := "followed".toUTF8 }
  let redirectOk ← do
    let openCount ← IO.mkRef (0 : Nat)
    let rawFirst ← ss3Raw (← SS3Counters.new) #[.head redirectHead] (.ok redirectResponse)
    let rawSecond ← ss3Raw (← SS3Counters.new) #[] (.ok followedResponse)
    let transport := ss3Transport fun _ _ => do
      let n ← openCount.modifyGet fun n => (n, n + 1)
      if n == 0 then pure (.ok rawFirst) else pure (.ok rawSecond)
    let session : Http.Session.Session String :=
      { config := ss3Config
        transport := transport
        redirectLimits := { maxRedirects := 2 } }
    match ← Http.Session.Session.openStreamWith session req
        (kind := .streaming) (options := {}) with
    | .error failure => fail "SS3 redirect blocked open" s!"open refused: {reprStr failure}"
    | .ok stream => do
        let headOk ← ss3CheckNext "SS3 redirect head delivered" (some (.head redirectHead))
          (← stream.next?)
        let awaitOk ←
          match ← stream.await with
          | .ok got =>
              if got.status.code == 302 then pass "SS3 redirect blocked after head"
              else fail "SS3 redirect blocked after head" s!"got status {got.status.code}"
          | .error failure => fail "SS3 redirect blocked await" s!"got error {reprStr failure}"
        let noFollowOk ← checkTrue "SS3 redirect blocked keeps one open"
          ((← openCount.get) == 1)
        pure (headOk && awaitOk && noFollowOk)
  let redirectControlOk ← do
    let openCount ← IO.mkRef (0 : Nat)
    let rawFirst ← ss3Raw (← SS3Counters.new) #[] (.ok redirectResponse)
    let rawSecond ← ss3Raw (← SS3Counters.new) #[] (.ok followedResponse)
    let transport := ss3Transport fun _ _ => do
      let n ← openCount.modifyGet fun n => (n, n + 1)
      if n == 0 then pure (.ok rawFirst) else pure (.ok rawSecond)
    let session : Http.Session.Session String :=
      { config := ss3Config
        transport := transport
        redirectLimits := { maxRedirects := 2 } }
    match ← Http.Session.Session.openStreamWith session req
        (kind := .streaming) (options := {}) with
    | .error failure => fail "SS3 redirect control open" s!"open refused: {reprStr failure}"
    | .ok stream =>
        match ← stream.await with
        | .ok got =>
            if got.status.code == 200 && bytesEq got.body "followed".toUTF8
                && (← openCount.get) == 2 then
              pass "SS3 redirect control follows without delivery"
            else
              fail "SS3 redirect control follows without delivery"
                s!"status {got.status.code}, body {got.body.size} octets"
        | .error failure => fail "SS3 redirect control await" s!"got error {reprStr failure}"

  pure (orderedOk && boundOk && limitOk && cancelOk && deadlineOk
    && missingOk && redirectOk && redirectControlOk)

end StreamContract

/-! ## Entry point -/

open StreamContract

def main : IO Unit := do
  let ok1 ← ss1Vocabulary
  let ok2 ← ss2EarlyHead
  let ok3 ← ss2StepControl
  let ok4 ← ss3StreamingPolicy
  if ok1 && ok2 && ok3 && ok4 then
    IO.println "StreamContract: all assertions passed"
  else
    throw (IO.userError "StreamContract: at least one assertion failed")

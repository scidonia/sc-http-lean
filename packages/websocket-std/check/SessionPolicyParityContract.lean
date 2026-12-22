import Http.WebSocket.Session

open Http.WebSocket
open Http.WebSocket.Session

namespace SessionPolicyParityContract

private def failNow (scenario : String) (detail : String) : IO α := do
  IO.println s!"FAIL {scenario}: {detail}"
  throw (IO.userError s!"{scenario}: {detail}")

private def require (scenario : String) (ok : Bool) (detail : String) : IO Unit :=
  if ok then pure () else failNow scenario detail

private def passed (scenario : String) : IO Unit :=
  IO.println s!"PASS {scenario}"

private def encodeFrame (scenario : String) (frame : Frame) : IO ByteArray :=
  match encodeServer frame with
  | .ok bytes => pure bytes
  | .error error => failNow scenario s!"encodeServer failed: {reprStr error}"

private def makeCloseFrame (scenario : String) (code : Option Nat) (reason : String) : IO Frame :=
  match closeFrame code reason with
  | .ok frame => pure frame
  | .error error => failNow scenario s!"closeFrame failed: {reprStr error}"

private def decodeFrame (scenario : String) (bytes : ByteArray) : IO Frame :=
  match Http.WebSocket.decode bytes with
  | .ok (.complete frame _) => pure frame
  | .ok .incomplete => failNow scenario "decode reported an incomplete frame"
  | .error error => failNow scenario s!"decode failed: {reprStr error}"

private def messageStepFailure (bounds : Message.Bounds) (reassembly : Message.Reassembly)
    (frame : Frame) : Failure :=
  match Message.step bounds reassembly frame with
  | .error refusal => Failure.ofMessageRefusal refusal
  | .ok _ => .protocol "unexpected message step success"

private def parseCloseInfo (scenario : String) (frame : Frame) : IO CloseInfo :=
  match closeInfo frame with
  | .ok info => pure info
  | .error error => failNow scenario s!"closeInfo failed: {reprStr error}"

private def scenarioP1 : IO Unit := do
  let sc := "P1"
  let bounds : Message.Bounds := {}
  let pingPayload : ByteArray := "ping".toUTF8
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := pingPayload }
  let sO1 ← match stepReceiveFrame Policy.ordered bounds State.empty pingFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered ping failed: {reprStr failure}"
  let sE1 ← match stepReceiveFrame Policy.exclusive bounds State.empty pingFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive ping failed: {reprStr failure}"
  require sc (sO1.2 == ReceiveFrameAction.answerPing pingFrame.payload
      && sE1.2 == ReceiveFrameAction.answerPing pingPayload
      && sO1.2 == sE1.2)
    "ping answer action should carry the frame payload under both policies"
  require sc (sO1.1 == State.empty && sE1.1 == State.empty && sO1.1 == sE1.1)
    "ping step should leave equal empty states under both policies"
  let pongFrame : Frame := { fin := true, opcode := .pong, payload := "pong".toUTF8 }
  let pO ← match stepReceiveFrame Policy.ordered bounds State.empty pongFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered pong failed: {reprStr failure}"
  let pE ← match stepReceiveFrame Policy.exclusive bounds State.empty pongFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive pong failed: {reprStr failure}"
  require sc (pO.2 == ReceiveFrameAction.continue && pE.2 == ReceiveFrameAction.continue
      && pO.1 == pE.1 && pO.1 == State.empty)
    "pong should continue with equal states under both policies"
  let textFirst : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
  let textFinal : Frame := { fin := true, opcode := .continuation, payload := "llo".toUTF8 }
  let fO1 ← match stepReceiveFrame Policy.ordered bounds State.empty textFirst with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered first fragment failed: {reprStr failure}"
  let fE1 ← match stepReceiveFrame Policy.exclusive bounds State.empty textFirst with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive first fragment failed: {reprStr failure}"
  require sc (fO1.2 == ReceiveFrameAction.continue && fE1.2 == ReceiveFrameAction.continue)
    "non-final first fragment should continue under both policies"
  require sc (fO1.1.reassembly == fE1.1.reassembly
      && fO1.1.reassembly.fragmented == some .text
      && fO1.1.reassembly.bytes == textFirst.payload.size
      && fO1.1.reassembly.count == 1)
    "first fragment should leave equal fragmented reassembly under both policies"
  require sc (fO1.1.pending == fE1.1.pending && fO1.1.ended == fE1.1.ended
      && fO1.1.closed == fE1.1.closed && fO1.1.reading == fE1.1.reading
      && fO1.1.localClose == fE1.1.localClose && fO1.1.peerClosed == fE1.1.peerClosed)
    "shared state fields should match after the first fragment"
  let fO2 ← match stepReceiveFrame Policy.ordered bounds fO1.1 textFinal with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered final fragment failed: {reprStr failure}"
  let fE2 ← match stepReceiveFrame Policy.exclusive bounds fE1.1 textFinal with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive final fragment failed: {reprStr failure}"
  require sc (fO2.2 == ReceiveFrameAction.deliver (Message.text "hello")
      && fE2.2 == ReceiveFrameAction.deliver (Message.text "hello"))
    "final continuation should deliver the joined text under both policies"
  require sc (fO2.1.reassembly == Message.Reassembly.empty
      && fE2.1.reassembly == Message.Reassembly.empty
      && fO2.1 == fE2.1 && fO2.1.pending == fE2.1.pending)
    "completed message should reset equal reassembly and pending states"
  let badText : Frame := { fin := true, opcode := .text, payload := ByteArray.mk #[0xFF] }
  let expectedBad := messageStepFailure bounds Message.Reassembly.empty badText
  let bO ← match stepReceiveFrame Policy.ordered bounds State.empty badText with
    | .ok _ => failNow sc "ordered invalid UTF-8 frame unexpectedly succeeded"
    | .error failure => pure failure
  let bE ← match stepReceiveFrame Policy.exclusive bounds State.empty badText with
    | .ok _ => failNow sc "exclusive invalid UTF-8 frame unexpectedly succeeded"
    | .error failure => pure failure
  require sc (bO == bE && bO == expectedBad)
    "invalid UTF-8 text should fail with the same message-layer failure under both policies"
  let newText : Frame := { fin := true, opcode := .text, payload := "hi".toUTF8 }
  let expectedSequence := messageStepFailure bounds fO1.1.reassembly newText
  let seqO ← match stepReceiveFrame Policy.ordered bounds fO1.1 newText with
    | .ok _ => failNow sc "ordered interrupting text frame unexpectedly succeeded"
    | .error failure => pure failure
  let seqE ← match stepReceiveFrame Policy.exclusive bounds fE1.1 newText with
    | .ok _ => failNow sc "exclusive interrupting text frame unexpectedly succeeded"
    | .error failure => pure failure
  require sc (seqO == seqE && seqO == expectedSequence)
    "sequence violation should fail identically under both policies"
  let smallBounds : Message.Bounds := { maxMessageBytes := 4, maxMessageFragments := 1 }
  let overFrame : Frame := { fin := true, opcode := .text, payload := "hello".toUTF8 }
  let overBytes ← encodeFrame sc overFrame
  let overState := State.initial overBytes
  let expectedOver := messageStepFailure smallBounds Message.Reassembly.empty overFrame
  let overO ← match stepReceiveFrame Policy.ordered smallBounds State.empty overFrame with
    | .ok _ => failNow sc "ordered over-bound frame unexpectedly succeeded"
    | .error failure => pure failure
  let overE ← match stepReceiveFrame Policy.exclusive smallBounds State.empty overFrame with
    | .ok _ => failNow sc "exclusive over-bound frame unexpectedly succeeded"
    | .error failure => pure failure
  require sc (overO == overE && overO == expectedOver)
    "over-bound text should fail identically under both policies"
  require sc (checkLeadingHeader smallBounds overState .receive == some expectedOver)
    "checkLeadingHeader should report the same message-limit refusal"
  require sc (checkLeadingHeader smallBounds overState .closeHandshake == some expectedOver)
    "checkLeadingHeader closeHandshake should still bound-check data frames"
  let fragReassembly ← match Message.step smallBounds Message.Reassembly.empty textFirst with
    | .ok (reassembly, none) => pure reassembly
    | .ok (_, some _) => failNow sc "non-final fragment unexpectedly completed a message"
    | .error refusal => failNow sc s!"non-final fragment refused: {reprStr refusal}"
  let fragmentedOverState := { overState with reassembly := fragReassembly }
  let expectedSequenceAdmission ← match Message.sequenceRefusal? fragReassembly .text with
    | some message => pure (some (Failure.protocol message))
    | none => failNow sc "production sequenceRefusal? did not report the fragmented text refusal"
  let headerProtoO := checkLeadingHeader smallBounds fragmentedOverState .receive
  let headerProtoE := checkLeadingHeader smallBounds fragmentedOverState .closeHandshake
  require sc (headerProtoO == expectedSequenceAdmission
      && headerProtoE == expectedSequenceAdmission)
    "sequence refusal should precede bound refusal in both header modes"
  require sc (match headerProtoO with | some (.protocol _) => true | _ => false)
    "protocol-before-bound refusal should be a protocol failure"
  let noFragBounds : Message.Bounds := { maxMessageBytes := 4, maxMessageFragments := 0 }
  let fragBytes ← encodeFrame sc textFirst
  let fragState := State.initial fragBytes
  require sc (checkLeadingHeader noFragBounds fragState .receive
      == some (.fragmentLimit noFragBounds.maxMessageFragments))
    "non-final first text frame under maxMessageFragments 0 should report fragmentLimit 0"
  require sc (checkLeadingHeader noFragBounds fragState .closeHandshake
      == some (.fragmentLimit noFragBounds.maxMessageFragments))
    "closeHandshake should still fragment-check non-final data frames"
  let oneByteState := State.initial (overBytes.extract 0 1)
  require sc (checkLeadingHeader smallBounds oneByteState .receive == none)
    "an incomplete one-octet header should return none"
  let maskedBytes := (overBytes.extract 0 1)
    ++ ByteArray.mk #[overBytes.get! 1 ||| (0x80 : UInt8)]
    ++ (overBytes.extract 2 overBytes.size)
  let maskedState := State.initial maskedBytes
  require sc (match checkLeadingHeader smallBounds maskedState .receive with
      | some (.protocol _) => true
      | _ => false)
    "a masked server frame header should report a protocol failure"
  let pingOverFrame : Frame := { fin := true, opcode := .ping, payload := "hello".toUTF8 }
  let pingOverBytes ← encodeFrame sc pingOverFrame
  let pingOverState := State.initial pingOverBytes
  require sc (checkLeadingHeader smallBounds pingOverState .closeHandshake == none)
    "closeHandshake should bypass data bounds for a control frame header"
  require sc (checkLeadingHeader smallBounds pingOverState .receive == none)
    "receive should not sequence- or bound-refuse a control frame header"
  passed sc

private def scenarioP2 : IO Unit := do
  let sc := "P2"
  let ord1 ← match admitApplicationWrite Policy.ordered State.empty with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"ordered first write refused: {reprStr failure}"
  let ex1 ← match admitApplicationWrite Policy.exclusive State.empty with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"exclusive first write refused: {reprStr failure}"
  require sc (ord1.pendingApplicationWrites == 1 && ex1.pendingApplicationWrites == 1)
    "both policies should admit a first application write with count 1"
  require sc (!ord1.writeActive && ex1.writeActive)
    "ordered should leave writeActive false while exclusive sets writeActive true"
  let ord2 ← match admitApplicationWrite Policy.ordered ord1 with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"ordered second write refused: {reprStr failure}"
  require sc (ord2.pendingApplicationWrites == 2)
    "ordered second concurrent write should admit with count 2"
  match admitApplicationWrite Policy.exclusive ex1 with
  | .refused .busy => pure ()
  | _ => failNow sc s!"exclusive second concurrent write should be busy, got"
  require sc (ex1.writeActive && ex1.pendingApplicationWrites == 1)
    "exclusive refused write should leave the admitted state unchanged"
  let localCloseState := { State.empty with localClose := true }
  match admitApplicationWrite Policy.ordered localCloseState with
  | .refused .busy => pure ()
  | _ => failNow sc s!"ordered write with localClose should refuse busy, got"
  match admitApplicationWrite Policy.exclusive localCloseState with
  | .refused .busy => pure ()
  | _ => failNow sc s!"exclusive write with localClose should refuse busy, got"
  let endedState := { State.empty with ended := true }
  match admitApplicationWrite Policy.ordered endedState with
  | .refused .closed => pure ()
  | _ => failNow sc s!"ordered write with ended should refuse closed, got"
  match admitApplicationWrite Policy.exclusive endedState with
  | .refused .closed => pure ()
  | _ => failNow sc s!"exclusive write with ended should refuse closed, got"
  let endedLocalClose := { State.empty with ended := true, localClose := true }
  match admitApplicationWrite Policy.ordered endedLocalClose with
  | .refused .closed => pure ()
  | _ => failNow sc s!"ordered ended+localClose should refuse closed, got"
  match admitApplicationWrite Policy.exclusive endedLocalClose with
  | .refused .busy => pure ()
  | _ => failNow sc s!"exclusive ended+localClose should refuse busy, got"
  let endedWrite := { State.empty with ended := true, writeActive := true }
  match admitApplicationWrite Policy.ordered endedWrite with
  | .refused .closed => pure ()
  | _ => failNow sc s!"ordered ended+writeActive should refuse closed, got"
  match admitApplicationWrite Policy.exclusive endedWrite with
  | .refused .busy => pure ()
  | _ => failNow sc s!"exclusive ended+writeActive should refuse busy, got"
  let cOrd ← match admitClose Policy.ordered State.empty with
    | .admitted state => pure state
    | _ => failNow sc s!"ordered admitClose empty not admitted:"
  let cEx ← match admitClose Policy.exclusive State.empty with
    | .admitted state => pure state
    | _ => failNow sc s!"exclusive admitClose empty not admitted:"
  require sc (cOrd.reading && State.localClose? cOrd && cEx.reading && State.localClose? cEx
      && cOrd == cEx)
    "admitClose from empty should set reading and localClose equally under both policies"
  match admitClose Policy.ordered cOrd with
  | .busy => pure ()
  | _ => failNow sc s!"second ordered admitClose should be busy, got"
  match admitClose Policy.exclusive cEx with
  | .busy => pure ()
  | _ => failNow sc s!"second exclusive admitClose should be busy, got"
  match admitClose Policy.ordered { State.empty with reading := true } with
  | .busy => pure ()
  | _ => failNow sc s!"ordered reading-only close should be busy, got"
  match admitClose Policy.exclusive { State.empty with reading := true } with
  | .busy => pure ()
  | _ => failNow sc s!"exclusive reading-only close should be busy, got"
  match admitClose Policy.ordered { State.empty with localClose := true } with
  | .busy => pure ()
  | _ => failNow sc s!"ordered localClose-only close should be busy, got"
  match admitClose Policy.exclusive { State.empty with localClose := true } with
  | .busy => pure ()
  | _ => failNow sc s!"exclusive localClose-only close should be busy, got"
  let endedNotClosed := { State.empty with ended := true, closed := false }
  match admitClose Policy.ordered endedNotClosed with
  | .retryRelease state =>
      require sc (state == endedNotClosed) "ordered retryRelease should return state unchanged"
  | _ => failNow sc s!"ordered ended+not-closed close should be retryRelease, got"
  match admitClose Policy.exclusive endedNotClosed with
  | .retryRelease state =>
      require sc (state == endedNotClosed) "exclusive retryRelease should return state unchanged"
  | _ => failNow sc s!"exclusive ended+not-closed close should be retryRelease, got"
  let endedClosed := { State.empty with ended := true, closed := true }
  match admitClose Policy.ordered endedClosed with
  | .alreadyClosed state =>
      require sc (state == endedClosed) "ordered alreadyClosed should return state unchanged"
  | _ => failNow sc s!"ordered closed close should be alreadyClosed, got"
  match admitClose Policy.exclusive endedClosed with
  | .alreadyClosed state =>
      require sc (state == endedClosed) "exclusive alreadyClosed should return state unchanged"
  | _ => failNow sc s!"exclusive closed close should be alreadyClosed, got"
  let pendingOnly := { State.empty with pendingApplicationWrites := 1, writeActive := false }
  match admitClose Policy.ordered pendingOnly with
  | .busy => pure ()
  | _ => failNow sc s!"ordered close with pending writes should be busy, got"
  match admitClose Policy.exclusive pendingOnly with
  | .admitted state =>
      require sc (state.reading && State.localClose? state
          && state.pendingApplicationWrites == 1)
        "exclusive close with pending writes only should admit with flags set"
  | _ => failNow sc s!"exclusive close with pending writes only should admit, got"
  let writeOnly := { State.empty with writeActive := true, pendingApplicationWrites := 0 }
  match admitClose Policy.ordered writeOnly with
  | .admitted state =>
      require sc (state.reading && State.localClose? state && state.writeActive)
        "ordered close with writeActive only should admit with flags set"
  | _ => failNow sc s!"ordered close with writeActive only should admit, got"
  match admitClose Policy.exclusive writeOnly with
  | .busy => pure ()
  | _ => failNow sc s!"exclusive close with writeActive only should be busy, got"
  passed sc

private def scenarioP3 : IO Unit := do
  let sc := "P3"
  let acqO ← match acquireWriteSlot State.empty with
    | .acquired state => pure state
    | _ => failNow sc s!"ordered acquireWriteSlot empty not acquired:"
  let acqE ← match acquireWriteSlot State.empty with
    | .acquired state => pure state
    | _ => failNow sc s!"exclusive acquireWriteSlot empty not acquired:"
  require sc (acqO.writeActive && acqE.writeActive && acqO == acqE)
    "first acquireWriteSlot should set writeActive with equal states"
  let (p1O, t0O) ← match acquireWriteSlot acqO with
    | .parked state token => pure (state, token)
    | _ => failNow sc s!"second acquireWriteSlot not parked:"
  let (p1E, t0E) ← match acquireWriteSlot acqE with
    | .parked state token => pure (state, token)
    | _ => failNow sc s!"exclusive second acquireWriteSlot not parked:"
  require sc (t0O.id == 0 && t0E.id == 0 && t0O == t0E
      && p1O.writeWaiters == [t0O] && p1E.writeWaiters == [t0E] && p1O == p1E)
    "first parked write should get token 0 and waiters [t0] equally"
  let (p2O, t1O) ← match acquireWriteSlot p1O with
    | .parked state token => pure (state, token)
    | _ => failNow sc s!"third acquireWriteSlot not parked:"
  let (p2E, t1E) ← match acquireWriteSlot p1E with
    | .parked state token => pure (state, token)
    | _ => failNow sc s!"exclusive third acquireWriteSlot not parked:"
  require sc (t1O.id == 1 && t1E.id == 1 && t1O == t1E
      && p2O.writeWaiters == [t0O, t1O] && p2E.writeWaiters == [t0E, t1E] && p2O == p2E)
    "second parked write should get token 1 and waiters [t0, t1] equally"
  let relO := releaseWriteSlot p2O
  let relE := releaseWriteSlot p2E
  require sc (relO.nextWaiter == some t0O && relE.nextWaiter == some t0E
      && relO.state.writeActive && relE.state.writeActive
      && relO.state.writeWaiters == [t1O] && relE.state.writeWaiters == [t1E]
      && relO.state == relE.state)
    "releaseWriteSlot should hand the slot to t0 and leave t1 waiting equally"
  let endedO := markEnded Policy.ordered p2O true
  let endedE := markEnded Policy.exclusive p2E true
  require sc (endedO.abandonedWaiters == [] && endedO.state.writeWaiters == [t0O, t1O]
      && endedO.state.ended && endedO.state.peerClosed && !endedO.state.closed)
    "ordered markEnded should end the frame layer and keep its waiter queue"
  require sc (endedE.abandonedWaiters == [t0E, t1E]
      && endedE.abandonedWaiters.map (fun token => token.id) == [0, 1]
      && endedE.state.writeWaiters == []
      && endedE.state.ended && endedE.state.peerClosed && !endedE.state.closed)
    "exclusive markEnded should abandon waiters [t0, t1] in FIFO order"
  let resumeOrd := resumeParkedWrite endedO.state
  require sc (!resumeOrd.admitted && resumeOrd.releasedTo == some t0O
      && resumeOrd.state.writeActive && resumeOrd.state.writeWaiters == [t1O])
    "ordered ended resumeParkedWrite should refuse and hand the slot to t0"
  let resumeEx := resumeParkedWrite endedE.state
  require sc (!resumeEx.admitted && resumeEx.releasedTo == none && !resumeEx.state.writeActive
      && resumeEx.state.writeWaiters == [])
    "exclusive ended resumeParkedWrite should refuse with no next waiter and clear writeActive"
  let textFirst : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
  let fragReassembly ← match Message.step {} Message.Reassembly.empty textFirst with
    | .ok (reassembly, none) => pure reassembly
    | .ok (_, some _) => failNow sc "non-final fragment unexpectedly completed a message"
    | .error refusal => failNow sc s!"non-final fragment refused: {reprStr refusal}"
  let parkedWithReassembly := { p2O with reassembly := fragReassembly }
  let failedO := markFailed Policy.ordered parkedWithReassembly
  let failedE := markFailed Policy.exclusive parkedWithReassembly
  require sc (failedO.state.reassembly == Message.Reassembly.empty && failedO.state.ended
      && failedO.state.writeWaiters == [t0O, t1O] && failedO.abandonedWaiters == [])
    "ordered markFailed should reset reassembly, end, and keep waiters"
  require sc (failedE.state.reassembly == Message.Reassembly.empty && failedE.state.ended
      && failedE.abandonedWaiters == [t0E, t1E] && failedE.state.writeWaiters == []
      && failedE.abandonedWaiters.map (fun token => token.id) == [0, 1])
    "exclusive markFailed should reset reassembly and abandon waiters in FIFO order"
  let closedO := markClosed Policy.ordered parkedWithReassembly
  let closedE := markClosed Policy.exclusive parkedWithReassembly
  require sc (closedO.state.ended && closedO.state.closed
      && closedO.state.writeWaiters == [t0O, t1O] && closedO.abandonedWaiters == [])
    "ordered markClosed should set ended and closed and keep waiters"
  require sc (closedE.state.ended && closedE.state.closed
      && closedE.state.writeWaiters == [] && closedE.abandonedWaiters == [t0E, t1E]
      && closedE.abandonedWaiters.map (fun token => token.id) == [0, 1])
    "exclusive markClosed should set ended and closed and abandon waiters in FIFO order"
  passed sc

private def scenarioP4 : IO Unit := do
  let sc := "P4"
  let bounds : Message.Bounds := {}
  let pingPayload : ByteArray := "p".toUTF8
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := pingPayload }
  let pingBytes ← encodeFrame sc pingFrame
  let pingState := State.empty.appendPending pingBytes
  require sc (pingState.pending.bytes == pingBytes.size)
    "pending should hold the complete ping frame bytes"
  let stepO ← match stepReceiveFrame Policy.ordered bounds pingState pingFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered ping failed: {reprStr failure}"
  let stepE ← match stepReceiveFrame Policy.exclusive bounds pingState pingFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive ping failed: {reprStr failure}"
  require sc (stepO.2 == ReceiveFrameAction.answerPing pingPayload
      && stepE.2 == ReceiveFrameAction.answerPing pingPayload
      && stepO.1 == pingState && stepE.1 == stepO.1)
    "ping step should answer with the payload and leave equal unchanged states"
  let deferredOrd := State.deferPendingPing Policy.ordered pingState
  require sc (deferredOrd.pending.bytes == 0
      && deferredOrd.deferredPong == some pingPayload
      && deferredOrd.deferredPong == some pingFrame.payload)
    "ordered deferPendingPing should consume the ping and record its payload"
  let expectedDeferred :=
    { pingState with
      pending := pingState.pending.consume pingBytes.size
      deferredPong := some pingFrame.payload }
  require sc (deferredOrd == expectedDeferred)
    "ordered deferPendingPing should equal the production-helper derived state"
  let deferredEx := State.deferPendingPing Policy.exclusive pingState
  require sc (deferredEx == pingState && deferredEx.pending.bytes == pingBytes.size
      && deferredEx.deferredPong == none)
    "exclusive deferPendingPing should leave the state and pending unchanged"
  let textFrame : Frame := { fin := true, opcode := .text, payload := "hi".toUTF8 }
  let textBytes ← encodeFrame sc textFrame
  let textState := State.empty.appendPending textBytes
  let deferredText := State.deferPendingPing Policy.ordered textState
  require sc (deferredText == textState && deferredText.pending.bytes == textBytes.size
      && deferredText.deferredPong == none)
    "ordered deferPendingPing should leave a leading non-ping frame pending"
  let partialPingBytes := pingBytes.extract 0 (pingBytes.size - 1)
  let partialState := State.empty.appendPending partialPingBytes
  let deferredPartial := State.deferPendingPing Policy.ordered partialState
  require sc (deferredPartial == partialState
      && deferredPartial.pending.bytes == partialPingBytes.size
      && deferredPartial.deferredPong == none)
    "ordered deferPendingPing should leave an incomplete ping pending"
  let closeFr ← makeCloseFrame sc (some 1000) "bye"
  let expectedInfo ← parseCloseInfo sc closeFr
  require sc (expectedInfo.code == some 1000 && expectedInfo.reason == "bye")
    "parsed close info should carry the constructed code and reason"
  let closeO ← match stepReceiveFrame Policy.ordered bounds State.empty closeFr with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered receive close failed: {reprStr failure}"
  let closeE ← match stepReceiveFrame Policy.exclusive bounds State.empty closeFr with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive receive close failed: {reprStr failure}"
  require sc (closeO.2 == ReceiveFrameAction.peerClose expectedInfo
      && closeE.2 == ReceiveFrameAction.peerClose expectedInfo
      && (match closeO.2, closeE.2 with
          | ReceiveFrameAction.peerClose iO, ReceiveFrameAction.peerClose iE =>
              iO == iE && iO == expectedInfo && iE == expectedInfo
          | _, _ => false))
    "receive close should return equal parsed peerClose infos under both policies"
  require sc (State.peerCloseInfo? closeO.1 == some expectedInfo
      && State.peerCloseInfo? closeE.1 == none)
    "ordered records peer close info while exclusive leaves it none"
  let stepCloseO ← match stepCloseFrame Policy.ordered bounds State.empty closeFr with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered close-frame close failed: {reprStr failure}"
  let stepCloseE ← match stepCloseFrame Policy.exclusive bounds State.empty closeFr with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive close-frame close failed: {reprStr failure}"
  require sc (stepCloseO.2 == CloseFrameAction.peerClosed expectedInfo
      && stepCloseE.2 == CloseFrameAction.peerClosed expectedInfo
      && (match stepCloseO.2, stepCloseE.2 with
          | CloseFrameAction.peerClosed iO, CloseFrameAction.peerClosed iE =>
              iO == iE && iO == expectedInfo && iE == expectedInfo
          | _, _ => false))
    "close-handshake close should return equal parsed peerClosed infos"
  require sc (State.peerCloseInfo? stepCloseO.1 == some expectedInfo
      && State.peerCloseInfo? stepCloseE.1 == none)
    "close-handshake records peer close info only under ordered"
  let pingWhole: Frame := { fin := true, opcode := .ping, payload := "ping".toUTF8 }
  let pingCloseO ← match stepCloseFrame Policy.ordered bounds State.empty pingWhole with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered close-frame ping failed: {reprStr failure}"
  let pingCloseE ← match stepCloseFrame Policy.exclusive bounds State.empty pingWhole with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive close-frame ping failed: {reprStr failure}"
  require sc (pingCloseO.2 == CloseFrameAction.answerPing pingWhole.payload
      && pingCloseE.2 == CloseFrameAction.answerPing pingWhole.payload
      && pingCloseO.1 == pingCloseE.1 && pingCloseO.1 == State.empty)
    "close-handshake ping should answer the payload equally under both policies"
  let pongWhole: Frame := { fin := true, opcode := .pong, payload := "pong".toUTF8 }
  let pongCloseO ← match stepCloseFrame Policy.ordered bounds State.empty pongWhole with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered close-frame pong failed: {reprStr failure}"
  let pongCloseE ← match stepCloseFrame Policy.exclusive bounds State.empty pongWhole with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive close-frame pong failed: {reprStr failure}"
  require sc (pongCloseO.2 == CloseFrameAction.continue
      && pongCloseE.2 == CloseFrameAction.continue
      && pongCloseO.1 == pongCloseE.1 && pongCloseO.1 == State.empty)
    "close-handshake pong should continue with equal states"
  let textFirst : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
  let expectedAdvance ← match Message.advance bounds Message.Reassembly.empty textFirst with
    | .ok reassembly => pure reassembly
    | .error refusal => failNow sc s!"Message.advance failed: {reprStr refusal}"
  let dataCloseO ← match stepCloseFrame Policy.ordered bounds State.empty textFirst with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered close-frame data failed: {reprStr failure}"
  let dataCloseE ← match stepCloseFrame Policy.exclusive bounds State.empty textFirst with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive close-frame data failed: {reprStr failure}"
  require sc (dataCloseO.2 == CloseFrameAction.continue
      && dataCloseE.2 == CloseFrameAction.continue
      && dataCloseO.1.reassembly == expectedAdvance
      && dataCloseE.1.reassembly == expectedAdvance
      && dataCloseO.1 == dataCloseE.1)
    "close-handshake data should advance reassembly equally without delivering"
  let (echoO1, claimedO1) := State.claimPeerCloseEcho State.empty
  let (echoO2, claimedO2) := State.claimPeerCloseEcho echoO1
  let (echoE1, claimedE1) := State.claimPeerCloseEcho State.empty
  let (echoE2, claimedE2) := State.claimPeerCloseEcho echoE1
  require sc (claimedO1 && !claimedO2 && echoO1 == echoO2
      && State.peerCloseEchoed echoO1
      && claimedE1 && !claimedE2 && echoE1 == echoE2
      && State.peerCloseEchoed echoE1
      && echoO1 == echoE1 && echoO2 == echoE2)
    "claimPeerCloseEcho should claim once and leave equal states across policies"
  let endedOrd := markEnded Policy.ordered closeO.1 true
  let endedEx := markEnded Policy.exclusive closeE.1 true
  require sc (endedOrd.state.ended && endedOrd.state.peerClosed
      && endedEx.state.ended && endedEx.state.peerClosed)
    "markEnded with peer true should set ended and peerClosed under both policies"
  require sc (State.peerCloseInfo? endedOrd.state == some expectedInfo
      && State.peerCloseInfo? endedEx.state == none)
    "retained peer close info after markEnded should follow the policy"
  passed sc

private def scenarioP5 : IO Unit := do
  let sc := "P5"
  let bounds : Message.Bounds := {}
  let helloFrame : Frame := { fin := true, opcode := .text, payload := "hello".toUTF8 }
  let prefetched ← encodeFrame sc helloFrame
  let initial := State.initial prefetched
  require sc (initial.pending.bytes == prefetched.size)
    "State.initial should hold the prefetched bytes in pending"
  require sc (checkLeadingHeader bounds initial .receive == none)
    "leading header of a complete in-bound text frame should pass"
  let decodedFrame ← decodeFrame sc prefetched
  let consumed := State.consumePending initial prefetched.size
  require sc (consumed.pending.bytes == 0)
    "consuming the prefetched frame size should empty pending"
  let deliverO ← match stepReceiveFrame Policy.ordered bounds consumed decodedFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"ordered prefetched text failed: {reprStr failure}"
  let deliverE ← match stepReceiveFrame Policy.exclusive bounds consumed decodedFrame with
    | .ok result => pure result
    | .error failure => failNow sc s!"exclusive prefetched text failed: {reprStr failure}"
  require sc (deliverO.2 == ReceiveFrameAction.deliver (Message.text "hello")
      && deliverE.2 == ReceiveFrameAction.deliver (Message.text "hello"))
    "stepping the prefetched text frame should deliver hello under both policies"
  require sc (deliverO.1.pending == Message.Pending.empty
      && deliverE.1.pending == Message.Pending.empty
      && deliverO.1 == deliverE.1)
    "delivered prefetched frame should leave equal empty-pending states"
  let writeState ← match admitApplicationWrite Policy.exclusive State.empty with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"exclusive write admission failed: {reprStr failure}"
  require sc (writeState.writeActive && writeState.pendingApplicationWrites == 1)
    "exclusive application write should set writeActive and count 1"
  let (parkedState, token0) ← match acquireWriteSlot writeState with
    | .parked state token => pure (state, token)
    | _ => failNow sc s!"exclusive acquireWriteSlot not parked:"
  require sc (token0.id == 0 && parkedState.writeWaiters == [token0])
    "exclusive parked control write should get token 0 and waiters [token0]"
  match admitClose Policy.exclusive parkedState with
  | .busy => pure ()
  | _ => failNow sc s!"exclusive close while writeActive should be busy, got"
  let released := releaseApplicationWrite Policy.exclusive parkedState
  require sc (released.nextWaiter == some token0 && released.state.writeActive
      && released.state.pendingApplicationWrites == 0 && released.state.writeWaiters == [])
    "exclusive releaseApplicationWrite should hand the slot to token0 while keeping it held"
  let resumed := resumeParkedWrite released.state
  require sc (resumed.admitted && resumed.state == released.state
      && resumed.releasedTo == none)
    "resumeParkedWrite on a live state should admit without changing the state"
  let cleared := releaseWriteSlot released.state
  require sc (cleared.nextWaiter == none && !cleared.state.writeActive)
    "releaseWriteSlot should clear writeActive when no waiter remains"
  let closeState ← match admitClose Policy.exclusive cleared.state with
    | .admitted state => pure state
    | _ => failNow sc s!"exclusive admitClose after write release failed:"
  require sc (closeState.reading && State.localClose? closeState)
    "exclusive admitted close should set reading and localClose"
  match admitRead closeState with
  | .busy => pure ()
  | _ => failNow sc s!"admitRead on an admitted close should be busy, got"
  match admitApplicationWrite Policy.exclusive closeState with
  | .refused .busy => pure ()
  | _ => failNow sc s!"exclusive write after close commit should be busy, got"
  let endedResult := markEnded Policy.exclusive closeState false
  require sc (endedResult.state.ended && !endedResult.state.closed)
    "exclusive markEnded should set ended and leave closed false"
  match admitRead endedResult.state with
  | .ended state =>
      require sc (state == endedResult.state)
        "admitRead after markEnded should return the ended state unchanged"
  | _ => failNow sc s!"admitRead after markEnded should be ended, got"
  let closedResult := markClosed Policy.exclusive endedResult.state
  require sc (closedResult.state.ended && closedResult.state.closed)
    "exclusive markClosed should set ended and closed"
  match admitClose Policy.exclusive closedResult.state with
  | .alreadyClosed state =>
      require sc (state == closedResult.state)
        "admitClose after markClosed should return alreadyClosed state unchanged"
  | _ => failNow sc s!"admitClose after markClosed should be alreadyClosed, got"
  match admitApplicationWrite Policy.exclusive { State.empty with ended := true } with
  | .refused .closed => pure ()
  | _ => failNow sc s!"exclusive write on ended state without localClose should refuse closed, got"
  let cOrd ← match admitClose Policy.ordered State.empty with
    | .admitted state => pure state
    | _ => failNow sc s!"ordered admitClose failed:"
  let endedOrd := (markEnded Policy.ordered cOrd true).state
  let closedOrd := (markClosed Policy.ordered endedOrd).state
  require sc (closedResult.state.ended == closedOrd.ended
      && closedResult.state.closed == closedOrd.closed
      && closedResult.state.ended && closedResult.state.closed)
    "exclusive and ordered closed flags should agree after markClosed"
  let orderedWrite ← match admitApplicationWrite Policy.ordered State.empty with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"ordered write admission failed: {reprStr failure}"
  require sc (!orderedWrite.writeActive && orderedWrite.pendingApplicationWrites == 1
      && writeState.writeActive && writeState.pendingApplicationWrites == 1)
    "write admission should diverge only on writeActive between ordered and exclusive"
  let pendingOnly := { State.empty with pendingApplicationWrites := 1, writeActive := false }
  match admitClose Policy.ordered pendingOnly with
  | .busy => pure ()
  | _ => failNow sc s!"ordered close with pending writes should be busy, got"
  match admitClose Policy.exclusive pendingOnly with
  | .admitted state =>
      require sc (state.reading && State.localClose? state)
        "exclusive close with pending writes shouldn't be refused busy"
  | _ => failNow sc s!"exclusive close with pending writes should admit, got"
  passed sc

private def run : IO Unit := do
  scenarioP1
  scenarioP2
  scenarioP3
  scenarioP4
  scenarioP5
  IO.println "session policy parity contract: all P1-P5 scenarios passed"

end SessionPolicyParityContract

def main : IO Unit := SessionPolicyParityContract.run

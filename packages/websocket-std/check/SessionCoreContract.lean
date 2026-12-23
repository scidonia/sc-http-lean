import Http.WebSocket.Session

open Http.WebSocket
open Http.WebSocket.Session

namespace SessionCoreContract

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

private def scenarioS1 : IO Unit := do
  let sc := "S1"
  let s ← match admitRead State.empty with
    | .admitted state => pure state
    | _ => failNow sc "admitRead State.empty was not admitted"
  require sc s.reading "admitted state should have reading = true"
  match admitRead s with
  | .busy => pure ()
  | _ => failNow sc "admitRead on a reading state was not busy"
  let endedResult := markEnded Policy.ordered s false
  let s' := endedResult.state
  require sc (State.ended? s') "markEnded should set ended? true"
  match admitRead s' with
  | .ended state =>
      require sc (state == s' && State.ended? state)
        "admitRead after markEnded should return ended with the ended state"
  | _ => failNow sc "admitRead after markEnded was not ended"
  let c ← match admitClose Policy.ordered State.empty with
    | .admitted state => pure state
    | _ => failNow sc "admitClose Policy.ordered State.empty was not admitted"
  require sc (State.localClose? c && c.reading)
    "admitted close should set localClose? and reading"
  match admitRead c with
  | .busy => pure ()
  | _ => failNow sc "admitRead on a close-admitted state was not busy"
  let released := releaseRead s
  require sc (!released.reading) "releaseRead should clear reading"
  match admitRead released with
  | .admitted state =>
      require sc state.reading "admitRead after releaseRead should admit with reading true"
  | _ => failNow sc "admitRead after releaseRead was not admitted"
  passed sc

private def scenarioS2 : IO Unit := do
  let sc := "S2"
  let s1 ← match admitApplicationWrite Policy.ordered State.empty with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"ordered first write refused: {reprStr failure}"
  let s2 ← match admitApplicationWrite Policy.ordered s1 with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"ordered second write refused: {reprStr failure}"
  require sc (s2.pendingApplicationWrites == 2)
    "ordered second admitted write should have pendingApplicationWrites = 2"
  let localCloseState := { State.empty with localClose := true }
  match admitApplicationWrite Policy.ordered localCloseState with
  | .refused .busy => pure ()
  | _ => failNow sc "ordered write with localClose should refuse busy"
  let endedCloseState := { State.empty with ended := true, localClose := true }
  match admitApplicationWrite Policy.ordered endedCloseState with
  | .refused .closed => pure ()
  | _ => failNow sc "ordered write with ended + localClose should refuse closed"
  let e1 ← match admitApplicationWrite Policy.exclusive State.empty with
    | .admitted state => pure state
    | .refused failure => failNow sc s!"exclusive first write refused: {reprStr failure}"
  require sc (e1.writeActive && e1.pendingApplicationWrites == 1)
    "exclusive first write should set writeActive and count 1"
  match admitApplicationWrite Policy.exclusive e1 with
  | .refused .busy => pure ()
  | _ => failNow sc "exclusive second concurrent write should refuse busy"
  require sc (e1.writeActive && e1.pendingApplicationWrites == 1)
    "refused concurrent write should leave the admitted state unchanged"
  let released := releaseApplicationWrite Policy.exclusive e1
  require sc (!released.state.writeActive
      && released.state.pendingApplicationWrites == 0
      && released.nextWaiter.isNone)
    "exclusive release should clear the slot and count with no waiter"
  match admitApplicationWrite Policy.exclusive released.state with
  | .admitted state =>
      require sc (state.writeActive && state.pendingApplicationWrites == 1)
        "send after exclusive release should be admitted"
  | .refused failure => failNow sc s!"send after exclusive release refused: {reprStr failure}"
  match admitApplicationWrite Policy.exclusive localCloseState with
  | .refused .busy => pure ()
  | _ => failNow sc "exclusive write with localClose should refuse busy"
  let endedOnly := { State.empty with ended := true }
  match admitApplicationWrite Policy.exclusive endedOnly with
  | .refused .closed => pure ()
  | _ => failNow sc "exclusive write with ended only should refuse closed"
  let endedWrite := { State.empty with ended := true, writeActive := true }
  match admitApplicationWrite Policy.exclusive endedWrite with
  | .refused .busy => pure ()
  | _ => failNow sc "exclusive write with ended + writeActive should refuse busy"
  passed sc

private def scenarioS3 : IO Unit := do
  let sc := "S3"
  let s0 ← match acquireWriteSlot State.empty with
    | .acquired state => pure state
    | _ => failNow sc "acquireWriteSlot State.empty was not acquired"
  require sc s0.writeActive "acquired state should have writeActive = true"
  let (s1, t0) ← match acquireWriteSlot s0 with
    | .parked state token => pure (state, token)
    | _ => failNow sc "second acquireWriteSlot was not parked"
  require sc (t0.id == 0) s!"first parked token id should be 0, got {t0.id}"
  let (s2, t1) ← match acquireWriteSlot s1 with
    | .parked state token => pure (state, token)
    | _ => failNow sc "third acquireWriteSlot was not parked"
  require sc (t1.id == 1) s!"second parked token id should be 1, got {t1.id}"
  require sc (s2.writeWaiters == [t0, t1])
    "waiters should be [t0, t1] in admission order"
  let release := releaseWriteSlot s2
  require sc (release.nextWaiter == some t0)
    "releaseWriteSlot should hand the slot to t0"
  require sc (release.state.writeActive && release.state.writeWaiters == [t1])
    "releaseWriteSlot should keep writeActive and leave waiters [t1]"
  let resume := resumeParkedWrite release.state
  require sc (resume.admitted && resume.state == release.state && resume.releasedTo.isNone)
    "resumeParkedWrite on a live state should admit and leave state unchanged"
  let ended := { release.state with ended := true }
  let endedResume := resumeParkedWrite ended
  require sc (!endedResume.admitted
      && endedResume.releasedTo == some t1
      && endedResume.state.writeActive)
    "resumeParkedWrite on an ended state should refuse and release to t1 with slot held"
  require sc (endedResume.state.writeWaiters == [])
    "ended resume should clear t1 from the waiter queue"
  let lastRelease := releaseWriteSlot endedResume.state
  require sc (lastRelease.nextWaiter.isNone && !lastRelease.state.writeActive)
    "releasing after the last waiter should clear writeActive"
  match acquireWriteSlot ended with
  | .ended state =>
      require sc (state == ended) "acquireWriteSlot on ended should return state unchanged"
  | _ => failNow sc "acquireWriteSlot on an ended state was not ended"
  let orderedState := { State.empty with
    pendingApplicationWrites := 2, writeActive := true, writeWaiters := [t0] }
  let orderedRelease := releaseApplicationWrite Policy.ordered orderedState
  require sc (orderedRelease.state.pendingApplicationWrites == 1
      && orderedRelease.state.writeActive
      && orderedRelease.state.writeWaiters == [t0]
      && orderedRelease.nextWaiter.isNone)
    "ordered releaseApplicationWrite should decrement count only"
  let exclusiveState := { State.empty with
    pendingApplicationWrites := 1, writeActive := true }
  let exclusiveRelease := releaseApplicationWrite Policy.exclusive exclusiveState
  require sc (exclusiveRelease.state.pendingApplicationWrites == 0
      && !exclusiveRelease.state.writeActive
      && exclusiveRelease.nextWaiter.isNone)
    "exclusive releaseApplicationWrite with no waiter should clear the slot"
  let exclusiveWaitState := { State.empty with
    pendingApplicationWrites := 1, writeActive := true, writeWaiters := [t0, t1] }
  let exclusiveWaitRelease := releaseApplicationWrite Policy.exclusive exclusiveWaitState
  require sc (exclusiveWaitRelease.state.pendingApplicationWrites == 0
      && exclusiveWaitRelease.state.writeActive
      && exclusiveWaitRelease.state.writeWaiters == [t1]
      && exclusiveWaitRelease.nextWaiter == some t0)
    "exclusive releaseApplicationWrite should hand the slot to the oldest waiter"
  passed sc

private def scenarioS4 : IO Unit := do
  let sc := "S4"
  let c ← match admitClose Policy.ordered State.empty with
    | .admitted state => pure state
    | _ => failNow sc "admitClose Policy.ordered State.empty was not admitted"
  require sc (State.localClose? c && c.reading)
    "admitted close should set localClose? and reading atomically"
  match admitClose Policy.ordered c with
  | .busy => pure ()
  | _ => failNow sc "second admitClose on an admitted close was not busy"
  match admitClose Policy.ordered { State.empty with reading := true } with
  | .busy => pure ()
  | _ => failNow sc "admitClose with reading only should be busy"
  match admitClose Policy.ordered { State.empty with localClose := true } with
  | .busy => pure ()
  | _ => failNow sc "admitClose with localClose only should be busy"
  match admitClose Policy.ordered { State.empty with pendingApplicationWrites := 1 } with
  | .busy => pure ()
  | _ => failNow sc "ordered admitClose with pending application writes should be busy"
  match admitClose Policy.ordered { State.empty with writeActive := true } with
  | .admitted state =>
      require sc (State.localClose? state && state.reading)
        "ordered admitClose with writeActive alone should admit"
  | _ => failNow sc "ordered admitClose with writeActive alone should admit"
  match admitClose Policy.exclusive { State.empty with writeActive := true } with
  | .busy => pure ()
  | _ => failNow sc "exclusive admitClose with writeActive should be busy"
  let closedState := { State.empty with closed := true, ended := true }
  match admitClose Policy.ordered closedState with
  | .alreadyClosed state =>
      require sc (state == closedState) "alreadyClosed should return the state unchanged"
  | _ => failNow sc "admitClose on closed + ended should be alreadyClosed"
  let endedState := { State.empty with ended := true, closed := false }
  match admitClose Policy.ordered endedState with
  | .retryRelease state =>
      require sc (state == endedState) "retryRelease should return the state unchanged"
  | _ => failNow sc "admitClose on ended and not closed should be retryRelease"
  passed sc

private def scenarioS5 : IO Unit := do
  let sc := "S5"
  let boundsSmall : Message.Bounds := { maxMessageBytes := 4, maxMessageFragments := 1 }
  let boundsNoFrag : Message.Bounds := { maxMessageBytes := 4, maxMessageFragments := 0 }
  let overFrame : Frame := { fin := true, opcode := .text, payload := "hello".toUTF8 }
  let overBytes ← encodeFrame sc overFrame
  let overState := State.initial overBytes
  require sc (checkLeadingHeader boundsSmall overState .receive == some (.messageLimit 4))
    "complete over-bound text frame should report messageLimit 4"
  let fragText : Message.Reassembly :=
    { Message.Reassembly.empty with fragmented := some .text, bytes := 2, count := 1 }
  let sequenceState := { overState with reassembly := fragText }
  match checkLeadingHeader boundsSmall sequenceState .receive with
  | some (.protocol _) => pure ()
  | _ => failNow sc "sequence refusal should precede bound refusal during fragmentation"
  let fragFrame : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
  let fragBytes ← encodeFrame sc fragFrame
  let fragState := State.initial fragBytes
  require sc (checkLeadingHeader boundsNoFrag fragState .receive == some (.fragmentLimit 0))
    "non-final first text frame with maxMessageFragments 0 should report fragmentLimit 0"
  let maskedBytes := (overBytes.extract 0 1)
    ++ ByteArray.mk #[overBytes.get! 1 ||| (0x80 : UInt8)]
    ++ (overBytes.extract 2 overBytes.size)
  let maskedState := State.initial maskedBytes
  match checkLeadingHeader boundsSmall maskedState .receive with
  | some (.protocol _) => pure ()
  | _ => failNow sc "masked server frame header should report a protocol failure"
  let oneByte := overBytes.extract 0 1
  let oneState := State.initial oneByte
  require sc (checkLeadingHeader boundsSmall oneState .receive == none)
    "an incomplete one-octet header should return none"
  require sc (checkLeadingHeader boundsSmall overState .closeHandshake == some (.messageLimit 4))
    "closeHandshake should still bound-check data frames"
  match checkLeadingHeader boundsSmall sequenceState .closeHandshake with
  | some (.protocol _) => pure ()
  | _ => failNow sc "closeHandshake should still sequence-check data frames"
  require sc (checkLeadingHeader boundsNoFrag fragState .closeHandshake == some (.fragmentLimit 0))
    "closeHandshake should still fragment-check data frames"
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := "hello".toUTF8 }
  let pingBytes ← encodeFrame sc pingFrame
  let pingState := State.initial pingBytes
  require sc (checkLeadingHeader boundsSmall pingState .closeHandshake == none)
    "control frame header during closeHandshake should return none and not be bound-checked"
  require sc (checkLeadingHeader boundsSmall pingState .receive == none)
    "control frame in receive mode should not be sequence- or bound-refused"
  passed sc

private def scenarioS6 : IO Unit := do
  let sc := "S6"
  let bounds : Message.Bounds := {}
  let pingPayload : ByteArray := "ping".toUTF8
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := pingPayload }
  match stepReceiveFrame Policy.ordered bounds State.empty pingFrame with
  | .ok (state, action) =>
      require sc (state == State.empty && action == ReceiveFrameAction.answerPing pingPayload)
        "ping should answerPing with state unchanged"
  | .error failure => failNow sc s!"ping frame returned error: {reprStr failure}"
  let pongFrame : Frame := { fin := true, opcode := .pong, payload := "pong".toUTF8 }
  match stepReceiveFrame Policy.ordered bounds State.empty pongFrame with
  | .ok (state, action) =>
      require sc (state == State.empty && action == ReceiveFrameAction.continue)
        "pong should continue with state unchanged"
  | .error failure => failNow sc s!"pong frame returned error: {reprStr failure}"
  let closeFr ← makeCloseFrame sc (some 1000) "bye"
  let expectedInfo ← match closeInfo closeFr with
    | .ok info => pure info
    | .error error => failNow sc s!"closeInfo failed: {reprStr error}"
  require sc (expectedInfo.code == some 1000 && expectedInfo.reason == "bye")
    "parsed close info should carry code 1000 and reason bye"
  match stepReceiveFrame Policy.ordered bounds State.empty closeFr with
  | .ok (state, action) =>
      require sc (action == ReceiveFrameAction.peerClose expectedInfo)
        "ordered close frame should return peerClose with the parsed info"
      require sc (State.peerCloseInfo? state == some expectedInfo)
        "ordered policy should record the parsed peer close info"
  | .error failure => failNow sc s!"ordered close frame returned error: {reprStr failure}"
  match stepReceiveFrame Policy.exclusive bounds State.empty closeFr with
  | .ok (state, action) =>
      require sc (action == ReceiveFrameAction.peerClose expectedInfo)
        "exclusive close frame should return peerClose with the same parsed info"
      require sc (State.peerCloseInfo? state == none)
        "exclusive policy should not record the parsed peer close info"
  | .error failure => failNow sc s!"exclusive close frame returned error: {reprStr failure}"
  let textFirst : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
  let (st1, act1) ← match stepReceiveFrame Policy.ordered bounds State.empty textFirst with
    | .ok pair => pure pair
    | .error failure => failNow sc s!"first text fragment returned error: {reprStr failure}"
  require sc (act1 == ReceiveFrameAction.continue)
    "first text fragment should continue"
  require sc (st1.reassembly.fragmented == some .text
      && st1.reassembly.bytes == 2
      && st1.reassembly.count == 1)
    "first text fragment should set fragmented text, bytes 2, count 1"
  let textFinal : Frame := { fin := true, opcode := .continuation, payload := "llo".toUTF8 }
  match stepReceiveFrame Policy.ordered bounds st1 textFinal with
  | .ok (state, action) =>
      require sc (action == ReceiveFrameAction.deliver (Message.text "hello"))
        "final continuation should deliver the joined text hello"
      require sc (state.reassembly == Message.Reassembly.empty)
        "completed text message should reset reassembly to empty"
  | .error failure => failNow sc s!"text final continuation returned error: {reprStr failure}"
  let binFirst : Frame := { fin := false, opcode := .binary, payload := ByteArray.mk #[1, 2] }
  let (bst1, bact1) ← match stepReceiveFrame Policy.ordered bounds State.empty binFirst with
    | .ok pair => pure pair
    | .error failure => failNow sc s!"first binary fragment returned error: {reprStr failure}"
  require sc (bact1 == ReceiveFrameAction.continue)
    "first binary fragment should continue"
  let binFinal : Frame := { fin := true, opcode := .continuation, payload := ByteArray.mk #[3, 4] }
  match stepReceiveFrame Policy.ordered bounds bst1 binFinal with
  | .ok (state, action) =>
      require sc (action == ReceiveFrameAction.deliver
          (Message.binary (ByteArray.mk #[1, 2, 3, 4])))
        "binary continuation should join payload bytes"
      require sc (state.reassembly == Message.Reassembly.empty)
        "completed binary message should reset reassembly to empty"
  | .error failure => failNow sc s!"binary final continuation returned error: {reprStr failure}"
  let invalidText : Frame := { fin := true, opcode := .text, payload := ByteArray.mk #[0xFF] }
  match stepReceiveFrame Policy.ordered bounds State.empty invalidText with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "final text frame with invalid UTF-8 should return protocol failure"
  require sc (State.empty.reassembly == Message.Reassembly.empty)
    "pre-step reassembly should remain empty after an invalid text refusal"
  let invalidCont : Frame :=
    { fin := true, opcode := .continuation, payload := ByteArray.mk #[0xFF] }
  match stepReceiveFrame Policy.ordered bounds st1 invalidCont with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "invalid joined UTF-8 continuation should return protocol failure"
  match stepReceiveFrame Policy.ordered bounds st1 textFinal with
  | .ok (_, action) =>
      require sc (action == ReceiveFrameAction.deliver (Message.text "hello"))
        "invalid continuation should leave the pre-step reassembly able to complete"
  | .error failure => failNow sc s!"valid continuation on pre-step state failed: {reprStr failure}"
  let badClose : Frame := { fin := true, opcode := .close, payload := ByteArray.mk #[1] }
  match stepReceiveFrame Policy.ordered bounds State.empty badClose with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "close frame with one-octet payload should return protocol failure"
  let interrupt : Frame := { fin := true, opcode := .text, payload := "x".toUTF8 }
  match stepReceiveFrame Policy.ordered bounds st1 interrupt with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "new text frame during fragmentation should return protocol failure"
  let boundsOver : Message.Bounds := { maxMessageBytes := 4, maxMessageFragments := 1 }
  let overCont : Frame := { fin := true, opcode := .continuation, payload := "abc".toUTF8 }
  match stepReceiveFrame Policy.ordered boundsOver st1 overCont with
  | .error (.messageLimit 4) => pure ()
  | _ => failNow sc "over-bound continuation should return messageLimit 4"
  let boundsFrag : Message.Bounds := { maxMessageBytes := 100, maxMessageFragments := 1 }
  let midCont : Frame := { fin := false, opcode := .continuation, payload := "a".toUTF8 }
  match stepReceiveFrame Policy.ordered boundsFrag st1 midCont with
  | .error (.fragmentLimit 1) => pure ()
  | _ => failNow sc "over-fragment-limit continuation should return fragmentLimit 1"
  passed sc

private def scenarioS7 : IO Unit := do
  let sc := "S7"
  let bounds : Message.Bounds := {}
  let closeFr ← makeCloseFrame sc (some 1000) "bye"
  let expectedInfo ← match closeInfo closeFr with
    | .ok info => pure info
    | .error error => failNow sc s!"closeInfo failed: {reprStr error}"
  match stepCloseFrame Policy.ordered bounds State.empty closeFr with
  | .ok (state, action) =>
      require sc (action == CloseFrameAction.peerClosed expectedInfo)
        "ordered close-handshake close should return peerClosed with parsed info"
      require sc (State.peerCloseInfo? state == some expectedInfo)
        "ordered close-handshake should record the parsed peer close info"
  | .error failure => failNow sc s!"ordered close-handshake close error: {reprStr failure}"
  match stepCloseFrame Policy.exclusive bounds State.empty closeFr with
  | .ok (state, action) =>
      require sc (action == CloseFrameAction.peerClosed expectedInfo)
        "exclusive close-handshake close should return peerClosed with parsed info"
      require sc (State.peerCloseInfo? state == none)
        "exclusive close-handshake should not record the parsed peer close info"
  | .error failure => failNow sc s!"exclusive close-handshake close error: {reprStr failure}"
  let pingPayload : ByteArray := "p".toUTF8
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := pingPayload }
  match stepCloseFrame Policy.ordered bounds State.empty pingFrame with
  | .ok (state, action) =>
      require sc (state == State.empty && action == CloseFrameAction.answerPing pingPayload)
        "close-handshake ping should answerPing with state unchanged"
  | .error failure => failNow sc s!"close-handshake ping error: {reprStr failure}"
  let pongFrame : Frame := { fin := true, opcode := .pong, payload := "q".toUTF8 }
  match stepCloseFrame Policy.ordered bounds State.empty pongFrame with
  | .ok (state, action) =>
      require sc (state == State.empty && action == CloseFrameAction.continue)
        "close-handshake pong should continue with state unchanged"
  | .error failure => failNow sc s!"close-handshake pong error: {reprStr failure}"
  let first : Frame := { fin := false, opcode := .text, payload := "he".toUTF8 }
  let (st1, act1) ← match stepCloseFrame Policy.ordered bounds State.empty first with
    | .ok pair => pure pair
    | .error failure => failNow sc s!"close-handshake first fragment error: {reprStr failure}"
  require sc (act1 == CloseFrameAction.continue
      && st1.reassembly.fragmented == some .text
      && st1.reassembly.bytes == 2
      && st1.reassembly.count == 1)
    "close-handshake first fragment should advance reassembly and continue"
  let final : Frame := { fin := true, opcode := .continuation, payload := "llo".toUTF8 }
  match stepCloseFrame Policy.ordered bounds st1 final with
  | .ok (state, action) =>
      require sc (action == CloseFrameAction.continue)
        "close-handshake completed text should continue rather than deliver"
      require sc (state.reassembly == Message.Reassembly.empty)
        "close-handshake completed message should reset reassembly"
  | .error failure => failNow sc s!"close-handshake final continuation error: {reprStr failure}"
  let invalidText : Frame := { fin := true, opcode := .text, payload := ByteArray.mk #[0xFF] }
  match stepCloseFrame Policy.ordered bounds State.empty invalidText with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "close-handshake invalid UTF-8 text should return protocol failure"
  let invalidCont : Frame :=
    { fin := true, opcode := .continuation, payload := ByteArray.mk #[0xFF] }
  match stepCloseFrame Policy.ordered bounds st1 invalidCont with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "close-handshake invalid joined UTF-8 continuation should return protocol failure"
  let interrupt : Frame := { fin := true, opcode := .text, payload := "x".toUTF8 }
  match stepCloseFrame Policy.ordered bounds st1 interrupt with
  | .error (.protocol _) => pure ()
  | _ => failNow sc "close-handshake new text frame during fragmentation should return protocol failure"
  let boundsOver : Message.Bounds := { maxMessageBytes := 4, maxMessageFragments := 1 }
  let overCont : Frame := { fin := true, opcode := .continuation, payload := "abc".toUTF8 }
  match stepCloseFrame Policy.ordered boundsOver st1 overCont with
  | .error (.messageLimit 4) => pure ()
  | _ => failNow sc "close-handshake over-bound continuation should return messageLimit 4"
  let boundsFrag : Message.Bounds := { maxMessageBytes := 100, maxMessageFragments := 1 }
  let midCont : Frame := { fin := false, opcode := .continuation, payload := "a".toUTF8 }
  match stepCloseFrame Policy.ordered boundsFrag st1 midCont with
  | .error (.fragmentLimit 1) => pure ()
  | _ => failNow sc "close-handshake over-fragment continuation should return fragmentLimit 1"
  match stepCloseFrame Policy.ordered bounds st1 final with
  | .ok (state, action) =>
      require sc (action == CloseFrameAction.continue
          && state.reassembly == Message.Reassembly.empty)
        "refused close-handshake frames should leave the pre-step reassembly usable"
  | .error failure => failNow sc s!"pre-step reassembly was not preserved: {reprStr failure}"
  passed sc

private def scenarioS8 : IO Unit := do
  let sc := "S8"
  let pingPayload : ByteArray := "pp".toUTF8
  let pingFrame : Frame := { fin := true, opcode := .ping, payload := pingPayload }
  let pingBytes ← encodeFrame sc pingFrame
  let s := State.initial pingBytes
  let deferred := State.deferPendingPing Policy.ordered s
  require sc (deferred.pending.bytes == 0)
    "ordered deferPendingPing should consume the complete leading ping"
  require sc (deferred.deferredPong == some pingPayload)
    "ordered deferPendingPing should record the ping payload"
  let exclusiveDeferred := State.deferPendingPing Policy.exclusive s
  require sc (exclusiveDeferred == s
      && exclusiveDeferred.pending.bytes == pingBytes.size
      && exclusiveDeferred.deferredPong == none)
    "exclusive deferPendingPing should leave pending and state unchanged with no deferred pong"
  let textFrame : Frame := { fin := true, opcode := .text, payload := "hi".toUTF8 }
  let textBytes ← encodeFrame sc textFrame
  let textState := State.initial textBytes
  let textDeferred := State.deferPendingPing Policy.ordered textState
  require sc (textDeferred == textState
      && textDeferred.pending.bytes == textBytes.size
      && textDeferred.deferredPong == none)
    "a leading complete non-ping frame should remain pending unchanged"
  let partialPing := pingBytes.extract 0 (pingBytes.size - 1)
  require sc (partialPing.size < pingBytes.size)
    "the incomplete ping prefix should be shorter than the full frame"
  let partialPingState := State.initial partialPing
  let partialPingDeferred := State.deferPendingPing Policy.ordered partialPingState
  require sc (partialPingDeferred == partialPingState
      && partialPingDeferred.pending.bytes == partialPing.size
      && partialPingDeferred.deferredPong == none)
    "an incomplete ping should remain pending unchanged"
  let cleared := State.clearDeferredPong deferred
  require sc (cleared.deferredPong == none)
    "clearDeferredPong should clear deferredPong"
  let (echo1, firstClaim) := State.claimPeerCloseEcho State.empty
  let (echo2, secondClaim) := State.claimPeerCloseEcho echo1
  require sc (firstClaim && !secondClaim)
    "claimPeerCloseEcho should return true then false"
  require sc (echo1 == echo2 && echo1.peerCloseEchoed)
    "claimPeerCloseEcho should set echoed true and keep state on the second claim"
  let prefetched := ByteArray.mk #[1, 2, 3]
  let initial := State.initial prefetched
  require sc (initial.pending.bytes == prefetched.size
      && initial.pending.chunks == #[prefetched])
    "State.initial nonempty prefetch should seed pending chunks and bytes"
  require sc (State.initial ByteArray.empty == State.empty)
    "State.initial with empty prefetch should equal State.empty"
  let appended := ByteArray.mk #[4, 5]
  let added := State.appendPending initial appended
  require sc (added.pending.bytes == initial.pending.bytes + appended.size)
    "appendPending should increase pending bytes by the appended size"
  let consumed := State.consumePending added 2
  require sc (consumed.pending.bytes == added.pending.bytes - 2)
    "consumePending should reduce pending bytes by the consumed count"
  passed sc

private def scenarioS9 : IO Unit := do
  let sc := "S9"
  require sc (Failure.ofMessageRefusal (Message.Refusal.messageLimit 7)
      == Failure.messageLimit 7)
    "messageLimit refusal should map preserving its bound"
  require sc (Failure.ofMessageRefusal (Message.Refusal.fragmentLimit 3)
      == Failure.fragmentLimit 3)
    "fragmentLimit refusal should map preserving its bound"
  require sc (Failure.ofMessageRefusal (Message.Refusal.protocol "bad")
      == Failure.protocol "bad")
    "protocol refusal should map preserving its message"
  let sampleError : FrameError := .maskedFrame
  require sc (Failure.ofFrameError sampleError
      == Failure.protocol (reprStr sampleError))
    "ofFrameError should map to protocol with reprStr"
  let t0 : WaiterToken := { id := 0 }
  let t1 : WaiterToken := { id := 1 }
  let waitState := { State.empty with writeWaiters := [t0, t1] }
  let orderedEnd := markEnded Policy.ordered waitState true
  require sc (orderedEnd.state.ended
      && orderedEnd.state.peerClosed
      && !orderedEnd.state.closed)
    "ordered markEnded should set ended and peerClosed and leave closed false"
  require sc (orderedEnd.state.writeWaiters == [t0, t1]
      && orderedEnd.abandonedWaiters == [])
    "ordered markEnded should keep waiters and abandon none"
  let exclusiveEnd := markEnded Policy.exclusive waitState true
  require sc (exclusiveEnd.state.ended
      && exclusiveEnd.state.peerClosed
      && !exclusiveEnd.state.closed)
    "exclusive markEnded should set ended and peerClosed and leave closed false"
  require sc (exclusiveEnd.state.writeWaiters == []
      && exclusiveEnd.abandonedWaiters == [t0, t1])
    "exclusive markEnded should clear waiters and abandon them in FIFO order"
  let closed := markClosed Policy.ordered State.empty
  require sc (closed.state.ended && closed.state.closed)
    "markClosed should set both ended and closed"
  let fragReassembly : Message.Reassembly :=
    { Message.Reassembly.empty with
        fragmented := some .text, fragments := #["he".toUTF8], bytes := 2, count := 1 }
  let failureState := { State.empty with
    reassembly := fragReassembly, writeWaiters := [t0, t1] }
  let failed := markFailed Policy.exclusive failureState
  require sc failed.state.ended "markFailed should set ended true"
  require sc (failed.state.reassembly == Message.Reassembly.empty)
    "markFailed should reset reassembly to empty"
  require sc (failed.state.writeWaiters == [] && failed.abandonedWaiters == [t0, t1])
    "exclusive markFailed should abandon waiters in FIFO order"
  let info : CloseInfo := { code := some 1000, reason := "bye" }
  let constructed : State := { State.empty with
    ended := true
    closed := true
    localClose := true
    peerClosed := true
    peerCloseInfo := some info }
  require sc (State.ended? constructed == constructed.ended)
    "ended? should equal the state ended flag"
  require sc (State.closed? constructed == constructed.closed)
    "closed? should equal the state closed flag"
  require sc (State.localClose? constructed == constructed.localClose)
    "localClose? should equal the state localClose flag"
  require sc (State.peerClosed? constructed == constructed.peerClosed)
    "peerClosed? should equal the state peerClosed flag"
  require sc (State.peerCloseInfo? constructed == constructed.peerCloseInfo)
    "peerCloseInfo? should equal the state peerCloseInfo field"
  require sc (State.ended? constructed && State.closed? constructed
      && State.localClose? constructed && State.peerClosed? constructed
      && State.peerCloseInfo? constructed == some info)
    "constructed state query functions should report the constructed flags and info"
  passed sc

private def scenarioS10 : IO Unit := do
  let sc := "S10"
  require sc (SocketView.readSize (0 : UInt64) == 65536)
    "readSize 0 should be 65536"
  require sc (SocketView.readSize (8192 : UInt64) == 8192)
    "readSize 8192 should be 8192"
  let bytes := ByteArray.mk #[1, 2, 3, 4, 5]
  require sc (bytes.size == 5) "sample byte array should have size 5"
  let count := 2
  require sc (0 < count && count < bytes.size)
    "split count should lie strictly between 0 and the byte array size"
  let (head, tail) := SocketView.splitBytes bytes count
  require sc (head.size == count) "split head size should equal count"
  require sc (tail.size == bytes.size - count)
    "split tail size should equal size minus count"
  require sc (head ++ tail == bytes)
    "split head concatenated with tail should equal the original bytes"
  let (head0, tail0) := SocketView.splitBytes bytes 0
  require sc (head0.size == 0 && tail0 == bytes)
    "split at 0 should return an empty head and the original tail"
  let (headAt, tailAt) := SocketView.splitBytes bytes bytes.size
  require sc (headAt == bytes && tailAt.size == 0)
    "split at size should return the original head and an empty tail"
  let (headOver, tailOver) := SocketView.splitBytes bytes (bytes.size + 5)
  require sc (headOver == bytes && tailOver.size == 0)
    "split above size should return the original head and an empty tail"
  passed sc

private def scenarioS11 : IO Unit := do
  let sc := "S11"
  require sc (Policy.ordered.writeAdmission == WriteAdmissionPolicy.orderedSerialized)
    "ordered policy writeAdmission should be orderedSerialized"
  require sc (Policy.ordered.closeBudget == CloseBudgetPolicy.relativeOnCapturedClock)
    "ordered policy closeBudget should be relativeOnCapturedClock"
  require sc (Policy.ordered.deferredPong == DeferredPongPolicy.enabled)
    "ordered policy deferredPong should be enabled"
  require sc (Policy.ordered.readDeadline == ReadDeadlinePolicy.perCallControls)
    "ordered policy readDeadline should be perCallControls"
  require sc (Policy.ordered.recordPeerCloseInfo == true)
    "ordered policy recordPeerCloseInfo should be true"
  require sc (Policy.exclusive.writeAdmission == WriteAdmissionPolicy.exclusiveApplication)
    "exclusive policy writeAdmission should be exclusiveApplication"
  require sc (Policy.exclusive.closeBudget == CloseBudgetPolicy.absoluteInstant)
    "exclusive policy closeBudget should be absoluteInstant"
  require sc (Policy.exclusive.deferredPong == DeferredPongPolicy.disabled)
    "exclusive policy deferredPong should be disabled"
  require sc (Policy.exclusive.readDeadline == ReadDeadlinePolicy.perReadDeadline)
    "exclusive policy readDeadline should be perReadDeadline"
  require sc (Policy.exclusive.recordPeerCloseInfo == false)
    "exclusive policy recordPeerCloseInfo should be false"
  require sc (FrameWriteKind.writeClass FrameWriteKind.applicationText
      == FrameWriteClass.application)
    "applicationText write should be class application"
  require sc (FrameWriteKind.writeClass FrameWriteKind.applicationBinary
      == FrameWriteClass.application)
    "applicationBinary write should be class application"
  require sc (FrameWriteKind.writeClass FrameWriteKind.pong == FrameWriteClass.control)
    "pong write should be class control"
  require sc (FrameWriteKind.writeClass FrameWriteKind.close == FrameWriteClass.control)
    "close write should be class control"
  require sc (FrameWriteKind.writeClass FrameWriteKind.closeEcho == FrameWriteClass.control)
    "closeEcho write should be class control"
  let sampleFrame : Frame := { fin := true, opcode := .pong, payload := ByteArray.empty }
  let info : CloseInfo := { code := some 1000, reason := "bye" }
  let payload : ByteArray := "p".toUTF8
  let t0 : WaiterToken := { id := 0 }
  let t1 : WaiterToken := { id := 1 }
  require sc (CarrierOp.readCarrier CarrierReadClass.receive
      == CarrierOp.readCarrier CarrierReadClass.receive)
    "readCarrier should construct and compare as data"
  require sc (CarrierOp.readCarrier CarrierReadClass.receive
      != CarrierOp.readCarrier CarrierReadClass.closeWait)
    "readCarrier should distinguish carrier read classes"
  require sc (CarrierOp.writeFrame sampleFrame FrameWriteKind.pong
      == CarrierOp.writeFrame sampleFrame FrameWriteKind.pong)
    "writeFrame should construct and compare as data"
  require sc (CarrierOp.writeFrame sampleFrame FrameWriteKind.pong
      != CarrierOp.writeFrame sampleFrame FrameWriteKind.close)
    "writeFrame should distinguish frame write kinds"
  require sc (CarrierOp.releaseCarrier == CarrierOp.releaseCarrier)
    "releaseCarrier should construct and compare as data"
  require sc (CarrierOp.releaseCarrier != CarrierOp.reportTransportFailure)
    "releaseCarrier and reportTransportFailure should be distinct data"
  require sc (CarrierOp.reportTransportFailure == CarrierOp.reportTransportFailure)
    "reportTransportFailure should construct and compare as data"
  require sc (CarrierOp.observePeerClose info == CarrierOp.observePeerClose info)
    "observePeerClose should construct and compare as data"
  require sc (CarrierOp.flushDeferredPong payload == CarrierOp.flushDeferredPong payload)
    "flushDeferredPong should construct and compare as data"
  require sc (CarrierOp.flushDeferredPong payload
      != CarrierOp.flushDeferredPong "q".toUTF8)
    "flushDeferredPong should distinguish payloads"
  require sc (CarrierOp.awaitTurn t0 == CarrierOp.awaitTurn t0)
    "awaitTurn should construct and compare as data"
  require sc (CarrierOp.awaitTurn t0 != CarrierOp.awaitTurn t1)
    "awaitTurn should distinguish waiter tokens"
  require sc (CarrierOp.resolveTurn t0 true == CarrierOp.resolveTurn t0 true)
    "resolveTurn should construct and compare as data"
  require sc (CarrierOp.resolveTurn t0 true != CarrierOp.resolveTurn t0 false)
    "resolveTurn should distinguish the admission outcome"
  require sc (CarrierReadClass.receive != CarrierReadClass.receiveControlled
      && CarrierReadClass.receive != CarrierReadClass.closeWait
      && CarrierReadClass.receiveControlled != CarrierReadClass.closeWait)
    "CarrierReadClass values should be pairwise distinct"
  passed sc

private def run : IO Unit := do
  scenarioS1
  scenarioS2
  scenarioS3
  scenarioS4
  scenarioS5
  scenarioS6
  scenarioS7
  scenarioS8
  scenarioS9
  scenarioS10
  scenarioS11
  IO.println "session core contract: all S1-S11 scenarios passed"

end SessionCoreContract

def main : IO Unit := SessionCoreContract.run

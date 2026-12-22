/-
  Pure core checks for the outbound send queue, immutable slice views, outbound fragmentation, and
  batch frame encoding.

  The checks drive only exported pure `Http.WebSocket` declarations over pure byte arrays, frames,
  messages, and queue values. No carrier, clock, network, or filesystem state is touched; the
  harness only prints one `PASS` or `FAIL` line per assertion and exits nonzero on any failure.

  Run from the repository root after building `Http`:
    lake build Http
    lake env lean --run packages/websocket-leanin/check/SendQueueViewContract.lean
-/
import Http.WebSocket.SendQueue
import Http.WebSocket.ByteView
import Http.WebSocket.Frame
import Http.WebSocket.Message

open Http.WebSocket

namespace SendQueueViewContract

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkBool (label : String) (ok : Bool) (detail : String := "") : IO Bool :=
  if ok then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label (if detail.isEmpty then "condition is false" else detail)
    pure false

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

def checkEqDescribe {α : Type} [BEq α] (label : String) (expected actual : α)
    (describe : α → String) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describe expected}, got {describe actual}"
    pure false

def checkEqNoRepr {α : Type} [BEq α] (label : String) (expected actual : α) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "values differ"
    pure false

def describeMessage : Message → String
  | .text value => s!"text {repr value}"
  | .binary value => s!"binary {repr value}"
  | .close code reason => s!"close {repr code} {repr reason}"

def describeFrame (frame : Frame) : String :=
  s!"frame(fin={frame.fin}, opcode={repr frame.opcode}, payload={repr frame.payload})"

def describeFrames (frames : Array Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

def checkFrameEq (label : String) (expected actual : Frame) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeFrame expected}, got {describeFrame actual}"
    pure false

def checkFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def utf8 (text : String) : ByteArray := text.toUTF8

def concatBytes (arrays : Array ByteArray) : ByteArray :=
  arrays.foldl (fun acc bytes => acc ++ bytes) ByteArray.empty

def concatFramePayloads (frames : Array Frame) : ByteArray :=
  frames.foldl (fun acc frame => acc ++ frame.payload) ByteArray.empty

def sumSizes (entries : Array QueueEntry) : Nat :=
  entries.foldl (fun acc entry => acc + entry.payload.size) 0

def totalQueuedBytes (state : QueueState) : Nat :=
  sumSizes state.controls + sumSizes state.application + sumSizes state.closes

def checkEncodeOk (label : String) (expected : ByteArray)
    (outcome : Except FrameError ByteArray) : IO Bool :=
  match outcome with
  | .ok actual => checkEq label expected actual
  | .error error => do
      reportFailure label s!"expected encoded bytes, got error {repr error}"
      pure false

def checkEncodeError (label : String) (expected : FrameError)
    (outcome : Except FrameError ByteArray) : IO Bool :=
  match outcome with
  | .error error => checkEq label expected error
  | .ok bytes => do
      reportFailure label
        s!"expected error {repr expected}, got encoded bytes {repr bytes}"
      pure false

def errorOfEncode (outcome : Except FrameError ByteArray) : Option FrameError :=
  match outcome with
  | .error error => some error
  | .ok _ => none

inductive Collected where
  | ok (frames : Array Frame)
  | incomplete
  | failed (error : FrameError)

def collectClientFrames (fuel : Nat) (bytes : ByteArray) (acc : Array Frame) : Collected :=
  match fuel with
  | 0 => .incomplete
  | fuel + 1 =>
      if bytes.isEmpty then .ok acc
      else
        match decodeClient bytes with
        | .error error => .failed error
        | .ok .incomplete => .incomplete
        | .ok (.complete frame rest) => collectClientFrames fuel rest (acc.push frame)

def checkCollectedFrames (label : String) (expected : Array Frame)
    (outcome : Collected) : IO Bool :=
  match outcome with
  | .ok frames => checkFramesEq label expected frames
  | .incomplete => do
      reportFailure label "decoder reported incomplete input"
      pure false
  | .failed error => do
      reportFailure label s!"decoder failed with {repr error}"
      pure false

def encodeEach (pairs : Array (ByteArray × Frame)) : Except FrameError ByteArray :=
  pairs.foldl (fun acc pair =>
    match acc with
    | .error error => .error error
    | .ok out =>
        match encode pair.1 pair.2 with
        | .error error => .error error
        | .ok bytes => .ok (out ++ bytes)) (.ok ByteArray.empty)

def runQ1 : IO Bool := do
  let cfg : SendQueueConfig := { maxQueuedMessages := 2, maxQueuedBytes := 10 }
  let payload1 := ByteArray.mk #[1, 2, 3]
  let message1 : OutboundMessage := { kind := .text, payload := payload1 }
  let (outcome1, state1) := tryEnqueue cfg QueueState.empty message1
  let ok1 ← checkEq "Q1 first enqueue accepted at sequence one" (.accepted 1) outcome1
  let expectedEntry1 : QueueEntry := { kind := .text, payload := payload1, seq := 1 }
  let ok2 ← checkEq "Q1 accepted entry keeps kind, payload, and sequence"
    #[expectedEntry1] state1.application
  let ok3 ← checkEq "Q1 nextSeq advances after an accepted message" 2 state1.nextSeq
  let ok4 ← checkEq "Q1 pending matches the admitted application count" 1 (pending state1)
  let ok5 ← checkEq "Q1 queuedBytes matches the admitted payload size" 3 (queuedBytes state1)
  let ok6 ← checkEq "Q1 queuedBytes function matches state and entry octet sum"
    (totalQueuedBytes state1) (queuedBytes state1)
  let payload2 := ByteArray.mk #[4, 5, 6, 7, 8, 9, 10]
  let message2 : OutboundMessage := { kind := .binary, payload := payload2 }
  let (outcome2, state2) := tryEnqueue cfg state1 message2
  let ok7 ← checkEq "Q1 second enqueue accepted with monotone sequence" (.accepted 2) outcome2
  let expectedEntry2 : QueueEntry := { kind := .binary, payload := payload2, seq := 2 }
  let ok8 ← checkEq "Q1 FIFO application queue appends the second entry in order"
    #[expectedEntry1, expectedEntry2] state2.application
  let ok9 ← checkEq "Q1 pending counts both admitted messages" 2 (pending state2)
  let ok10 ← checkEq "Q1 queuedBytes sums both admitted payloads" 10 (queuedBytes state2)
  let ok11 ← checkEq "Q1 queuedBytes function matches entry octet sum at the byte bound"
    (totalQueuedBytes state2) (queuedBytes state2)
  let message3 : OutboundMessage := { kind := .binary, payload := ByteArray.mk #[11] }
  let (outcome3, state3) := tryEnqueue cfg state2 message3
  let ok12 ← checkEq "Q1 enqueue at the message bound returns full" .full outcome3
  let ok13 ← checkEq "Q1 refused enqueue leaves the whole state unchanged" state2 state3
  let (_, atByteBound) := tryEnqueue
    ({ maxQueuedMessages := 10, maxQueuedBytes := 5 } : SendQueueConfig)
    QueueState.empty { kind := .binary, payload := ByteArray.mk #[1, 2, 3, 4] }
  let (exactOutcome, exactState) := tryEnqueue
    ({ maxQueuedMessages := 10, maxQueuedBytes := 5 } : SendQueueConfig)
    atByteBound { kind := .binary, payload := ByteArray.mk #[5] }
  let ok14 ← checkEq "Q1 byte bound admits a payload reaching exact equality"
    (.accepted 2) exactOutcome
  let ok15 ← checkEq "Q1 byte-bound admission keeps the exact byte count" 5 (queuedBytes exactState)
  let (byteOutcome, byteState) := tryEnqueue
    ({ maxQueuedMessages := 10, maxQueuedBytes := 5 } : SendQueueConfig)
    atByteBound { kind := .binary, payload := ByteArray.mk #[5, 6] }
  let ok16 ← checkEq "Q1 enqueue past the byte bound returns full" .full byteOutcome
  let ok17 ← checkEq "Q1 byte-bound refusal leaves the whole state unchanged"
    atByteBound byteState
  let (msgBoundOutcome, msgBoundState) := tryEnqueue
    ({ maxQueuedMessages := 1, maxQueuedBytes := 100 } : SendQueueConfig)
    QueueState.empty { kind := .text, payload := ByteArray.mk #[7] }
  let (msgBoundSecond, msgBoundAfter) := tryEnqueue
    ({ maxQueuedMessages := 1, maxQueuedBytes := 100 } : SendQueueConfig)
    msgBoundState { kind := .text, payload := ByteArray.mk #[] }
  let ok18 ← checkEq "Q1 message bound admits the first message" (.accepted 1) msgBoundOutcome
  let ok19 ← checkEq "Q1 enqueue at the message bound alone returns full" .full msgBoundSecond
  let ok20 ← checkEq "Q1 message-bound refusal leaves the whole state unchanged"
    msgBoundState msgBoundAfter
  let closePayload := ByteArray.mk #[0x03, 0xE8]
  let fullFenced := commitClose msgBoundState closePayload
  let (fencedOutcome, fencedAfter) := tryEnqueue
    ({ maxQueuedMessages := 1, maxQueuedBytes := 100 } : SendQueueConfig)
    fullFenced { kind := .binary, payload := ByteArray.mk #[8] }
  let ok21 ← checkEq "Q1 close fence refusal takes precedence over the full bound"
    .closed fencedOutcome
  let ok22 ← checkEq "Q1 closed enqueue leaves the whole state unchanged"
    fullFenced fencedAfter
  let (atomicOutcome, atomicState) := commitCloseAndEnqueue
    ({ maxQueuedMessages := 4, maxQueuedBytes := 100 } : SendQueueConfig)
    QueueState.empty { kind := .binary, payload := ByteArray.mk #[1, 2] } closePayload
  let ok23 ← checkEq "Q1 commitCloseAndEnqueue admits the message before the fence"
    (.accepted 1) atomicOutcome
  let ok24 ← checkEq "Q1 commitCloseAndEnqueue sets the close fence atomically"
    true (isCloseFenced atomicState)
  let ok25 ← checkEq "Q1 commitCloseAndEnqueue queues the admitted message ahead of close"
    #[{ kind := .binary, payload := ByteArray.mk #[1, 2], seq := 1 }] atomicState.application
  let ok26 ← checkEq "Q1 commitCloseAndEnqueue records one close entry"
    #[{ kind := .close, payload := closePayload, seq := 0 }] atomicState.closes
  let (afterAtomicOutcome, afterAtomicState) := tryEnqueue
    ({ maxQueuedMessages := 4, maxQueuedBytes := 100 } : SendQueueConfig)
    atomicState { kind := .binary, payload := ByteArray.mk #[3] }
  let ok27 ← checkEq "Q1 application enqueue after atomic close returns closed"
    .closed afterAtomicOutcome
  let ok28 ← checkEq "Q1 application enqueue after atomic close leaves state unchanged"
    atomicState afterAtomicState
  let ok29 ← checkEq "Q1 atomic close queuedBytes sums application and close payloads"
    (2 + closePayload.size) (queuedBytes atomicState)
  let (fullCloseOutcome, fullCloseState) := commitCloseAndEnqueue
    ({ maxQueuedMessages := 1, maxQueuedBytes := 100 } : SendQueueConfig)
    msgBoundState { kind := .binary, payload := ByteArray.mk #[9, 10] } closePayload
  let ok30 ← checkEq "Q1 commitCloseAndEnqueue at full queue returns full"
    .full fullCloseOutcome
  let ok31 ← checkEq "Q1 commitCloseAndEnqueue at full queue still sets the close fence"
    true (isCloseFenced fullCloseState)
  let ok32 ← checkEq "Q1 commitCloseAndEnqueue at full queue records one close entry"
    #[{ kind := .close, payload := closePayload, seq := 0 }] fullCloseState.closes
  let ok33 ← checkEq "Q1 commitCloseAndEnqueue at full queue keeps the queued application message"
    msgBoundState.application fullCloseState.application
  let (fullPostOutcome, fullPostState) := tryEnqueue
    ({ maxQueuedMessages := 1, maxQueuedBytes := 100 } : SendQueueConfig)
    fullCloseState { kind := .binary, payload := ByteArray.mk #[11] }
  let ok34 ← checkEq "Q1 enqueue after full-queue atomic close returns closed"
    .closed fullPostOutcome
  let ok35 ← checkEq "Q1 enqueue after full-queue atomic close leaves state unchanged"
    fullCloseState fullPostState
  let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9, ok10, ok11, ok12, ok13, ok14,
    ok15, ok16, ok17, ok18, ok19, ok20, ok21, ok22, ok23, ok24, ok25, ok26, ok27, ok28, ok29,
    ok30, ok31, ok32, ok33, ok34, ok35]
  pure (results.all (fun ok => ok))

def runQ2 : IO Bool := do
  let pingPayload := ByteArray.mk #[0x09]
  let pongPayload := ByteArray.mk #[0x0A]
  let controlState := enqueueControl QueueState.empty .ping pingPayload
  let expectedPing : QueueEntry := { kind := .ping, payload := pingPayload, seq := 0 }
  let ok1 ← checkEq "Q2 enqueueControl puts ping in the priority control queue"
    #[expectedPing] controlState.controls
  let ok2 ← checkEq "Q2 enqueueControl gives priority controls sequence zero"
    0 (controlState.controls[0]!).seq
  let ok3 ← checkEq "Q2 control entries do not count toward pending" 0 (pending controlState)
  let ok4 ← checkEq "Q2 control payload octets count in queuedBytes" 1 (queuedBytes controlState)
  let controlsState := enqueueControl controlState .pong pongPayload
  let expectedPong : QueueEntry := { kind := .pong, payload := pongPayload, seq := 0 }
  let ok5 ← checkEq "Q2 priority controls stay FIFO in the control queue"
    #[expectedPing, expectedPong] controlsState.controls
  let closeState := enqueueControl QueueState.empty .close pingPayload
  let expectedClose : QueueEntry := { kind := .close, payload := pingPayload, seq := 0 }
  let ok6 ← checkEq "Q2 enqueueControl places close in the fenced close queue"
    #[expectedClose] closeState.closes
  let ok7 ← checkEq "Q2 close entry leaves the priority control queue empty"
    #[] closeState.controls
  let closeEchoState := enqueueControl closeState .closeEcho pongPayload
  let expectedEcho : QueueEntry := { kind := .closeEcho, payload := pongPayload, seq := 0 }
  let ok8 ← checkEq "Q2 close echo joins the close queue FIFO with sequence zero"
    #[expectedClose, expectedEcho] closeEchoState.closes
  let ok9 ← checkEq "Q2 close echo entries carry sequence zero"
    0 (closeEchoState.closes[1]!).seq
  let textNoop := enqueueControl controlsState .text pingPayload
  let ok10 ← checkEq "Q2 enqueueControl rejects a text application kind as a no-op"
    controlsState textNoop
  let binaryNoop := enqueueControl controlsState .binary pongPayload
  let ok11 ← checkEq "Q2 enqueueControl rejects a binary application kind as a no-op"
    controlsState binaryNoop
  let closePayload := ByteArray.mk #[0x03, 0xE8, 0x62, 0x79, 0x65]
  let committed := commitClose QueueState.empty closePayload
  let ok12 ← checkEq "Q2 commitClose sets the close fence" true committed.closeFence
  let ok13 ← checkEq "Q2 commitClose marks close committed" true committed.closeCommitted
  let expectedCommittedClose : QueueEntry :=
    { kind := .close, payload := closePayload, seq := 0 }
  let ok14 ← checkEq "Q2 commitClose enqueues exactly one close entry"
    #[expectedCommittedClose] committed.closes
  let recommitted := commitClose committed (ByteArray.mk #[0x03, 0xE9])
  let ok15 ← checkEq "Q2 repeated commitClose leaves state unchanged" committed recommitted
  let ok16 ← checkEq "Q2 close fence predicate reports the committed fence"
    true (isCloseFenced committed)
  let ok17 ← checkEq "Q2 committed close entry keeps the queue undrained"
    false (isDrained committed)
  let cfg : SendQueueConfig :=
    { maxQueuedMessages := 10, maxQueuedBytes := 1000, maxBatchMessages := 10,
      maxBatchBytes := 1000, coalesce := true }
  let a1 := ByteArray.mk #[1, 2]
  let a2 := ByteArray.mk #[3, 4, 5]
  let a3 := ByteArray.mk #[6]
  let (_, s1) := tryEnqueue cfg QueueState.empty { kind := .binary, payload := a1 }
  let s2 := enqueueControl s1 .ping pingPayload
  let (_, s3) := tryEnqueue cfg s2 { kind := .text, payload := a2 }
  let s4 := enqueueControl s3 .pong pongPayload
  let (_, s5) := tryEnqueue cfg s4 { kind := .binary, payload := a3 }
  let s6 := commitClose s5 closePayload
  let expectedSum := a1.size + a2.size + a3.size + pingPayload.size + pongPayload.size
    + closePayload.size
  let ok18 ← checkEq "Q2 queuedBytes sums contributions from all three queues"
    expectedSum (queuedBytes s6)
  let ok19 ← checkEq "Q2 queuedBytes equals the octet sum of all kept entries"
    (totalQueuedBytes s6) (queuedBytes s6)
  let ok20 ← checkEq "Q2 pending counts only queued application entries" 3 (pending s6)
  let (remaining, batch) := takeBatch cfg s6
  let expectedBatch : Array QueueEntry := #[
    { kind := .ping, payload := pingPayload, seq := 0 },
    { kind := .pong, payload := pongPayload, seq := 0 },
    { kind := .binary, payload := a1, seq := 1 },
    { kind := .text, payload := a2, seq := 2 },
    { kind := .binary, payload := a3, seq := 3 },
    { kind := .close, payload := closePayload, seq := 0 }]
  let ok21 ← checkEq "Q2 takeBatch orders priority controls, then application FIFO, then close"
    expectedBatch batch
  let ok22 ← checkEq "Q2 takeBatch leaves the fully drained state without entries"
    #[] remaining.application
  let ok23 ← checkEq "Q2 takeBatch removes selected controls from the control queue"
    #[] remaining.controls
  let ok24 ← checkEq "Q2 takeBatch removes selected close entries from the close queue"
    #[] remaining.closes
  let ok25 ← checkEq "Q2 takeBatch remaining queuedBytes is zero when everything is drained"
    0 (queuedBytes remaining)
  let ok26 ← checkEq "Q2 drained state predicate reports true after taking all entries"
    true (isDrained remaining)
  let cfgOne : SendQueueConfig := { cfg with maxBatchMessages := 1 }
  let (_, app1) := tryEnqueue cfg QueueState.empty { kind := .binary, payload := a1 }
  let (_, app2) := tryEnqueue cfg app1 { kind := .text, payload := a2 }
  let appClosed := commitClose app2 closePayload
  let (afterFirst, firstBatch) := takeBatch cfgOne appClosed
  let ok27 ← checkEq "Q2 one-message batch selects one application entry first"
    #[{ kind := .binary, payload := a1, seq := 1 }] firstBatch
  let ok28 ← checkEq "Q2 batch keeps a close entry fenced while an application entry remains"
    #[{ kind := .close, payload := closePayload, seq := 0 }] afterFirst.closes
  let ok29 ← checkEq "Q2 batch keeps the unselected application entry in FIFO order"
    #[{ kind := .text, payload := a2, seq := 2 }] afterFirst.application
  let (afterSecond, secondBatch) := takeBatch cfgOne afterFirst
  let ok30 ← checkEq "Q2 second bounded batch selects the next application entry"
    #[{ kind := .text, payload := a2, seq := 2 }] secondBatch
  let ok31 ← checkEq "Q2 close entry still waits until the application queue is empty"
    #[{ kind := .close, payload := closePayload, seq := 0 }] afterSecond.closes
  let (afterThird, thirdBatch) := takeBatch cfgOne afterSecond
  let ok32 ← checkEq "Q2 close entry is selected once the application queue drains"
    #[{ kind := .close, payload := closePayload, seq := 0 }] thirdBatch
  let ok33 ← checkEq "Q2 final close batch leaves the state drained" true (isDrained afterThird)
  let cfgZero : SendQueueConfig :=
    { cfg with maxBatchMessages := 0, maxBatchBytes := 0 }
  let (zeroRemain, zeroBatch) := takeBatch cfgZero appClosed
  let ok34 ← checkEq "Q2 zero batch limits still select one entry for progress"
    1 zeroBatch.size
  let ok35 ← checkEq "Q2 zero-limit batch selects the leading application entry"
    #[{ kind := .binary, payload := a1, seq := 1 }] zeroBatch
  let ok36 ← checkEq "Q2 zero-limit batch keeps the remaining application entry"
    #[{ kind := .text, payload := a2, seq := 2 }] zeroRemain.application
  let cfgByte : SendQueueConfig := { cfg with maxBatchMessages := 10, maxBatchBytes := 5 }
  let (_, b1) := tryEnqueue cfg QueueState.empty
    { kind := .binary, payload := ByteArray.mk #[1, 2, 3] }
  let (_, b2) := tryEnqueue cfg b1
    { kind := .binary, payload := ByteArray.mk #[4, 5] }
  let (_, b3) := tryEnqueue cfg b2
    { kind := .binary, payload := ByteArray.mk #[6] }
  let (byteRemain, byteBatch) := takeBatch cfgByte b3
  let ok37 ← checkEq "Q2 byte-limited batch stops after exact byte limit"
    2 byteBatch.size
  let ok38 ← checkEq "Q2 byte-limited batch keeps selected entries in order"
    #[{ kind := .binary, payload := ByteArray.mk #[1, 2, 3], seq := 1 },
      { kind := .binary, payload := ByteArray.mk #[4, 5], seq := 2 }] byteBatch
  let ok39 ← checkEq "Q2 byte-limited batch leaves the over-limit suffix queued"
    #[{ kind := .binary, payload := ByteArray.mk #[6], seq := 3 }] byteRemain.application
  let ok40 ← checkEq "Q2 byte-limited batch remaining queuedBytes matches kept entries"
    (totalQueuedBytes byteRemain) (queuedBytes byteRemain)
  let cfgTiny : SendQueueConfig := { cfg with maxBatchMessages := 10, maxBatchBytes := 1 }
  let (_, bigState) := tryEnqueue cfgTiny QueueState.empty
    { kind := .binary, payload := ByteArray.mk #[1, 2, 3, 4] }
  let (_, bigBatch) := takeBatch cfgTiny bigState
  let ok41 ← checkEq "Q2 batch still takes a leading entry larger than the byte limit"
    #[{ kind := .binary, payload := ByteArray.mk #[1, 2, 3, 4], seq := 1 }] bigBatch
  let cfgTwo : SendQueueConfig := { cfg with maxBatchMessages := 2 }
  let (_, t1) := tryEnqueue cfg QueueState.empty { kind := .binary, payload := a1 }
  let (_, t2) := tryEnqueue cfg t1 { kind := .binary, payload := a2 }
  let (_, t3) := tryEnqueue cfg t2 { kind := .binary, payload := a3 }
  let (twoRemain, twoBatch) := takeBatch cfgTwo t3
  let ok42 ← checkEq "Q2 message-limited batch takes exactly the configured entries"
    2 twoBatch.size
  let ok43 ← checkEq "Q2 message-limited batch leaves the rest queued"
    #[{ kind := .binary, payload := a3, seq := 3 }] twoRemain.application
  let cfgNoCoalesce : SendQueueConfig := { cfg with coalesce := false }
  let (noCoalesceRemain, noCoalesceBatch) := takeBatch cfgNoCoalesce s6
  let (coalesceRemain, coalesceBatch) := takeBatch cfg s6
  let ok44 ← checkEq "Q2 coalesce flag does not change selected batch entries"
    coalesceBatch noCoalesceBatch
  let ok45 ← checkEq "Q2 coalesce flag does not change remaining queue state"
    coalesceRemain noCoalesceRemain
  let marked := markWritten s6 batch
  let ok46 ← checkEq "Q2 markWritten advances writtenSeq to the highest written application seq"
    3 marked.writtenSeq
  let olderEntries : Array QueueEntry := #[{ kind := .binary, payload := a1, seq := 1 }]
  let markedOlder := markWritten marked olderEntries
  let ok47 ← checkEq "Q2 markWritten never moves writtenSeq backwards"
    3 markedOlder.writtenSeq
  let controlOnly : Array QueueEntry :=
    #[{ kind := .ping, payload := pingPayload, seq := 0 }]
  let markedControl := markWritten marked controlOnly
  let ok48 ← checkEq
    "Q2 markWritten ignores sequence-zero control entries without resetting writtenSeq"
    3 markedControl.writtenSeq
  let ok48State ← checkEq
    "Q2 markWritten control-only input leaves the marked state unchanged"
    marked markedControl
  let markedEmpty := markWritten marked #[]
  let ok49 ← checkEq
    "Q2 markWritten with no entries leaves the marked state unchanged without resetting writtenSeq"
    marked markedEmpty
  let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9, ok10, ok11, ok12, ok13, ok14,
    ok15, ok16, ok17, ok18, ok19, ok20, ok21, ok22, ok23, ok24, ok25, ok26, ok27, ok28, ok29,
    ok30, ok31, ok32, ok33, ok34, ok35, ok36, ok37, ok38, ok39, ok40, ok41, ok42, ok43, ok44,
    ok45, ok46, ok47, ok48, ok48State, ok49]
  pure (results.all (fun ok => ok))

def runQ3 : IO Bool := do
  let oneFrame := fragmentOutbound .binary (ByteArray.mk #[1, 2, 3]) 0
  let ok1 ← checkFramesEq "Q3 zero fragment bound emits one final binary frame"
    #[{ fin := true, opcode := .binary, payload := ByteArray.mk #[1, 2, 3] }] oneFrame
  let textPayload := utf8 "hello"
  let exactFrame := fragmentOutbound .text textPayload textPayload.size
  let ok2 ← checkEq "Q3 payload equal to the bound yields one final frame"
    1 exactFrame.size
  let ok3 ← checkEq "Q3 bound-fitting text frame keeps text opcode and payload"
    (some (true, Opcode.text, textPayload))
    ((exactFrame[0]?).map (fun frame => (frame.fin, frame.opcode, frame.payload)))
  let emptyFrames := fragmentOutbound .binary ByteArray.empty 4
  let ok4 ← checkFramesEq "Q3 empty payload with a positive bound yields one final frame"
    #[{ fin := true, opcode := .binary, payload := ByteArray.empty }] emptyFrames
  let payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
  let frames := fragmentOutbound .binary payload 4
  let expected := #[
    { fin := false, opcode := .binary, payload := ByteArray.mk #[0, 1, 2, 3] },
    { fin := false, opcode := .continuation, payload := ByteArray.mk #[4, 5, 6, 7] },
    { fin := true, opcode := .continuation, payload := ByteArray.mk #[8, 9] }]
  let ok5 ← checkFramesEq "Q3 fragmentation emits initial binary frame, continuation, final remainder"
    expected frames
  let ok6 ← checkEq "Q3 fragmented frame count matches the bound"
    3 frames.size
  let ok7 ← checkEq "Q3 non-final first fragment carries exactly the fragment bound octets"
    (some 4) ((frames[0]?).map (fun frame => frame.payload.size))
  let ok8 ← checkEq "Q3 non-final continuation carries exactly the fragment bound octets"
    (some 4) ((frames[1]?).map (fun frame => frame.payload.size))
  let ok9 ← checkEq "Q3 concatenated frame payloads equal the original payload in order"
    payload (concatFramePayloads frames)
  let exactMultiple := fragmentOutbound .binary payload 5
  let ok10 ← checkFramesEq "Q3 exact multiple emits only non-final parts and one final continuation"
    #[{ fin := false, opcode := .binary, payload := ByteArray.mk #[0, 1, 2, 3, 4] },
      { fin := true, opcode := .continuation, payload := ByteArray.mk #[5, 6, 7, 8, 9] }]
    exactMultiple
  let textFrames := fragmentOutbound .text (utf8 "abcde") 2
  let ok11 ← checkFramesEq "Q3 text fragmentation preserves first text opcode and continuations"
    #[{ fin := false, opcode := .text, payload := utf8 "ab" },
      { fin := false, opcode := .continuation, payload := utf8 "cd" },
      { fin := true, opcode := .continuation, payload := utf8 "e" }] textFrames
  let ok12 ← checkBool "Q3 fragmentation produces no control frames"
    (frames.all (fun frame => !frame.opcode.isControl))
    (describeFrames frames)
  let ok13 ← checkBool "Q3 text fragmentation produces no control frames"
    (textFrames.all (fun frame => !frame.opcode.isControl))
    (describeFrames textFrames)
  let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9, ok10, ok11, ok12, ok13]
  pure (results.all (fun ok => ok))

def runQ4 : IO Bool := do
  let backing := ByteArray.mk #[10, 20, 30, 40, 50]
  let view := ByteView.ofByteArray backing
  let ok1 ← checkEq "Q4 ofByteArray spans the whole backing array" 5 view.size
  let ok2 ← checkEq "Q4 ofByteArray starts at offset zero" 0 view.offset
  let ok3 ← checkEqNoRepr "Q4 ofByteArray keeps the same backing bytes" backing view.bytes
  let ok4 ← checkEq "Q4 get? reads the first viewed octet" (some 10) (view.get? 0)
  let ok5 ← checkEq "Q4 get? reads the last viewed octet" (some 50) (view.get? 4)
  let ok6 ← checkEq "Q4 get? reports none past the viewed extent" (none : Option UInt8) (view.get? 5)
  let ok7 ← checkEq "Q4 toByteArray returns the whole backing contents for a full view"
    backing (view.toByteArray)
  let sliced := view.slice? 1 3
  let expectedSlice : Option ByteView :=
    some { bytes := backing, offset := 1, length := 3 }
  let ok8 ← checkEq "Q4 slice? records compact offset and length over the same backing array"
    expectedSlice sliced
  match sliced with
  | some sub =>
      let okSliceBytes ← checkEqNoRepr "Q4 slice? shares the immutable backing array"
        backing sub.bytes
      let okSliceGet0 ← checkEq "Q4 slice? first octet reads from the shifted offset"
        (some 20) (sub.get? 0)
      let okSliceGet2 ← checkEq "Q4 slice? last viewed octet reads from the shifted offset"
        (some 40) (sub.get? 2)
      let okSliceGet3 ← checkEq "Q4 slice? get? refuses an index at its length"
        (none : Option UInt8) (sub.get? 3)
      let okSliceBytesOut ← checkEq "Q4 toByteArray copies only the viewed slice extent"
        (ByteArray.mk #[20, 30, 40]) sub.toByteArray
      let okTake ← checkEq "Q4 take? shortens the view without moving its offset"
        (some { bytes := backing, offset := 0, length := 2 }) (view.take? 2)
      let okTakeOut ← checkEq "Q4 take? refuses a count past the viewed length"
        (none : Option ByteView) (view.take? 6)
      let okDrop ← checkEq "Q4 drop? advances the offset and shrinks the length"
        (some { bytes := backing, offset := 2, length := 3 }) (view.drop? 2)
      let okDropOut ← checkEq "Q4 drop? refuses a count past the viewed length"
        (none : Option ByteView) (view.drop? 6)
      let okSliceStartOut ← checkEq "Q4 slice? refuses a start past the viewed length"
        (none : Option ByteView) (view.slice? 6 0)
      let okSliceCountOut ← checkEq "Q4 slice? refuses a range running past the viewed length"
        (none : Option ByteView) (view.slice? 4 2)
      let okEmpty ← checkEq "Q4 empty view has zero length" 0 ByteView.empty.size
      let okIsEmpty ← checkEq "Q4 empty view reports isEmpty" true ByteView.empty.isEmpty
      let okEmptyGet ← checkEq "Q4 empty view get? returns none"
        (none : Option UInt8) (ByteView.empty.get? 0)
      let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, okSliceBytes, okSliceGet0,
        okSliceGet2, okSliceGet3, okSliceBytesOut, okTake, okTakeOut, okDrop, okDropOut,
        okSliceStartOut, okSliceCountOut, okEmpty, okIsEmpty, okEmptyGet]
      pure (results.all (fun ok => ok))
  | none => do
      reportFailure "Q4 slice? expected some sub-view, got none" ""
      pure false

def runQ4Retained : IO Bool := do
  let backing := ByteArray.mk #[10, 20, 30, 40, 50]
  let buffer := RetainedBuffer.ofByteArray backing
  let ok1 ← checkEq "Q4 RetainedBuffer retains the full buffer size" 5 buffer.size
  let ok2 ← checkEqNoRepr "Q4 RetainedBuffer keeps its backing array" backing buffer.bytes
  let ok3 ← checkEqNoRepr "Q4 RetainedBuffer view shares the backing array"
    backing (buffer.view).bytes
  let firstTake := buffer.takeView? 2
  let expectedFirst : Option (ByteView × RetainedBuffer) :=
    some ({ bytes := backing, offset := 0, length := 2 }, { bytes := backing, offset := 2 })
  let ok4 ← checkEq "Q4 takeView? returns a leading view and advances the suffix offset"
    expectedFirst firstTake
  let suffix := (firstTake.map (fun pair => pair.2)).getD RetainedBuffer.empty
  let ok5 ← checkEqNoRepr "Q4 takeView? suffix keeps the original backing array"
    backing suffix.bytes
  let ok6 ← checkEq "Q4 takeView? advances the retained offset without copying" 2 suffix.offset
  let ok7 ← checkEq "Q4 takeView? suffix size is the unconsumed remainder" 3 suffix.size
  let ok8 ← checkEq "Q4 retained suffix view still reads original unconsumed bytes"
    (ByteArray.mk #[30, 40, 50]) suffix.view.toByteArray
  let ok9 ← checkEq "Q4 takeView? zero returns an empty leading view and unchanged buffer"
    (some (ByteView.empty, buffer)) (buffer.takeView? 0)
  let overTake := buffer.takeView? 10
  let expectedOver : Option (ByteView × RetainedBuffer) :=
    some (buffer.view, { bytes := ByteArray.empty, offset := 0 })
  let ok10 ← checkEq "Q4 takeView? past size takes the whole remainder view and drains buffer"
    expectedOver overTake
  let drained := (overTake.map (fun pair => pair.2)).getD buffer
  let ok11 ← checkEq "Q4 takeView? past size leaves an empty retained buffer"
    true drained.isEmpty
  let secondTake := suffix.takeView? 2
  let expectedSecond : Option (ByteView × RetainedBuffer) :=
    some ({ bytes := backing, offset := 2, length := 2 }, { bytes := backing, offset := 4 })
  let ok12 ← checkEq "Q4 takeView? on a suffix advances only past the new view"
    expectedSecond secondTake
  let mid := (secondTake.map (fun pair => pair.1)).getD ByteView.empty
  let ok13 ← checkEq "Q4 second takeView? reads the original bytes at the retained offset"
    (ByteArray.mk #[30, 40]) mid.toByteArray
  let priorView := buffer.view
  let appended := buffer.append (ByteArray.mk #[60, 70])
  let ok14 ← checkEq "Q4 RetainedBuffer append produces the remaining plus appended bytes"
    (ByteArray.mk #[10, 20, 30, 40, 50, 60, 70]) appended.bytes
  let ok15 ← checkEq "Q4 append resets the retained offset" 0 appended.offset
  let ok16 ← checkEqNoRepr "Q4 append never mutates the prior backing array"
    backing buffer.bytes
  let ok17 ← checkEq "Q4 a prior view still reads its original bytes after append"
    (ByteArray.mk #[10, 20, 30, 40, 50]) priorView.toByteArray
  let ok17Offset ← checkEq "Q4 a prior view keeps its offset after append"
    0 priorView.offset
  let ok17Length ← checkEq "Q4 a prior view keeps its length after append"
    5 priorView.length
  let suffixAppend := suffix.append (ByteArray.mk #[99])
  let ok18 ← checkEq "Q4 append on a consumed suffix joins only unconsumed bytes"
    (ByteArray.mk #[30, 40, 50, 99]) suffixAppend.bytes
  let ok19 ← checkEq "Q4 append on a consumed suffix resets offset" 0 suffixAppend.offset
  let ok20 ← checkEq "Q4 appending empty bytes leaves the retained buffer unchanged"
    buffer (buffer.append ByteArray.empty)
  let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9, ok10, ok11, ok12, ok13, ok14,
    ok15, ok16, ok17, ok17Offset, ok17Length, ok18, ok19, ok20]
  pure (results.all (fun ok => ok))

def runQ4Rest : IO Bool := do
  let backing := ByteArray.mk #[10, 20, 30, 40, 50]
  let buffer := RetainedBuffer.ofByteArray backing
  let okTakeAll := buffer.takeByteArray? 10
  let ok1 ←
    match okTakeAll with
    | some (bytes, suffix) =>
        let a ← checkEq "Q4 takeByteArray? past size copies the full remainder"
          backing bytes
        let b ← checkEq "Q4 takeByteArray? past size leaves an empty suffix"
          true suffix.isEmpty
        pure (a && b)
    | none => do
        reportFailure "Q4 takeByteArray? past size expected some result" ""
        pure false
  let copied := buffer.takeByteArray? 2
  let ok2 ←
    match copied with
    | some (bytes, suffix) =>
        let a ← checkEq "Q4 takeByteArray? copies exactly the taken extent"
          (ByteArray.mk #[10, 20]) bytes
        let b ← checkEq "Q4 takeByteArray? returns the suffix with its offset advanced"
          (some { bytes := backing, offset := 2 }) (some suffix)
        pure (a && b)
    | none => do
        reportFailure "Q4 takeByteArray? expected some result" ""
        pure false
  let zeroTake := buffer.takeByteArray? 0
  let ok3 ←
    match zeroTake with
    | some (bytes, suffix) =>
        let a ← checkEq "Q4 takeByteArray? zero returns an empty array" ByteArray.empty bytes
        let b ← checkEq "Q4 takeByteArray? zero leaves the retained buffer unchanged" buffer suffix
        pure (a && b)
    | none => do
        reportFailure "Q4 takeByteArray? zero expected some result" ""
        pure false
  let payload := ByteArray.mk #[0, 1, 2, 3]
  let binaryMessage : Message := .binary payload
  let view := MessageView.ofMessage binaryMessage
  let ok4 ← checkEq "Q4 MessageView.ofMessage borrows binary bytes as a full view"
    (MessageView.binary (ByteView.ofByteArray payload)) view
  let ok5 ←
    match view with
    | .binary byteView =>
        let a ← checkEqNoRepr "Q4 binary message view shares the message backing array"
          payload byteView.bytes
        let b ← checkEq "Q4 binary message view length equals the payload size"
          payload.size byteView.length
        pure (a && b)
    | _ => do
        reportFailure "Q4 binary MessageView expected binary constructor" ""
        pure false
  let roundTrip := MessageView.toMessage view
  let ok6 ← checkEqDescribe "Q4 binary MessageView round-trips to the original binary message"
    binaryMessage roundTrip describeMessage
  let textMessage : Message := .text "kept text"
  let textView := MessageView.ofMessage textMessage
  let ok7 ← checkEq "Q4 MessageView.ofMessage keeps text strings exactly"
    (MessageView.text "kept text") textView
  let ok8 ← checkEqDescribe "Q4 text MessageView round-trips to the original text message"
    textMessage (MessageView.toMessage textView) describeMessage
  let closeMessage : Message := .close (some 1008) "policy"
  let closeView := MessageView.ofMessage closeMessage
  let ok9 ← checkEq "Q4 MessageView.ofMessage keeps close code and reason"
    (MessageView.close (some 1008) "policy") closeView
  let ok10 ← checkEqDescribe "Q4 close MessageView round-trips to the original close message"
    closeMessage (MessageView.toMessage closeView) describeMessage
  let payloadView := Message.payloadView? binaryMessage
  let ok11 ← checkEq "Q4 Message.payloadView? returns some full view for binary messages"
    (some (ByteView.ofByteArray payload)) payloadView
  let ok12 ← checkEq "Q4 Message.payloadView? returns none for text messages"
    (none : Option ByteView) (Message.payloadView? textMessage)
  let ok13 ← checkEq "Q4 Message.payloadView? returns none for close messages"
    (none : Option ByteView) (Message.payloadView? closeMessage)
  let otherPayload := ByteArray.mk #[9, 8, 7]
  let otherMessage : Message := .binary otherPayload
  let v1 := Message.payloadView? binaryMessage
  let v2 := Message.payloadView? otherMessage
  let ok14 ←
    match v1, v2 with
    | some view1, some view2 =>
        let a ← checkEqNoRepr "Q4 first message view references its own backing array"
          payload view1.bytes
        let b ← checkEqNoRepr "Q4 second message view references its own backing array"
          otherPayload view2.bytes
        pure (a && b)
    | _, _ => do
        reportFailure "Q4 distinct binary message payload views expected some results" ""
        pure false
  let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9, ok10, ok11, ok12, ok13, ok14]
  pure (results.all (fun ok => ok))

def runF1 : IO Bool := do
  let emptyOutcome := encodeBatch #[]
  let ok1 ← checkEncodeOk "F1 encodeBatch empty array yields empty bytes" ByteArray.empty emptyOutcome
  let key1 := ByteArray.mk #[0x37, 0xFA, 0x21, 0x3D]
  let key2 := ByteArray.mk #[0x11, 0x22, 0x33, 0x44]
  let closePayload := ByteArray.mk #[0x03, 0xE8] ++ utf8 "bye"
  let frame1 : Frame := { fin := true, opcode := .text, payload := utf8 "hello" }
  let frame2 : Frame := { fin := false, opcode := .binary, payload := ByteArray.mk #[1, 2, 3] }
  let frame3 : Frame := { fin := true, opcode := .ping, payload := ByteArray.mk #[0x09] }
  let frame4 : Frame := { fin := true, opcode := .close, payload := closePayload }
  let pairs : Array (ByteArray × Frame) :=
    #[(key1, frame1), (key2, frame2), (key1, frame3), (key2, frame4)]
  let batchOutcome := encodeBatch pairs
  let expectedBatch := encodeEach pairs
  let ok2 ←
    match batchOutcome, expectedBatch with
    | .ok batchBytes, .ok expectedBytes =>
        let a ← checkEq "F1 encodeBatch bytes equal concatenated Frame.encode bytes"
          expectedBytes batchBytes
        let b ←
          match expectedBatch with
          | .ok individual =>
              match encodeBatch pairs with
              | .ok batchAgain =>
                  checkEq "F1 encodeBatch result is deterministic" individual batchAgain
              | .error error => do
                  reportFailure "F1 encodeBatch deterministic rerun failed" (reprStr error)
                  pure false
          | .error _ => pure false
        pure (a && b)
    | .error error, _ => do
        reportFailure "F1 encodeBatch valid pairs failed" (reprStr error)
        pure false
    | .ok _, .error error => do
        reportFailure "F1 individual encode reference failed" (reprStr error)
        pure false
  let ok3 ←
    match batchOutcome with
    | .ok batchBytes =>
        let collected := collectClientFrames (batchBytes.size + 1) batchBytes #[]
        checkCollectedFrames "F1 decodeClient recovers the frame sequence in order"
          #[frame1, frame2, frame3, frame4] collected
    | .error error => do
        reportFailure "F1 decodeClient sequence needs a valid batch" (reprStr error)
        pure false
  let singleOutcome := encodeBatch #[(key1, frame1)]
  let ok4 ←
    match encode key1 frame1 with
    | .ok expectedBytes =>
        checkEncodeOk "F1 single-pair encodeBatch equals Frame.encode"
          expectedBytes singleOutcome
    | .error error => do
        reportFailure "F1 single-pair reference encode failed" (reprStr error)
        pure false
  let badKey := ByteArray.mk #[1, 2, 3]
  let invalidKeyPairs : Array (ByteArray × Frame) :=
    #[(key1, frame1), (badKey, frame2), (key2, frame3)]
  let keyErrorBatch := encodeBatch invalidKeyPairs
  let keyErrorPair := encode badKey frame2
  let ok5 ←
    match keyErrorBatch, keyErrorPair with
    | .error batchError, .error pairError =>
        checkEq "F1 first invalid key size reports the same FrameError as encode"
          pairError batchError
    | .error batchError, .ok _ => do
        reportFailure "F1 invalid-key batch error differs from encode"
          s!"batch error {repr batchError}, encode unexpectedly succeeded"
        pure false
    | .ok bytes, _ => do
        reportFailure "F1 invalid-key batch unexpectedly succeeded" (reprStr bytes)
        pure false
  let ok6 ← checkEq "F1 invalid key error names the failing key size"
    (some (.invalidMaskKey 3)) (errorOfEncode keyErrorBatch)
  let invalidControlFrame : Frame := { fin := false, opcode := .ping, payload := ByteArray.mk #[9] }
  let invalidControlPairs : Array (ByteArray × Frame) :=
    #[(key1, frame1), (key2, invalidControlFrame), (badKey, frame4)]
  let controlErrorBatch := encodeBatch invalidControlPairs
  let controlErrorPair := encode key2 invalidControlFrame
  let ok7 ←
    match controlErrorBatch, controlErrorPair with
    | .error batchError, .error pairError =>
        checkEq "F1 first encodable refusal reports the same FrameError as encode"
          pairError batchError
    | .error batchError, .ok _ => do
        reportFailure "F1 encodable-refusal batch error differs from encode"
          s!"batch error {repr batchError}, encode unexpectedly succeeded"
        pure false
    | .ok bytes, _ => do
        reportFailure "F1 invalid-control batch unexpectedly succeeded" (reprStr bytes)
        pure false
  let ok8 ← checkEq "F1 first invalid control frame error stops before later pairs"
    (some (.fragmentedControl .ping)) (errorOfEncode controlErrorBatch)
  let controlFrame : Frame := { fin := true, opcode := .text, payload := utf8 "hi" }
  let controlKey := ByteArray.mk #[1, 2, 3, 4]
  let expectedControlBytes := ByteArray.mk #[0x81, 0x82, 0x01, 0x02, 0x03, 0x04, 0x69, 0x6B]
  let ok9 ← checkEncodeOk "F1 existing Frame.encode bytes remain unchanged"
    expectedControlBytes (encode controlKey controlFrame)
  let ok10 ← checkEq "F1 encoding the existing control frame is not an error"
    (none : Option FrameError) (errorOfEncode (encode controlKey controlFrame))
  let results := [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8, ok9, ok10]
  pure (results.all (fun ok => ok))

end SendQueueViewContract

open SendQueueViewContract

def main (_args : List String) : IO UInt32 := do
  let q1 ← runQ1
  let q2 ← runQ2
  let q3 ← runQ3
  let q4a ← runQ4
  let q4b ← runQ4Retained
  let q4c ← runQ4Rest
  let f1 ← runF1
  let ok := q1 && q2 && q3 && q4a && q4b && q4c && f1
  if ok then do
    IO.println "PASS SendQueueViewContract all checks passed"
    pure 0
  else do
    IO.println "FAIL SendQueueViewContract at least one check failed"
    pure 1

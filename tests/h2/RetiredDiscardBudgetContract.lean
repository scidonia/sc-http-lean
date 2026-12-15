/-
  Contract: a connection spends one cumulative connection-wide budget of 1,024 frames on header
  frames it discards for streams the caller already cancelled. Complete late HEADERS blocks still
  feed the one connection-wide HPACK dynamic table, and fragmented late blocks are still joined
  and decoded, so the discard path is reachable; the count is connection-wide across every retired
  stream identifier, both frame kinds spend it, and the frame after the budget ends the connection
  with `.protocol (.tooManyFrames 1024)` for every stream still in flight.

  Actor: an HTTP caller holding four public multiplexer stream handles A, B, C and D.

  Boundary: `Http.H2.Multiplexer.new`, `Multiplexer.submit`, `StreamHandle.cancel` and
  `StreamHandle.await` over a scripted in-memory carrier. The carrier's reader gate is the peer's
  input; the test calls no internal state-transition helper.

  Given: a fresh connection with streams A, B, C and D open; A and C are cancelled, so both
  identifiers are retired and B and D are still active; the carrier reader is blocked at its gate
  after the initial SETTINGS.

  When: the peer supplies late header frames addressed to retired A and retired C, then valid
  status-200 responses for B and D. In the control case the late frames are exactly the budget:
  511 complete HEADERS blocks to A, 511 to C, and one fragmented late block for A (HEADERS
  without END_HEADERS and a CONTINUATION with END_HEADERS). In the second case the same 1,022
  complete blocks and opening HEADERS are followed by a two-fragment continuation of that block
  (a CONTINUATION without END_HEADERS, then a CONTINUATION with END_HEADERS), so the block's
  closing CONTINUATION is the 1,025th frame, and the valid responses for B and D follow it.

  Outcome: in the control case A and C stay `.cancelled` and both B and D await a completed
  status-200 response. In the second case A and C still stay `.cancelled`, and both B and D
  await `.error (.protocol (.tooManyFrames 1024))` even though their own valid responses follow
  the refused frame.

  Why: a peer must not keep a connection decoding and discarding unlimited late header material
  by rotating it across retired stream identifiers, whether the blocks are complete or
  fragmented.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/RetiredDiscardBudgetContract.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

open Http.H2

namespace H2RetiredDiscardBudgetContract

/-! ## The gated in-memory carrier -/

/-- The carrier's gate state: the octets the next `read` may consume and whether the peer has
ended the connection. -/
structure GateState where
  pending : ByteArray := ByteArray.empty
  eof : Bool := false

/-- A deterministic in-memory carrier: `read` blocks on `cv` until the script supplies octets or
ends the connection, and `write` succeeds without moving octets. -/
structure Gate where
  state : Std.Mutex GateState
  cv : Std.Condvar

/-- A gate that starts with `initial` octets ready for the reader. -/
def Gate.new (initial : ByteArray) : IO Gate := do
  let state ← Std.Mutex.new ({ pending := initial } : GateState)
  let cv ← Std.Condvar.new
  pure { state, cv }

/-- Hand the reader `bytes` and wake it. -/
def Gate.release (gate : Gate) (bytes : ByteArray) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with pending := state.pending ++ bytes }
    gate.cv.notifyAll

/-- End the connection after the octets the reader was already handed. -/
def Gate.endOfStream (gate : Gate) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with eof := true }
    gate.cv.notifyAll

/-- Read at most `count` octets, blocking while the reader has no octets and no end of stream. -/
def Gate.read (gate : Gate) (count : Nat) : IO (Except TransportError ByteArray) :=
  gate.state.atomicallyOnce gate.cv
    (pred := do
      let state ← get
      pure (state.pending.size > 0 || state.eof))
    (k := do
      let state ← get
      if state.pending.size > 0 then
        let take := min count state.pending.size
        let chunk := state.pending.extract 0 take
        set { state with pending := state.pending.extract take state.pending.size }
        pure (.ok chunk)
      else
        pure (.ok ByteArray.empty))

/-- The multiplexer's writes succeed; this contract scripts only the peer's input. -/
def Gate.write (_gate : Gate) (_bytes : ByteArray) : IO (Except TransportError Unit) :=
  pure (.ok ())

/-- The carrier this gate presents to the multiplexer. -/
def Gate.carrier (gate : Gate) : Carrier :=
  { write := gate.write, read := gate.read }

/-! ## Scripted peer frames -/

/-- Encode one frame, reporting a construction failure as a case setup error. -/
def encodeFrame (frame : Codec.Frame) : IO ByteArray := do
  match Codec.encode frame with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"the scripted frame did not encode: {reprStr error}")

/-- Encode a frame sequence for the reader. -/
def framesBytes (frames : Array Codec.Frame) : IO ByteArray := do
  let mut out := ByteArray.empty
  for frame in frames do
    out := out ++ (← encodeFrame frame)
  pure out

/-- The server's initial SETTINGS: an empty parameter list, so the protocol default frame size
stays in force. -/
def serverSettingsBytes : IO ByteArray := do
  match Codec.Settings.frame #[] with
  | .ok frame => encodeFrame frame
  | .error error =>
    throw (IO.userError s!"the initial SETTINGS did not encode: {reprStr error}")

/-- A valid complete response head: `:status 200`, which the static table encodes by index. -/
def statusBlock : ByteArray :=
  (Codec.Hpack.encodeHeaderList #[⟨":status".toUTF8, "200".toUTF8⟩]
    Codec.Hpack.DynamicTable.empty .withoutIndexing false).1

/-- The block the frame-1,024 CONTINUATION completes: a `:status 200` head that incrementally
inserts `x-retired-limit: frame-1024-survives` into the peer's dynamic table, and the table
that insertion produces. -/
def frame1024Block : ByteArray × Codec.Hpack.DynamicTable :=
  Codec.Hpack.encodeHeaderList
    #[⟨":status".toUTF8, "200".toUTF8⟩,
      ⟨"x-retired-limit".toUTF8, "frame-1024-survives".toUTF8⟩]
    Codec.Hpack.DynamicTable.empty .incremental false

/-- The surviving stream's response head, encoded from the table the frame-1,024 insertion
produces, so the field is named by its dynamic-table index rather than repeated literally. -/
def survivorBlock : ByteArray :=
  (Codec.Hpack.encodeHeaderList
    #[⟨":status".toUTF8, "200".toUTF8⟩,
      ⟨"x-retired-limit".toUTF8, "frame-1024-survives".toUTF8⟩]
    frame1024Block.2 .withoutIndexing false).1

/-- `count` complete response heads on `streamId`, each ending its stream. A frame addressed to a
retired stream is decoded for the connection-wide table and then discarded. -/
def repeatedComplete (streamId : UInt32) (count : Nat) (block : ByteArray) :
    Array Codec.Frame :=
  Id.run do
    let mut frames : Array Codec.Frame := #[]
    for _ in [0:count] do
      frames := frames.push
        ⟨.headers, Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders,
          streamId, block⟩
    return frames

/-- One HEADERS frame that starts a fragmented block and ends the stream, then `continuations`
CONTINUATION frames of which the last carries `block` and ends the header block. -/
def fragmentedResponse (streamId : UInt32) (continuations : Nat) (block : ByteArray) :
    Array Codec.Frame :=
  Id.run do
    let mut frames : Array Codec.Frame :=
      #[⟨.headers, Codec.Flags.endStream, streamId, ByteArray.empty⟩]
    for index in [0:continuations] do
      if index + 1 == continuations then
        frames := frames.push ⟨.continuation, Codec.Flags.endHeaders, streamId, block⟩
      else
        frames := frames.push
          ⟨.continuation, Codec.Flags.none, streamId, ByteArray.empty⟩
    return frames

/-- One complete response head on `streamId` that ends the stream. -/
def completeResponse (streamId : UInt32) (block : ByteArray) : Codec.Frame :=
  ⟨.headers, Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders, streamId, block⟩

/-- The approved connection-wide budget of header frames the connection may discard for retired
streams: exactly 1,024 frames, whether the late blocks are complete or fragmented. -/
def retiredDiscardBudget : Nat := 1024

/-- Complete late HEADERS blocks sent to each of the two retired streams, so that two equal runs
plus the control case's two-frame fragmented block spend exactly the connection's discard
budget. -/
def lateHeadersPerRetiredStream : Nat :=
  (retiredDiscardBudget - 2) / 2

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

/-- Record the handle's typed outcome, or the completed response that replaced it. -/
def checkStreamOutcome (label : String) (expected : StreamError)
    (actual : Except StreamError Result) : IO Bool :=
  match actual with
  | .error error =>
    if error == expected then pass label
    else fail label s!"expected {repr expected}, got {repr error}"
  | .ok result =>
    fail label
      s!"expected {repr expected}, got a completed response with status {result.status.code}"

/-- Record the handle's completed status. -/
def checkCompletedStatus (label : String) (expected : Nat)
    (actual : Except StreamError Result) : IO Bool :=
  match actual with
  | .ok result =>
    if result.status.code == expected then pass label
    else fail label s!"expected status {expected}, got {result.status.code}"
  | .error error =>
    fail label s!"expected a completed status-{expected} response, got {repr error}"

/-- Record the handle's completed status and the exact field the parsed response must bind:
one header whose name and value both match. -/
def checkCompletedStatusAndField (label : String) (expectedStatus : Nat)
    (expectedName expectedValue : String) (actual : Except StreamError Result) : IO Bool :=
  match actual with
  | .ok result =>
    if result.status.code != expectedStatus then
      fail label s!"expected status {expectedStatus}, got {result.status.code}"
    else
      match result.headers.findSome? fun header =>
          if header.name == expectedName then some header.value else none with
      | some value =>
        if value == expectedValue then pass label
        else fail label s!"expected header {expectedName}: {expectedValue}, got {value}"
      | none =>
        fail label
          s!"expected header {expectedName}: {expectedValue}, but the response did not carry the name"
  | .error error =>
    fail label s!"expected a completed status-{expectedStatus} response, got {repr error}"

/-- A request to `path` on the in-memory target; the scripted peer decides the response. -/
def requestFor (path : String) : Http.Request :=
  { url := { scheme := "http", host := "h2.test", path } }

/-- Start a multiplexer over a fresh gate whose reader has the server's SETTINGS and nothing
more. -/
def startMux : IO (Option (Multiplexer × Gate)) := do
  let gate ← Gate.new (← serverSettingsBytes)
  match ← Multiplexer.new (Gate.carrier gate) with
  | .ok mux => pure (some (mux, gate))
  | .error error => do
    IO.println
      s!"FAIL connection setup: the multiplexer handshake was refused: {repr error}"
    pure none

/-- Run `body` over a fresh multiplexer, then end the connection so the reader task stops after
the case rather than staying parked on its gate. -/
def withMux (body : Multiplexer → Gate → IO Bool) : IO Bool := do
  match ← startMux with
  | none => pure false
  | some (mux, gate) => do
    let ok ← body mux gate
    Gate.endOfStream gate
    pure ok

/-- Cancel `handle` and record the cancellation it reports. -/
def cancelAndCheck (label : String) (handle : StreamHandle) : IO Bool := do
  match ← handle.cancel with
  | .error error =>
    fail label s!"the cancellation signal was refused: {repr error}"
  | .ok () =>
    checkStreamOutcome label .cancelled (← handle.await)

/-- Submit the scripted peer's late header frames for the two retired streams: equal runs of
complete HEADERS blocks and one fragmented block for the first retired stream, whose tail the
`continuations` CONTINUATION frames carry and whose closing frame holds `tailBlock`. -/
def lateDiscardFrames (retiredA retiredC : StreamHandle) (continuations : Nat)
    (tailBlock : ByteArray) : Array Codec.Frame :=
  (repeatedComplete retiredA.streamId lateHeadersPerRetiredStream statusBlock)
    ++ (repeatedComplete retiredC.streamId lateHeadersPerRetiredStream statusBlock)
    ++ (fragmentedResponse retiredA.streamId continuations tailBlock)

/-! ## The contract -/

/-- Submit one request, reporting a refused submission as a case setup failure. -/
def submitStream (mux : Multiplexer) (label path : String) : IO (Option StreamHandle) := do
  match ← Multiplexer.submit mux (requestFor path) with
  | .ok handle => pure (some handle)
  | .error error => do
    IO.println s!"FAIL the submission of {label}: {repr error}"
    pure none

/-- Exactly the budget of discarded frames is accepted: the retired handles keep their
cancellation and both active streams receive their own valid responses. -/
def controlCase : IO Bool := withMux fun mux gate => do
  let some handleA ← submitStream mux "the first stream" "/retired-budget-control-a"
    | return false
  let some handleB ← submitStream mux "the second stream" "/retired-budget-control-b"
    | return false
  let some handleC ← submitStream mux "the third stream" "/retired-budget-control-c"
    | return false
  let some handleD ← submitStream mux "the fourth stream" "/retired-budget-control-d"
    | return false
  let mut ok := true
  ok := (← cancelAndCheck
    "the first retired handle reports its cancellation before the late frames"
    handleA) && ok
  ok := (← cancelAndCheck
    "the second retired handle reports its cancellation before the late frames"
    handleC) && ok
  let frames :=
    (lateDiscardFrames handleA handleC 1 frame1024Block.1).push
      (completeResponse handleB.streamId survivorBlock) |>.push
      (completeResponse handleD.streamId statusBlock)
  Gate.release gate (← framesBytes frames)
  ok := (← checkCompletedStatusAndField
    "the frame-1,024 retired block inserts the field the first active stream reports"
    200 "x-retired-limit" "frame-1024-survives" (← handleB.await)) && ok
  ok := (← checkCompletedStatus
    "a connection that discards exactly the frame budget still completes the second active stream with 200"
    200 (← handleD.await)) && ok
  ok := (← checkStreamOutcome
    "the first retired handle keeps its cancellation after the budget"
    .cancelled (← handleA.await)) && ok
  ok := (← checkStreamOutcome
    "the second retired handle keeps its cancellation after the budget"
    .cancelled (← handleC.await)) && ok
  pure ok

/-- The frame after the budget ends the connection: the retired handles keep their cancellation
and both active streams receive the typed frame-limit failure instead of their valid responses. -/
def overBudgetCase : IO Bool := withMux fun mux gate => do
  let some handleA ← submitStream mux "the first stream" "/retired-budget-over-a"
    | return false
  let some handleB ← submitStream mux "the second stream" "/retired-budget-over-b"
    | return false
  let some handleC ← submitStream mux "the third stream" "/retired-budget-over-c"
    | return false
  let some handleD ← submitStream mux "the fourth stream" "/retired-budget-over-d"
    | return false
  let mut ok := true
  ok := (← cancelAndCheck
    "the first retired handle reports its cancellation before the late frames"
    handleA) && ok
  ok := (← cancelAndCheck
    "the second retired handle reports its cancellation before the late frames"
    handleC) && ok
  let frames :=
    (lateDiscardFrames handleA handleC 2 statusBlock).push
      (completeResponse handleB.streamId statusBlock) |>.push
      (completeResponse handleD.streamId statusBlock)
  Gate.release gate (← framesBytes frames)
  ok := (← checkStreamOutcome
    "the frame after the discard budget ends the connection with the typed frame-limit outcome for the first active stream"
    (.protocol (.tooManyFrames retiredDiscardBudget))
    (← handleB.await)) && ok
  ok := (← checkStreamOutcome
    "the frame after the discard budget gives the second active stream the same typed frame-limit outcome"
    (.protocol (.tooManyFrames retiredDiscardBudget))
    (← handleD.await)) && ok
  ok := (← checkStreamOutcome
    "the first retired handle keeps its cancellation after the over-budget frame"
    .cancelled (← handleA.await)) && ok
  ok := (← checkStreamOutcome
    "the second retired handle keeps its cancellation after the over-budget frame"
    .cancelled (← handleC.await)) && ok
  pure ok

end H2RetiredDiscardBudgetContract

open H2RetiredDiscardBudgetContract

def main : IO Unit := do
  let control ← controlCase
  let overBudget ← overBudgetCase
  if control && overBudget then
    IO.println "RetiredDiscardBudgetContract: all assertions passed"
  else
    throw (IO.userError "RetiredDiscardBudgetContract: at least one assertion failed")

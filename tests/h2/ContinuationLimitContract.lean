/-
  Contract: every frame of a fragmented response header block spends the per-response frame
  budget, so a block longer than `maxFramesPerStreamResponse` frames ends the connection with
  `.protocol (.tooManyFrames maxFramesPerStreamResponse)`. This holds for an active stream and
  for a stream the caller already cancelled.

  Actor: an HTTP caller holding one or two public multiplexer stream handles.

  Boundary: `Http.H2.Multiplexer.new`, `Multiplexer.submit`, `StreamHandle.cancel` and
  `StreamHandle.await` over a scripted in-memory carrier. The carrier's reader gate is the
  peer's input; the test calls no internal state-transition helper.

  Given: an active stream, or (second case) streams A and B with A already cancelled and B still
  active; the carrier reader is blocked at its gate after the initial SETTINGS.

  When: release a fragmented HEADERS block of one HEADERS frame plus
  `maxFramesPerStreamResponse` CONTINUATION frames, the last carrying a valid status block and
  every frame within `Codec.defaultMaxFrameSize`; in the second case the block addresses the
  cancelled stream A and a valid complete response for B follows it.

  Outcome: the active handle awaits `.error (.protocol (.tooManyFrames
  maxFramesPerStreamResponse))`; in the second case A stays `.cancelled` and B awaits the same
  typed frame-limit failure.

  Why: a peer must not keep one stream's header block accumulating past the response frame
  budget, whether or not the stream is still active.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/ContinuationLimitContract.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

open Http.H2

namespace H2ContinuationLimitContract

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

/-! ## The contract -/

/-- Run `body` over a fresh multiplexer, then end the connection so the reader task stops after
the case rather than staying parked on its gate. -/
def withMux (body : Multiplexer → Gate → IO Bool) : IO Bool := do
  match ← startMux with
  | none => pure false
  | some (mux, gate) => do
    let ok ← body mux gate
    Gate.endOfStream gate
    pure ok

/-- An active stream's fragmented header block is budgeted frame by frame. -/
def activeCase : IO Bool := withMux fun mux gate => do
  match ← Multiplexer.submit mux (requestFor "/active-continuations") with
  | .error error => do
    IO.println s!"FAIL the submission of the active stream: {repr error}"
    pure false
  | .ok handle => do
    let frames :=
      fragmentedResponse handle.streamId maxFramesPerStreamResponse statusBlock
    Gate.release gate (← framesBytes frames)
    checkStreamOutcome
      "an active stream's header block over the frame budget is refused with the typed frame-limit outcome"
      (.protocol (.tooManyFrames maxFramesPerStreamResponse))
      (← handle.await)

/-- A retired stream's fragmented header block is budgeted frame by frame, so its overflow ends
the connection for the stream that is still active. -/
def retiredCase : IO Bool := withMux fun mux gate => do
  match ← Multiplexer.submit mux (requestFor "/retired-continuations-a") with
  | .error error => do
    IO.println s!"FAIL the submission of the first stream: {repr error}"
    pure false
  | .ok handleA =>
    match ← Multiplexer.submit mux (requestFor "/retired-continuations-b") with
    | .error error => do
      IO.println s!"FAIL the submission of the second stream: {repr error}"
      pure false
    | .ok handleB => do
      let mut ok := true
      match ← handleA.cancel with
      | .error error =>
        ok := (← fail "the cancellation of the first stream"
          s!"the signal was refused: {repr error}") && ok
      | .ok () => pure ()
      ok := (← checkStreamOutcome
        "the cancelled handle reports its cancellation before the late block"
        .cancelled (← handleA.await)) && ok
      let frames :=
        (fragmentedResponse handleA.streamId maxFramesPerStreamResponse statusBlock).push
          (completeResponse handleB.streamId statusBlock)
      Gate.release gate (← framesBytes frames)
      ok := (← checkStreamOutcome
        "a retired stream's header block over the frame budget ends the connection with the typed frame-limit outcome"
        (.protocol (.tooManyFrames maxFramesPerStreamResponse))
        (← handleB.await)) && ok
      ok := (← checkStreamOutcome
        "the cancelled handle keeps its cancellation after the late block"
        .cancelled (← handleA.await)) && ok
      pure ok

end H2ContinuationLimitContract

open H2ContinuationLimitContract

def main : IO Unit := do
  let active ← activeCase
  let retired ← retiredCase
  if active && retired then
    IO.println "ContinuationLimitContract: all assertions passed"
  else
    throw (IO.userError "ContinuationLimitContract: at least one assertion failed")

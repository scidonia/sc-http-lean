/-
  Contract: a peer SETTINGS change from INITIAL_WINDOW_SIZE 0 to 1, sent after a valid stream-1
  WINDOW_UPDATE raised that stream's send window to the 31-bit maximum, is refused as a
  connection-level flow-control error before the changed setting is accepted, and every active
  handle reports that connection-level error.

  Actor: an HTTP/2 client caller using the public multiplexer over a scripted in-memory carrier.

  Boundary: public `Http.H2.Multiplexer.new`, `Multiplexer.submit` and `StreamHandle.await` over
  the caller-supplied `Carrier`; the check calls no internal state transition.

  Given: the carrier's first read carries the peer's SETTINGS with INITIAL_WINDOW_SIZE=0. The
  caller submits two bodyless requests, which open streams 1 and 3 with zero send credit and
  leave both active because no peer response arrives.

  When: after both public submissions return, the carrier hands the reader a valid stream-1
  WINDOW_UPDATE with the 31-bit maximum increment, a valid SETTINGS frame carrying
  INITIAL_WINDOW_SIZE=1, and then EOF, as one deterministic scripted step.

  Outcome: both active handles await `StreamError.protocol (.flowControl _)`, the connection-level
  refusal; success, a stream reset, and the transport-closed outcome that an accepted SETTINGS
  frame would reach from the scripted EOF all fail this assertion.

  Why: RFC 9113 §6.9.2 forbids an INITIAL_WINDOW_SIZE change that would push an active stream's
  send window above 2^31 - 1, and that refusal is connection-level for every open stream.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/InitialWindowOverflowContract.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

open Http.H2

namespace H2InitialWindowOverflowContract

/-! ## The scripted in-memory carrier -/

/-- The carrier's scripted state: the octets the next `read` may consume, whether the peer has
ended the connection, and the client writes kept for diagnostic context. -/
structure GateState where
  pending : ByteArray := ByteArray.empty
  eof : Bool := false
  writes : Array ByteArray := #[]

/-- A deterministic in-memory carrier: `read` blocks on `cv` until the script supplies octets or
ends the connection, and `write` records the client's octets. -/
structure Gate where
  state : Std.Mutex GateState
  cv : Std.Condvar

/-- A gate whose reader starts with `initial` scripted octets ready. -/
def Gate.new (initial : ByteArray) : IO Gate := do
  let state ← Std.Mutex.new ({ pending := initial } : GateState)
  let cv ← Std.Condvar.new
  pure { state, cv }

/-- Hand the reader the remaining scripted octets and then end the connection. A non-empty
`pending` is consumed before the EOF is observed, so the scripted frame sequence deterministically
precedes the close. -/
def Gate.releaseThenEnd (gate : Gate) (more : ByteArray) : IO Unit := do
  let _ ← gate.state.atomically do
    let state ← get
    set { state with pending := state.pending ++ more, eof := true }
    gate.cv.notifyAll
  pure ()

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

/-- Accept every client write, recording the octets for diagnostic context. -/
def Gate.write (gate : Gate) (bytes : ByteArray) : IO (Except TransportError Unit) := do
  let _ ← gate.state.atomically do
    let state ← get
    set { state with writes := state.writes.push bytes }
  pure (.ok ())

/-- The carrier this gate presents to the multiplexer. -/
def Gate.carrier (gate : Gate) : Carrier :=
  { write := gate.write, read := gate.read }

/-- How many carrier writes the client made, for diagnostic context only. -/
def Gate.writtenCount (gate : Gate) : IO Nat :=
  gate.state.atomically do
    let state ← get
    pure state.writes.size

/-! ## The scripted peer frames -/

/-- Encode one frame, reporting a construction failure as a case setup error. -/
def encodeFrame (frame : Codec.Frame) : IO ByteArray := do
  match Codec.encode frame with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"the scripted frame did not encode: {reprStr error}")

/-- Encode a SETTINGS frame carrying `settings`, reporting a construction failure as a case
setup error. -/
def settingsBytes (settings : Array Codec.Settings.Setting) : IO ByteArray := do
  match Codec.Settings.frame settings with
  | .ok frame => encodeFrame frame
  | .error error =>
    throw (IO.userError s!"the scripted SETTINGS did not encode: {reprStr error}")

/-- A WINDOW_UPDATE frame carrying `increment` octets of credit for `streamId`, in the wire's
big-endian four-octet payload. -/
def windowUpdateFrame (streamId : UInt32) (increment : UInt32) : Codec.Frame :=
  { frameType := .windowUpdate
    flags := Codec.Flags.none
    streamId
    payload := ByteArray.mk #[
      (increment >>> 24).toUInt8,
      (increment >>> 16).toUInt8,
      (increment >>> 8).toUInt8,
      increment.toUInt8] }

/-- The server's initial SETTINGS: INITIAL_WINDOW_SIZE=0, so each open stream starts with zero
send credit. -/
def initialSettings : IO ByteArray :=
  settingsBytes #[{ id := .initialWindowSize, value := 0 }]

/-- The valid stream-1 WINDOW_UPDATE that raises the stream's send window to the 31-bit maximum,
which `Codec.maxStreamId` names, followed by the valid SETTINGS frame whose INITIAL_WINDOW_SIZE
change from 0 to 1 would take that window one octet past the maximum. -/
def overflowFrames : IO ByteArray := do
  let update := windowUpdateFrame 1 Codec.maxStreamId
  let settings ← settingsBytes #[{ id := .initialWindowSize, value := 1 }]
  let encodedUpdate ← encodeFrame update
  pure (encodedUpdate ++ settings)

/-- A request to `path` on the in-memory target; the scripted carrier decides the outcome. -/
def requestFor (path : String) : Http.Request :=
  { url := { scheme := "http", host := "h2.test", path } }

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

/-- Require a handle's outcome to be the connection-level flow-control refusal. -/
def checkFlowControl (label : String) (outcome : Except StreamError Result) : IO Bool :=
  match outcome with
  | .error (.protocol (.flowControl _)) => pass label
  | .error error =>
    fail label s!"expected .protocol (.flowControl _), got {repr error}"
  | .ok result =>
    fail label
      s!"expected .protocol (.flowControl _), got a completed response with status {result.status.code}"

/-! ## The contract -/

/-- The overflowing INITIAL_WINDOW_SIZE change fails the connection for both active streams. -/
def overflowCase : IO Bool := do
  let gate ← Gate.new (← initialSettings)
  match ← Multiplexer.new (Gate.carrier gate) with
  | .error error => do
    IO.println
      s!"FAIL connection setup: the multiplexer handshake was refused: {repr error}"
    pure false
  | .ok mux => do
    match ← Multiplexer.submit mux (requestFor "/settings-overflow-1") with
    | .error error => do
      Gate.releaseThenEnd gate (← overflowFrames)
      IO.println s!"FAIL the stream-1 bodyless submission: {repr error}"
      pure false
    | .ok handle1 =>
      match ← Multiplexer.submit mux (requestFor "/settings-overflow-3") with
      | .error error => do
        Gate.releaseThenEnd gate (← overflowFrames)
        IO.println s!"FAIL the stream-3 bodyless submission: {repr error}"
        pure false
      | .ok handle3 => do
        Gate.releaseThenEnd gate (← overflowFrames)
        let outcome1 ← handle1.await
        let outcome3 ← handle3.await
        IO.println s!"diagnostic: the client made {← Gate.writtenCount gate} carrier writes"
        let ok1 ← checkFlowControl
          "stream 1 reports the connection-level flow-control error" outcome1
        let ok3 ← checkFlowControl
          "stream 3 reports the connection-level flow-control error" outcome3
        pure (ok1 && ok3)

end H2InitialWindowOverflowContract

open H2InitialWindowOverflowContract

def main : IO Unit := do
  let ok ← overflowCase
  if ok then
    IO.println "InitialWindowOverflowContract: all assertions passed"
  else
    throw (IO.userError "InitialWindowOverflowContract: at least one assertion failed")

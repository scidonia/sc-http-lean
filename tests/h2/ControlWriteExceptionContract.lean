/-
  Contract: a carrier that throws while the reader writes its PING acknowledgement produces the
  typed transport write failure, not a read failure, on every open handle.

  Actor: an HTTP caller holding two active multiplexer stream handles while the carrier delivers
  a peer PING.

  Boundary: public `Multiplexer.submit` and both handles' `StreamHandle.await` over a scripted
  in-memory carrier that throws specifically on the acknowledgement the reader writes.

  Given: requests A and B are submitted successfully while the carrier reader is blocked at its
  gate after the initial SETTINGS; the carrier is configured to throw on the exact PING
  acknowledgement octets.

  When: the carrier releases a valid peer PING frame and then ends the connection.

  Outcome: both handles receive `.transport (.writeFailed detail)` with the carrier's detail
  retained and the same on both handles; neither receives `.readFailed`.

  Why: a control-frame write the reader performs is a write failure of the caller's carrier, so
  the typed outcome names the write rather than the read that produced the frame.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/ControlWriteExceptionContract.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

open Http.H2

namespace H2ControlWriteExceptionContract

/-! ## The gated in-memory carrier -/

/-- The carrier's gate state: the octets the next `read` may consume, whether the peer has ended
the connection, and the exact write the script makes throw. -/
structure GateState where
  pending : ByteArray := ByteArray.empty
  eof : Bool := false
  exactWriteFailure : Option (ByteArray × String) := none

/-- A deterministic in-memory carrier: `read` blocks on `cv` until the script supplies octets or
ends the connection, and `write` reports a configured failure instead of moving octets. -/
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

/-- Make the carrier write that carries exactly `target` throw with `detail`. -/
def Gate.throwOnWrite (gate : Gate) (target : ByteArray) (detail : String) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with exactWriteFailure := some (target, detail) }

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

/-- Write every octet, or throw the configured failure when this write carries `target`. -/
def Gate.write (gate : Gate) (bytes : ByteArray) : IO (Except TransportError Unit) := do
  let failure ← gate.state.atomically do
    let state ← get
    match state.exactWriteFailure with
    | some (target, detail) =>
      if bytes == target then
        set { state with exactWriteFailure := none }
        pure (some detail)
      else
        pure none
    | none => pure none
  match failure with
  | some detail => throw (IO.userError detail)
  | none => pure (.ok ())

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

/-- The server's initial SETTINGS: an empty parameter list, so the protocol default frame size
stays in force. -/
def serverSettingsBytes : IO ByteArray := do
  match Codec.Settings.frame #[] with
  | .ok frame => encodeFrame frame
  | .error error =>
    throw (IO.userError s!"the initial SETTINGS did not encode: {reprStr error}")

/-- The eight octets a peer PING carries, echoed back unchanged in the acknowledgement. -/
def pingPayload : ByteArray :=
  ByteArray.mk (#[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef] : Array UInt8)

/-- A peer PING frame that asks for an acknowledgement. -/
def pingFrame : Codec.Frame := ⟨.ping, Codec.Flags.none, 0, pingPayload⟩

/-- The acknowledgement the reader must write for `pingFrame`. -/
def pingAckFrame : Codec.Frame := ⟨.ping, Codec.Flags.ack, 0, pingPayload⟩

/-- A request to `path` on the in-memory target; the scripted carrier decides the outcome. -/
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

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

/-- Whether `marker` occurs in `text`: the carrier's thrown detail must survive into the typed
failure. -/
def contains (text marker : String) : Bool :=
  (text.splitOn marker).length > 1

/-- Record a handle's typed transport write failure, its retained detail, and — when another
handle's detail is known — that both handles observed the same failure. -/
def checkAwaitFailure (label : String) (marker : String) (expected : Option String)
    (outcome : Except StreamError Result) : IO (Bool × Option String) :=
  match outcome with
  | .error (.transport (.writeFailed detail)) =>
    if !contains detail marker then do
      let ok ← fail label s!"the typed failure lost the carrier detail: {repr detail}"
      pure (ok, none)
    else
      match expected with
      | some want =>
        if detail == want then do
          let ok ← pass label
          pure (ok, some detail)
        else do
          let ok ← fail label
            s!"expected the same failure detail {repr want}, got {repr detail}"
          pure (ok, some detail)
      | none => do
        let ok ← pass label
        pure (ok, some detail)
  | .error error => do
    let ok ← fail label s!"expected .transport (.writeFailed ...), got {repr error}"
    pure (ok, none)
  | .ok result => do
    let ok ← fail label
      s!"expected the typed transport write failure, got a completed response with status {result.status.code}"
    pure (ok, none)

/-! ## The contract -/

/-- A thrown control-frame write is reported as the typed write failure on every open handle. -/
def controlCase : IO Bool := do
  match ← startMux with
  | none => pure false
  | some (mux, gate) => do
    match ← Multiplexer.submit mux (requestFor "/control-write-a") with
    | .error error => do
      IO.println s!"FAIL the submission of the first stream: {repr error}"
      Gate.endOfStream gate
      pure false
    | .ok handleA =>
      match ← Multiplexer.submit mux (requestFor "/control-write-b") with
      | .error error => do
        IO.println s!"FAIL the submission of the second stream: {repr error}"
        Gate.endOfStream gate
        pure false
      | .ok handleB => do
        let marker := "ping-ack-write-refused"
        Gate.throwOnWrite gate (← encodeFrame pingAckFrame)
          s!"{marker}: the carrier refused the reader's acknowledgement"
        Gate.release gate (← encodeFrame pingFrame)
        Gate.endOfStream gate
        let (firstOk, firstDetail) ←
          checkAwaitFailure
            "the first handle receives the typed transport write failure, not a read failure"
            marker none (← handleA.await)
        let (secondOk, _) ←
          checkAwaitFailure
            "the second handle receives the same typed transport write failure"
            marker firstDetail (← handleB.await)
        pure (firstOk && secondOk)

end H2ControlWriteExceptionContract

open H2ControlWriteExceptionContract

def main : IO Unit := do
  let ok ← controlCase
  if ok then
    IO.println "ControlWriteExceptionContract: all assertions passed"
  else
    throw (IO.userError "ControlWriteExceptionContract: at least one assertion failed")

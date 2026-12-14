/-
  Contract: a carrier that throws while a cancellation's RST_STREAM frame is written does not
  escape the public call. The cancellation returns `.error (.transport (.writeFailed detail))`,
  the connection closes, and both open handles await that same typed write failure.

  Actor: an HTTP caller holding two active multiplexer stream handles.

  Boundary: public `StreamHandle.cancel` and both handles' `StreamHandle.await` over a scripted
  in-memory carrier whose next write throws. The exception is caught only to release the blocked
  reader with EOF, so the scenario reaches its own typed-outcome assertions.

  Given: requests A and B are submitted successfully while the carrier reader is blocked at its
  gate after the initial SETTINGS; the next carrier write is configured to throw.

  When: the caller cancels A and the carrier throws while A's reset is written.

  Outcome: `cancel` returns `.error (.transport (.writeFailed detail))` with the carrier's detail
  retained, and both A and B await that same typed connection-level failure.

  Why: a thrown writer failure on a per-stream signal is a connection-level transport failure
  that every open handle must observe, not an exception the caller must catch.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/SignalWriteExceptionContract.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

open Http.H2

namespace H2SignalWriteExceptionContract

/-! ## The gated in-memory carrier -/

/-- The carrier's gate state: the octets the next `read` may consume, whether the peer has ended
the connection, and the next write's scripted failure. -/
structure GateState where
  pending : ByteArray := ByteArray.empty
  eof : Bool := false
  nextWriteFailure : Option String := none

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

/-- End the connection after the octets the reader was already handed. -/
def Gate.endOfStream (gate : Gate) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with eof := true }
    gate.cv.notifyAll

/-- Make the next carrier write throw with `detail`. -/
def Gate.throwNextWrite (gate : Gate) (detail : String) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with nextWriteFailure := some detail }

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

/-- Write every octet, or throw the next write's configured failure. -/
def Gate.write (gate : Gate) (_bytes : ByteArray) : IO (Except TransportError Unit) := do
  let failure ← gate.state.atomically do
    let state ← get
    match state.nextWriteFailure with
    | some detail =>
      set { state with nextWriteFailure := none }
      pure (some detail)
    | none => pure none
  match failure with
  | some detail => throw (IO.userError detail)
  | none => pure (.ok ())

/-- The carrier this gate presents to the multiplexer. -/
def Gate.carrier (gate : Gate) : Carrier :=
  { write := gate.write, read := gate.read }

/-! ## The server's SETTINGS -/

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

/-- Record the cancellation's typed transport write failure and its retained detail. -/
def checkSignalFailure (label : String) (marker : String)
    (outcome : Option (Except StreamError Unit)) : IO (Bool × Option String) :=
  match outcome with
  | none => do
    let ok ← fail label
      "the cancellation threw instead of returning the typed transport write failure"
    pure (ok, none)
  | some (.error (.transport (.writeFailed detail))) =>
    if contains detail marker then do
      let ok ← pass label
      pure (ok, some detail)
    else do
      let ok ← fail label s!"the typed failure lost the carrier detail: {repr detail}"
      pure (ok, none)
  | some (.error error) => do
    let ok ← fail label s!"expected .transport (.writeFailed ...), got {repr error}"
    pure (ok, none)
  | some (.ok ()) => do
    let ok ← fail label "the cancellation returned success instead of the typed connection failure"
    pure (ok, none)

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

/-- A thrown reset write becomes one typed failure for both open handles. -/
def cancelCase : IO Bool := do
  match ← startMux with
  | none => pure false
  | some (mux, gate) => do
    match ← Multiplexer.submit mux (requestFor "/signal-write-a") with
    | .error error => do
      IO.println s!"FAIL the submission of the first stream: {repr error}"
      Gate.endOfStream gate
      pure false
    | .ok handleA =>
      match ← Multiplexer.submit mux (requestFor "/signal-write-b") with
      | .error error => do
        IO.println s!"FAIL the submission of the second stream: {repr error}"
        Gate.endOfStream gate
        pure false
      | .ok handleB => do
        let marker := "reset-write-refused"
        Gate.throwNextWrite gate s!"{marker}: the carrier refused the reset write"
        let cancelOutcome ← try
            let outcome ← handleA.cancel
            Gate.endOfStream gate
            pure (some outcome)
          catch _ => do
            Gate.endOfStream gate
            pure none
        let (cancelOk, expectedDetail) ←
          checkSignalFailure
            "the cancellation returns the typed transport write failure"
            marker cancelOutcome
        let mut ok := cancelOk
        let (cancelHandleOk, _) ←
          checkAwaitFailure
            "the cancelled handle awaits the same typed transport write failure"
            marker expectedDetail (← handleA.await)
        ok := cancelHandleOk && ok
        let (otherHandleOk, _) ←
          checkAwaitFailure
            "the other handle awaits the same typed transport write failure"
            marker expectedDetail (← handleB.await)
        ok := otherHandleOk && ok
        pure ok

end H2SignalWriteExceptionContract

open H2SignalWriteExceptionContract

def main : IO Unit := do
  let ok ← cancelCase
  if ok then
    IO.println "SignalWriteExceptionContract: all assertions passed"
  else
    throw (IO.userError "SignalWriteExceptionContract: at least one assertion failed")

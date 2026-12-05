/-
  Contract: decoding refuses a stream-level frame on stream 0 and a connection-level frame
  on a stream, and accepts the matching valid stream identifiers.

  Actor: an HTTP/2 connection consumer receiving stream- and connection-level frames from its
  peer.

  Boundary: an ordinary consumer calls public `Frame.decode` on the peer's bytes.

  Given: the targets are DATA on stream 0 and SETTINGS on stream 1; the positive controls are
  DATA on stream 1 and SETTINGS on stream 0.

  Outcome: DATA/0 returns `.invalidStreamId .data 0`; SETTINGS/1 returns
  `.invalidStreamId .settings 1`. DATA/1 and SETTINGS/0 decode to their corresponding frame
  type and stream.

  Why: the stream identifier is part of a frame's meaning; a connection-level frame on a
  stream or a stream-level frame on stream 0 addresses nothing.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/FrameStreamIdContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2FrameStreamIdContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def wireHeader (length : Nat) (frameType flags : Nat) (streamId : UInt32) : ByteArray :=
  octets [length >>> 16, length >>> 8, length, frameType, flags,
    (streamId >>> 24).toNat, (streamId >>> 16).toNat,
    (streamId >>> 8).toNat, streamId.toNat]

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

def checkDecodeError (label : String) (actual : Except FrameError (Frame × Nat))
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok (frame, consumed) =>
    fail label
      s!"expected {reprStr expected}, decoded {reprStr frame.frameType} on stream {frame.streamId} consuming {consumed} octets"

/-! ## The frames -/

/-- DATA on stream 0: a stream-level frame that names no stream. -/
def dataOnStreamZero : ByteArray := wireHeader 0 0x0 0x0 0

/-- SETTINGS on stream 1: a connection-level frame that names a stream. -/
def settingsOnStreamOne : ByteArray := wireHeader 0 0x4 0x0 1

/-- The valid control: DATA on stream 1. -/
def dataOnStreamOne : ByteArray := wireHeader 0 0x0 0x0 1

/-- The valid control: SETTINGS on stream 0. -/
def settingsOnStreamZero : ByteArray := wireHeader 0 0x4 0x0 0

/-! ## The contract -/

def checkStreamIds : IO Bool := do
  let mut ok := true
  ok := (← checkDecodeError "decoding refuses DATA on stream 0"
    (decode dataOnStreamZero) (.invalidStreamId .data 0)) && ok
  ok := (← checkDecodeError "decoding refuses SETTINGS on stream 1"
    (decode settingsOnStreamOne) (.invalidStreamId .settings 1)) && ok
  match decode dataOnStreamOne with
  | .error e =>
    ok := (← fail "a DATA frame on stream 1 decodes" (reprStr e)) && ok
  | .ok (frame, _) =>
    ok := (← checkTrue "the DATA control decodes to DATA on stream 1"
      (frame.frameType == .data && frame.streamId == 1)
      s!"expected data on stream 1, got {reprStr frame.frameType} on stream {frame.streamId}") && ok
  match decode settingsOnStreamZero with
  | .error e =>
    ok := (← fail "a SETTINGS frame on stream 0 decodes" (reprStr e)) && ok
  | .ok (frame, _) =>
    ok := (← checkTrue "the SETTINGS control decodes to SETTINGS on stream 0"
      (frame.frameType == .settings && frame.streamId == 0)
      s!"expected settings on stream 0, got {reprStr frame.frameType} on stream {frame.streamId}") && ok
  pure ok

end H2FrameStreamIdContract

open H2FrameStreamIdContract

def main : IO Unit := do
  let ok ← checkStreamIds
  if ok then
    IO.println "FrameStreamIdContract: all assertions passed"
  else
    throw (IO.userError "FrameStreamIdContract: at least one assertion failed")

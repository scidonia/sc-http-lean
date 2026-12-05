/-
  Contract: a padded DATA frame whose pad-length octet reaches through the payload is refused
  with the typed padding error, while a well-formed padded DATA frame keeps its wire payload
  and exposes its data.

  Actor: an HTTP/2 codec consumer receiving a PADDED DATA frame from its peer.

  Boundary: an ordinary consumer calls public `Frame.decode` on the peer's wire bytes; for
  the control it also asks public `Frame.applicationPayload?` for the DATA octets.

  Given: the target is a three-octet payload `[05 01 02]` whose pad-length octet is 5, more
  than the two octets it leaves. The positive control is stream-1 DATA with PADDED and payload
  `[03 68 69 00 00 00]`.

  Outcome: the target returns exactly `.invalidPadding 5 3`. The control keeps the six wire
  payload octets and yields application payload `hi`.

  Why: a pad length that reaches through the payload describes no data; accepting it invents
  a frame the peer did not send.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/FramePaddingContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2FramePaddingContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def ascii (s : String) : ByteArray := s.toUTF8

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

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

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkPayload (label : String) (actual : Except FrameError ByteArray)
    (expected : ByteArray) : IO Bool :=
  match actual with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected the application payload, got {reprStr e}"

def checkDecodeError (label : String) (actual : Except FrameError (Frame × Nat))
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok (frame, consumed) =>
    fail label
      s!"expected {reprStr expected}, decoded a {reprStr frame.frameType} frame with payload [{hex frame.payload}] consuming {consumed} octets"

/-! ## The frames -/

/-- The malformed target: pad length 5, one non-padding octet, two octets left. -/
def targetPayload : ByteArray := octets [0x05, 0x01, 0x02]

def targetBytes : ByteArray := wireHeader 3 0x0 0x8 1 ++ targetPayload

/-- The control: pad length 3, `hi`, then three padding octets. -/
def controlPayload : ByteArray := octets [0x03, 0x68, 0x69, 0x00, 0x00, 0x00]

def controlBytes : ByteArray := wireHeader 6 0x0 0x8 1 ++ controlPayload

/-! ## The contract -/

def checkPadding : IO Bool := do
  let mut ok := true
  ok := (← checkDecodeError "a pad length that reaches through the payload is refused"
    (decode targetBytes) (.invalidPadding 5 3)) && ok
  match decode controlBytes with
  | .error e =>
    ok := (← fail "a well-formed padded DATA frame decodes" (reprStr e)) && ok
  | .ok (frame, consumed) =>
    ok := (← checkTrue "the control decodes to DATA with PADDED on stream 1"
      (frame.frameType == .data && frame.flags == Flags.padded && frame.streamId == 1)
      s!"expected padded DATA on stream 1, got {reprStr frame.frameType} with flags {frame.flags.raw} on stream {frame.streamId}") && ok
    ok := (← checkNat "the control consumes all its bytes"
      consumed controlBytes.size) && ok
    ok := (← checkBytes "the control keeps its six wire payload octets"
      frame.payload controlPayload) && ok
    ok := (← checkPayload "the control's application payload is hi"
      (applicationPayload? frame) (octets [0x68, 0x69])) && ok
  pure ok

end H2FramePaddingContract

open H2FramePaddingContract

def main : IO Unit := do
  let ok ← checkPadding
  if ok then
    IO.println "FramePaddingContract: all assertions passed"
  else
    throw (IO.userError "FramePaddingContract: at least one assertion failed")

/-
  Contract: the codec refuses a frame at 16,385 payload octets on both encode and decode at
  the default 16,384-octet maximum, and accepts a frame at exactly the maximum.

  Actor: an HTTP/2 peer sending a frame at and above the codec's default maximum.

  Boundary: the consumer calls public `Frame.decode` on peer bytes and public `Frame.encode`
  on a local DATA value.

  Given: the over-limit announcement and the over-limit local frame both declare 16,385
  payload octets; the positive control carries exactly 16,384 payload octets.

  Outcome: the over-limit decode and encode each return `.frameTooLarge 16385 16384`; the
  at-limit control is accepted and consumes its header plus all payload bytes.

  Why: the frame-size maximum bounds what a peer can make the receiver hold before it reads
  the payload.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/FrameSizeLimitContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec

namespace H2FrameSizeLimitContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def zeros (n : Nat) : ByteArray :=
  ByteArray.mk (Array.mk (List.replicate n (0 : UInt8)))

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

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkDecodeError (label : String) (actual : Except FrameError (Frame × Nat))
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok (frame, consumed) =>
    fail label
      s!"expected {reprStr expected}, decoded {frame.payload.size} payload octets consuming {consumed} octets"

def checkEncodeError (label : String) (actual : Except FrameError ByteArray)
    (expected : FrameError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok bytes =>
    fail label s!"expected {reprStr expected}, encoded [{hex (bytes.extract 0 9)}] and {bytes.size - 9} payload octets"

/-! ## The frames -/

/-- The at-limit control: a complete DATA frame with 16,384 payload octets on stream 1. -/
def atLimitBytes : ByteArray := wireHeader 16384 0x0 0x0 1 ++ zeros 16384

/-- The over-limit local frame: 16,385 payload octets on stream 1. -/
def overLimitFrame : Frame := ⟨.data, Flags.none, 1, zeros 16385⟩

/-! ## The contract -/

def checkLimits : IO Bool := do
  let mut ok := true
  ok := (← checkDecodeError "a declared length above the default maximum is refused"
    (decode (wireHeader 16385 0x0 0x0 1)) (.frameTooLarge 16385 16384)) && ok
  ok := (← checkEncodeError "a payload above the default maximum is refused"
    (encode overLimitFrame) (.frameTooLarge 16385 16384)) && ok
  match decode atLimitBytes with
  | .error e =>
    ok := (← fail "a frame at the default maximum is accepted" (reprStr e)) && ok
  | .ok (frame, consumed) =>
    ok := (← checkNat "the accepted frame carries 16,384 payload octets"
      frame.payload.size 16384) && ok
    ok := (← checkNat "the accepted frame consumes its header plus all payload octets"
      consumed atLimitBytes.size) && ok
  pure ok

end H2FrameSizeLimitContract

open H2FrameSizeLimitContract

def main : IO Unit := do
  let ok ← checkLimits
  if ok then
    IO.println "FrameSizeLimitContract: all assertions passed"
  else
    throw (IO.userError "FrameSizeLimitContract: at least one assertion failed")

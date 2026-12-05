/-
  Contract: the public HPACK string decoder refuses output beyond the caller's bound.

  Actor: an HPACK consumer decoding one raw string literal under a caller-selected output
  bound.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade and calls the
  public `Hpack.decodeString` operation with an explicit `maxOutputSize`.

  Given: the encoded string literal contains one raw octet `a`; the control is the same
  literal under an output limit of one.

  Outcome: the zero-bound call returns `HpackError.outputLimitExceeded`; the control returns
  the exact octet and the next offset. The assertion binds the limit to the decoded value.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/DecodeStringLimitContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2DecodeStringLimitContract

/-! ## Values and display -/

def bytesOf (octets : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (octets.map fun n => UInt8.ofNat n))

def sliceOf (bytes : ByteArray) : Bytes.Slice := Bytes.Slice.ofByteArray bytes

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

/-! ## The bounded decode -/

/-- One raw string literal: length 1, octet `a`. -/
def literal : ByteArray := bytesOf [0x01, 0x61]

def checkOutputLimit : IO Bool := do
  let a ←
    match decodeString (sliceOf literal) (off := 0) (maxOutputSize := 0) with
    | .error HpackError.outputLimitExceeded =>
      pass "a one-octet raw string is refused at a zero-octet bound"
    | .error e =>
      fail "a one-octet raw string is refused at a zero-octet bound"
        s!"expected HpackError.outputLimitExceeded, got {repr e}"
    | .ok (bytes, next) =>
      fail "a one-octet raw string is refused at a zero-octet bound"
        s!"expected HpackError.outputLimitExceeded, decoded [{hex bytes}] at offset {next}"
  let b ←
    match decodeString (sliceOf literal) (off := 0) (maxOutputSize := 1) with
    | .ok (bytes, next) =>
      checkTrue "the control decodes the exact octet and next offset"
        (bytes == bytesOf [0x61] && next == 2)
        s!"expected [61] and offset 2, got [{hex bytes}] and offset {next}"
    | .error e =>
      fail "the control decodes the exact octet and next offset"
        s!"expected [61] and offset 2, got {repr e}"
  pure (a && b)

end H2DecodeStringLimitContract

open H2DecodeStringLimitContract

def main : IO Unit := do
  let ok ← checkOutputLimit
  if ok then
    IO.println "DecodeStringLimitContract: all assertions passed"
  else
    throw (IO.userError "DecodeStringLimitContract: at least one assertion failed")

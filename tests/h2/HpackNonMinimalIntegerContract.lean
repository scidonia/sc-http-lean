/-
  Contract: the public HPACK integer decoder accepts a valid non-minimal integer encoding,
  because RFC 7541 §5.1 does not require a minimal encoding.

  Actor: an HTTP/2 peer sending a non-minimal but valid HPACK integer to a codec consumer.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade and calls public
  `Hpack.decodeInteger` with prefix width 5 at offset 0.

  Given: the target octets `[0x1f 9a 8a 00]` encode 1337 with an extra zero continuation
  group; the same-run minimal control `[0x1f 9a 0a]` encodes the same 1337.

  Outcome: the target yields exactly the value 1337 and consumes 4 octets; the minimal control
  yields exactly the value 1337 and consumes 3 octets. The control proves the five-bit prefix
  and the two-group integer path in the same run.

  Why: a peer may pad an integer with a zero continuation group, and the decoder promises to
  accept every RFC-valid encoding rather than only minimal ones.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HpackNonMinimalIntegerContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HpackNonMinimalIntegerContract

/-! ## Values and display -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def sliceOf (bytes : ByteArray) : Http.H2.Codec.Bytes.Slice :=
  Http.H2.Codec.Bytes.Slice.ofByteArray bytes

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkInteger (label : String) (encoded : ByteArray) (prefixBits expectedValue
    expectedNext : Nat) : IO Bool :=
  match decodeInteger (sliceOf encoded) 0 prefixBits with
  | .ok (value, next) =>
    if value == expectedValue && next == expectedNext then pass label
    else fail label s!"expected ({expectedValue}, {expectedNext}), got ({value}, {next})"
  | .error e => fail label s!"expected ({expectedValue}, {expectedNext}), got {reprStr e}"

/-! ## The contract -/

def checkIntegers : IO Bool := do
  let mut ok := true
  ok := (← checkInteger
    "a non-minimal integer encoding of 1337 decodes to its value and four octets"
    (octets [0x1f, 0x9a, 0x8a, 0x00]) 5 1337 4) && ok
  ok := (← checkInteger
    "the minimal integer encoding of 1337 decodes to its value and three octets"
    (octets [0x1f, 0x9a, 0x0a]) 5 1337 3) && ok
  pure ok

end H2HpackNonMinimalIntegerContract

open H2HpackNonMinimalIntegerContract

def main : IO Unit := do
  let ok ← checkIntegers
  if ok then
    IO.println "HpackNonMinimalIntegerContract: all assertions passed"
  else
    throw (IO.userError "HpackNonMinimalIntegerContract: at least one assertion failed")

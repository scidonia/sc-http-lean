/-
  Contract: the public HPACK integer primitives reproduce RFC 7541 C.1.1-C.1.3 in both
  directions.

  Actor: an HTTP/2 peer sending HPACK integer values to a codec consumer.

  Boundary: an ordinary consumer calls public `Hpack.encodeInteger` and `Hpack.decodeInteger`.

  Given: RFC 7541 C.1.1-C.1.3: values 10 and 1337 with five-bit prefixes, and 42 with an
  eight-bit prefix.

  Outcome: the encodings are `[0a]`, `[1f 9a 0a]`, and `[2a]`; decoding returns 10, 1337 and
  42 and consumes 1, 3 and 1 octets respectively. C.1.1 and C.1.3 are the same-run controls
  for the multi-octet C.1.2 case.

  Why: the integer representation is the basis of every HPACK table index and string length.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HpackIntegerVectorContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HpackIntegerVectorContract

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

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkInteger (label : String) (encoded : ByteArray) (prefixBits expectedValue
    expectedNext : Nat) : IO Bool :=
  match decodeInteger (sliceOf encoded) 0 prefixBits with
  | .ok (value, next) =>
    if value == expectedValue && next == expectedNext then pass label
    else fail label s!"expected ({expectedValue}, {expectedNext}), got ({value}, {next})"
  | .error e => fail label s!"expected a value, got {reprStr e}"

/-! ## The contract -/

def checkIntegers : IO Bool := do
  let mut ok := true
  ok := (← checkBytes "C.1.1 encodes 10 with a five-bit prefix"
    (encodeInteger ByteArray.empty 0x00 5 10) (octets [0x0a])) && ok
  ok := (← checkInteger "C.1.1 decodes 10 with a five-bit prefix"
    (octets [0x0a]) 5 10 1) && ok
  ok := (← checkBytes "C.1.2 encodes 1337 with a five-bit prefix"
    (encodeInteger ByteArray.empty 0x00 5 1337) (octets [0x1f, 0x9a, 0x0a])) && ok
  ok := (← checkInteger "C.1.2 decodes 1337 with a five-bit prefix"
    (octets [0x1f, 0x9a, 0x0a]) 5 1337 3) && ok
  ok := (← checkBytes "C.1.3 encodes 42 with an eight-bit prefix"
    (encodeInteger ByteArray.empty 0x00 8 42) (octets [0x2a])) && ok
  ok := (← checkInteger "C.1.3 decodes 42 with an eight-bit prefix"
    (octets [0x2a]) 8 42 1) && ok
  pure ok

end H2HpackIntegerVectorContract

open H2HpackIntegerVectorContract

def main : IO Unit := do
  let ok ← checkIntegers
  if ok then
    IO.println "HpackIntegerVectorContract: all assertions passed"
  else
    throw (IO.userError "HpackIntegerVectorContract: at least one assertion failed")

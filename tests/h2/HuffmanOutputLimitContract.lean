/-
  Contract: the public Huffman decoder refuses output beyond the caller's bound.

  Actor: an HPACK consumer decoding a Huffman-coded string under a caller-selected output
  bound.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade and calls the
  public `Hpack.Huffman.decode` operation with an explicit `maxOutputSize`.

  Given: a valid encoded string for the raw octets `ab` exceeds a one-octet output limit; a
  valid encoded string for `a` is the same-run control at that limit.

  Outcome: the two-octet string returns `Huffman.Error.outputLimitExceeded`; the one-octet
  control returns exactly `[0x61]`.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HuffmanOutputLimitContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HuffmanOutputLimitContract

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

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

/-! ## The bounded decode -/

def checkOutputLimit : IO Bool := do
  let encodedAB := Huffman.encode (sliceOf (bytesOf [0x61, 0x62]))
  let encodedA := Huffman.encode (sliceOf (bytesOf [0x61]))
  let a ←
    match Huffman.decode (sliceOf encodedAB) (maxOutputSize := 1) with
    | .error Huffman.Error.outputLimitExceeded =>
      pass "a two-octet Huffman string is refused at a one-octet bound"
    | .error e =>
      fail "a two-octet Huffman string is refused at a one-octet bound"
        s!"expected Huffman.Error.outputLimitExceeded, got {repr e}"
    | .ok bytes =>
      fail "a two-octet Huffman string is refused at a one-octet bound"
        s!"expected Huffman.Error.outputLimitExceeded, decoded [{hex bytes}]"
  let b ←
    match Huffman.decode (sliceOf encodedA) (maxOutputSize := 1) with
    | .ok bytes =>
      checkBytes "the one-octet control decodes at the same bound" bytes (bytesOf [0x61])
    | .error e =>
      fail "the one-octet control decodes at the same bound"
        s!"expected [61], got {repr e}"
  pure (a && b)

end H2HuffmanOutputLimitContract

open H2HuffmanOutputLimitContract

def main : IO Unit := do
  let ok ← checkOutputLimit
  if ok then
    IO.println "HuffmanOutputLimitContract: all assertions passed"
  else
    throw (IO.userError "HuffmanOutputLimitContract: at least one assertion failed")

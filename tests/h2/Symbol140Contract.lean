/-
  Contract: an HPACK header-block round-trip containing the raw octet 0x8C.

  Actor: an HTTP/2 package consumer holding a header field whose value is the raw octet
  0x8C.

  Boundary: an ordinary consumer module imports the public `Http.H2.Codec` facade and
  performs one HPACK header-block round-trip with the public `Hpack.encodeHeadersDynamic`
  and `Hpack.decodeHeaders` operations.

  Outcome: the decoded field list equals the original field. The assertion binds the output
  field and its raw value to the consumer's input rather than checking for expected octets in
  generated text.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/Symbol140Contract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2Symbol140Contract

/-! ## Values and display -/

def ascii (s : String) : ByteArray := s.toUTF8

def bytesOf (octets : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (octets.map fun n => UInt8.ofNat n))

def sliceOf (bytes : ByteArray) : Bytes.Slice := Bytes.Slice.ofByteArray bytes

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def showFields (fields : Array HeaderField) : String :=
  "[" ++ String.intercalate ", "
    (fields.toList.map fun h => s!"{hex h.name}={hex h.value}") ++ "]"

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkFields (label : String) (actual expected : Array HeaderField) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {showFields expected}, got {showFields actual}"

/-! ## The round-trip -/

def checkRoundTrip : IO Bool := do
  let original : HeaderField := ⟨ascii "x-bin", bytesOf [0x8c]⟩
  let (block, _) := encodeHeadersDynamic #[original] DynamicTable.empty true
  match decodeHeaders (sliceOf block) (table := DynamicTable.empty) (maxTableSize := 4096)
      (maxHeaderListSize := 65536) with
  | .ok (fields, _) =>
    checkFields "a header value 0x8C round-trips through HPACK" fields #[original]
  | .error e =>
    fail "a header value 0x8C round-trips through HPACK"
      s!"expected the decoded field list, got {repr e}"

end H2Symbol140Contract

open H2Symbol140Contract

def main : IO Unit := do
  let ok ← checkRoundTrip
  if ok then
    IO.println "Symbol140Contract: all assertions passed"
  else
    throw (IO.userError "Symbol140Contract: at least one assertion failed")

/-
  Contract: a header block whose Huffman-coded value contains the complete EOS code is
  refused with the typed EOS error, next to a valid Huffman value that decodes.

  Actor: an HTTP/2 peer sending a header block whose Huffman value contains the complete EOS
  code.

  Boundary: the consumer passes the peer's bytes to public `Hpack.decodeHeaders` with
  explicit header-list and table-size bounds.

  Given: the target block is `[41 84 ff ff ff ff]`, whose value is the 30-bit EOS code
  followed by two one-bits. The positive control is `[41 82 64 02]`, which decodes to
  `:authority: 302`.

  Outcome: the target returns exactly `HpackError.huffmanEos`; the control returns the exact
  field `:authority: 302`.

  Why: EOS is a compression error, not a symbol; reporting it as a generic invalid code loses
  the distinction the wire format defines.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HuffmanEosContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HuffmanEosContract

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

def showFields (fields : Array HeaderField) : String :=
  String.intercalate ", " (fields.toList.map fun h => s!"{hex h.name}={hex h.value}")

def field (name value : String) : HeaderField :=
  ⟨ascii name, ascii value⟩

def sliceOf (bytes : ByteArray) : Http.H2.Codec.Bytes.Slice :=
  Http.H2.Codec.Bytes.Slice.ofByteArray bytes

/-- This contract's own header-list bound; the codec supplies no default. -/
def testLimit : Nat := 65536

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkFields (label : String) (actual expected : Array HeaderField) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{showFields expected}], got [{showFields actual}]"

def checkRefused (label : String)
    (actual : Except HpackError (Array HeaderField × DynamicTable))
    (expected : HpackError) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {reprStr expected}, got {reprStr e}"
  | .ok (fields, _) =>
    fail label s!"expected {reprStr expected}, decoded [{showFields fields}]"

/-! ## The blocks -/

/-- The target: one Huffman-coded value containing the complete EOS code. -/
def targetBlock : ByteArray := octets [0x41, 0x84, 0xff, 0xff, 0xff, 0xff]

/-- The control: a valid Huffman value for `302`. -/
def controlBlock : ByteArray := octets [0x41, 0x82, 0x64, 0x02]

/-! ## The contract -/

def checkEos : IO Bool := do
  let mut ok := true
  ok := (← checkRefused "a Huffman value containing EOS is refused"
    (decodeHeaders (sliceOf targetBlock) testLimit (DynamicTable.empty 4096) 4096)
    HpackError.huffmanEos) && ok
  match decodeHeaders (sliceOf controlBlock) testLimit (DynamicTable.empty 4096) 4096 with
  | .ok (fields, _) =>
    ok := (← checkFields "a valid Huffman value decodes next to the EOS refusal"
      fields #[field ":authority" "302"]) && ok
  | .error e =>
    ok := (← fail "a valid Huffman value decodes next to the EOS refusal"
      (reprStr e)) && ok
  pure ok

end H2HuffmanEosContract

open H2HuffmanEosContract

def main : IO Unit := do
  let ok ← checkEos
  if ok then
    IO.println "HuffmanEosContract: all assertions passed"
  else
    throw (IO.userError "HuffmanEosContract: at least one assertion failed")

/-
  Contract: a header block whose Huffman-coded value has padding that is not the EOS prefix
  is refused with the typed padding error, next to a valid Huffman value that decodes.

  Actor: an HTTP/2 peer sending a header block with an invalid Huffman-coded value to a
  consumer.

  Boundary: the consumer passes the peer's bytes to public `Hpack.decodeHeaders` with
  explicit header-list and table-size bounds.

  Given: the target block is `[41 81 00]`, whose Huffman value byte `0x00` leaves padding
  that is not all ones. The positive control is `[41 82 64 02]`, whose field is
  `:authority: 302`.

  Outcome: the target returns exactly `HpackError.invalidHuffmanPadding`; the control returns
  exactly the field `:authority: 302`.

  Why: accepting non-EOS padding turns a malformed value into data the peer never encoded.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HuffmanPaddingContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HuffmanPaddingContract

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

/-- The target: one Huffman-coded value byte `0x00`, whose trailing padding is not all ones. -/
def targetBlock : ByteArray := octets [0x41, 0x81, 0x00]

/-- The control: a valid Huffman value for `302`. -/
def controlBlock : ByteArray := octets [0x41, 0x82, 0x64, 0x02]

/-! ## The contract -/

def checkPadding : IO Bool := do
  let mut ok := true
  ok := (← checkRefused "a Huffman value with invalid padding is refused"
    (decodeHeaders (sliceOf targetBlock) testLimit (DynamicTable.empty 4096) 4096)
    HpackError.invalidHuffmanPadding) && ok
  match decodeHeaders (sliceOf controlBlock) testLimit (DynamicTable.empty 4096) 4096 with
  | .ok (fields, _) =>
    ok := (← checkFields "a valid Huffman value decodes next to the padding refusal"
      fields #[field ":authority" "302"]) && ok
  | .error e =>
    ok := (← fail "a valid Huffman value decodes next to the padding refusal"
      (reprStr e)) && ok
  pure ok

end H2HuffmanPaddingContract

open H2HuffmanPaddingContract

def main : IO Unit := do
  let ok ← checkPadding
  if ok then
    IO.println "HuffmanPaddingContract: all assertions passed"
  else
    throw (IO.userError "HuffmanPaddingContract: at least one assertion failed")

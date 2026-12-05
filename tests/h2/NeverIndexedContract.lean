/-
  Contract: a header field marked `.neverIndexed` uses the never-indexed literal
  representation even when the exact field is already in the dynamic table.

  Actor: an HTTP/2 package consumer that marks one header field `.neverIndexed`.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade and calls the
  public `Hpack.encodeHeaderList` operation.

  Outcome: the first representation in the returned block has the never-indexed literal
  prefix (`firstByte &&& 0xf0 == 0x10`); decoding that block against the pre-call table with
  an explicit `maxTableSize` and `maxHeaderListSize` returns exactly the original field; and
  the encoder table returned by the call equals the table it was given. A same-run positive
  control encodes a fresh field in incremental mode against the same pre-call table and
  requires the returned table to differ from it, so the equality assertion above is known to
  be able to fail.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/NeverIndexedContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2NeverIndexedContract

/-! ## Values and display -/

def ascii (s : String) : ByteArray := s.toUTF8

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

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

def checkFields (label : String) (actual expected : Array HeaderField) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {showFields expected}, got {showFields actual}"

/-! ## The representation -/

def checkNeverIndexed : IO Bool := do
  let original : HeaderField := ⟨ascii "x-secret", ascii "secret"⟩
  let tableBefore : DynamicTable := (DynamicTable.empty 4096).insert original
  let (block, tableAfter) := encodeHeaderList #[original] tableBefore .neverIndexed false
  let prefixOK : Bool := block.size > 0 && (block.get! 0 &&& 0xf0) == 0x10
  let a ← checkTrue "a never-indexed field uses the never-indexed literal prefix" prefixOK
    s!"expected a first representation whose high nibble is 0x1, got [{hex block}]"
  let b ←
    match decodeHeaders (sliceOf block) (table := tableBefore) (maxTableSize := 4096)
        (maxHeaderListSize := 65536) with
    | .ok (fields, _) =>
      checkFields "the never-indexed block decodes to the original field" fields #[original]
    | .error e =>
      fail "the never-indexed block decodes to the original field"
        s!"expected {showFields #[original]}, got {repr e}"
  let c ← checkTrue "encoding a never-indexed field leaves the dynamic table unchanged"
    (tableAfter == tableBefore)
    s!"the dynamic table changed: before {showFields tableBefore.entries}, \
after {showFields tableAfter.entries}"
  let fresh : HeaderField := ⟨ascii "x-other", ascii "value"⟩
  let (_, tableWithFresh) := encodeHeaderList #[fresh] tableBefore .incremental false
  let d ← checkTrue "a same-run incremental encode does change the dynamic table it was given"
    (tableWithFresh != tableBefore)
    s!"the dynamic table did not change: before {showFields tableBefore.entries}, \
after {showFields tableWithFresh.entries}"
  pure (a && b && c && d)

end H2NeverIndexedContract

open H2NeverIndexedContract

def main : IO Unit := do
  let ok ← checkNeverIndexed
  if ok then
    IO.println "NeverIndexedContract: all assertions passed"
  else
    throw (IO.userError "NeverIndexedContract: at least one assertion failed")

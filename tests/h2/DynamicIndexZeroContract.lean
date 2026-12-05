/-
  Contract: absolute HPACK index 0 names nothing, even when the dynamic table is non-empty.

  Actor: an HTTP/2 consumer resolving an absolute HPACK index against a dynamic table.

  Boundary: an ordinary consumer imports `Http.H2.Codec` and calls the public
  `Hpack.DynamicTable.get?` operation.

  Given: a dynamic table contains one field `x-index: v`; the positive control uses its
  first absolute dynamic index, `staticTable.size + 1`.

  Outcome: index 0 returns `none`; the control index returns exactly the inserted field.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/DynamicIndexZeroContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2DynamicIndexZeroContract

/-! ## Values and display -/

def ascii (s : String) : ByteArray := s.toUTF8

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def showField? (field : Option HeaderField) : String :=
  match field with
  | none => "none"
  | some h => s!"some {hex h.name}={hex h.value}"

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

/-! ## The lookup -/

def checkIndexZero : IO Bool := do
  let field : HeaderField := ⟨ascii "x-index", ascii "v"⟩
  let table : DynamicTable := (DynamicTable.empty 4096).insert field
  let zero := table.get? 0
  let a ← checkTrue "absolute index 0 names no entry" zero.isNone
    s!"expected none, got {showField? zero}"
  let controlIdx := staticTable.size + 1
  let b ← checkTrue "the first absolute dynamic index resolves to the inserted field"
    (table.get? controlIdx == some field)
    s!"expected some x-index=v, got {showField? (table.get? controlIdx)}"
  pure (a && b)

end H2DynamicIndexZeroContract

open H2DynamicIndexZeroContract

def main : IO Unit := do
  let ok ← checkIndexZero
  if ok then
    IO.println "DynamicIndexZeroContract: all assertions passed"
  else
    throw (IO.userError "DynamicIndexZeroContract: at least one assertion failed")

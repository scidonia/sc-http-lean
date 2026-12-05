/-
  Contract: the four single-field HPACK representations of RFC 7541 C.2 decode and encode
  exactly, including the indexed static `:method: GET` representation.

  Actor: an HTTP/2 peer exchanging the four single-field HPACK representations with a
  consumer.

  Boundary: the consumer calls public `Hpack.decodeHeaders` and `Hpack.encodeHeaderList`, with
  an explicit header-list limit and a fresh 4096-octet dynamic table for each vector.

  Given: RFC 7541 C.2.1 incremental literal, C.2.2 literal without indexing, C.2.3
  never-indexed literal, and C.2.4 indexed `:method: GET`.

  Outcome: each parsed field equals its corresponding RFC field; C.2.1 inserts one 55-octet
  entry, C.2.2 and C.2.3 leave the table empty, and C.2.4 encodes exactly `[82]`. Every
  encoder output equals the section's exact RFC octets, and for C.2.1–C.2.3 the encoder
  table matches the decoder's table.

  Why: the representation chosen for a field is what a peer reads, including whether the
  field enters the dynamic table.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HpackFieldRepresentationContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HpackFieldRepresentationContract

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

def checkTrue (label : String) (condition : Bool) (detail : String) : IO Bool :=
  if condition then pass label else fail label detail

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkFields (label : String) (actual expected : Array HeaderField) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{showFields expected}], got [{showFields actual}]"

def checkTable (label : String) (actual : DynamicTable) (expectedEntries : Array HeaderField)
    (expectedSize : Nat) : IO Bool :=
  if actual.size == expectedSize && actual.entries == expectedEntries then pass label
  else fail label
    s!"expected size {expectedSize} and entries [{showFields expectedEntries}], got size {actual.size} and entries [{showFields actual.entries}]"

/-- Decode one RFC vector against a fresh 4096-octet table and check its fields and, when
requested, its table. -/
def decodeVector (label : String) (block : ByteArray) (expected : Array HeaderField)
    (checkDecodedTable : Bool) (expectedSize : Nat)
    (expectedEntries : Array HeaderField) : IO (Option DynamicTable) := do
  match decodeHeaders (sliceOf block) testLimit (DynamicTable.empty 4096) 4096 with
  | .error e =>
    let _ ← fail s!"{label}: decode" (reprStr e)
    pure none
  | .ok (fields, table) =>
    let a ← checkFields s!"{label}: decoded fields" fields expected
    let b ← if checkDecodedTable then
      checkTable s!"{label}: decoded dynamic table" table expectedEntries expectedSize
    else
      pure true
    pure (if a && b then some table else none)

/-! ## RFC 7541 C.2 vectors -/

/-- C.2.1: incremental literal for `custom-key: custom-header`. -/
def c21 : ByteArray :=
  octets [0x40, 0x0a] ++ ascii "custom-key" ++ octets [0x0d] ++ ascii "custom-header"

/-- C.2.2: literal without indexing for `:path: /sample/path`. -/
def c22 : ByteArray := octets [0x04, 0x0c] ++ ascii "/sample/path"

/-- C.2.3: never-indexed literal for `password: secret`. -/
def c23 : ByteArray :=
  octets [0x10, 0x08] ++ ascii "password" ++ octets [0x06] ++ ascii "secret"

/-- C.2.4: indexed `:method: GET`. -/
def c24 : ByteArray := octets [0x82]

def customField : HeaderField := field "custom-key" "custom-header"

def pathField : HeaderField := field ":path" "/sample/path"

def passwordField : HeaderField := field "password" "secret"

def methodField : HeaderField := field ":method" "GET"

/-! ## The contract -/

def checkIncrementalLiteral : IO Bool := do
  match (← decodeVector "C.2.1" c21 #[customField] true 55 #[customField]) with
  | none => pure false
  | some decoded =>
    let (encoded, table) :=
      encodeHeaderList #[customField] (DynamicTable.empty 4096) .incremental false
    let a ← checkBytes "C.2.1 incremental encoding reproduces the exact octets"
      encoded c21
    let b ← checkTable "C.2.1 encoder table matches the decoded entry"
      table decoded.entries decoded.size
    pure (a && b)

def checkWithoutIndexingLiteral : IO Bool := do
  match (← decodeVector "C.2.2" c22 #[pathField] true 0 #[]) with
  | none => pure false
  | some _ =>
    let (encoded, table) :=
      encodeHeaderList #[pathField] (DynamicTable.empty 4096) .withoutIndexing false
    let a ← checkBytes "C.2.2 without-indexing encoding reproduces the exact octets"
      encoded c22
    let b ← checkTable "C.2.2 encoding leaves the dynamic table empty"
      table #[] 0
    pure (a && b)

def checkNeverIndexedLiteral : IO Bool := do
  match (← decodeVector "C.2.3" c23 #[passwordField] true 0 #[]) with
  | none => pure false
  | some _ =>
    let (encoded, table) :=
      encodeHeaderList #[passwordField] (DynamicTable.empty 4096) .neverIndexed false
    let a ← checkBytes "C.2.3 never-indexed encoding reproduces the exact octets"
      encoded c23
    let b ← checkTable "C.2.3 encoding leaves the dynamic table empty"
      table #[] 0
    pure (a && b)

def checkIndexedRepresentation : IO Bool := do
  match (← decodeVector "C.2.4" c24 #[methodField] false 0 #[]) with
  | none => pure false
  | some _ =>
    let (encoded, _table) :=
      encodeHeaderList #[methodField] (DynamicTable.empty 4096) .incremental false
    let a ← checkBytes "C.2.4 indexed encoding reproduces the exact octet"
      encoded c24
    pure a

def checkRepresentations : IO Bool := do
  let mut ok := true
  ok := (← checkIncrementalLiteral) && ok
  ok := (← checkWithoutIndexingLiteral) && ok
  ok := (← checkNeverIndexedLiteral) && ok
  ok := (← checkIndexedRepresentation) && ok
  pure ok

end H2HpackFieldRepresentationContract

open H2HpackFieldRepresentationContract

def main : IO Unit := do
  let ok ← checkRepresentations
  if ok then
    IO.println "HpackFieldRepresentationContract: all assertions passed"
  else
    throw (IO.userError "HpackFieldRepresentationContract: at least one assertion failed")

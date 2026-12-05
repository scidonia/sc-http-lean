/-
  Contract: the HPACK decoder refuses a header list above the caller's octet limit.

  Actor: an HTTP/2 peer sending a header block to a package consumer that has set a local
  header-list limit.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade and calls the
  public `Hpack.decodeHeaders` operation with an explicit `maxHeaderListSize`.

  Given: the consumer's limit is 34 octets. Under RFC 9113 accounting a one-byte name `a`
  plus a one-byte value `b` costs `1 + 1 + 32 = 34` octets; a one-field block with that field
  is the exact-bound control. A second block contains that field plus a one-byte-name and
  one-byte-value field `c=d`, totaling 68 octets. A third block contains name `a` and a
  35-octet raw value under the same limit.

  Outcome: the exact-bound control returns the exact one-field list; the 68-octet block and
  the 35-octet value each return the typed error `HpackError.headerListTooLarge`.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HeaderListLimitContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HeaderListLimitContract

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

/-! ## The blocks -/

/-- Literal without indexing, name `a`, value `b`: 1 + 1 + 32 = 34 octets. -/
def exactBoundBlock : ByteArray := bytesOf [0x00, 0x01, 0x61, 0x01, 0x62]

/-- The same field plus `c=d`: 34 + 34 = 68 octets. -/
def twoFieldBlock : ByteArray :=
  bytesOf [0x00, 0x01, 0x61, 0x01, 0x62, 0x00, 0x01, 0x63, 0x01, 0x64]

/-- Literal without indexing, name `a`, a raw 35-octet value. -/
def longValueBlock : ByteArray :=
  bytesOf ([0x00, 0x01, 0x61, 0x23] ++ List.replicate 35 0x62)

def checkHeaderListLimit : IO Bool := do
  let limit := 34
  let a ←
    match decodeHeaders (sliceOf exactBoundBlock) (table := DynamicTable.empty)
        (maxTableSize := 4096) (maxHeaderListSize := limit) with
    | .ok (fields, _) =>
      checkFields "an exact-bound header list decodes to its exact field"
        fields #[⟨ascii "a", ascii "b"⟩]
    | .error e =>
      fail "an exact-bound header list decodes to its exact field"
        s!"expected the field a=b, got {repr e}"
  let b ←
    match decodeHeaders (sliceOf twoFieldBlock) (table := DynamicTable.empty)
        (maxTableSize := 4096) (maxHeaderListSize := limit) with
    | .error HpackError.headerListTooLarge =>
      pass "a two-field 68-octet header list is refused at a 34-octet limit"
    | .error e =>
      fail "a two-field 68-octet header list is refused at a 34-octet limit"
        s!"expected HpackError.headerListTooLarge, got {repr e}"
    | .ok (fields, _) =>
      fail "a two-field 68-octet header list is refused at a 34-octet limit"
        s!"expected HpackError.headerListTooLarge, decoded {showFields fields}"
  let c ←
    match decodeHeaders (sliceOf longValueBlock) (table := DynamicTable.empty)
        (maxTableSize := 4096) (maxHeaderListSize := limit) with
    | .error HpackError.headerListTooLarge =>
      pass "a 35-octet value is refused at the same 34-octet limit"
    | .error e =>
      fail "a 35-octet value is refused at the same 34-octet limit"
        s!"expected HpackError.headerListTooLarge, got {repr e}"
    | .ok (fields, _) =>
      fail "a 35-octet value is refused at the same 34-octet limit"
        s!"expected HpackError.headerListTooLarge, decoded {showFields fields}"
  pure (a && b && c)

end H2HeaderListLimitContract

open H2HeaderListLimitContract

def main : IO Unit := do
  let ok ← checkHeaderListLimit
  if ok then
    IO.println "HeaderListLimitContract: all assertions passed"
  else
    throw (IO.userError "HeaderListLimitContract: at least one assertion failed")

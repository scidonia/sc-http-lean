/-
  Contract: the HPACK decoder refuses an integer whose continuation run exceeds ten octets.

  Actor: an HTTP/2 peer sending a header block whose HPACK string length uses more than ten
  continuation octets.

  Boundary: an ordinary consumer imports the public `Http.H2.Codec` facade and passes the
  peer's block to the public `Hpack.decodeHeaders` operation with an explicit local
  header-list limit.

  Given: a literal-without-indexing field with one-byte name `a`, whose string length is
  encoded as the saturated 7-bit prefix 0x7f, eleven 0x80 continuation octets, a terminating
  0x00, and the 127 value octets that the otherwise non-minimal integer describes. A valid
  one-field block is the same-run control.

  Outcome: the malformed block returns `HpackError.integerOverflow`; the control decodes to
  its exact field. The assertion requires the typed overflow refusal, not merely any error.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/IntegerOverflowContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2IntegerOverflowContract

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

/-- The overlong string length: 0x7f, eleven 0x80 continuation octets, a 0x00 terminator,
    and the 127 value octets that integer describes. -/
def malformedBlock : ByteArray :=
  bytesOf ([0x00, 0x01, 0x61, 0x7f] ++ List.replicate 11 0x80 ++ [0x00]
    ++ List.replicate 127 0x62)

/-- A valid one-field block: literal without indexing, name `a`, value `b`. -/
def controlBlock : ByteArray := bytesOf [0x00, 0x01, 0x61, 0x01, 0x62]

def checkOverlongInteger : IO Bool := do
  let a ←
    match decodeHeaders (sliceOf malformedBlock) (table := DynamicTable.empty)
        (maxTableSize := 4096) (maxHeaderListSize := 65536) with
    | .error HpackError.integerOverflow =>
      pass "a header-block string length above ten continuation octets is refused"
    | .error e =>
      fail "a header-block string length above ten continuation octets is refused"
        s!"expected HpackError.integerOverflow, got {repr e}"
    | .ok (fields, _) =>
      fail "a header-block string length above ten continuation octets is refused"
        s!"expected HpackError.integerOverflow, decoded {showFields fields}"
  let b ←
    match decodeHeaders (sliceOf controlBlock) (table := DynamicTable.empty)
        (maxTableSize := 4096) (maxHeaderListSize := 65536) with
    | .ok (fields, _) =>
      checkFields "a valid one-field block decodes next to the overlong integer"
        fields #[⟨ascii "a", ascii "b"⟩]
    | .error e =>
      fail "a valid one-field block decodes next to the overlong integer"
        s!"expected the field a=b, got {repr e}"
  pure (a && b)

end H2IntegerOverflowContract

open H2IntegerOverflowContract

def main : IO Unit := do
  let ok ← checkOverlongInteger
  if ok then
    IO.println "IntegerOverflowContract: all assertions passed"
  else
    throw (IO.userError "IntegerOverflowContract: at least one assertion failed")

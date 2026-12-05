/-
  Contract: the three successive RFC 7541 C.3 and C.4 request header blocks decode and
  re-encode exactly while the dynamic table carries from one block to the next.

  Actor: an HTTP/2 peer sending three successive request header blocks on one HPACK
  connection.

  Boundary: the consumer decodes each peer block with public `Hpack.decodeHeaders`, carrying
  the returned dynamic table forward, and encodes the corresponding request sequence with
  public `Hpack.encodeHeadersDynamic`.

  Given: an independent empty 4096-octet table for C.3 without Huffman coding and for C.4
  with Huffman coding, each with the RFC's three request blocks.

  Outcome: each block decodes to the RFC request field list and table state, and each
  corresponding encoder call reproduces the exact RFC octets and table state. In particular
  the second block uses the previously inserted `:authority: www.example.com` entry, and the
  third leaves the RFC `custom-key` and `cache-control` entries in their expected order.

  Why: a connection's second and third request blocks depend on the entries the first left
  behind; the exact octets and table order are that reuse.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HpackRequestSequenceContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HpackRequestSequenceContract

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

/-! ## RFC 7541 C.3 and C.4 blocks -/

/-- C.3.1: the first request without Huffman coding. -/
def c31 : ByteArray :=
  octets [0x82, 0x86, 0x84, 0x41, 0x0f] ++ ascii "www.example.com"

/-- C.3.2: the second request without Huffman coding. -/
def c32 : ByteArray :=
  octets [0x82, 0x86, 0x84, 0xbe, 0x58, 0x08] ++ ascii "no-cache"

/-- C.3.3: the third request without Huffman coding. -/
def c33 : ByteArray :=
  octets [0x82, 0x87, 0x85, 0xbf, 0x40, 0x0a] ++ ascii "custom-key"
    ++ octets [0x0c] ++ ascii "custom-value"

/-- C.4.1: the first request with Huffman coding. -/
def c41 : ByteArray :=
  octets [0x82, 0x86, 0x84, 0x41, 0x8c, 0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b,
    0xa0, 0xab, 0x90, 0xf4, 0xff]

/-- C.4.2: the second request with Huffman coding. -/
def c42 : ByteArray :=
  octets [0x82, 0x86, 0x84, 0xbe, 0x58, 0x86, 0xa8, 0xeb, 0x10, 0x64, 0x9c, 0xbf]

/-- C.4.3: the third request with Huffman coding. -/
def c43 : ByteArray :=
  octets [0x82, 0x87, 0x85, 0xbf, 0x40, 0x88] ++
    octets [0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xa9, 0x7d, 0x7f] ++ octets [0x89] ++
    octets [0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xb8, 0xe8, 0xb4, 0xbf]

/-! ## RFC 7541 request field lists and table states -/

def request1 : Array HeaderField :=
  #[field ":method" "GET", field ":scheme" "http", field ":path" "/",
    field ":authority" "www.example.com"]

def request2 : Array HeaderField :=
  request1.push (field "cache-control" "no-cache")

def request3 : Array HeaderField :=
  #[field ":method" "GET", field ":scheme" "https", field ":path" "/index.html",
    field ":authority" "www.example.com", field "custom-key" "custom-value"]

def table1 : Array HeaderField :=
  #[field ":authority" "www.example.com"]

def table2 : Array HeaderField :=
  #[field "cache-control" "no-cache", field ":authority" "www.example.com"]

def table3 : Array HeaderField :=
  #[field "custom-key" "custom-value", field "cache-control" "no-cache",
    field ":authority" "www.example.com"]

/-! ## The contract -/

def runSequence (label : String) (blocks : Array ByteArray)
    (requests : Array (Array HeaderField)) (sizes : Array Nat)
    (tables : Array (Array HeaderField)) (huffman : Bool) : IO Bool := do
  let mut ok := true
  let mut previous : DynamicTable := DynamicTable.empty 4096
  for i in [:blocks.size] do
    let block := blocks[i]!
    let request := requests[i]!
    let expectedSize := sizes[i]!
    let expectedEntries := tables[i]!
    match decodeHeaders (sliceOf block) testLimit previous 4096 with
    | .error e =>
      ok := (← fail s!"{label}.{i + 1}: decode" (reprStr e)) && ok
    | .ok (fields, decodedTable) =>
      ok := (← checkFields s!"{label}.{i + 1}: decoded fields"
        fields request) && ok
      ok := (← checkTable s!"{label}.{i + 1}: decoded dynamic table"
        decodedTable expectedEntries expectedSize) && ok
      let (encoded, encodedTable) := encodeHeadersDynamic request previous huffman
      ok := (← checkBytes s!"{label}.{i + 1}: encoded RFC octets" encoded block) && ok
      ok := (← checkTable s!"{label}.{i + 1}: encoder table"
        encodedTable expectedEntries expectedSize) && ok
      previous := decodedTable
  pure ok

def checkRequests : IO Bool := do
  let mut ok := true
  ok := (← runSequence "C.3" #[c31, c32, c33] #[request1, request2, request3]
    #[57, 110, 164] #[table1, table2, table3] false) && ok
  ok := (← runSequence "C.4" #[c41, c42, c43] #[request1, request2, request3]
    #[57, 110, 164] #[table1, table2, table3] true) && ok
  pure ok

end H2HpackRequestSequenceContract

open H2HpackRequestSequenceContract

def main : IO Unit := do
  let ok ← checkRequests
  if ok then
    IO.println "HpackRequestSequenceContract: all assertions passed"
  else
    throw (IO.userError "HpackRequestSequenceContract: at least one assertion failed")

/-
  Contract: the three successive RFC 7541 C.5 and C.6 response header blocks decode and
  re-encode exactly, and the 256-octet dynamic table evicts the fields the RFC says it does.

  Actor: an HTTP/2 peer sending three successive response header blocks with a 256-octet
  HPACK table.

  Boundary: the consumer decodes the peer blocks with public `Hpack.decodeHeaders`, carries
  each returned table to the next block, and re-encodes with public
  `Hpack.encodeHeadersDynamic`.

  Given: an independent empty 256-octet table for C.5 without Huffman coding and for C.6 with
  Huffman coding, each with the RFC's three response blocks.

  Outcome: every decoded field list, dynamic-table size and order, and encoded RFC octet
  sequence matches its vector. In blocks C.5.2/C.6.2 `:status: 302` is absent; in blocks
  C.5.3/C.6.3 `location` and `:status: 307` are absent after eviction. Each first response
  leaves a 222-octet table and is the same-run control.

  Why: eviction is how a bounded table stays bounded; keeping an entry the RFC evicts changes
  every later index and byte.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/HpackResponseEvictionContract.lean
-/
import Http.H2.Codec

open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2HpackResponseEvictionContract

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

def absent (table : DynamicTable) (name value : String) : Bool :=
  table.entries.all fun h => !(h.name == ascii name && h.value == ascii value)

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

/-! ## RFC 7541 C.5 and C.6 blocks -/

def date21 : String := "Mon, 21 Oct 2013 20:13:21 GMT"

def date22 : String := "Mon, 21 Oct 2013 20:13:22 GMT"

def cookie : String := "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"

/-- C.5.1: the first response without Huffman coding, with a 256-octet table. -/
def c51 : ByteArray :=
  octets [0x48, 0x03] ++ ascii "302" ++ octets [0x58, 0x07] ++ ascii "private"
    ++ octets [0x61, 0x1d] ++ ascii date21 ++ octets [0x6e, 0x17]
    ++ ascii "https://www.example.com"

/-- C.5.2: the second response without Huffman coding; `:status: 302` is evicted. -/
def c52 : ByteArray :=
  octets [0x48, 0x03] ++ ascii "307" ++ octets [0xc1, 0xc0, 0xbf]

/-- C.5.3: the third response without Huffman coding; three fields are evicted. -/
def c53 : ByteArray :=
  octets [0x88, 0xc1, 0x61, 0x1d] ++ ascii date22 ++ octets [0xc0, 0x5a, 0x04]
    ++ ascii "gzip" ++ octets [0x77, 0x38] ++ ascii cookie

/-- C.6.1: the first response with Huffman coding, with a 256-octet table. -/
def c61 : ByteArray :=
  octets [0x48, 0x82, 0x64, 0x02, 0x58, 0x85, 0xae, 0xc3, 0x77, 0x1a, 0x4b, 0x61, 0x96,
    0xd0, 0x7a, 0xbe, 0x94, 0x10, 0x54, 0xd4, 0x44, 0xa8, 0x20, 0x05, 0x95, 0x04, 0x0b,
    0x81, 0x66, 0xe0, 0x82, 0xa6, 0x2d, 0x1b, 0xff, 0x6e, 0x91, 0x9d, 0x29, 0xad, 0x17,
    0x18, 0x63, 0xc7, 0x8f, 0x0b, 0x97, 0xc8, 0xe9, 0xae, 0x82, 0xae, 0x43, 0xd3]

/-- C.6.2: the second response with Huffman coding; `:status: 302` is evicted. -/
def c62 : ByteArray :=
  octets [0x48, 0x83, 0x64, 0x0e, 0xff, 0xc1, 0xc0, 0xbf]

/-- C.6.3: the third response with Huffman coding; three fields are evicted. -/
def c63 : ByteArray :=
  octets [0x88, 0xc1, 0x61, 0x96, 0xd0, 0x7a, 0xbe, 0x94, 0x10, 0x54, 0xd4, 0x44, 0xa8,
    0x20, 0x05, 0x95, 0x04, 0x0b, 0x81, 0x66, 0xe0, 0x84, 0xa6, 0x2d, 0x1b, 0xff, 0xc0,
    0x5a, 0x83, 0x9b, 0xd9, 0xab, 0x77, 0xad, 0x94, 0xe7, 0x82, 0x1d, 0xd7, 0xf2, 0xe6,
    0xc7, 0xb3, 0x35, 0xdf, 0xdf, 0xcd, 0x5b, 0x39, 0x60, 0xd5, 0xaf, 0x27, 0x08, 0x7f,
    0x36, 0x72, 0xc1, 0xab, 0x27, 0x0f, 0xb5, 0x29, 0x1f, 0x95, 0x87, 0x31, 0x60, 0x65,
    0xc0, 0x03, 0xed, 0x4e, 0xe5, 0xb1, 0x06, 0x3d, 0x50, 0x07]

def response1 : Array HeaderField :=
  #[field ":status" "302", field "cache-control" "private", field "date" date21,
    field "location" "https://www.example.com"]

def response2 : Array HeaderField :=
  #[field ":status" "307", field "cache-control" "private", field "date" date21,
    field "location" "https://www.example.com"]

def response3 : Array HeaderField :=
  #[field ":status" "200", field "cache-control" "private", field "date" date22,
    field "location" "https://www.example.com", field "content-encoding" "gzip",
    field "set-cookie" cookie]

def table1 : Array HeaderField :=
  #[field "location" "https://www.example.com", field "date" date21,
    field "cache-control" "private", field ":status" "302"]

def table2 : Array HeaderField :=
  #[field ":status" "307", field "location" "https://www.example.com", field "date" date21,
    field "cache-control" "private"]

def table3 : Array HeaderField :=
  #[field "set-cookie" cookie, field "content-encoding" "gzip", field "date" date22]

/-! ## The contract -/

/-- Decode one response block from `previous`, check its fields, table and the fields the RFC
evicts, then encode the same fields from `previous` and check the exact octets and table. -/
def checkBlock (label : String) (block : ByteArray) (previous : DynamicTable)
    (expectedFields : Array HeaderField) (expectedSize : Nat)
    (expectedEntries : Array HeaderField) (absentFields : Array (String × String))
    (huffman : Bool) : IO (Bool × Option DynamicTable) := do
  match decodeHeaders (sliceOf block) testLimit previous 256 with
  | .error e =>
    let _ ← fail s!"{label}: decode" (reprStr e)
    pure (false, none)
  | .ok (fields, table) =>
    let a ← checkFields s!"{label}: decoded fields" fields expectedFields
    let b ← checkTable s!"{label}: decoded dynamic table" table expectedEntries expectedSize
    let mut c := true
    for entry in absentFields do
      let (name, value) := entry
      c := (← checkTrue s!"{label}: {name} is absent from the decoded table"
        (absent table name value)
        s!"the decoded table still contains {name}: {value}") && c
    let (encoded, encodedTable) := encodeHeadersDynamic expectedFields previous huffman
    let d ← checkBytes s!"{label}: encoded RFC octets" encoded block
    let e ← checkTable s!"{label}: encoder table" encodedTable expectedEntries expectedSize
    pure (a && b && c && d && e, some table)

def checkC5 : IO Bool := do
  let mut ok := true
  let (c51Ok, t1?) ← checkBlock "C.5.1" c51 (DynamicTable.empty 256) response1 222 table1 #[] false
  ok := c51Ok && ok
  match t1? with
  | none => pure ()
  | some t1 =>
    ok := (← checkTrue "C.5.1: :status: 302 is present in the decoded table"
      (!absent t1 ":status" "302")
      "the decoded table lacks :status: 302") && ok
    let (c52Ok, t2?) ← checkBlock "C.5.2" c52 t1 response2 222 table2
        #[(":status", "302")] false
    ok := c52Ok && ok
    match t2? with
    | none => pure ()
    | some t2 =>
      ok := (← checkTrue "C.5.2: location is present in the decoded table"
        (!absent t2 "location" "https://www.example.com")
        "the decoded table lacks location: https://www.example.com") && ok
      ok := (← checkTrue "C.5.2: :status: 307 is present in the decoded table"
        (!absent t2 ":status" "307")
        "the decoded table lacks :status: 307") && ok
      let (c53Ok, _) ← checkBlock "C.5.3" c53 t2 response3 215 table3
          #[("location", "https://www.example.com"), (":status", "307")] false
      ok := c53Ok && ok
  pure ok

def checkC6 : IO Bool := do
  let mut ok := true
  let (c61Ok, t1?) ← checkBlock "C.6.1" c61 (DynamicTable.empty 256) response1 222 table1 #[] true
  ok := c61Ok && ok
  match t1? with
  | none => pure ()
  | some t1 =>
    ok := (← checkTrue "C.6.1: :status: 302 is present in the decoded table"
      (!absent t1 ":status" "302")
      "the decoded table lacks :status: 302") && ok
    let (c62Ok, t2?) ← checkBlock "C.6.2" c62 t1 response2 222 table2
        #[(":status", "302")] true
    ok := c62Ok && ok
    match t2? with
    | none => pure ()
    | some t2 =>
      ok := (← checkTrue "C.6.2: location is present in the decoded table"
        (!absent t2 "location" "https://www.example.com")
        "the decoded table lacks location: https://www.example.com") && ok
      ok := (← checkTrue "C.6.2: :status: 307 is present in the decoded table"
        (!absent t2 ":status" "307")
        "the decoded table lacks :status: 307") && ok
      let (c63Ok, _) ← checkBlock "C.6.3" c63 t2 response3 215 table3
          #[("location", "https://www.example.com"), (":status", "307")] true
      ok := c63Ok && ok
  pure ok

def checkResponses : IO Bool := do
  let mut ok := true
  ok := (← checkC5) && ok
  ok := (← checkC6) && ok
  pure ok

end H2HpackResponseEvictionContract

open H2HpackResponseEvictionContract

def main : IO Unit := do
  let ok ← checkResponses
  if ok then
    IO.println "HpackResponseEvictionContract: all assertions passed"
  else
    throw (IO.userError "HpackResponseEvictionContract: at least one assertion failed")

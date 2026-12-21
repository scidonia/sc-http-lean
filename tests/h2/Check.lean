/-
  HTTP/2 codec behavior checks, through the public `Http.H2.Codec` entry points, and pure-core
  octet conversion, request-head, request-target and response-head checks through the public
  `Http.H2` entry points.

  Actor: an HTTP/2 peer that frames bytes and compresses header blocks. These are pure value
  checks over `ByteArray`: no socket, clock, random source, or other external system is
  involved.

  HPACK is checked against every RFC 7541 Appendix C example: the three integer encodings
  (C.1), the four single-field representations (C.2), the three request header lists without
  Huffman (C.3), the same three with Huffman (C.4), and the three response header lists with
  a 256-octet dynamic table, without and with Huffman (C.5, C.6). Each block is decoded with
  the table the previous block left behind, and the resulting field list and dynamic table
  are asserted; the block is then encoded from the same previous table and must reproduce
  the RFC's exact octets and the same resulting table. The C.5 and C.6 second and third
  responses name the fields RFC 7541 says are evicted, and the dynamic table must no longer
  contain them. Octet 0x8C is absent from those vectors, so its Huffman code is checked in
  both directions, directly and through a header block.

  A refusal is a typed error, and every refusal here is paired with a valid input that
  exercises the same detector: Huffman padding and EOS with valid Huffman strings, an
  overlong integer with a valid and a non-minimal integer, and frame padding, priority,
  stream identifier, size and SETTINGS refusals with valid frames.

  The public decoders require the caller's bounds: `decodeHeaders` an explicit header-list
  limit, and `decodeString` and `Huffman.decode` explicit output limits. The helper below
  passes this check's own 65,536-octet header-list bound; the codec supplies no default. A
  field marked `.neverIndexed` uses the never-indexed literal form even when its exact name
  and value match the static table, and the dynamic table is left unchanged.

  Frames are checked at the 9-octet header (exact bytes, type, flags, stream identifier and
  the reserved bit a receiver ignores), at the payload boundary (padding and priority
  stripped while the wire payload is kept), and at the refusals: a declared length above the
  default 16,384-octet maximum, a stream-level frame on stream 0, a connection-level frame on
  a stream, and a stream identifier the 31-bit field cannot hold. A recognized type octet
  carried by the `.unknown` constructor meets the same rules as that type, so its stream,
  SETTINGS, padding, and priority refusals are checked here too; a code no frame type defines
  stays opaque through `encode`, `decode`, and `applicationPayload?`.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/Check.lean
-/
import Http.H2.Codec
import Http.H2

open Http.H2
open Http.H2.Server
open Http.H2.Codec
open Http.H2.Codec.Hpack

namespace H2Check

/-! ## Display -/

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def showFields (fields : Array HeaderField) : String :=
  String.intercalate ", " (fields.toList.map fun h => s!"{hex h.name}={hex h.value}")

/-! ## Reporting -/

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then pass label else fail label "the condition was false"

def checkNat (label : String) (actual expected : Nat) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {expected}, got {actual}"

def checkBytes (label : String) (actual expected : ByteArray) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{hex expected}], got [{hex actual}]"

def checkFields (label : String) (actual expected : Array HeaderField) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected [{showFields expected}], got [{showFields actual}]"

def checkError {ε α : Type} [BEq ε] [Repr ε] (label : String)
    (actual : Except ε α) (expected : ε) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {repr expected}, got {repr e}"
  | .ok _ => fail label s!"expected {repr expected}, but the input was accepted"

def checkPayload (label : String) (actual : Except FrameError ByteArray)
    (expected : ByteArray) : IO Bool :=
  match actual with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected the payload, got {repr e}"

/-! ## Helpers -/

def ascii (s : String) : ByteArray :=
  s.toUTF8

def hexOf (octets : List Nat) : ByteArray :=
  ByteArray.mk (octets.toArray.map UInt8.ofNat)

def zeros (n : Nat) : ByteArray :=
  ByteArray.mk (Array.mk (List.replicate n (0 : UInt8)))

def sliceOf (bytes : ByteArray) : Http.H2.Codec.Bytes.Slice :=
  Http.H2.Codec.Bytes.Slice.ofByteArray bytes

def field (name value : String) : HeaderField :=
  ⟨ascii name, ascii value⟩

def fieldBytes (name value : ByteArray) : HeaderField :=
  ⟨name, value⟩

def fieldRaw (name : String) (value : ByteArray) : HeaderField :=
  ⟨ascii name, value⟩

/-- This check's own decode bound: the header-list limit given to `hpackDecode` and the
output limit given to direct Huffman decodes. The codec has no default; a consumer passes
its own. -/
def testLimit : Nat := 65536

def hpackDecode (block : ByteArray) (table : DynamicTable := .empty)
    (maxTableSize : Nat := 4096) : Except HpackError (Array HeaderField × DynamicTable) :=
  decodeHeaders (sliceOf block) testLimit table maxTableSize

def wireHeader (length : Nat) (frameType flags : Nat) (streamId : UInt32) : ByteArray :=
  hexOf [length >>> 16, length >>> 8, length, frameType, flags,
    (streamId >>> 24).toNat, (streamId >>> 16).toNat,
    (streamId >>> 8).toNat, streamId.toNat]

/-! ## RFC 7541 Appendix C vectors -/

/-- C.3.1: the first request without Huffman coding. -/
def c31 : ByteArray :=
  hexOf [0x82, 0x86, 0x84, 0x41, 0x0f] ++ ascii "www.example.com"

/-- C.3.2: the second request without Huffman coding. -/
def c32 : ByteArray :=
  hexOf [0x82, 0x86, 0x84, 0xbe, 0x58, 0x08] ++ ascii "no-cache"

/-- C.3.3: the third request without Huffman coding. -/
def c33 : ByteArray :=
  hexOf [0x82, 0x87, 0x85, 0xbf, 0x40, 0x0a] ++ ascii "custom-key"
    ++ hexOf [0x0c] ++ ascii "custom-value"

/-- C.4.1: the first request with Huffman coding. -/
def c41 : ByteArray :=
  hexOf [0x82, 0x86, 0x84, 0x41, 0x8c, 0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b,
    0xa0, 0xab, 0x90, 0xf4, 0xff]

/-- C.4.2: the second request with Huffman coding. -/
def c42 : ByteArray :=
  hexOf [0x82, 0x86, 0x84, 0xbe, 0x58, 0x86, 0xa8, 0xeb, 0x10, 0x64, 0x9c, 0xbf]

/-- C.4.3: the third request with Huffman coding. -/
def c43 : ByteArray :=
  hexOf [0x82, 0x87, 0x85, 0xbf, 0x40, 0x88] ++
    hexOf [0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xa9, 0x7d, 0x7f] ++ hexOf [0x89] ++
    hexOf [0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xb8, 0xe8, 0xb4, 0xbf]

def date21 : String := "Mon, 21 Oct 2013 20:13:21 GMT"

def date22 : String := "Mon, 21 Oct 2013 20:13:22 GMT"

def cookie : String := "foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1"

/-- C.5.1: the first response without Huffman coding, with a 256-octet table. -/
def c51 : ByteArray :=
  hexOf [0x48, 0x03] ++ ascii "302" ++ hexOf [0x58, 0x07] ++ ascii "private"
    ++ hexOf [0x61, 0x1d] ++ ascii date21 ++ hexOf [0x6e, 0x17]
    ++ ascii "https://www.example.com"

/-- C.5.2: the second response without Huffman coding; `:status: 302` is evicted. -/
def c52 : ByteArray :=
  hexOf [0x48, 0x03] ++ ascii "307" ++ hexOf [0xc1, 0xc0, 0xbf]

/-- C.5.3: the third response without Huffman coding; three fields are evicted. -/
def c53 : ByteArray :=
  hexOf [0x88, 0xc1, 0x61, 0x1d] ++ ascii date22 ++ hexOf [0xc0, 0x5a, 0x04]
    ++ ascii "gzip" ++ hexOf [0x77, 0x38] ++ ascii cookie

/-- C.6.1: the first response with Huffman coding, with a 256-octet table. -/
def c61 : ByteArray :=
  hexOf [0x48, 0x82, 0x64, 0x02, 0x58, 0x85, 0xae, 0xc3, 0x77, 0x1a, 0x4b, 0x61, 0x96,
    0xd0, 0x7a, 0xbe, 0x94, 0x10, 0x54, 0xd4, 0x44, 0xa8, 0x20, 0x05, 0x95, 0x04, 0x0b,
    0x81, 0x66, 0xe0, 0x82, 0xa6, 0x2d, 0x1b, 0xff, 0x6e, 0x91, 0x9d, 0x29, 0xad, 0x17,
    0x18, 0x63, 0xc7, 0x8f, 0x0b, 0x97, 0xc8, 0xe9, 0xae, 0x82, 0xae, 0x43, 0xd3]

/-- C.6.2: the second response with Huffman coding; `:status: 302` is evicted. -/
def c62 : ByteArray :=
  hexOf [0x48, 0x83, 0x64, 0x0e, 0xff, 0xc1, 0xc0, 0xbf]

/-- C.6.3: the third response with Huffman coding; three fields are evicted. -/
def c63 : ByteArray :=
  hexOf [0x88, 0xc1, 0x61, 0x96, 0xd0, 0x7a, 0xbe, 0x94, 0x10, 0x54, 0xd4, 0x44, 0xa8,
    0x20, 0x05, 0x95, 0x04, 0x0b, 0x81, 0x66, 0xe0, 0x84, 0xa6, 0x2d, 0x1b, 0xff, 0xc0,
    0x5a, 0x83, 0x9b, 0xd9, 0xab, 0x77, 0xad, 0x94, 0xe7, 0x82, 0x1d, 0xd7, 0xf2, 0xe6,
    0xc7, 0xb3, 0x35, 0xdf, 0xdf, 0xcd, 0x5b, 0x39, 0x60, 0xd5, 0xaf, 0x27, 0x08, 0x7f,
    0x36, 0x72, 0xc1, 0xab, 0x27, 0x0f, 0xb5, 0x29, 0x1f, 0x95, 0x87, 0x31, 0x60, 0x65,
    0xc0, 0x03, 0xed, 0x4e, 0xe5, 0xb1, 0x06, 0x3d, 0x50, 0x07]

def request1 : Array HeaderField :=
  #[field ":method" "GET", field ":scheme" "http", field ":path" "/",
    field ":authority" "www.example.com"]

def request2 : Array HeaderField :=
  request1.push (field "cache-control" "no-cache")

def request3 : Array HeaderField :=
  #[field ":method" "GET", field ":scheme" "https", field ":path" "/index.html",
    field ":authority" "www.example.com", field "custom-key" "custom-value"]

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

def absent (table : DynamicTable) (name value : String) : Bool :=
  table.entries.all fun h => !(h.name == ascii name && h.value == ascii value)

/-! ## C.1: integer representation -/

def checkInteger (label : String) (octets : ByteArray) (prefixBits : Nat)
    (expectedValue expectedNext : Nat) : IO Bool :=
  match decodeInteger (sliceOf octets) 0 prefixBits with
  | .ok (value, next) =>
    if value == expectedValue && next == expectedNext then pass label
    else fail label s!"expected ({expectedValue}, {expectedNext}), got ({value}, {next})"
  | .error e => fail label s!"expected a value, got {repr e}"

def checkIntegers : IO Bool := do
  let mut ok := true
  ok := (← checkBytes "C.1.1 encode 10 with a 5-bit prefix"
    (encodeInteger ByteArray.empty 0x00 5 10) (hexOf [0x0a])) && ok
  ok := (← checkInteger "C.1.1 decode 10 with a 5-bit prefix" (hexOf [0x0a]) 5 10 1) && ok
  ok := (← checkBytes "C.1.2 encode 1337 with a 5-bit prefix"
    (encodeInteger ByteArray.empty 0x00 5 1337) (hexOf [0x1f, 0x9a, 0x0a])) && ok
  ok := (← checkInteger "C.1.2 decode 1337 with a 5-bit prefix"
    (hexOf [0x1f, 0x9a, 0x0a]) 5 1337 3) && ok
  ok := (← checkBytes "C.1.3 encode 42 with an 8-bit prefix"
    (encodeInteger ByteArray.empty 0x00 8 42) (hexOf [0x2a])) && ok
  ok := (← checkInteger "C.1.3 decode 42 with an 8-bit prefix" (hexOf [0x2a]) 8 42 1) && ok
  pure ok

def checkIntegerEdges : IO Bool := do
  let mut ok := true
  for n in [1:9] do
    let mask : Nat := (1 <<< n) - 1
    ok := (← checkBytes s!"prefix {n}: encode 0"
      (encodeInteger ByteArray.empty 0x00 n 0) (hexOf [0])) && ok
    ok := (← checkBytes s!"prefix {n}: encode mask - 1 as one octet"
      (encodeInteger ByteArray.empty 0x00 n (mask - 1)) (hexOf [mask - 1])) && ok
    ok := (← checkBytes s!"prefix {n}: encode mask saturates the prefix with a zero octet"
      (encodeInteger ByteArray.empty 0x00 n mask) (hexOf [mask, 0])) && ok
    for v in [0, mask - 1, mask, mask + 1, 1337, 0x7fffffff] do
      let encoded := encodeInteger ByteArray.empty 0x00 n v
      ok := (← checkInteger s!"prefix {n}: round-trip value {v}"
        encoded n v encoded.size) && ok
  ok := (← checkBytes "a seven-bit marker is preserved above the prefix"
    (encodeInteger ByteArray.empty 0x80 7 1337) (hexOf [0xff, 0xba, 0x09])) && ok
  ok := (← checkBytes "the largest integer encodes with a five-bit prefix"
    (encodeInteger ByteArray.empty 0x00 5 0x7fffffff)
    (hexOf [0x1f, 0xe0, 0xff, 0xff, 0xff, 0x07])) && ok
  ok := (← checkInteger "the largest integer decodes"
    (hexOf [0x1f, 0xe0, 0xff, 0xff, 0xff, 0x07]) 5 0x7fffffff 6) && ok
  ok := (← checkError "2^31 is refused at the decode boundary"
    (decodeInteger (sliceOf (hexOf [0x1f, 0xe1, 0xff, 0xff, 0xff, 0x07])) 0 5)
    HpackError.integerOverflow) && ok
  ok := (← checkError "an overflowing continuation octet past the fifth is refused"
    (decodeInteger (sliceOf (hexOf [0x1f, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01])) 0 5)
    HpackError.integerOverflow) && ok
  ok := (← checkInteger "a non-minimal zero group keeps an eight-bit value"
    (hexOf [0xff, 0x80, 0x00]) 8 255 3) && ok
  ok := (← checkInteger "a non-minimal zero group keeps a five-bit value"
    (hexOf [0x1f, 0x80, 0x00]) 5 31 3) && ok
  ok := (← checkInteger "a tenth continuation octet may terminate a non-minimal value"
    (hexOf ([0x1f] ++ List.replicate 9 0x80 ++ [0x00])) 5 31 11) && ok
  ok := (← checkError "eleven continuation octets are refused"
    (decodeInteger (sliceOf (hexOf ([0x1f] ++ List.replicate 10 0x80 ++ [0x00]))) 0 5)
    HpackError.integerOverflow) && ok
  ok := (← checkError "a zero prefix is refused before reading an absent octet"
    (decodeInteger (sliceOf ByteArray.empty) 0 0) (.invalidIntegerPrefix 0)) && ok
  ok := (← checkError "a nine-bit prefix is refused before reading an absent octet"
    (decodeInteger (sliceOf ByteArray.empty) 0 9) (.invalidIntegerPrefix 9)) && ok
  ok := (← checkError "an absent first octet is truncated"
    (decodeInteger (sliceOf ByteArray.empty) 0 5) .truncatedInteger) && ok
  ok := (← checkError "an absent continuation octet is truncated"
    (decodeInteger (sliceOf (hexOf [0x1f])) 0 5) .truncatedInteger) && ok
  pure ok

def firstExactIndex (name value : ByteArray) : Option Nat :=
  Id.run do
    for i in [:staticTable.size] do
      let e := staticTable[i]!
      if e.name == name && e.value == value then
        return some (i + 1)
    return none

def firstNameIndex (name : ByteArray) : Option Nat :=
  Id.run do
    for i in [:staticTable.size] do
      let e := staticTable[i]!
      if e.name == name then
        return some (i + 1)
    return none

def checkStaticLookup : IO Bool := do
  let mut ok := true
  ok := (← checkNat "the static table has 61 entries" staticTable.size 61) && ok
  ok := (← checkTrue "static index 0 names nothing"
    (match staticGet? 0 with | none => true | some _ => false)) && ok
  ok := (← checkTrue "static index 62 names nothing"
    (match staticGet? 62 with | none => true | some _ => false)) && ok
  ok := (← checkTrue "static index 1 is :authority with an empty value"
    (match staticGet? 1 with
     | some e => e.name == ascii ":authority" && e.value == ByteArray.empty
     | none => false)) && ok
  ok := (← checkTrue "static index 61 is www-authenticate"
    (match staticGet? 61 with
     | some e => e.name == ascii "www-authenticate"
     | none => false)) && ok
  ok := (← checkTrue "duplicated names resolve to their lowest index"
    (findStaticName (ascii ":method") == some 2
     && findStaticName (ascii ":path") == some 4
     && findStaticName (ascii ":scheme") == some 6
     && findStaticName (ascii ":status") == some 8)) && ok
  ok := (← checkTrue "empty values match their exact static entries"
    (findStaticExact (ascii "accept") ByteArray.empty == some 19
     && findStaticExact (ascii ":authority") ByteArray.empty == some 1
     && findStaticExact (ascii "www-authenticate") ByteArray.empty == some 61)) && ok
  ok := (← checkTrue "same-name values resolve to their own status entry"
    (findStaticExact (ascii ":status") (ascii "404") == some 13
     && findStaticExact (ascii ":status") (ascii "201") == none)) && ok
  ok := (← checkTrue "an absent exact value finds no index"
    (findStaticExact (ascii "accept") (ascii "*/*") == none
     && findStaticExact (ascii ":method") (ascii "PUT") == none)) && ok
  let unknown := ascii "x-not-static"
  ok := (← checkTrue "an unknown static name finds no index"
    (findStaticName unknown == none && findStaticExact unknown unknown == none)) && ok
  for i in [:staticTable.size] do
    let e := staticTable[i]!
    let idx := i + 1
    ok := (← checkTrue s!"static entry {idx} resolves its exact pair at the lowest index"
      (findStaticExact e.name e.value == firstExactIndex e.name e.value)) && ok
    ok := (← checkTrue s!"static entry {idx} resolves its name at the lowest index"
      (findStaticName e.name == firstNameIndex e.name)) && ok
    ok := (← checkTrue s!"static entry {idx} refuses a value absent from the table"
      (findStaticExact e.name (e.value ++ ascii "x") == none)) && ok
  pure ok

/-! ## C.2: header field representations -/

def checkRepresentations : IO Bool := do
  let mut ok := true
  let c21 : ByteArray :=
    hexOf [0x40, 0x0a] ++ ascii "custom-key" ++ hexOf [0x0d] ++ ascii "custom-header"
  match hpackDecode c21 with
  | .ok (fields, decodedTable) =>
    ok := (← checkFields "C.2.1 literal with indexing decodes" fields
      #[field "custom-key" "custom-header"]) && ok
    ok := (← checkNat "C.2.1 dynamic table octets" decodedTable.size 55) && ok
    ok := (← checkNat "C.2.1 dynamic entries" decodedTable.entries.size 1) && ok
    ok := (← checkBytes "C.2.1 incremental encoding reproduces the octets"
      (encodeHeaderList #[field "custom-key" "custom-header"]).1 c21) && ok
  | .error e => ok := (← fail "C.2.1 decode" (reprStr e)) && ok
  let c22 : ByteArray := hexOf [0x04, 0x0c] ++ ascii "/sample/path"
  match hpackDecode c22 with
  | .ok (fields, decodedTable) =>
    ok := (← checkFields "C.2.2 literal without indexing decodes" fields
      #[field ":path" "/sample/path"]) && ok
    ok := (← checkNat "C.2.2 leaves the dynamic table empty" decodedTable.entries.size 0) && ok
    ok := (← checkBytes "C.2.2 without-indexing encoding reproduces the octets"
      (encodeHeaderList #[field ":path" "/sample/path"] .empty .withoutIndexing).1 c22) && ok
  | .error e => ok := (← fail "C.2.2 decode" (reprStr e)) && ok
  let c23 : ByteArray :=
    hexOf [0x10, 0x08] ++ ascii "password" ++ hexOf [0x06] ++ ascii "secret"
  match hpackDecode c23 with
  | .ok (fields, decodedTable) =>
    ok := (← checkFields "C.2.3 literal never indexed decodes" fields
      #[field "password" "secret"]) && ok
    ok := (← checkNat "C.2.3 leaves the dynamic table empty" decodedTable.entries.size 0) && ok
    ok := (← checkBytes "C.2.3 never-indexed encoding reproduces the octets"
      (encodeHeaderList #[field "password" "secret"] .empty .neverIndexed).1 c23) && ok
  | .error e => ok := (← fail "C.2.3 decode" (reprStr e)) && ok
  match hpackDecode (hexOf [0x82]) with
  | .ok (fields, _) =>
    ok := (← checkFields "C.2.4 indexed field decodes" fields #[field ":method" "GET"]) && ok
    ok := (← checkBytes "C.2.4 indexed encoding reproduces the octet"
      (encodeHeaderList #[field ":method" "GET"]).1 (hexOf [0x82])) && ok
  | .error e => ok := (← fail "C.2.4 decode" (reprStr e)) && ok
  let populated : DynamicTable := (DynamicTable.empty 4096).insert (field "x-test" "1")
  ok := (← checkTrue "dynamic table index 0 names nothing"
    (match populated.get? 0 with
      | none => true
      | some _ => false)) && ok
  ok := (← checkTrue "static table index 1 resolves next to the zero refusal"
    (match populated.get? 1 with
      | some h => h == field ":authority" ""
      | none => false)) && ok
  let (neverIndexedStatic, neverIndexedTable) :=
    encodeHeaderList #[field ":method" "GET"] .empty .neverIndexed false
  ok := (← checkTrue
    "an exact static match marked never-indexed uses the never-indexed literal"
    (neverIndexedStatic.size > 0 && (neverIndexedStatic.get! 0 &&& 0xf0) == 0x10)) && ok
  ok := (← checkTrue "the never-indexed exact static match leaves the table unchanged"
    (neverIndexedTable == (DynamicTable.empty 4096))) && ok
  ok := (← checkTrue "the never-indexed exact static literal decodes to its field"
    (match hpackDecode neverIndexedStatic with
      | .ok (fields, _) => fields == #[field ":method" "GET"]
      | .error _ => false)) && ok
  pure ok

/-! ## C.3 and C.4: request header lists -/

def checkDecodedBlock (label : String) (block : ByteArray) (table : DynamicTable)
    (maxTableSize : Nat) (expected : Array HeaderField) (expectedSize : Nat)
    (expectedEntries : Array HeaderField) : IO (Option DynamicTable) := do
  match hpackDecode block table maxTableSize with
  | .ok (fields, decodedTable) =>
    let a ← checkFields s!"{label}: fields" fields expected
    let b ← checkNat s!"{label}: dynamic table octets" decodedTable.size expectedSize
    let c ← checkFields s!"{label}: dynamic table entries" decodedTable.entries expectedEntries
    pure (if a && b && c then some decodedTable else none)
  | .error e =>
    let _ ← fail s!"{label}: decode" (reprStr e)
    pure none

def checkEncodedBlock (label : String) (headers : Array HeaderField) (table : DynamicTable)
    (huffman : Bool) (expected : ByteArray) (expectedTable : DynamicTable) : IO Bool := do
  let (block, encodedTable) := encodeHeadersDynamic headers table huffman
  let a ← checkBytes s!"{label}: wire bytes" block expected
  let b ← checkTrue s!"{label}: encoder table" (encodedTable == expectedTable)
  pure (a && b)

def checkC3 : IO Bool := do
  let mut ok := true
  match (← checkDecodedBlock "C.3.1" c31 .empty 4096 request1 57
      #[field ":authority" "www.example.com"]) with
  | none => ok := false
  | some t1 =>
    ok := (← checkEncodedBlock "C.3.1" request1 .empty false c31 t1) && ok
    match (← checkDecodedBlock "C.3.2" c32 t1 4096 request2 110
        #[field "cache-control" "no-cache", field ":authority" "www.example.com"]) with
    | none => ok := false
    | some t2 =>
      ok := (← checkEncodedBlock "C.3.2" request2 t1 false c32 t2) && ok
      match (← checkDecodedBlock "C.3.3" c33 t2 4096 request3 164
          #[field "custom-key" "custom-value", field "cache-control" "no-cache",
            field ":authority" "www.example.com"]) with
      | none => ok := false
      | some t3 =>
        ok := (← checkEncodedBlock "C.3.3" request3 t2 false c33 t3) && ok
  pure ok

def checkC4 : IO Bool := do
  let mut ok := true
  match (← checkDecodedBlock "C.4.1" c41 .empty 4096 request1 57
      #[field ":authority" "www.example.com"]) with
  | none => ok := false
  | some t1 =>
    ok := (← checkEncodedBlock "C.4.1" request1 .empty true c41 t1) && ok
    match (← checkDecodedBlock "C.4.2" c42 t1 4096 request2 110
        #[field "cache-control" "no-cache", field ":authority" "www.example.com"]) with
    | none => ok := false
    | some t2 =>
      ok := (← checkEncodedBlock "C.4.2" request2 t1 true c42 t2) && ok
      match (← checkDecodedBlock "C.4.3" c43 t2 4096 request3 164
          #[field "custom-key" "custom-value", field "cache-control" "no-cache",
            field ":authority" "www.example.com"]) with
      | none => ok := false
      | some t3 =>
        ok := (← checkEncodedBlock "C.4.3" request3 t2 true c43 t3) && ok
  pure ok

/-! ## C.5 and C.6: response header lists with a 256-octet table -/

def checkC5 : IO Bool := do
  let mut ok := true
  match (← checkDecodedBlock "C.5.1" c51 (.empty 256) 256 response1 222 table1) with
  | none => ok := false
  | some t1 =>
    ok := (← checkEncodedBlock "C.5.1" response1 (.empty 256) false c51 t1) && ok
    match (← checkDecodedBlock "C.5.2" c52 t1 256 response2 222 table2) with
    | none => ok := false
    | some t2 =>
      ok := (← checkTrue "C.5.2 evicts :status 302" (absent t2 ":status" "302")) && ok
      ok := (← checkEncodedBlock "C.5.2" response2 t1 false c52 t2) && ok
      match (← checkDecodedBlock "C.5.3" c53 t2 256 response3 215 table3) with
      | none => ok := false
      | some t3 =>
        ok := (← checkTrue "C.5.3 evicts location" (absent t3 "location"
          "https://www.example.com")) && ok
        ok := (← checkTrue "C.5.3 evicts :status 307" (absent t3 ":status" "307")) && ok
        ok := (← checkEncodedBlock "C.5.3" response3 t2 false c53 t3) && ok
  pure ok

def checkC6 : IO Bool := do
  let mut ok := true
  match (← checkDecodedBlock "C.6.1" c61 (.empty 256) 256 response1 222 table1) with
  | none => ok := false
  | some t1 =>
    ok := (← checkEncodedBlock "C.6.1" response1 (.empty 256) true c61 t1) && ok
    match (← checkDecodedBlock "C.6.2" c62 t1 256 response2 222 table2) with
    | none => ok := false
    | some t2 =>
      ok := (← checkTrue "C.6.2 evicts :status 302" (absent t2 ":status" "302")) && ok
      ok := (← checkEncodedBlock "C.6.2" response2 t1 true c62 t2) && ok
      match (← checkDecodedBlock "C.6.3" c63 t2 256 response3 215 table3) with
      | none => ok := false
      | some t3 =>
        ok := (← checkTrue "C.6.3 evicts location" (absent t3 "location"
          "https://www.example.com")) && ok
        ok := (← checkTrue "C.6.3 evicts :status 307" (absent t3 ":status" "307")) && ok
        ok := (← checkEncodedBlock "C.6.3" response3 t2 true c63 t3) && ok
  pure ok

/-! ## HPACK edge cases: octet 0x8C, Huffman padding and EOS, overlong integers -/

def checkHuffmanEdges : IO Bool := do
  let mut ok := true
  let encoded8c := Huffman.encode (sliceOf (hexOf [0x8c]))
  ok := (← checkBytes "Huffman encodes octet 0x8C with the restored table entry"
    encoded8c (hexOf [0xff, 0xff, 0xbb])) && ok
  ok := (← checkTrue "the 0x8C Huffman code is 0x7fffdd over 23 bits"
    (Huffman.codeOf 0x8c == (0x7fffdd, 23))) && ok
  match Huffman.decode (sliceOf encoded8c) testLimit with
  | .ok bytes => ok := (← checkBytes "Huffman decodes octet 0x8C" bytes (hexOf [0x8c])) && ok
  | .error e => ok := (← fail "Huffman decodes octet 0x8C" (reprStr e)) && ok
  let original : HeaderField := fieldBytes (ascii "x-bin") (hexOf [0x8c])
  let (block, encodedTable) := encodeHeadersDynamic #[original] .empty true
  match hpackDecode block .empty 4096 with
  | .ok (fields, decodedTable) =>
    ok := (← checkFields "a header value 0x8C round-trips through HPACK" fields #[original]) && ok
    ok := (← checkTrue "the 0x8C round-trip keeps the dynamic table" (decodedTable == encodedTable)) && ok
  | .error e => ok := (← fail "a header value 0x8C round-trips through HPACK" (reprStr e)) && ok
  ok := (← checkError "Huffman refuses a complete EOS symbol"
    (Huffman.decode (sliceOf (hexOf [0xff, 0xff, 0xff, 0xff])) testLimit)
    Huffman.Error.eos) && ok
  ok := (← checkError "Huffman refuses padding that is not the EOS prefix"
    (Huffman.decode (sliceOf (hexOf [0x00])) testLimit) Huffman.Error.invalidPadding) && ok
  ok := (← checkTrue "a valid Huffman string decodes next to the padding refusal"
    (match Huffman.decode (sliceOf (hexOf [0x64, 0x02])) testLimit with
      | .ok bytes => bytes == ascii "302"
      | .error _ => false)) && ok
  pure ok

def checkHuffmanDecodes (label : String) (input : ByteArray) (limit : Nat)
    (expected : ByteArray) : IO Bool :=
  match Huffman.decode (sliceOf input) limit with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected decoded bytes, got {reprStr e}"

def checkHuffmanByteParity : IO Bool := do
  let mut ok := true
  ok := (← checkError "Huffman octet 0x00 is classified as EOS as before"
    (Huffman.decode (sliceOf (Huffman.encode (sliceOf (hexOf [0x00])))) 1)
    Huffman.Error.eos) && ok
  ok := (← checkHuffmanDecodes "Huffman octet 0x01 decodes next to the 0x00 EOS classification"
    (Huffman.encode (sliceOf (hexOf [0x01]))) 1 (hexOf [0x01])) && ok
  for s in (List.range 256).filter (· != 0) do
    let octet := hexOf [s]
    let encoded := Huffman.encode (sliceOf octet)
    ok := (← checkHuffmanDecodes s!"Huffman single-octet round-trip {s}"
      encoded 1 octet) && ok
  ok := (← checkHuffmanDecodes "Huffman empty input decodes to empty at a zero bound"
    ByteArray.empty 0 ByteArray.empty) && ok
  let mixed := hexOf [0x01, 0x0a, 0x20, 0x7f, 0x8c, 0xff, 0xfe]
  ok := (← checkHuffmanDecodes "Huffman mixed byte string round-trips"
    (Huffman.encode (sliceOf mixed)) mixed.size mixed) && ok
  let allOctets := hexOf ((List.range 256).filter (· != 0))
  ok := (← checkHuffmanDecodes "Huffman all-octet string round-trips at its exact bound"
    (Huffman.encode (sliceOf allOctets)) 255 allOctets) && ok
  for (sym, padBits) in [(9, 0), (1, 1), (10, 2), (48, 3), (2, 4), (39, 5), (33, 6),
      (199, 7)] do
    let (_, len) := Huffman.codeOf (UInt8.ofNat sym)
    let pad := (8 - len % 8) % 8
    ok := (← checkTrue s!"Huffman sample symbol {sym} pads by {padBits} bits"
      (pad == padBits)) && ok
    let encoded := Huffman.encode (sliceOf (hexOf [sym]))
    ok := (← checkHuffmanDecodes s!"Huffman padding of {padBits} one-bits decodes"
      encoded 1 (hexOf [sym])) && ok
  let ab := hexOf [0x61, 0x62]
  let encodedAB := Huffman.encode (sliceOf ab)
  ok := (← checkHuffmanDecodes "Huffman two-symbol string decodes at the exact bound"
    encodedAB 2 ab) && ok
  ok := (← checkError "Huffman two-symbol string is refused at an under bound"
    (Huffman.decode (sliceOf encodedAB) 1) Huffman.Error.outputLimitExceeded) && ok
  ok := (← checkError "Huffman symbol is refused at a zero bound"
    (Huffman.decode (sliceOf (Huffman.encode (sliceOf (hexOf [0x61])))) 0)
    Huffman.Error.outputLimitExceeded) && ok
  ok := (← checkError "Huffman EOS at start is refused even at a zero bound"
    (Huffman.decode (sliceOf (hexOf [0xff, 0xff, 0xff, 0xff])) 0)
    Huffman.Error.eos) && ok
  let aThenEos := hexOf [0x1f, 0xff, 0xff, 0xff, 0xff]
  ok := (← checkError "Huffman EOS after a symbol is refused"
    (Huffman.decode (sliceOf aThenEos) 2) Huffman.Error.eos) && ok
  ok := (← checkError "a symbol before EOS is refused at the bound before EOS is reached"
    (Huffman.decode (sliceOf aThenEos) 0) Huffman.Error.outputLimitExceeded) && ok
  ok := (← checkError "Huffman refuses eight leftover ones as padding"
    (Huffman.decode (sliceOf (hexOf [0xff])) testLimit) Huffman.Error.invalidPadding) && ok
  ok := (← checkHuffmanDecodes "Huffman decodes the 30-bit newline code at the table boundary"
    (hexOf [0xff, 0xff, 0xff, 0xf3]) 1 (hexOf [0x0a])) && ok
  ok := (← checkHuffmanDecodes "Huffman decodes the 29-bit prefix plus ones at the table boundary"
    (hexOf [0xff, 0xff, 0xff, 0xf7]) 1 (hexOf [0x0d])) && ok
  pure ok

def checkHpackMalformed : IO Bool := do
  let mut ok := true
  let overlong : ByteArray := hexOf [0x00, 0x7f] ++ hexOf (List.replicate 11 0x80)
  ok := (← checkError "a header block with an overlong integer is refused"
    (hpackDecode overlong) HpackError.integerOverflow) && ok
  ok := (← checkError "an integer value above 2^31 - 1 is refused"
    (decodeInteger (sliceOf (hexOf [0x1f, 0xff, 0xff, 0xff, 0xff, 0x0f])) 0 5)
    HpackError.integerOverflow) && ok
  ok := (← checkInteger "a non-minimal integer encoding is accepted"
    (hexOf [0x1f, 0x9a, 0x8a, 0x00]) 5 1337 4) && ok
  ok := (← checkTrue "a valid header block decodes next to the overlong refusal"
    (match hpackDecode (hexOf [0x00, 0x01] ++ ascii "a" ++ hexOf [0x01] ++ ascii "b") with
      | .ok (fields, _) => fields == #[field "a" "b"]
      | .error _ => false)) && ok
  ok := (← checkError "a Huffman value with bad padding is refused"
    (hpackDecode (hexOf [0x41, 0x81, 0x00])) HpackError.invalidHuffmanPadding) && ok
  ok := (← checkError "a Huffman value containing EOS is refused"
    (hpackDecode (hexOf [0x41, 0x84, 0xff, 0xff, 0xff, 0xff])) HpackError.huffmanEos) && ok
  ok := (← checkTrue "a valid Huffman value decodes next to the EOS refusal"
    (match hpackDecode (hexOf [0x41, 0x82, 0x64, 0x02]) with
      | .ok (fields, _) => fields == #[field ":authority" "302"]
      | .error _ => false)) && ok
  pure ok

/-! ## Frames: header, flags, padding -/

def checkFrameHeader : IO Bool := do
  let mut ok := true
  let frame : Frame := ⟨.data, Flags.endStream, 1, ascii "hello"⟩
  match encode frame with
  | .error e => ok := (← fail "frame header encoding" (reprStr e)) && ok
  | .ok bytes =>
    let header := bytes.extract 0 9
    ok := (← checkBytes "the 9-octet header carries length, type, flags and stream"
      header (hexOf [0x00, 0x00, 0x05, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01])) && ok
    match decodeHeader header with
    | .ok decoded =>
      ok := (← checkTrue "decodeHeader reads the header fields"
        (decoded == (⟨5, .data, Flags.endStream, 1⟩ : FrameHeader))) && ok
    | .error e => ok := (← fail "decodeHeader reads the header fields" (reprStr e)) && ok
    match decode bytes with
    | .ok (decoded, consumed) =>
      ok := (← checkTrue "a frame round-trips through encode and decode" (decoded == frame)) && ok
      ok := (← checkNat "decode consumes the whole frame" consumed bytes.size) && ok
    | .error e => ok := (← fail "a frame round-trips through encode and decode" (reprStr e)) && ok
  ok := (← checkTrue "END_HEADERS and PADDED are distinct bits"
    (Flags.has (Flags.union Flags.padded Flags.endHeaders) Flags.endHeaders
      && Flags.has (Flags.union Flags.padded Flags.endHeaders) Flags.padded)) && ok
  pure ok

def checkPadding : IO Bool := do
  let mut ok := true
  let data := ascii "hi"
  let payload := hexOf [0x03] ++ data ++ hexOf [0x00, 0x00, 0x00]
  let frame : Frame := ⟨.data, Flags.padded, 1, payload⟩
  match encode frame with
  | .error e => ok := (← fail "padded DATA encoding" (reprStr e)) && ok
  | .ok bytes =>
    match decode bytes with
    | .ok (decoded, _) =>
      ok := (← checkBytes "a padded DATA payload is kept as wire bytes"
        decoded.payload payload) && ok
      ok := (← checkPayload "a padded DATA application payload is the data"
        (applicationPayload? decoded) data) && ok
    | .error e => ok := (← fail "padded DATA decoding" (reprStr e)) && ok
  let promisedStreamId := hexOf [0x00, 0x00, 0x00, 0x02]
  let pushPromiseBlock := hexOf [0x82]
  let pushPromiseApplication := promisedStreamId ++ pushPromiseBlock
  let pushPromisePayload :=
    hexOf [0x02] ++ promisedStreamId ++ pushPromiseBlock ++ hexOf [0x00, 0x00]
  let pushPromiseFrame : Frame :=
    ⟨.pushPromise, Flags.union Flags.padded Flags.endHeaders, 1, pushPromisePayload⟩
  match encode pushPromiseFrame with
  | .error e => ok := (← fail "padded PUSH_PROMISE encoding" (reprStr e)) && ok
  | .ok bytes =>
    match decode bytes with
    | .ok (decoded, _) =>
      ok := (← checkBytes "a padded PUSH_PROMISE payload is kept as wire bytes"
        decoded.payload pushPromisePayload) && ok
      ok := (← checkPayload
        "a padded PUSH_PROMISE application payload keeps the promised stream ID and field block"
        (applicationPayload? decoded) pushPromiseApplication) && ok
    | .error e => ok := (← fail "padded PUSH_PROMISE decoding" (reprStr e)) && ok
  let unpaddedPushPromiseFrame : Frame :=
    ⟨.pushPromise, Flags.endHeaders, 1, pushPromiseApplication⟩
  match encode unpaddedPushPromiseFrame with
  | .error e => ok := (← fail "unpadded PUSH_PROMISE control encoding" (reprStr e)) && ok
  | .ok bytes =>
    match decode bytes with
    | .ok (decoded, _) =>
      ok := (← checkBytes "the unpadded PUSH_PROMISE control keeps its wire payload"
        decoded.payload pushPromiseApplication) && ok
      ok := (← checkPayload
        "an unpadded PUSH_PROMISE application payload is the promised stream ID and field block"
        (applicationPayload? decoded) pushPromiseApplication) && ok
    | .error e => ok := (← fail "unpadded PUSH_PROMISE control decoding" (reprStr e)) && ok
  let badPayload := hexOf [0x05, 0x01, 0x02]
  ok := (← checkError "a pad length that reaches through the payload is refused"
    (decode (wireHeader 3 0x0 0x8 1 ++ badPayload)) (.invalidPadding 5 3)) && ok
  ok := (← checkError "a frame whose pad length reaches through its payload is not written"
    (applicationPayload? (⟨.data, Flags.padded, 1, badPayload⟩ : Frame))
    (.invalidPadding 5 3)) && ok
  let block := ascii "x"
  let headersPayload :=
    hexOf [0x02] ++ hexOf [0x00, 0x00, 0x00, 0x00, 0x00] ++ block ++ hexOf [0x00, 0x00]
  let headersFrame : Frame :=
    ⟨.headers, Flags.union Flags.padded Flags.priority, 1, headersPayload⟩
  ok := (← checkPayload "PADDED and PRIORITY are stripped in wire order"
    (applicationPayload? headersFrame) block) && ok
  ok := (← checkError "a HEADERS priority field that does not fit is refused"
    (applicationPayload?
      (⟨.headers, Flags.union Flags.padded Flags.priority, 1, hexOf [0x00, 0x01, 0x02]⟩ : Frame))
    .invalidPriorityField) && ok
  ok := (← checkPayload "a HEADERS frame without PADDED keeps its block"
    (applicationPayload? (⟨.headers, Flags.endHeaders, 1, block⟩ : Frame)) block) && ok
  pure ok

/-! ## Frames: type-specific rules follow the wire code -/

/-- A recognized type octet carried by the `.unknown` constructor is validated as that type,
while a code no frame type defines stays opaque. -/
def checkWireTypeAliases : IO Bool := do
  let mut ok := true
  ok := (← checkError "a SETTINGS type octet carried as unknown is refused on stream 1"
    (encode (⟨.unknown 0x04, Flags.none, 1, zeros 6⟩ : Frame))
    (.invalidStreamId .settings 1)) && ok
  ok := (← checkError "a DATA type octet carried as unknown is refused on stream 0"
    (encode (⟨.unknown 0x00, Flags.none, 0, ByteArray.empty⟩ : Frame))
    (.invalidStreamId .data 0)) && ok
  ok := (← checkError
    "a SETTINGS type octet carried as unknown is refused with a partial parameter"
    (encode (⟨.unknown 0x04, Flags.none, 0, hexOf [0x00]⟩ : Frame))
    (.invalidSettingsPayload 1)) && ok
  ok := (← checkError
    "a PADDED DATA type octet carried as unknown is refused without a pad length"
    (applicationPayload? (⟨.unknown 0x00, Flags.padded, 1, ByteArray.empty⟩ : Frame))
    (.invalidPadding 0 0)) && ok
  ok := (← checkError
    "a PRIORITY HEADERS type octet carried as unknown is refused without the priority field"
    (applicationPayload? (⟨.unknown 0x01, Flags.priority, 1, ByteArray.empty⟩ : Frame))
    .invalidPriorityField) && ok
  match encode (⟨.unknown 0x04, Flags.none, 0, zeros 6⟩ : Frame) with
  | .ok bytes =>
    ok := (← checkBytes "a valid SETTINGS type octet carried as unknown is written unchanged"
      bytes (wireHeader 6 0x04 0x0 0 ++ zeros 6)) && ok
  | .error e =>
    ok := (← fail "a valid SETTINGS type octet carried as unknown is written unchanged"
      (reprStr e)) && ok
  ok := (← checkPayload "PADDED is stripped from a DATA type octet carried as unknown"
    (applicationPayload? (⟨.unknown 0x00, Flags.padded, 1, hexOf [0x00] ++ ascii "hi"⟩ : Frame))
    (ascii "hi")) && ok
  let block := hexOf [0x82]
  ok := (← checkPayload
    "the priority field is stripped from a HEADERS type octet carried as unknown"
    (applicationPayload?
      (⟨.unknown 0x01, Flags.priority, 1,
        hexOf [0x00, 0x00, 0x00, 0x00, 0x01] ++ block⟩ : Frame))
    block) && ok
  let unknownFrame : Frame := ⟨.unknown 0xf0, Flags.none, 7, hexOf [0xaa, 0xbb]⟩
  let unknownBytes := wireHeader 2 0xf0 0x0 7 ++ hexOf [0xaa, 0xbb]
  match encode unknownFrame with
  | .ok bytes =>
    ok := (← checkBytes "an unrecognized frame type writes its wire bytes unchanged"
      bytes unknownBytes) && ok
  | .error e =>
    ok := (← fail "an unrecognized frame type writes its wire bytes unchanged"
      (reprStr e)) && ok
  ok := (← checkPayload "an unrecognized frame type keeps its opaque payload"
    (applicationPayload? unknownFrame) (hexOf [0xaa, 0xbb])) && ok
  ok := (← checkTrue "an unrecognized frame type decodes to the same frame"
    (match decode unknownBytes with
      | .ok (frame, consumed) => frame == unknownFrame && consumed == unknownBytes.size
      | .error _ => false)) && ok
  pure ok

/-! ## Frames: size and stream identifier refusals -/

def checkFrameLimits : IO Bool := do
  let mut ok := true
  let atLimit := wireHeader 16384 0x0 0x0 1 ++ zeros 16384
  match decode atLimit with
  | .ok (frame, consumed) =>
    ok := (← checkNat "a frame at the default maximum is accepted" frame.payload.size 16384) && ok
    ok := (← checkNat "the accepted maximum frame consumes its bytes" consumed atLimit.size) && ok
  | .error e => ok := (← fail "a frame at the default maximum is accepted" (reprStr e)) && ok
  ok := (← checkError "a declared length above the default maximum is refused"
    (decode (wireHeader 16385 0x0 0x0 1)) (.frameTooLarge 16385 16384)) && ok
  ok := (← checkError "a payload above the default maximum is not written"
    (encode (⟨.data, Flags.none, 1, zeros 16385⟩ : Frame)) (.frameTooLarge 16385 16384)) && ok
  ok := (← checkTrue "a payload at the default maximum is written"
    (match encode (⟨.data, Flags.none, 1, zeros 16384⟩ : Frame) with
      | .ok bytes => bytes.size == 16384 + 9
      | .error _ => false)) && ok
  ok := (← checkError "decode refuses DATA on stream 0"
    (decode (wireHeader 0 0x0 0x0 0)) (.invalidStreamId .data 0)) && ok
  ok := (← checkError "decode refuses SETTINGS on a stream"
    (decode (wireHeader 0 0x4 0x0 1)) (.invalidStreamId .settings 1)) && ok
  ok := (← checkError "encode refuses DATA on stream 0"
    (encode (⟨.data, Flags.none, 0, ByteArray.empty⟩ : Frame)) (.invalidStreamId .data 0)) && ok
  ok := (← checkError "encode refuses a stream identifier above 2^31 - 1"
    (encode (⟨.data, Flags.none, 0x80000001, ByteArray.empty⟩ : Frame))
    (.invalidStreamId .data 0x80000001)) && ok
  ok := (← checkTrue "a DATA frame on stream 1 decodes"
    (match decode (wireHeader 0 0x0 0x0 1) with
      | .ok (frame, _) => frame.streamId == 1
      | .error _ => false)) && ok
  ok := (← checkTrue "a SETTINGS frame on stream 0 decodes"
    (match decode (wireHeader 0 0x4 0x0 0) with
      | .ok (frame, _) => frame.frameType == .settings
      | .error _ => false)) && ok
  ok := (← checkTrue "the reserved header bit is ignored on receive"
    (match decodeHeader (hexOf [0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x01]) with
      | .ok header => header.streamId == 1
      | .error _ => false)) && ok
  pure ok

/-! ## Frames: payload bounds, padding/priority order and frame validation -/

def accepted (result : Except ProtocolError Unit) : Bool :=
  match result with
  | .ok () => true
  | .error _ => false

def checkFrameEdges : IO Bool := do
  let mut ok := true
  for n in ([0, 1, 2, 255, 256, 65535, 65536] : List Nat) do
    let payload := zeros n
    let frame : Frame := ⟨.data, Flags.none, 1, payload⟩
    let limit := max 16384 n
    match encode frame (maxFrameSize := limit) with
    | .error e =>
      ok := (← fail s!"a DATA frame with a {n}-octet payload is written" (reprStr e)) && ok
    | .ok bytes =>
      ok := (← checkBytes s!"a DATA frame with a {n}-octet payload writes its exact bytes"
        bytes (wireHeader n 0x0 0x0 1 ++ payload)) && ok
      ok := (← checkNat s!"a {n}-octet payload frame has nine header octets and its payload"
        bytes.size (9 + n)) && ok
      match decode bytes (maxFrameSize := limit) with
      | .error e =>
        ok := (← fail s!"a DATA frame with a {n}-octet payload decodes" (reprStr e)) && ok
      | .ok (decoded, consumed) =>
        ok := (← checkTrue s!"a DATA frame with a {n}-octet payload round-trips"
          (decoded == frame)) && ok
        ok := (← checkNat s!"a DATA frame with a {n}-octet payload consumes its bytes"
          consumed bytes.size) && ok
  let data := ascii "hi"
  let padZeroPayload := hexOf [0x00] ++ data
  ok := (← checkPayload
    "a padded DATA payload with pad length 0 exposes the octets after the pad length"
    (applicationPayload? (⟨.data, Flags.padded, 1, padZeroPayload⟩ : Frame)) data) && ok
  match encode (⟨.data, Flags.padded, 1, padZeroPayload⟩ : Frame) with
  | .ok bytes =>
    ok := (← checkBytes "a padded DATA frame with pad length 0 writes its exact bytes"
      bytes (wireHeader 3 0x0 0x8 1 ++ padZeroPayload)) && ok
  | .error e =>
    ok := (← fail "a padded DATA frame with pad length 0 is written" (reprStr e)) && ok
  let padOnePayload := hexOf [0x01] ++ data ++ hexOf [0x00]
  ok := (← checkPayload
    "a padded DATA payload with pad length 1 strips its one padding octet"
    (applicationPayload? (⟨.data, Flags.padded, 1, padOnePayload⟩ : Frame)) data) && ok
  match encode (⟨.data, Flags.padded, 1, padOnePayload⟩ : Frame) with
  | .ok bytes =>
    ok := (← checkBytes "a padded DATA frame with pad length 1 writes its exact bytes"
      bytes (wireHeader 4 0x0 0x8 1 ++ padOnePayload)) && ok
  | .error e =>
    ok := (← fail "a padded DATA frame with pad length 1 is written" (reprStr e)) && ok
  ok := (← checkPayload
    "a padded DATA payload whose only non-padding octet count is zero is empty"
    (applicationPayload? (⟨.data, Flags.padded, 1, hexOf [0x01, 0x00]⟩ : Frame))
    ByteArray.empty) && ok
  ok := (← checkError "a pad length equal to the payload size reaches through the payload"
    (applicationPayload? (⟨.data, Flags.padded, 1, hexOf [0x02, 0x00]⟩ : Frame))
    (.invalidPadding 2 2)) && ok
  let paddedPriority := Flags.union Flags.padded Flags.priority
  ok := (← checkError
    "an empty PADDED PRIORITY HEADERS payload is refused for padding before priority"
    (applicationPayload? (⟨.headers, paddedPriority, 1, ByteArray.empty⟩ : Frame))
    (.invalidPadding 0 0)) && ok
  ok := (← checkError
    "a PADDED PRIORITY HEADERS payload with an out-of-range pad length is refused for padding"
    (applicationPayload?
      (⟨.headers, paddedPriority, 1, hexOf [0x05, 0x01, 0x02]⟩ : Frame))
    (.invalidPadding 5 3)) && ok
  ok := (← checkError
    "a PADDED PRIORITY HEADERS payload with a valid pad length and too few priority octets is refused for priority"
    (applicationPayload? (⟨.headers, paddedPriority, 1, hexOf [0x00]⟩ : Frame))
    .invalidPriorityField) && ok
  ok := (← checkError
    "a PADDED PRIORITY HEADERS payload one octet short of the priority field is refused for priority"
    (applicationPayload?
      (⟨.headers, paddedPriority, 1, hexOf [0x00, 0x00, 0x00, 0x00, 0x00]⟩ : Frame))
    .invalidPriorityField) && ok
  ok := (← checkPayload
    "a PADDED PRIORITY HEADERS payload whose pad length and priority octets exactly fill it has an empty block"
    (applicationPayload?
      (⟨.headers, paddedPriority, 1, hexOf [0x00, 0x00, 0x00, 0x00, 0x00, 0x00]⟩ : Frame))
    ByteArray.empty) && ok
  ok := (← checkError "decode refuses PADDED PRIORITY HEADERS for padding before priority"
    (decode (wireHeader 3 0x1 0x28 1 ++ hexOf [0x05, 0x01, 0x02])) (.invalidPadding 5 3)) && ok
  ok := (← checkError "encode refuses a PADDED PRIORITY HEADERS alias for padding before priority"
    (encode (⟨.unknown 0x01, paddedPriority, 1, hexOf [0x05, 0x01, 0x02]⟩ : Frame))
    (.invalidPadding 5 3)) && ok
  ok := (← checkError "encode refuses a PADDED PRIORITY HEADERS alias one octet short for priority"
    (encode
      (⟨.unknown 0x01, paddedPriority, 1, hexOf [0x00, 0x00, 0x00, 0x00, 0x00]⟩ : Frame))
    .invalidPriorityField) && ok
  let aliasDataPayload := hexOf [0x01] ++ data ++ hexOf [0x00]
  let aliasDataFrame : Frame := ⟨.unknown 0x00, Flags.padded, 1, aliasDataPayload⟩
  ok := (← checkPayload "a PADDED DATA alias strips pad length 1 and its padding"
    (applicationPayload? aliasDataFrame) data) && ok
  match encode aliasDataFrame with
  | .ok bytes =>
    ok := (← checkBytes "a synthetic DATA type octet writes its own octet with padded bytes"
      bytes (wireHeader 4 0x00 0x08 1 ++ aliasDataPayload)) && ok
  | .error e =>
    ok := (← fail "a synthetic DATA type octet with padding is written" (reprStr e)) && ok
  let promisedStreamId := hexOf [0x00, 0x00, 0x00, 0x02]
  let block := hexOf [0x82]
  let aliasPushPayload :=
    hexOf [0x02] ++ promisedStreamId ++ block ++ hexOf [0x00, 0x00]
  ok := (← checkPayload
    "a PADDED PUSH_PROMISE alias strips padding without applying the HEADERS priority rule"
    (applicationPayload?
      (⟨.unknown 0x05, paddedPriority, 1, aliasPushPayload⟩ : Frame))
    (promisedStreamId ++ block)) && ok
  ok := (← checkError "a PADDED PUSH_PROMISE alias with no pad length is refused"
    (applicationPayload? (⟨.unknown 0x05, Flags.padded, 1, ByteArray.empty⟩ : Frame))
    (.invalidPadding 0 0)) && ok
  ok := (← checkTrue "validateFrame accepts a padded DATA frame with pad length 1"
    (accepted (validateFrame (⟨.data, Flags.padded, 1, padOnePayload⟩ : Frame)))) && ok
  ok := (← checkError "validateFrame refuses a pad length that reaches through the payload"
    (validateFrame (⟨.data, Flags.padded, 1, hexOf [0x05, 0x01, 0x02]⟩ : Frame))
    (.malformedFrame (.invalidPadding 5 3))) && ok
  ok := (← checkError
    "validateFrame refuses a PADDED PRIORITY HEADERS frame with a valid pad length and no room for priority"
    (validateFrame (⟨.headers, paddedPriority, 1, hexOf [0x00]⟩ : Frame))
    (.malformedFrame .invalidPriorityField)) && ok
  ok := (← checkError "validateFrame refuses a PADDED DATA alias with no pad length"
    (validateFrame (⟨.unknown 0x00, Flags.padded, 1, ByteArray.empty⟩ : Frame))
    (.malformedFrame (.invalidPadding 0 0))) && ok
  ok := (← checkError "validateFrame refuses a PRIORITY HEADERS alias with no priority field"
    (validateFrame (⟨.unknown 0x01, Flags.priority, 1, ByteArray.empty⟩ : Frame))
    (.malformedFrame .invalidPriorityField)) && ok
  ok := (← checkTrue "validateFrame accepts a PADDED PRIORITY HEADERS frame with an exact priority field"
    (accepted (validateFrame
      (⟨.headers, paddedPriority, 1,
        hexOf [0x02] ++ hexOf [0x00, 0x00, 0x00, 0x00, 0x00] ++ block
          ++ hexOf [0x00, 0x00]⟩ : Frame)))) && ok
  ok := (← checkError "validateFrame checks the stream identifier before SETTINGS structure"
    (validateFrame (⟨.settings, Flags.none, 1, hexOf [0x00]⟩ : Frame))
    (.malformedFrame (.invalidStreamId .settings 1))) && ok
  ok := (← checkError "validateFrame refuses a SETTINGS payload that is not whole parameters"
    (validateFrame (⟨.settings, Flags.none, 0, hexOf [0x00]⟩ : Frame))
    (.malformedFrame (.invalidSettingsPayload 1))) && ok
  ok := (← checkError "validateFrame refuses a SETTINGS acknowledgement carrying a payload"
    (validateFrame (⟨.settings, Flags.ack, 0, hexOf [0x00]⟩ : Frame))
    (.malformedFrame (.invalidSettingsAck 1))) && ok
  ok := (← checkTrue "validateFrame accepts a SETTINGS frame carrying one parameter"
    (accepted (validateFrame
      (⟨.settings, Flags.none, 0, hexOf [0x00, 0x01, 0x00, 0x00, 0x00, 0x00]⟩ : Frame)))) && ok
  pure ok

/-! ## SETTINGS -/

def checkSettings : IO Bool := do
  let mut ok := true
  let parameters : Array Settings.Setting := #[
    ⟨.headerTableSize, 256⟩,
    ⟨.enablePush, 0⟩,
    ⟨.maxConcurrentStreams, 100⟩,
    ⟨.initialWindowSize, 65535⟩,
    ⟨.maxFrameSize, 16384⟩,
    ⟨.maxHeaderListSize, 262144⟩,
    ⟨.unknown 0x99, 7⟩]
  match Settings.frame parameters with
  | .error e => ok := (← fail "a SETTINGS frame is built" (reprStr e)) && ok
  | .ok frame =>
    ok := (← checkNat "a SETTINGS frame is nine header octets plus parameters"
      (frame.payload.size) (parameters.size * 6)) && ok
    match encode frame with
    | .error e => ok := (← fail "a SETTINGS frame is written" (reprStr e)) && ok
    | .ok bytes =>
      match decode bytes with
      | .ok (decoded, consumed) =>
        ok := (← checkTrue "a SETTINGS frame round-trips" (decoded == frame)) && ok
        ok := (← checkNat "the SETTINGS frame consumes its bytes" consumed bytes.size) && ok
        match Settings.decode decoded with
        | .ok decodedParameters =>
          ok := (← checkTrue "the SETTINGS parameters round-trip"
            (decodedParameters == parameters)) && ok
        | .error e => ok := (← fail "the SETTINGS parameters round-trip" (reprStr e)) && ok
      | .error e => ok := (← fail "a SETTINGS frame is read" (reprStr e)) && ok
  match encode Settings.ackFrame with
  | .error e => ok := (← fail "a SETTINGS acknowledgement is written" (reprStr e)) && ok
  | .ok bytes =>
    ok := (← checkBytes "a SETTINGS acknowledgement is an empty payload"
      bytes (wireHeader 0 0x4 0x1 0)) && ok
    match decode bytes with
    | .ok (decoded, _) =>
      ok := (← checkTrue "a SETTINGS acknowledgement decodes"
        (match Settings.decode decoded with
          | .ok out => out.size == 0
          | .error _ => false)) && ok
    | .error e => ok := (← fail "a SETTINGS acknowledgement decodes" (reprStr e)) && ok
  ok := (← checkError "ENABLE_PUSH above 1 is refused"
    (Settings.encode #[⟨.enablePush, 2⟩]) (.invalidEnablePush 2)) && ok
  ok := (← checkError
    "an .unknown ENABLE_PUSH identifier does not bypass the value check"
    (Settings.encode #[⟨.unknown 2, 2⟩]) (.invalidEnablePush 2)) && ok
  ok := (← checkTrue "an .unknown ENABLE_PUSH identifier with value 1 is written"
    (match Settings.encode #[⟨.unknown 2, 1⟩] with
      | .ok bytes => bytes.size == 6
      | .error _ => false)) && ok
  ok := (← checkError "INITIAL_WINDOW_SIZE above 2^31 - 1 is refused"
    (Settings.encode #[⟨.initialWindowSize, 0x80000000⟩])
    (.invalidInitialWindowSize 0x80000000)) && ok
  ok := (← checkError "MAX_FRAME_SIZE below 2^14 is refused"
    (Settings.encode #[⟨.maxFrameSize, 16383⟩]) (.invalidMaxFrameSize 16383)) && ok
  ok := (← checkError "MAX_FRAME_SIZE above 2^24 - 1 is refused"
    (Settings.encode #[⟨.maxFrameSize, 16777216⟩]) (.invalidMaxFrameSize 16777216)) && ok
  ok := (← checkTrue "valid SETTINGS values are written"
    (match Settings.encode #[⟨.enablePush, 1⟩, ⟨.maxFrameSize, 16777215⟩,
        ⟨.initialWindowSize, 0x7fffffff⟩] with
      | .ok bytes => bytes.size == 18
      | .error _ => false)) && ok
  ok := (← checkError "a SETTINGS payload that is not whole parameters is refused"
    (decode (wireHeader 5 0x4 0x0 0 ++ zeros 5)) (.invalidSettingsPayload 5)) && ok
  ok := (← checkError "a SETTINGS acknowledgement with a payload is refused"
    (decode (wireHeader 1 0x4 0x1 0 ++ hexOf [0x00])) (.invalidSettingsAck 1)) && ok
  ok := (← checkError "Settings.decode refuses a short payload"
    (Settings.decode (⟨.settings, Flags.none, 0, zeros 5⟩ : Frame)) (.invalidLength 5)) && ok
  ok := (← checkError "Settings.decode refuses an acknowledgement with a payload"
    (Settings.decode (⟨.settings, Flags.ack, 0, hexOf [0x00]⟩ : Frame))
    (.ackWithPayload 1)) && ok
  ok := (← checkError "Settings.decode refuses a non-SETTINGS frame"
    (Settings.decode (⟨.ping, Flags.none, 0, zeros 8⟩ : Frame)) (.notSettings .ping)) && ok
  ok := (← checkTrue "Settings.decode reads a single parameter next to the refusals"
    (match Settings.decode
        (⟨.settings, Flags.none, 0, hexOf [0x00, 0x01, 0x00, 0x00, 0x00, 0x00]⟩ : Frame) with
      | .ok out => out == #[⟨.headerTableSize, 0⟩]
      | .error _ => false)) && ok
  pure ok

/-! ## Octet conversion and stored octets -/

def checkOctetCarrier : IO Bool := do
  let mut ok := true
  let asciiText := "GET /a?b=1"
  let asciiBytes := ascii asciiText
  let asciiCarrier := Http.H2.octetCarrier asciiBytes
  ok := (← checkTrue "an ASCII octet carrier is its text" (asciiCarrier == asciiText)) && ok
  ok := (← checkBytes "an ASCII carrier round-trips through storedOctets"
    (Http.H2.storedOctets asciiCarrier) asciiBytes) && ok
  let octets := hexOf [0x00, 0x41, 0x7F, 0x80, 0xA9, 0xC3, 0xFF]
  let carrier := Http.H2.octetCarrier octets
  ok := (← checkNat "an octet carrier has one character per octet"
    carrier.length octets.size) && ok
  ok := (← checkTrue "an obs-text octet becomes its own code point"
    (carrier.toList.map (fun c => c.toNat) == octets.toList.map (fun b => b.toNat))) && ok
  ok := (← checkBytes "an obs-text carrier round-trips through storedOctets"
    (Http.H2.storedOctets carrier) octets) && ok
  ok := (← checkTrue "the empty octet carrier is the empty string"
    (Http.H2.octetCarrier ByteArray.empty == "")) && ok
  ok := (← checkBytes "storedOctets truncates each non-ASCII code point to its low octet"
    (Http.H2.storedOctets "éA中") (hexOf [0xE9, 0x41, 0x2D])) && ok
  ok := (← checkBytes "storedOctets writes ASCII characters unchanged"
    (Http.H2.storedOctets "x-y") (ascii "x-y")) && ok
  pure ok

/-! ## Request head validation -/

def validRequestFields : Array HeaderField := #[
  field ":method" "GET",
  field ":scheme" "https",
  field ":authority" "example.com",
  field ":path" "/a?b=1"]

def checkRequestHead : IO Bool := do
  let mut ok := true
  let rawValue := hexOf [0x80, 0xFF]
  let fieldsWithRaw := validRequestFields.push (fieldRaw "x-raw" rawValue)
  match parseRequestHead fieldsWithRaw with
  | .ok head =>
    ok := (← checkTrue "a valid request head maps its pseudo fields"
      (head.method == .get && head.scheme == "https"
        && head.authority == "example.com" && head.path == "/a?b=1")) && ok
    ok := (← checkTrue "a regular request field keeps its obs-text carrier"
      (head.headers.size == 1
        && (match head.headers[0]? with
            | some h => h.value == Http.H2.octetCarrier rawValue
            | none => false))) && ok
  | .error e => ok := (← fail "a valid request head maps its pseudo fields" (reprStr e)) && ok
  match parseRequestHead (validRequestFields.push (field "te" " TRAILERS , trailers ")) with
  | .ok head =>
    ok := (← checkTrue "a te field carrying only trailers is accepted" (head.headers.size == 1)) && ok
  | .error e => ok := (← fail "a te field carrying only trailers is accepted" (reprStr e)) && ok
  match parseRequestHead #[field ":method" "CONNECT", field ":authority" "example.com:443"] with
  | .ok head =>
    ok := (← checkTrue "a CONNECT request keeps its authority and omits scheme and path"
      (head.method.toString == "CONNECT" && head.scheme == ""
        && head.authority == "example.com:443" && head.path == "")) && ok
  | .error e => ok := (← fail "a CONNECT request keeps its authority" (reprStr e)) && ok
  ok := (← checkError "a request without :method is refused"
    (parseRequestHead #[field ":scheme" "https", field ":authority" "example.com",
      field ":path" "/"])
    (ServerError.requestHead (.missingPseudo ":method"))) && ok
  ok := (← checkError "a request without :scheme is refused"
    (parseRequestHead #[field ":method" "GET", field ":authority" "example.com",
      field ":path" "/"])
    (ServerError.requestHead (.missingPseudo ":scheme"))) && ok
  ok := (← checkError "a request without :authority is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https", field ":path" "/"])
    (ServerError.requestHead (.missingPseudo ":authority"))) && ok
  ok := (← checkError "a request without :path is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "example.com"])
    (ServerError.requestHead (.missingPseudo ":path"))) && ok
  ok := (← checkError "a duplicate :method is refused"
    (parseRequestHead #[field ":method" "GET", field ":method" "POST"])
    (ServerError.requestHead (.duplicatePseudo ":method"))) && ok
  ok := (← checkError "a duplicate :scheme is refused"
    (parseRequestHead (validRequestFields.push (field ":scheme" "http")))
    (ServerError.requestHead (.duplicatePseudo ":scheme"))) && ok
  ok := (← checkError "a pseudo field after a regular field is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "example.com", field "x-a" "1", field ":path" "/"])
    (ServerError.requestHead (.pseudoAfterRegular ":path"))) && ok
  ok := (← checkError "an unknown pseudo field is refused"
    (parseRequestHead #[field ":method" "GET", field ":foo" "x"])
    (ServerError.requestHead (.unknownPseudo ":foo"))) && ok
  ok := (← checkError "a CONNECT request with :scheme is refused"
    (parseRequestHead #[field ":method" "CONNECT", field ":scheme" "https",
      field ":authority" "example.com"])
    (ServerError.requestHead (.forbiddenPseudo ":scheme"))) && ok
  ok := (← checkError "a CONNECT request with :path is refused"
    (parseRequestHead #[field ":method" "CONNECT", field ":path" "/",
      field ":authority" "example.com"])
    (ServerError.requestHead (.forbiddenPseudo ":path"))) && ok
  ok := (← checkError "a CONNECT request without :authority is refused"
    (parseRequestHead #[field ":method" "CONNECT"])
    (ServerError.requestHead (.missingPseudo ":authority"))) && ok
  ok := (← checkError "an empty :method is refused"
    (parseRequestHead #[field ":method" "", field ":scheme" "https",
      field ":authority" "example.com", field ":path" "/"])
    (ServerError.requestHead (.emptyPseudo ":method"))) && ok
  ok := (← checkError "an empty :scheme is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "",
      field ":authority" "example.com", field ":path" "/"])
    (ServerError.requestHead (.emptyPseudo ":scheme"))) && ok
  ok := (← checkError "an empty :authority is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "", field ":path" "/"])
    (ServerError.requestHead (.emptyPseudo ":authority"))) && ok
  ok := (← checkError "an empty :path is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "example.com", field ":path" ""])
    (ServerError.requestHead (.emptyPseudo ":path"))) && ok
  ok := (← checkError "an invalid method is refused"
    (parseRequestHead #[field ":method" "BAD METHOD", field ":scheme" "https",
      field ":authority" "example.com", field ":path" "/"])
    (ServerError.requestHead (.invalidMethod "BAD METHOD"))) && ok
  ok := (← checkError "an invalid scheme is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "1https",
      field ":authority" "example.com", field ":path" "/"])
    (ServerError.requestHead (.invalidScheme "1https"))) && ok
  let rawScheme := ascii "htt" ++ hexOf [0xE9]
  ok := (← checkError "a non-ASCII scheme is refused with its carrier value"
    (parseRequestHead #[field ":method" "GET", fieldRaw ":scheme" rawScheme,
      field ":authority" "example.com", field ":path" "/"])
    (ServerError.requestHead (.invalidScheme (Http.H2.octetCarrier rawScheme)))) && ok
  ok := (← checkError "an invalid authority is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "bad host", field ":path" "/"])
    (ServerError.requestHead (.invalidAuthority "bad host"))) && ok
  ok := (← checkError "a path not starting with a slash is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "example.com", field ":path" "relative"])
    (ServerError.requestHead (.invalidPath "relative"))) && ok
  ok := (← checkError "a star path outside OPTIONS is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "example.com", field ":path" "*"])
    (ServerError.requestHead (.invalidPath "*"))) && ok
  ok := (← checkError "a fragment octet in :path is refused"
    (parseRequestHead #[field ":method" "GET", field ":scheme" "https",
      field ":authority" "example.com", field ":path" "/a#b"])
    (ServerError.requestHead (.invalidPath "/a#b"))) && ok
  ok := (← checkError "an uppercase regular field name is refused"
    (parseRequestHead (validRequestFields.push (field "X-Test" "1")))
    (ServerError.requestHead (.uppercaseFieldName "X-Test"))) && ok
  for name in ["connection", "keep-alive", "proxy-connection", "transfer-encoding",
      "upgrade"] do
    ok := (← checkError s!"the connection-specific field {name} is refused"
      (parseRequestHead (validRequestFields.push (field name "x")))
      (ServerError.requestHead (.connectionSpecificHeader name))) && ok
  ok := (← checkError "uppercase is refused before a connection-specific name"
    (parseRequestHead (validRequestFields.push (field "Connection" "close")))
    (ServerError.requestHead (.uppercaseFieldName "Connection"))) && ok
  ok := (← checkError "a connection-specific name is refused before header validation"
    (parseRequestHead (validRequestFields.push (fieldRaw "connection" (hexOf [0x7F]))))
    (ServerError.requestHead (.connectionSpecificHeader "connection"))) && ok
  ok := (← checkError "a te value other than trailers is refused"
    (parseRequestHead (validRequestFields.push (field "te" "trailers, gzip")))
    (ServerError.requestHead (.teNotTrailers "trailers, gzip"))) && ok
  ok := (← checkError "an empty te value is refused"
    (parseRequestHead (validRequestFields.push (field "te" "")))
    (ServerError.requestHead (.teNotTrailers ""))) && ok
  ok := (← checkError "the te rule is checked before header validation"
    (parseRequestHead (validRequestFields.push (fieldRaw "te" (hexOf [0x7F]))))
    (ServerError.requestHead (.teNotTrailers (Http.H2.octetCarrier (hexOf [0x7F]))))) && ok
  ok := (← checkError "a regular field that cannot form a Header is refused"
    (parseRequestHead (validRequestFields.push (fieldRaw "x-bad" (hexOf [0x7F]))))
    (ServerError.protocol (.invalidHeader (.controlInValue "x-bad")))) && ok
  ok := (← checkTrue "a valid trailers block keeps its regular fields"
    (match parseRequestTrailers #[field "x-trailer" "v"] with
     | .ok trailers =>
       trailers.size == 1 && (match trailers[0]? with
         | some h => h.name == "x-trailer" && h.value == "v"
         | none => false)
     | .error _ => false)) && ok
  ok := (← checkError "a pseudo field in request trailers is refused"
    (parseRequestTrailers #[field ":path" "/"])
    (ServerError.protocol (.invalidPseudoField ":path"))) && ok
  pure ok

/-! ## Request fields and request-target validation -/

def mkGet (scheme host path : String) : Http.Request :=
  { method := .get, url := { scheme := scheme, host := host, path := path } }

def checkRequestTarget : IO Bool := do
  let mut ok := true
  ok := (← checkTrue "an origin-form request target is accepted"
    (match Http.H2.validateRequestTarget (mkGet "https" "example.com" "/a?b=1") with
     | .ok () => true
     | .error _ => false)) && ok
  ok := (← checkError "a request URL without a scheme is refused"
    (Http.H2.validateRequestTarget (mkGet "" "example.com" "/"))
    (ExchangeError.unsupportedRequest "the request URL has no scheme")) && ok
  ok := (← checkError "a request URL without an authority is refused"
    (Http.H2.validateRequestTarget (mkGet "https" "" "/"))
    (ExchangeError.unsupportedRequest "the request URL has no authority")) && ok
  ok := (← checkError "a request target that is not origin-form is refused"
    (Http.H2.validateRequestTarget (mkGet "https" "example.com" "relative"))
    (ExchangeError.unsupportedRequest
      "the request target \"relative\" is not an origin-form path")) && ok
  ok := (← checkError "a request target with a space is not writable"
    (Http.H2.validateRequestTarget (mkGet "https" "example.com" "/a b"))
    (ExchangeError.unsupportedRequest "the request target \"/a b\" is not writable")) && ok
  ok := (← checkError "a request target with a fragment octet is not writable"
    (Http.H2.validateRequestTarget (mkGet "https" "example.com" "/a#b"))
    (ExchangeError.unsupportedRequest "the request target \"/a#b\" is not writable")) && ok
  ok := (← checkError "a request authority with a control octet is refused"
    (Http.H2.validateRequestTarget (mkGet "https" "bad\nhost" "/"))
    (ExchangeError.unsupportedRequest
      s!"the request authority is not writable: {reprStr (Http.HeaderError.controlInValue "Host")}")) && ok
  pure ok

def checkRequestFields : IO Bool := do
  let mut ok := true
  let rawValue := String.singleton (Char.ofNat 0xE9)
  match Http.Header.of? "X-Value" "abc",
      Http.Header.of? "Connection" "keep-alive",
      Http.Header.of? "Host" "example.com",
      Http.Header.of? "TE" "trailers",
      Http.Header.of? "X-Raw" rawValue with
  | .ok hv, .ok hc, .ok hh, .ok ht, .ok hr =>
    let request : Http.Request :=
      { method := .get
        url := { scheme := "https", host := "example.com", path := "/p", query := .empty }
        headers := #[hv, hc, hh, ht, hr] }
    let expected : Array HeaderField := #[
      field ":method" "GET",
      field ":scheme" "https",
      field ":authority" "example.com",
      field ":path" "/p",
      field "x-value" "abc",
      fieldRaw "x-raw" (hexOf [0xE9])]
    ok := (← checkFields "requestFields keeps pseudo fields and permitted regular fields"
      (Http.H2.requestFields request) expected) && ok
  | _, _, _, _, _ =>
    ok := (← fail "requestFields keeps pseudo fields and permitted regular fields"
      "the test headers did not construct") && ok
  pure ok

/-! ## Response head encoding -/

def checkResponseHeadEncoding : IO Bool := do
  let mut ok := true
  let rawValue := String.singleton (Char.ofNat 0xE9)
  match Http.Header.of? "Content-Type" "text/plain",
      Http.Header.of? "Connection" "close",
      Http.Header.of? "X-Custom" "café",
      Http.Header.of? "X-Raw" rawValue with
  | .ok hct, .ok hconn, .ok hcustom, .ok hraw =>
    let block := encodeResponseHead ({ code := 200 } : Http.Status) #[hct, hconn, hcustom, hraw]
    let expectedFields : Array HeaderField := #[
      field ":status" "200",
      field "content-type" "text/plain",
      fieldRaw "x-custom" (hexOf [0x63, 0x61, 0x66, 0xE9]),
      fieldRaw "x-raw" (hexOf [0xE9])]
    let expected := (encodeHeaderList expectedFields DynamicTable.empty
      .withoutIndexing false).1
    ok := (← checkBytes "encodeResponseHead lowercases names, omits connection fields, and keeps octet values"
      block expected) && ok
  | _, _, _, _ =>
    ok := (← fail "encodeResponseHead lowercases names, omits connection fields, and keeps octet values"
      "the test headers did not construct") && ok
  pure ok

/-! ## Stream response head and trailers parsing -/

def checkStreamResponseParsing : IO Bool := do
  let mut ok := true
  let rawStatus := hexOf [0x80]
  ok := (← checkError "a status value outside three decimal digits is refused"
    (parseHead #[field ":status" "20a"])
    (ProtocolError.invalidStatus "20a")) && ok
  ok := (← checkError "a status value with an obs-text octet is refused with its carrier"
    (parseHead #[fieldRaw ":status" rawStatus])
    (ProtocolError.invalidStatus (Http.H2.octetCarrier rawStatus))) && ok
  ok := (← checkError "a response pseudo field other than :status is refused"
    (parseHead #[field ":path" "/"])
    (ProtocolError.invalidPseudoField ":path")) && ok
  ok := (← checkError "a pseudo field after a regular response field is refused"
    (parseHead #[field "content-type" "text/plain", field ":status" "200"])
    (ProtocolError.invalidPseudoField ":status")) && ok
  ok := (← checkError "a response head without :status is refused"
    (parseHead #[field "content-type" "text/plain"])
    ProtocolError.missingStatus) && ok
  ok := (← checkError "an invalid response header field is refused"
    (parseHead #[field ":status" "200", fieldRaw "x-bad" (hexOf [0x7F])])
    (ProtocolError.invalidHeader (.controlInValue "x-bad"))) && ok
  ok := (← checkTrue "a response head keeps its status and regular fields"
    (match parseHead #[field ":status" "200",
        fieldRaw "x-raw" (hexOf [0x80, 0xFF])] with
     | .ok (status, headers) =>
       status == ({ code := 200 } : Http.Status) && headers.size == 1
         && (match headers[0]? with
             | some h => h.name == "x-raw"
               && h.value == Http.H2.octetCarrier (hexOf [0x80, 0xFF])
             | none => false)
     | .error _ => false)) && ok
  ok := (← checkTrue "response trailers accept regular fields"
    (match parseTrailers #[field "x-trailer" "v"] with
     | .ok trailers =>
       trailers.size == 1 && (match trailers[0]? with
         | some h => h.name == "x-trailer" && h.value == "v"
         | none => false)
     | .error _ => false)) && ok
  ok := (← checkError "response trailers refuse a pseudo field"
    (parseTrailers #[field ":path" "/"])
    (ProtocolError.invalidPseudoField ":path")) && ok
  pure ok

end H2Check

open H2Check

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkIntegers) && allOk
  allOk := (← checkIntegerEdges) && allOk
  allOk := (← checkStaticLookup) && allOk
  allOk := (← checkRepresentations) && allOk
  allOk := (← checkC3) && allOk
  allOk := (← checkC4) && allOk
  allOk := (← checkC5) && allOk
  allOk := (← checkC6) && allOk
  allOk := (← checkHuffmanEdges) && allOk
  allOk := (← checkHuffmanByteParity) && allOk
  allOk := (← checkHpackMalformed) && allOk
  allOk := (← checkFrameHeader) && allOk
  allOk := (← checkPadding) && allOk
  allOk := (← checkWireTypeAliases) && allOk
  allOk := (← checkFrameLimits) && allOk
  allOk := (← checkFrameEdges) && allOk
  allOk := (← checkSettings) && allOk
  allOk := (← checkOctetCarrier) && allOk
  allOk := (← checkRequestHead) && allOk
  allOk := (← checkRequestTarget) && allOk
  allOk := (← checkRequestFields) && allOk
  allOk := (← checkResponseHeadEncoding) && allOk
  allOk := (← checkStreamResponseParsing) && allOk
  if allOk then
    IO.println "http/2 codec check: all assertions passed"
  else
    throw (IO.userError "http/2 codec check: at least one assertion failed")

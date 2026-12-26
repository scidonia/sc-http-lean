/-
  Contract: the pure QPACK static/literal encoder+decoder over in-memory `ByteArray` values.

  Actor: an HTTP/3 peer and encoder emitting and consuming RFC 9204 static/literal field
  sections, strings, prefixed integers and decoder-stream instructions.

  Boundary: the public `Http.H3.Qpack` entries (`Static`, `Huffman`, `Prefix`,
  `StringLiteral`, `Encoder` and `Decoder.decodeFieldSection` for non-blocked static/literal
  sections), invoked as pure functions over `ByteArray` values. No socket, clock, external
  process, or public network is used.

  Given: in-memory wire bytes and values at the RFC 9204 Appendix A / Appendix B.1 and
  RFC 7541 coding boundaries, each refusal case paired with a valid control exercising the
  same codec entry.

  Outcome: every static entry, exact prefixed-integer and string-literal bytes, the Appendix
  B.1 field section and its re-encoding, the static/literal field-section forms and refusals,
  the decoder-stream instruction decode and encoder-stream encode helpers with their typed
  errors and HTTP/3 error codes. Every assertion prints `PASS <label>` or `FAIL <label>`:
  `detail`; the process exits nonzero when any assertion fails.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackContract.lean
-/
import Http.H3

set_option maxRecDepth 10000

open Http.H3
open Http.H3.Qpack

namespace QpackContract

/-! ## Values and reporting -/

def octets (values : List Nat) : ByteArray :=
  ByteArray.mk (Array.mk (values.map UInt8.ofNat))

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def hex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun b =>
    let n := b.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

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

def checkSomeNat (label : String) (actual : Option Nat) (expected : Nat) : IO Bool :=
  match actual with
  | some n => if n == expected then pass label else fail label s!"expected {expected}, got {n}"
  | none => fail label s!"expected {expected}, got none"

def checkNoneNat (label : String) (actual : Option Nat) : IO Bool :=
  match actual with
  | none => pass label
  | some n => fail label s!"expected none, got {n}"

def checkEntry? (label : String) (actual : Option Static.Entry)
    (expectedName expectedValue : String) : IO Bool :=
  match actual with
  | some entry =>
    if entry.name == expectedName.toUTF8 && entry.value == expectedValue.toUTF8 then pass label
    else fail label
      s!"expected ({expectedName}, {expectedValue}), got ({hex entry.name}, {hex entry.value})"
  | none => fail label s!"expected ({expectedName}, {expectedValue}), got none"

def checkNoEntry (label : String) (actual : Option Static.Entry) : IO Bool :=
  match actual with
  | none => pass label
  | some entry => fail label s!"expected none, got {reprStr entry}"

def checkField? (label : String) (actual : Option Field)
    (expectedName expectedValue : String) : IO Bool :=
  match actual with
  | some field =>
    if field.name == expectedName.toUTF8 && field.value == expectedValue.toUTF8 then pass label
    else fail label
      s!"expected ({expectedName}, {expectedValue}), got ({hex field.name}, {hex field.value})"
  | none => fail label s!"expected ({expectedName}, {expectedValue}), got none"

def checkNoField (label : String) (actual : Option Field) : IO Bool :=
  match actual with
  | none => pass label
  | some field => fail label s!"expected none, got {reprStr field}"

def checkErr {ε α : Type} [BEq ε] [ToString ε] (label : String) (actual : Except ε α)
    (expected : ε) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected then pass label
    else fail label s!"expected {expected}, got {e}"
  | .ok _ => fail label s!"expected {expected}, got success"

def checkCode (label : String) (actual expected : Http.H3.Error.Code) : IO Bool :=
  if actual == expected then pass label
  else fail label s!"expected {reprStr expected}, got {reprStr actual}"

/-! ## Independent RFC 9204 Appendix A static table -/

def expectedStatic : List (String × String) := [
  (":authority", ""),
  (":path", "/"),
  ("age", "0"),
  ("content-disposition", ""),
  ("content-length", "0"),
  ("cookie", ""),
  ("date", ""),
  ("etag", ""),
  ("if-modified-since", ""),
  ("if-none-match", ""),
  ("last-modified", ""),
  ("link", ""),
  ("location", ""),
  ("referer", ""),
  ("set-cookie", ""),
  (":method", "CONNECT"),
  (":method", "DELETE"),
  (":method", "GET"),
  (":method", "HEAD"),
  (":method", "OPTIONS"),
  (":method", "POST"),
  (":method", "PUT"),
  (":scheme", "http"),
  (":scheme", "https"),
  (":status", "103"),
  (":status", "200"),
  (":status", "304"),
  (":status", "404"),
  (":status", "503"),
  ("accept", "*/*"),
  ("accept", "application/dns-message"),
  ("accept-encoding", "gzip, deflate, br"),
  ("accept-ranges", "bytes"),
  ("access-control-allow-headers", "cache-control"),
  ("access-control-allow-headers", "content-type"),
  ("access-control-allow-origin", "*"),
  ("cache-control", "max-age=0"),
  ("cache-control", "max-age=2592000"),
  ("cache-control", "max-age=604800"),
  ("cache-control", "no-cache"),
  ("cache-control", "no-store"),
  ("cache-control", "public, max-age=31536000"),
  ("content-encoding", "br"),
  ("content-encoding", "gzip"),
  ("content-type", "application/dns-message"),
  ("content-type", "application/javascript"),
  ("content-type", "application/json"),
  ("content-type", "application/x-www-form-urlencoded"),
  ("content-type", "image/gif"),
  ("content-type", "image/jpeg"),
  ("content-type", "image/png"),
  ("content-type", "text/css"),
  ("content-type", "text/html; charset=utf-8"),
  ("content-type", "text/plain"),
  ("content-type", "text/plain;charset=utf-8"),
  ("range", "bytes=0-"),
  ("strict-transport-security", "max-age=31536000"),
  ("strict-transport-security", "max-age=31536000; includesubdomains"),
  ("strict-transport-security", "max-age=31536000; includesubdomains; preload"),
  ("vary", "accept-encoding"),
  ("vary", "origin"),
  ("x-content-type-options", "nosniff"),
  ("x-xss-protection", "1; mode=block"),
  (":status", "100"),
  (":status", "204"),
  (":status", "206"),
  (":status", "302"),
  (":status", "400"),
  (":status", "403"),
  (":status", "421"),
  (":status", "425"),
  (":status", "500"),
  ("accept-language", ""),
  ("access-control-allow-credentials", "FALSE"),
  ("access-control-allow-credentials", "TRUE"),
  ("access-control-allow-headers", "*"),
  ("access-control-allow-methods", "get"),
  ("access-control-allow-methods", "get, post, options"),
  ("access-control-allow-methods", "options"),
  ("access-control-expose-headers", "content-length"),
  ("access-control-request-headers", "content-type"),
  ("access-control-request-method", "get"),
  ("access-control-request-method", "post"),
  ("alt-svc", "clear"),
  ("authorization", ""),
  ("content-security-policy", "script-src 'none'; object-src 'none'; base-uri 'none'"),
  ("early-data", "1"),
  ("expect-ct", ""),
  ("forwarded", ""),
  ("if-range", ""),
  ("origin", ""),
  ("purpose", "prefetch"),
  ("server", ""),
  ("timing-allow-origin", "*"),
  ("upgrade-insecure-requests", "1"),
  ("user-agent", ""),
  ("x-forwarded-for", ""),
  ("x-frame-options", "deny"),
  ("x-frame-options", "sameorigin")
]

def checkStaticGroup : IO Bool := do
  let mut ok := true
  let expected := expectedStatic.toArray
  ok := (← checkNat "independent Appendix A list has 99 entries" expected.size 99) && ok
  ok := (← checkNat "Static.size is 99" Static.size 99) && ok
  ok := (← checkNat "Static.table has 99 entries" Static.table.size 99) && ok
  let count := min Static.table.size expected.size
  for i in [:count] do
    let entry := Static.table[i]!
    let (name, value) := expected[i]!
    ok := (← checkEntry? s!"static entry {i} is {name}: {value}" (some entry) name value) && ok
  -- Zero-based wire lookup and one-based ordinal lookup boundaries.
  ok := (← checkEntry? "lookup? wire index 0 is :authority"
    (Static.lookup? 0) ":authority" "") && ok
  ok := (← checkEntry? "lookup? wire index 98 is x-frame-options: sameorigin"
    (Static.lookup? 98) "x-frame-options" "sameorigin") && ok
  ok := (← checkNoEntry "lookup? wire index 99 names nothing" (Static.lookup? 99)) && ok
  ok := (← checkField? "field? wire index 0 is :authority"
    (Static.field? 0) ":authority" "") && ok
  ok := (← checkField? "field? wire index 98 is x-frame-options: sameorigin"
    (Static.field? 98) "x-frame-options" "sameorigin") && ok
  ok := (← checkNoField "field? wire index 99 names nothing" (Static.field? 99)) && ok
  ok := (← checkEntry? "get? ordinal 1 is :authority"
    (Static.get? 1) ":authority" "") && ok
  ok := (← checkEntry? "get? ordinal 99 is x-frame-options: sameorigin"
    (Static.get? 99) "x-frame-options" "sameorigin") && ok
  ok := (← checkNoEntry "get? ordinal 0 names nothing" (Static.get? 0)) && ok
  ok := (← checkNoEntry "get? ordinal 100 names nothing" (Static.get? 100)) && ok
  -- First-name and exact-match searches return the lowest wire index.
  ok := (← checkSomeNat "findName? :method returns lowest wire index 15"
    (Static.findName? ":method".toUTF8) 15) && ok
  ok := (← checkSomeNat "findName? :status returns lowest wire index 24"
    (Static.findName? ":status".toUTF8) 24) && ok
  ok := (← checkSomeNat "findName? accept returns lowest wire index 29"
    (Static.findName? "accept".toUTF8) 29) && ok
  ok := (← checkSomeNat "findName? cache-control returns lowest wire index 36"
    (Static.findName? "cache-control".toUTF8) 36) && ok
  ok := (← checkSomeNat "findName? cookie returns wire index 5 with empty value"
    (Static.findName? "cookie".toUTF8) 5) && ok
  ok := (← checkSomeNat "findName? x-frame-options returns lowest wire index 97"
    (Static.findName? "x-frame-options".toUTF8) 97) && ok
  ok := (← checkNoneNat "findName? absent name returns none"
    (Static.findName? "x-absent".toUTF8)) && ok
  ok := (← checkSomeNat "findExact? :method GET returns wire index 17"
    (Static.findExact? ":method".toUTF8 "GET".toUTF8) 17) && ok
  ok := (← checkSomeNat "findExact? accept application/dns-message returns wire index 30"
    (Static.findExact? "accept".toUTF8 "application/dns-message".toUTF8) 30) && ok
  ok := (← checkSomeNat "findExact? :status 103 returns wire index 24"
    (Static.findExact? ":status".toUTF8 "103".toUTF8) 24) && ok
  ok := (← checkSomeNat "findExact? x-frame-options sameorigin returns wire index 98"
    (Static.findExact? "x-frame-options".toUTF8 "sameorigin".toUTF8) 98) && ok
  ok := (← checkNoneNat "findExact? :method PATCH absent returns none"
    (Static.findExact? ":method".toUTF8 "PATCH".toUTF8)) && ok
  ok := (← checkNoneNat "findExact? :authority nonempty absent returns none"
    (Static.findExact? ":authority".toUTF8 "example.com".toUTF8)) && ok
  pure ok

/-! ## Prefixed integers -/

def prefixMax : Nat := 4611686018427387903

-- (prefixBits, boundary label, value, exact canonical bytes with a zero marker byte)
def prefixCases : List (Nat × String × Nat × List Nat) := [
  (1, "zero", 0, [0x00]),
  (1, "mask-1", 0, [0x00]),
  (1, "mask", 1, [0x01, 0x00]),
  (1, "1337", 1337, [0x01, 0xb8, 0x0a]),
  (1, "max", 4611686018427387903, [0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (2, "zero", 0, [0x00]),
  (2, "mask-1", 2, [0x02]),
  (2, "mask", 3, [0x03, 0x00]),
  (2, "1337", 1337, [0x03, 0xb6, 0x0a]),
  (2, "max", 4611686018427387903, [0x03, 0xfc, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (3, "zero", 0, [0x00]),
  (3, "mask-1", 6, [0x06]),
  (3, "mask", 7, [0x07, 0x00]),
  (3, "1337", 1337, [0x07, 0xb2, 0x0a]),
  (3, "max", 4611686018427387903, [0x07, 0xf8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (4, "zero", 0, [0x00]),
  (4, "mask-1", 14, [0x0e]),
  (4, "mask", 15, [0x0f, 0x00]),
  (4, "1337", 1337, [0x0f, 0xaa, 0x0a]),
  (4, "max", 4611686018427387903, [0x0f, 0xf0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (5, "zero", 0, [0x00]),
  (5, "mask-1", 30, [0x1e]),
  (5, "mask", 31, [0x1f, 0x00]),
  (5, "1337", 1337, [0x1f, 0x9a, 0x0a]),
  (5, "max", 4611686018427387903, [0x1f, 0xe0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (6, "zero", 0, [0x00]),
  (6, "mask-1", 62, [0x3e]),
  (6, "mask", 63, [0x3f, 0x00]),
  (6, "1337", 1337, [0x3f, 0xfa, 0x09]),
  (6, "max", 4611686018427387903, [0x3f, 0xc0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (7, "zero", 0, [0x00]),
  (7, "mask-1", 126, [0x7e]),
  (7, "mask", 127, [0x7f, 0x00]),
  (7, "1337", 1337, [0x7f, 0xba, 0x09]),
  (7, "max", 4611686018427387903, [0x7f, 0x80, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]),
  (8, "zero", 0, [0x00]),
  (8, "mask-1", 254, [0xfe]),
  (8, "mask", 255, [0xff, 0x00]),
  (8, "1337", 1337, [0xff, 0xba, 0x08]),
  (8, "max", 4611686018427387903, [0xff, 0x80, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f])
]

def checkPrefixDecodeAt (label : String) (bytes : ByteArray) (offset prefixBits
    expectedValue expectedNext : Nat) : IO Bool :=
  match Prefix.decode bytes offset prefixBits with
  | .ok (value, next) =>
    if value == expectedValue && next == expectedNext then pass label
    else fail label s!"expected ({expectedValue}, {expectedNext}), got ({value}, {next})"
  | .error e => fail label s!"expected ({expectedValue}, {expectedNext}), got error {e}"

def checkPrefixEncode (label : String) (prefixByte : UInt8) (prefixBits value : Nat)
    (expected : ByteArray) : IO Bool :=
  match Prefix.encode prefixByte prefixBits value with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected [{hex expected}], got error {e}"

def checkPrefixGroup : IO Bool := do
  let mut ok := true
  ok := (← checkNat "Prefix.maxValue is 2^62 - 1" Prefix.maxValue prefixMax) && ok
  for (bits, boundary, value, bytes) in prefixCases do
    let encoded := octets bytes
    ok := (← checkPrefixEncode
      s!"Prefix {bits}-bit {boundary} value {value} encodes to exact bytes"
      (0x00 : UInt8) bits value encoded) && ok
    ok := (← checkPrefixDecodeAt
      s!"Prefix {bits}-bit {boundary} value {value} decodes to exact value and offset"
      encoded 0 bits value bytes.length) && ok
    ok := (← checkPrefixDecodeAt
      s!"Prefix {bits}-bit {boundary} value {value} decodes at a nonzero offset"
      (octets [0xaa, 0xbb] ++ encoded) 2 bits value (bytes.length + 2)) && ok
  -- Marker bits above the prefix and encodeAppend.
  ok := (← checkPrefixEncode "Prefix ack stream 4 encodes to 84"
    (0x80 : UInt8) 7 4 (octets [0x84])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes 84 with 7-bit prefix to stream 4"
    (octets [0x84]) 0 7 4 1) && ok
  ok := (← checkPrefixEncode "Prefix cancellation stream 8 encodes to 48"
    (0x40 : UInt8) 6 8 (octets [0x48])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes 48 with 6-bit prefix to stream 8"
    (octets [0x48]) 0 6 8 1) && ok
  ok := (← checkPrefixEncode "Prefix insert count increment 1 encodes to 01"
    (0x00 : UInt8) 6 1 (octets [0x01])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes 01 with 6-bit prefix to increment 1"
    (octets [0x01]) 0 6 1 1) && ok
  ok := (← checkPrefixEncode "Prefix set capacity 220 encodes to 3fbd01"
    (0x20 : UInt8) 5 220 (octets [0x3f, 0xbd, 0x01])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes 3fbd01 with 5-bit prefix to capacity 220"
    (octets [0x3f, 0xbd, 0x01]) 0 5 220 3) && ok
  ok := (← checkPrefixEncode "Prefix insert without name ref marker 4a for name length 10"
    (0x40 : UInt8) 5 10 (octets [0x4a])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes 4a with 5-bit prefix to length 10"
    (octets [0x4a]) 0 5 10 1) && ok
  ok := (← checkPrefixEncode "Prefix insert with static name ref c0 index 0"
    (0xc0 : UInt8) 6 0 (octets [0xc0])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes c0 with 6-bit prefix to index 0"
    (octets [0xc0]) 0 6 0 1) && ok
  ok := (← checkPrefixEncode "Prefix duplicate relative 2 encodes to 02"
    (0x00 : UInt8) 5 2 (octets [0x02])) && ok
  ok := (← checkPrefixDecodeAt "Prefix decodes 02 with 5-bit prefix to index 2"
    (octets [0x02]) 0 5 2 1) && ok
  match Prefix.encodeAppend (octets [0xaa]) (0x20 : UInt8) 5 220 with
  | .ok bytes =>
    ok := (← checkBytes "Prefix.encodeAppend appends 3fbd01 after existing bytes"
      bytes (octets [0xaa, 0x3f, 0xbd, 0x01])) && ok
  | .error e =>
    ok := (← fail "Prefix.encodeAppend appends 3fbd01 after existing bytes" s!"error {e}") && ok
  -- Refusals paired with valid controls.
  ok := (← checkErr "Prefix.decode refuses incomplete continuation"
    (Prefix.decode (octets [0x1f]) 0 5) (Prefix.Error.incomplete)) && ok
  ok := (← checkPrefixDecodeAt "Prefix.decode accepts the completed continuation control"
    (octets [0x1f, 0x00]) 0 5 31 2) && ok
  ok := (← checkErr "Prefix.decode refuses an empty buffer"
    (Prefix.decode ByteArray.empty 0 5) (Prefix.Error.incomplete)) && ok
  ok := (← checkErr "Prefix.decode refuses prefix width 0"
    (Prefix.decode (octets [0x00]) 0 0) (Prefix.Error.invalidPrefix 0)) && ok
  ok := (← checkErr "Prefix.decode refuses prefix width 9"
    (Prefix.decode (octets [0x00]) 0 9) (Prefix.Error.invalidPrefix 9)) && ok
  ok := (← checkErr "Prefix.encode refuses prefix width 0"
    (Prefix.encode 0x00 0 5) (Prefix.Error.invalidPrefix 0)) && ok
  ok := (← checkErr "Prefix.encode refuses prefix width 9"
    (Prefix.encode 0x00 9 5) (Prefix.Error.invalidPrefix 9)) && ok
  ok := (← checkPrefixEncode "Prefix.encode accepts a valid width control"
    (0x00 : UInt8) 5 30 (octets [0x1e])) && ok
  ok := (← checkErr "Prefix.encode refuses a value above 2^62 - 1"
    (Prefix.encode 0x00 5 (prefixMax + 1)) (Prefix.Error.overflow)) && ok
  ok := (← checkPrefixEncode "Prefix.encode accepts the 2^62 - 1 control"
    (0x00 : UInt8) 5 prefixMax
    (octets [0x1f, 0xe0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f])) && ok
  ok := (← checkErr "Prefix.decode refuses overflow in a continuation run"
    (Prefix.decode (octets (0xff :: List.replicate 10 0xff)) 0 8) (Prefix.Error.overflow)) && ok
  ok := (← checkPrefixDecodeAt "Prefix.decode accepts the maximum-value control"
    (octets [0xff, 0x80, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x3f]) 0 8 prefixMax 10) && ok
  pure ok

/-! ## Huffman wrapper and string literals -/

def huffmanWWW : ByteArray :=
  octets [0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff]

def checkStringDecodeAt (label : String) (bytes : ByteArray) (offset : Nat)
    (huffmanMask : UInt8) (prefixBits maxOutputSize : Nat)
    (expected : ByteArray) (expectedNext : Nat) : IO Bool :=
  match StringLiteral.decode bytes offset huffmanMask prefixBits maxOutputSize with
  | .ok (data, next) =>
    if data == expected && next == expectedNext then pass label
    else fail label
      s!"expected ({hex expected}, {expectedNext}), got ({hex data}, {next})"
  | .error e => fail label s!"expected ({hex expected}, {expectedNext}), got error {e}"

def checkStringEncode (label : String) (marker huffmanMask : UInt8) (prefixBits : Nat)
    (data : ByteArray) (huffman : Bool) (expected : ByteArray) : IO Bool :=
  match StringLiteral.encode marker huffmanMask prefixBits data huffman with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected [{hex expected}], got error {e}"

def checkStringErr (label : String) (bytes : ByteArray) (offset : Nat) (huffmanMask : UInt8)
    (prefixBits maxOutputSize : Nat) (expected : StringLiteral.Error) : IO Bool :=
  match StringLiteral.decode bytes offset huffmanMask prefixBits maxOutputSize with
  | .error e =>
    if e == expected then pass label else fail label s!"expected {expected}, got {e}"
  | .ok (data, next) =>
    fail label s!"expected error {expected}, got ({hex data}, {next})"

def checkHuffmanStringGroup : IO Bool := do
  let mut ok := true
  let www := "www.example.com".toUTF8
  -- RFC 7541 C.4.1 known vector.
  ok := (← checkBytes "Huffman.encode www.example.com matches RFC 7541 C.4.1 bytes"
    (Huffman.encode www) huffmanWWW) && ok
  match Huffman.decode huffmanWWW 15 with
  | .ok decoded =>
    ok := (← checkBytes "Huffman.decode recovers www.example.com within its bound"
      decoded www) && ok
  | .error e =>
    ok := (← fail "Huffman.decode recovers www.example.com within its bound" s!"error {e}") && ok
  let slice := Http.H2.Codec.Bytes.Slice.ofByteArray huffmanWWW
  match Huffman.decodeSlice slice 15 with
  | .ok decoded =>
    ok := (← checkBytes "Huffman.decodeSlice recovers www.example.com"
      decoded www) && ok
  | .error e =>
    ok := (← fail "Huffman.decodeSlice recovers www.example.com" s!"error {e}") && ok
  ok := (← checkErr "Huffman.decode refuses output beyond the bound"
    (Huffman.decode huffmanWWW 14) Huffman.Error.outputLimitExceeded) && ok
  ok := (← checkBytes "Huffman.decode of the empty input is empty"
    (match Huffman.decode ByteArray.empty 0 with | .ok b => b | .error _ => octets [0xff])
    ByteArray.empty) && ok
  ok := (← checkErr "Huffman.decode refuses invalid trailing padding"
    (Huffman.decode (octets [0x00]) 8) Huffman.Error.invalidPadding) && ok
  ok := (← checkErr "Huffman.decode refuses an EOS symbol"
    (Huffman.decode (octets [0xff, 0xff, 0xff, 0xff]) 8) Huffman.Error.eos) && ok
  ok := (← checkCode "Huffman.Error.h3Code maps to QPACK_DECOMPRESSION_FAILED"
    (Huffman.Error.h3Code Huffman.Error.invalidPadding)
    Http.H3.Error.Code.qpackDecompressionFailed) && ok

  -- String literals: raw and Huffman, marker bits, H bit, 5/6/7/8-bit length prefixes.
  let rawShort := "abcdefghij".toUTF8
  -- 5-bit prefix raw: 0x40 | 10 = 0x4a.
  ok := (← checkStringEncode "StringLiteral 5-bit raw encodes exact bytes"
    (0x40 : UInt8) (0x20 : UInt8) 5 rawShort false
    (octets [0x4a] ++ rawShort)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 5-bit raw decodes exact bytes and offset"
    (octets [0x4a] ++ rawShort) 0 (0x20 : UInt8) 5 10 rawShort 11) && ok
  -- 5-bit prefix Huffman: 0x40 | 0x20 | 12 = 0x6c.
  ok := (← checkStringEncode "StringLiteral 5-bit Huffman encodes exact bytes"
    (0x40 : UInt8) (0x20 : UInt8) 5 www true
    (octets [0x6c] ++ huffmanWWW)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 5-bit Huffman decodes exact bytes and offset"
    (octets [0x6c] ++ huffmanWWW) 0 (0x20 : UInt8) 5 15 www 13) && ok
  -- 6-bit prefix raw and Huffman.
  ok := (← checkStringEncode "StringLiteral 6-bit raw encodes exact bytes"
    (0x00 : UInt8) (0x80 : UInt8) 6 rawShort false
    (octets [0x0a] ++ rawShort)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 6-bit raw decodes exact bytes and offset"
    (octets [0x0a] ++ rawShort) 0 (0x80 : UInt8) 6 10 rawShort 11) && ok
  ok := (← checkStringEncode "StringLiteral 6-bit Huffman encodes exact bytes"
    (0x00 : UInt8) (0x80 : UInt8) 6 www true
    (octets [0x8c] ++ huffmanWWW)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 6-bit Huffman decodes exact bytes and offset"
    (octets [0x8c] ++ huffmanWWW) 0 (0x80 : UInt8) 6 15 www 13) && ok
  -- 7-bit prefix raw and Huffman.
  ok := (← checkStringEncode "StringLiteral 7-bit raw encodes exact bytes"
    (0x00 : UInt8) (0x80 : UInt8) 7 rawShort false
    (octets [0x0a] ++ rawShort)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 7-bit raw decodes exact bytes and offset"
    (octets [0x0a] ++ rawShort) 0 (0x80 : UInt8) 7 10 rawShort 11) && ok
  ok := (← checkStringEncode "StringLiteral 7-bit Huffman encodes exact bytes"
    (0x00 : UInt8) (0x80 : UInt8) 7 www true
    (octets [0x8c] ++ huffmanWWW)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 7-bit Huffman decodes exact bytes and offset"
    (octets [0x8c] ++ huffmanWWW) 0 (0x80 : UInt8) 7 15 www 13) && ok
  -- 8-bit prefix raw (no H bit in the octet).
  ok := (← checkStringEncode "StringLiteral 8-bit raw encodes exact bytes"
    (0x00 : UInt8) (0x00 : UInt8) 8 rawShort false
    (octets [0x0a] ++ rawShort)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 8-bit raw decodes exact bytes and offset"
    (octets [0x0a] ++ rawShort) 0 (0x00 : UInt8) 8 10 rawShort 11) && ok
  -- Prefix continuation at each width.
  let rep (n : Nat) : ByteArray := ByteArray.mk (Array.mk (List.replicate n (0x61 : UInt8)))
  let d32 := rep 32
  ok := (← checkStringEncode "StringLiteral 5-bit continuation length 32 exact bytes"
    (0x40 : UInt8) (0x20 : UInt8) 5 d32 false
    (octets [0x5f, 0x01] ++ d32)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 5-bit continuation decodes length 32"
    (octets [0x5f, 0x01] ++ d32) 0 (0x20 : UInt8) 5 32 d32 34) && ok
  let d64 := rep 64
  ok := (← checkStringEncode "StringLiteral 6-bit continuation length 64 exact bytes"
    (0x00 : UInt8) (0x80 : UInt8) 6 d64 false
    (octets [0x3f, 0x01] ++ d64)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 6-bit continuation decodes length 64"
    (octets [0x3f, 0x01] ++ d64) 0 (0x80 : UInt8) 6 64 d64 66) && ok
  let d128 := rep 128
  ok := (← checkStringEncode "StringLiteral 7-bit continuation length 128 exact bytes"
    (0x00 : UInt8) (0x80 : UInt8) 7 d128 false
    (octets [0x7f, 0x01] ++ d128)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 7-bit continuation decodes length 128"
    (octets [0x7f, 0x01] ++ d128) 0 (0x80 : UInt8) 7 128 d128 130) && ok
  let d256 := rep 256
  ok := (← checkStringEncode "StringLiteral 8-bit continuation length 256 exact bytes"
    (0x00 : UInt8) (0x00 : UInt8) 8 d256 false
    (octets [0xff, 0x01] ++ d256)) && ok
  ok := (← checkStringDecodeAt "StringLiteral 8-bit continuation decodes length 256"
    (octets [0xff, 0x01] ++ d256) 0 (0x00 : UInt8) 8 256 d256 258) && ok
  -- Decode at nonzero offset.
  ok := (← checkStringDecodeAt "StringLiteral decodes at a nonzero offset"
    (octets [0xaa, 0x4a] ++ rawShort) 1 (0x20 : UInt8) 5 10 rawShort 12) && ok
  -- Truncation, prefix overflow, output bound, Huffman padding/EOS refusals + controls.
  ok := (← checkStringErr "StringLiteral refuses truncated payload"
    (octets [0x05, 0x61]) 0 (0x00 : UInt8) 7 10 StringLiteral.Error.incomplete) && ok
  ok := (← checkStringDecodeAt "StringLiteral accepts the complete payload control"
    (octets [0x05, 0x61, 0x62, 0x63, 0x64, 0x65]) 0 (0x00 : UInt8) 7 5
    "abcde".toUTF8 6) && ok
  ok := (← checkStringErr "StringLiteral refuses an empty input"
    ByteArray.empty 0 (0x00 : UInt8) 7 10 StringLiteral.Error.incomplete) && ok
  ok := (← checkStringErr "StringLiteral refuses a truncated length continuation"
    (octets [0x7f]) 0 (0x00 : UInt8) 7 10 StringLiteral.Error.incomplete) && ok
  ok := (← checkStringErr "StringLiteral refuses length prefix overflow"
    (octets (0x7f :: List.replicate 10 0xff)) 0 (0x00 : UInt8) 7 10
    (StringLiteral.Error.prefix Prefix.Error.overflow)) && ok
  ok := (← checkStringErr "StringLiteral refuses an invalid length prefix width"
    (octets [0x00]) 0 (0x00 : UInt8) 0 10
    (StringLiteral.Error.prefix (Prefix.Error.invalidPrefix 0))) && ok
  ok := (← checkStringErr "StringLiteral refuses declared length above the output bound"
    (octets [0x06] ++ "abcdef".toUTF8) 0 (0x00 : UInt8) 7 5
    (StringLiteral.Error.outputLimitExceeded 5)) && ok
  ok := (← checkStringDecodeAt "StringLiteral accepts at the exact output bound"
    (octets [0x06] ++ "abcdef".toUTF8) 0 (0x00 : UInt8) 7 6 "abcdef".toUTF8 7) && ok
  ok := (← checkStringErr "StringLiteral refuses Huffman output above the bound"
    (octets [0x8c] ++ huffmanWWW) 0 (0x80 : UInt8) 7 14
    (StringLiteral.Error.outputLimitExceeded 14)) && ok
  ok := (← checkStringDecodeAt "StringLiteral accepts Huffman output at the bound"
    (octets [0x8c] ++ huffmanWWW) 0 (0x80 : UInt8) 7 15 www 13) && ok
  ok := (← checkStringErr "StringLiteral refuses Huffman invalid padding"
    (octets [0x81, 0x00]) 0 (0x80 : UInt8) 7 10
    (StringLiteral.Error.huffman Huffman.Error.invalidPadding)) && ok
  ok := (← checkStringDecodeAt "StringLiteral accepts a valid Huffman control"
    (octets [0x8c] ++ huffmanWWW) 0 (0x80 : UInt8) 7 15 www 13) && ok
  ok := (← checkStringErr "StringLiteral refuses a Huffman EOS symbol"
    (octets [0x84, 0xff, 0xff, 0xff, 0xff]) 0 (0x80 : UInt8) 7 10
    (StringLiteral.Error.huffman Huffman.Error.eos)) && ok
  ok := (← checkStringEncode "StringLiteral encodes empty raw data with 7-bit prefix"
    (0x00 : UInt8) (0x80 : UInt8) 7 ByteArray.empty false (octets [0x00])) && ok
  ok := (← checkErr "StringLiteral.encode refuses an invalid prefix width"
    (StringLiteral.encode 0x00 0x80 0 ByteArray.empty false)
    (StringLiteral.Error.prefix (Prefix.Error.invalidPrefix 0))) && ok
  pure ok

/-! ## Field sections (static/literal) -/

def b1Section : ByteArray :=
  octets [0x00, 0x00, 0x51, 0x0b, 0x2f, 0x69, 0x6e, 0x64, 0x65, 0x78, 0x2e, 0x68, 0x74, 0x6d, 0x6c]

def checkEncodeSection (label : String) (fields : Array Field) (expected : ByteArray) :
    IO Bool :=
  match Encoder.encodeFieldSection fields with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected [{hex expected}], got error {e}"

def checkDecodeSectionErr (label : String) (state : Decoder.State) (streamId : Nat)
    (bytes : ByteArray) (expected : Decoder.Error) (expectedCode : Http.H3.Error.Code) :
    IO Bool :=
  match Decoder.decodeFieldSection state streamId bytes with
  | .error e =>
    if e == expected && Decoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Decoder.Error.h3Code e)}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got success"

def checkFieldSectionGroup : IO Bool := do
  let mut ok := true
  let fresh := Decoder.new 0 0 none
  let pathIndexHtml : Array Field := #[⟨":path".toUTF8, "/index.html".toUTF8⟩]
  -- Appendix B.1 decode.
  match Decoder.decodeFieldSection fresh 4 b1Section with
  | .ok result =>
    let fieldsOk := result.fields == pathIndexHtml
    let flagsOk := !result.blocked && result.requiredInsertCount == 0
    if fieldsOk && flagsOk then
      let _ ← pass "Appendix B.1 field section decodes to [(:path, /index.html)] required 0 unblocked"
      ok := true && ok
    else do
      let _ ← fail "Appendix B.1 field section decodes to [(:path, /index.html)] required 0 unblocked"
        s!"fields={reprStr result.fields} blocked={result.blocked} ric={result.requiredInsertCount}"
      ok := false
    let pending := Decoder.pendingDecoderInstructions result.state
    if pending.isEmpty then
      let _ ← pass "Appendix B.1 static field section emits no decoder-stream instruction"
      ok := true && ok
    else do
      let _ ← fail "Appendix B.1 static field section emits no decoder-stream instruction"
        s!"outgoing={reprStr pending}"
      ok := false
    match Decoder.pendingDecoderStream result.state with
    | .ok bytes =>
      if bytes.isEmpty then
        let _ ← pass "Appendix B.1 pending decoder-stream bytes are empty"
        ok := true && ok
      else do
        let _ ← fail "Appendix B.1 pending decoder-stream bytes are empty"
          s!"got [{hex bytes}]"
        ok := false
    | .error e =>
      let _ ← fail "Appendix B.1 pending decoder-stream bytes are empty" s!"error {e}"
      ok := false
  | .error e =>
    let _ ← fail "Appendix B.1 field section decodes to [(:path, /index.html)]" s!"error {e}"
    ok := false
  -- Appendix B.1 encode reproduces exact bytes with prefix 00 00.
  ok := (← checkEncodeSection "Encoder.encodeFieldSection reproduces Appendix B.1 bytes"
    pathIndexHtml b1Section) && ok
  match Encoder.encodeFieldSection pathIndexHtml with
  | .ok bytes =>
    let prefixOk := bytes.size >= 2 && bytes.get! 0 == 0x00 && bytes.get! 1 == 0x00
    ok := (← checkTrue "Appendix B.1 encoded prefix is Required Insert Count 0, Delta Base 0"
      prefixOk s!"got prefix [{hex (bytes.extract 0 (min 2 bytes.size))}]") && ok
  | .error e =>
    ok := (← fail "Appendix B.1 encoded prefix is Required Insert Count 0, Delta Base 0"
      s!"error {e}") && ok
  -- Exact T=1 static indexed form for :method GET (wire index 17, marker 0xc0).
  let getFields : Array Field := #[⟨":method".toUTF8, "GET".toUTF8⟩]
  let getBytes := octets [0x00, 0x00, 0xd1]
  ok := (← checkEncodeSection "Header field :method GET encodes as T=1 static indexed d1"
    getFields getBytes) && ok
  -- T=1 static literal-with-name-reference for :status with non-static value 418 (index 24,
  -- 4-bit prefix: 0x50 | 15 then continuation 9).
  let statusFields : Array Field := #[⟨":status".toUTF8, "418".toUTF8⟩]
  let statusBytes := octets [0x00, 0x00, 0x5f, 0x09, 0x03] ++ "418".toUTF8
  ok := (← checkEncodeSection "Header field :status 418 encodes as static name reference 5f 09"
    statusFields statusBytes) && ok
  -- Literal-with-literal-name for an absent name.
  let customFields : Array Field := #[⟨"x-custom".toUTF8, "value".toUTF8⟩]
  let customBytes :=
    octets [0x00, 0x00, 0x27, 0x01] ++ "x-custom".toUTF8 ++ octets [0x05] ++ "value".toUTF8
  ok := (← checkEncodeSection "Header field x-custom: value encodes as literal name 27 01"
    customFields customBytes) && ok
  -- Round-trip every representation through Decoder.decodeFieldSection with Decoder.new.
  let roundTrip (label : String) (fields : Array Field) : IO Bool :=
    match Encoder.encodeFieldSection fields with
    | .error e => fail label s!"encode error {e}"
    | .ok bytes =>
      match Decoder.decodeFieldSection fresh 1 bytes with
      | .error e => fail label s!"decode error {e}"
      | .ok result =>
        if result.fields == fields && !result.blocked && result.requiredInsertCount == 0
            && (Decoder.pendingDecoderInstructions result.state).isEmpty then
          pass label
        else fail label
          s!"fields={reprStr result.fields} blocked={result.blocked} ric={result.requiredInsertCount}"
  ok := (← roundTrip "Static indexed :method GET round-trips through Decoder.new"
    getFields) && ok
  ok := (← roundTrip "Static name reference :status 418 round-trips through Decoder.new"
    statusFields) && ok
  ok := (← roundTrip "Literal name x-custom: value round-trips through Decoder.new"
    customFields) && ok
  ok := (← roundTrip "Appendix B.1 field list round-trips through Decoder.new"
    pathIndexHtml) && ok
  let mixed : Array Field := #[
    ⟨":method".toUTF8, "GET".toUTF8⟩,
    ⟨":path".toUTF8, "/index.html".toUTF8⟩,
    ⟨"x-custom".toUTF8, "value".toUTF8⟩]
  ok := (← roundTrip "Mixed static indexed, static-name and literal-name fields round-trip"
    mixed) && ok
  -- Static/literal refusals paired with valid controls.
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses static index 99"
    fresh 1 (octets [0x00, 0x00, 0xff, 0x24])
    (.decompressionIndex 99) Http.H3.Error.Code.qpackDecompressionFailed) && ok
  match Decoder.decodeFieldSection fresh 1 (octets [0x00, 0x00, 0xff, 0x23]) with
  | .ok result =>
    let expected : Array Field := #[⟨"x-frame-options".toUTF8, "sameorigin".toUTF8⟩]
    ok := (← checkTrue "decodeFieldSection accepts static index 98 control"
      (result.fields == expected && !result.blocked)
      s!"fields={reprStr result.fields}") && ok
  | .error e =>
    ok := (← fail "decodeFieldSection accepts static index 98 control" s!"error {e}") && ok
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses a truncated section prefix"
    fresh 1 (octets [0x00])
    (.decompression "truncated field section prefix")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses a truncated prefix integer"
    fresh 1 (octets [0xff])
    (.decompression "truncated field section integer")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses a truncated field line"
    fresh 1 (octets [0x00, 0x00, 0x51])
    (.decompression "truncated field line string")
    Http.H3.Error.Code.qpackDecompressionFailed) && ok
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses an invalid encoded insert count"
    fresh 1 (octets [0x01, 0x00])
    (.decompressionInsertCount 1) Http.H3.Error.Code.qpackDecompressionFailed) && ok
  match Decoder.decodeFieldSection fresh 1 (octets [0x00, 0x00]) with
  | .ok result =>
    ok := (← checkTrue "decodeFieldSection accepts the zero-prefix control"
      (result.fields.isEmpty && !result.blocked && result.requiredInsertCount == 0)
      s!"fields={reprStr result.fields}") && ok
  | .error e =>
    ok := (← fail "decodeFieldSection accepts the zero-prefix control" s!"error {e}") && ok
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses an invalid Delta Base"
    fresh 1 (octets [0x00, 0x80])
    (.decompressionBase 0 0) Http.H3.Error.Code.qpackDecompressionFailed) && ok
  match Decoder.decodeFieldSection fresh 1 (octets [0x00, 0x00]) with
  | .ok _ => ok := (← pass "decodeFieldSection accepts the valid Delta Base control") && ok
  | .error e =>
    ok := (← fail "decodeFieldSection accepts the valid Delta Base control" s!"error {e}") && ok
  let limited := Decoder.new 0 0 (some 40)
  ok := (← checkDecodeSectionErr "decodeFieldSection refuses a section over maxFieldSectionSize"
    limited 1 b1Section
    (.fieldSectionTooLarge 48 40) Http.H3.Error.Code.h3ExcessiveLoad) && ok
  let exact := Decoder.new 0 0 (some 48)
  match Decoder.decodeFieldSection exact 1 b1Section with
  | .ok result =>
    ok := (← checkTrue "decodeFieldSection accepts a section at the exact maxFieldSectionSize"
      (result.fields == pathIndexHtml) s!"fields={reprStr result.fields}") && ok
  | .error e =>
    ok := (← fail "decodeFieldSection accepts a section at the exact maxFieldSectionSize"
      s!"error {e}") && ok
  pure ok

/-! ## Decoder-stream instructions and encoder-stream encode helpers -/

def checkDecodeInstr (label : String) (bytes : ByteArray) (offset : Nat)
    (expected : Encoder.DecoderInstruction) (expectedNext : Nat) : IO Bool :=
  match Encoder.decodeDecoderInstruction bytes offset with
  | .ok (instruction, next) =>
    if instruction == expected && next == expectedNext then pass label
    else fail label
      s!"expected ({reprStr expected}, {expectedNext}), got ({reprStr instruction}, {next})"
  | .error e => fail label s!"expected {reprStr expected}, got error {e}"

def checkDecodeInstrErr (label : String) (bytes : ByteArray) (offset : Nat)
    (expected : Encoder.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match Encoder.decodeDecoderInstruction bytes offset with
  | .error e =>
    if e == expected && Encoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Encoder.Error.h3Code e)}"
  | .ok _ => fail label s!"expected error {reprStr expected}, got success"

def checkEncodeHelper (label : String) (actual : Except Encoder.Error ByteArray)
    (expected : ByteArray) : IO Bool :=
  match actual with
  | .ok bytes => checkBytes label bytes expected
  | .error e => fail label s!"expected [{hex expected}], got error {e}"

def checkEncoderErr (label : String) (actual : Except Encoder.Error ByteArray)
    (expected : Encoder.Error) (expectedCode : Http.H3.Error.Code) : IO Bool :=
  match actual with
  | .error e =>
    if e == expected && Encoder.Error.h3Code e == expectedCode then pass label
    else fail label
      s!"expected {reprStr expected} -> {reprStr expectedCode}, got {reprStr e} -> {reprStr (Encoder.Error.h3Code e)}"
  | .ok bytes => fail label s!"expected error {reprStr expected}, got [{hex bytes}]"

def checkDecoderStreamGroup : IO Bool := do
  let mut ok := true
  let malformed := Encoder.Error.decoderStreamMalformed "truncated decoder stream instruction"
  -- Section Acknowledgment: 1 StreamID(7+).
  ok := (← checkDecodeInstr "decode Section Acknowledgment stream 0 from 80"
    (octets [0x80]) 0 (.sectionAcknowledgment 0) 1) && ok
  ok := (← checkDecodeInstr "decode Section Acknowledgment stream 4 from 84"
    (octets [0x84]) 0 (.sectionAcknowledgment 4) 1) && ok
  ok := (← checkDecodeInstr "decode Section Acknowledgment stream 127 from ff00"
    (octets [0xff, 0x00]) 0 (.sectionAcknowledgment 127) 2) && ok
  ok := (← checkDecodeInstr "decode Section Acknowledgment stream 128 from ff01"
    (octets [0xff, 0x01]) 0 (.sectionAcknowledgment 128) 2) && ok
  -- Stream Cancellation: 01 StreamID(6+).
  ok := (← checkDecodeInstr "decode Stream Cancellation stream 0 from 40"
    (octets [0x40]) 0 (.streamCancellation 0) 1) && ok
  ok := (← checkDecodeInstr "decode Stream Cancellation stream 8 from 48"
    (octets [0x48]) 0 (.streamCancellation 8) 1) && ok
  ok := (← checkDecodeInstr "decode Stream Cancellation stream 63 from 7f00"
    (octets [0x7f, 0x00]) 0 (.streamCancellation 63) 2) && ok
  ok := (← checkDecodeInstr "decode Stream Cancellation stream 64 from 7f01"
    (octets [0x7f, 0x01]) 0 (.streamCancellation 64) 2) && ok
  -- Insert Count Increment: 00 Increment(6+).
  ok := (← checkDecodeInstr "decode Insert Count Increment 1 from 01"
    (octets [0x01]) 0 (.insertCountIncrement 1) 1) && ok
  ok := (← checkDecodeInstr "decode Insert Count Increment 63 from 3f00"
    (octets [0x3f, 0x00]) 0 (.insertCountIncrement 63) 2) && ok
  ok := (← checkDecodeInstr "decode Insert Count Increment 64 from 3f01"
    (octets [0x3f, 0x01]) 0 (.insertCountIncrement 64) 2) && ok
  -- Offset and multi-instruction decoding.
  ok := (← checkDecodeInstr "decodeDecoderInstruction reads at a nonzero offset"
    (octets [0xaa, 0x84]) 1 (.sectionAcknowledgment 4) 2) && ok
  let streamBytes := octets [0x80, 0x84, 0x48, 0x01]
  match Encoder.decodeDecoderInstructions streamBytes 0 with
  | .ok instructions =>
    let expected : Array Encoder.DecoderInstruction := #[
      .sectionAcknowledgment 0, .sectionAcknowledgment 4,
      .streamCancellation 8, .insertCountIncrement 1]
    ok := (← checkTrue "decodeDecoderInstructions decodes a mixed instruction sequence"
      (instructions == expected) s!"got {reprStr instructions}") && ok
  | .error e =>
    ok := (← fail "decodeDecoderInstructions decodes a mixed instruction sequence"
      s!"error {e}") && ok
  match Encoder.decodeDecoderInstructions streamBytes 1 with
  | .ok instructions =>
    let expected : Array Encoder.DecoderInstruction := #[
      .sectionAcknowledgment 4, .streamCancellation 8, .insertCountIncrement 1]
    ok := (← checkTrue "decodeDecoderInstructions decodes from an offset"
      (instructions == expected) s!"got {reprStr instructions}") && ok
  | .error e =>
    ok := (← fail "decodeDecoderInstructions decodes from an offset" s!"error {e}") && ok
  match Encoder.decodeDecoderInstructions ByteArray.empty 0 with
  | .ok instructions =>
    ok := (← checkTrue "decodeDecoderInstructions of empty bytes is empty"
      instructions.isEmpty s!"got {reprStr instructions}") && ok
  | .error e =>
    ok := (← fail "decodeDecoderInstructions of empty bytes is empty" s!"error {e}") && ok
  -- Refusals: zero increment, truncation, overflow; each paired with a valid control.
  ok := (← checkDecodeInstrErr "decodeDecoderInstruction refuses a zero increment"
    (octets [0x00]) 0 (.decoderStreamZeroIncrement)
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeInstr "decodeDecoderInstruction accepts increment 1 control"
    (octets [0x01]) 0 (.insertCountIncrement 1) 1) && ok
  ok := (← checkDecodeInstrErr "decodeDecoderInstruction refuses an empty buffer"
    ByteArray.empty 0 malformed Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeInstrErr "decodeDecoderInstruction refuses a truncated Section Ack"
    (octets [0xff]) 0 malformed Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeInstrErr "decodeDecoderInstruction refuses a truncated Cancellation"
    (octets [0x7f]) 0 malformed Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeInstrErr "decodeDecoderInstruction refuses a truncated Increment"
    (octets [0x3f]) 0 malformed Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeInstr "decodeDecoderInstruction accepts the ff00 control"
    (octets [0xff, 0x00]) 0 (.sectionAcknowledgment 127) 2) && ok
  ok := (← checkDecodeInstrErr "decodeDecoderInstruction refuses integer overflow"
    (octets (0xff :: List.replicate 10 0xff)) 0
    (.decoderStreamOverflow "decoder stream integer exceeds 2^62 - 1")
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkDecodeInstr "decodeDecoderInstruction accepts the 127 control"
    (octets [0xff, 0x00]) 0 (.sectionAcknowledgment 127) 2) && ok
  match Encoder.decodeDecoderInstructions (octets [0x84, 0x00]) 0 with
  | .error e =>
    ok := (← checkTrue "decodeDecoderInstructions refuses a zero increment in a sequence"
      (e == .decoderStreamZeroIncrement)
      s!"got {reprStr e}") && ok
  | .ok instructions =>
    ok := (← fail "decodeDecoderInstructions refuses a zero increment in a sequence"
      s!"got success {reprStr instructions}") && ok
  -- Encoder.Error.h3Code mapping.
  ok := (← checkCode "Encoder.Error.h3Code decoderStreamMalformed is QPACK_DECODER_STREAM_ERROR"
    (Encoder.Error.h3Code (.decoderStreamMalformed "x"))
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkCode "Encoder.Error.h3Code decoderStreamOverflow is QPACK_DECODER_STREAM_ERROR"
    (Encoder.Error.h3Code (.decoderStreamOverflow "x"))
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkCode "Encoder.Error.h3Code decoderStreamZeroIncrement is QPACK_DECODER_STREAM_ERROR"
    (Encoder.Error.h3Code .decoderStreamZeroIncrement)
    Http.H3.Error.Code.qpackDecoderStreamError) && ok
  ok := (← checkCode "Encoder.Error.h3Code encoderStreamInstruction is QPACK_ENCODER_STREAM_ERROR"
    (Encoder.Error.h3Code (.encoderStreamInstruction "x"))
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkCode "Encoder.Error.h3Code fieldSectionOverflow is H3_EXCESSIVE_LOAD"
    (Encoder.Error.h3Code (.fieldSectionOverflow "x"))
    Http.H3.Error.Code.h3ExcessiveLoad) && ok
  -- Encoder-stream encode helpers exact §4.3 bytes.
  ok := (← checkEncodeHelper "encodeSetCapacity 220 is 3fbd01"
    (Encoder.encodeSetCapacity 220) (octets [0x3f, 0xbd, 0x01])) && ok
  ok := (← checkEncodeHelper "encodeSetCapacity 0 is 20"
    (Encoder.encodeSetCapacity 0) (octets [0x20])) && ok
  ok := (← checkEncodeHelper "encodeSetCapacity 100 is 3f45"
    (Encoder.encodeSetCapacity 100) (octets [0x3f, 0x45])) && ok
  ok := (← checkEncoderErr "encodeSetCapacity refuses capacity above 2^30 - 1"
    (Encoder.encodeSetCapacity (Table.maxCapacityLimit + 1))
    (.encoderStreamInstruction s!"dynamic table capacity {Table.maxCapacityLimit + 1} exceeds the 2^30 - 1 bound")
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkEncodeHelper "encodeInsertWithNameReference static 0 www.example.com is c00f + bytes"
    (Encoder.encodeInsertWithNameReference true 0 "www.example.com".toUTF8)
    (octets [0xc0, 0x0f] ++ "www.example.com".toUTF8)) && ok
  ok := (← checkEncodeHelper "encodeInsertWithNameReference static 1 /sample/path is c10c + bytes"
    (Encoder.encodeInsertWithNameReference true 1 "/sample/path".toUTF8)
    (octets [0xc1, 0x0c] ++ "/sample/path".toUTF8)) && ok
  ok := (← checkEncodeHelper "encodeInsertWithNameReference dynamic 1 custom-value2 is 810d + bytes"
    (Encoder.encodeInsertWithNameReference false 1 "custom-value2".toUTF8)
    (octets [0x81, 0x0d] ++ "custom-value2".toUTF8)) && ok
  ok := (← checkEncodeHelper "encodeInsertWithNameReference static 0 Huffman value is c08c + vector"
    (Encoder.encodeInsertWithNameReference true 0 "www.example.com".toUTF8 true)
    (octets [0xc0, 0x8c] ++ huffmanWWW)) && ok
  ok := (← checkEncoderErr "encodeInsertWithNameReference refuses name index above 2^62 - 1"
    (Encoder.encodeInsertWithNameReference true (prefixMax + 1) ByteArray.empty)
    (.encoderStreamInstruction s!"insert with name reference: {Prefix.Error.describe Prefix.Error.overflow}")
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  ok := (← checkEncodeHelper "encodeInsertWithoutNameReference custom-key/custom-value is 4a...0c..."
    (Encoder.encodeInsertWithoutNameReference "custom-key".toUTF8 "custom-value".toUTF8)
    (octets [0x4a] ++ "custom-key".toUTF8 ++ octets [0x0c] ++ "custom-value".toUTF8)) && ok
  ok := (← checkEncodeHelper "encodeDuplicate 2 is 02"
    (Encoder.encodeDuplicate 2) (octets [0x02])) && ok
  ok := (← checkEncodeHelper "encodeDuplicate 0 is 00"
    (Encoder.encodeDuplicate 0) (octets [0x00])) && ok
  ok := (← checkEncodeHelper "encodeDuplicate 31 is 1f00"
    (Encoder.encodeDuplicate 31) (octets [0x1f, 0x00])) && ok
  ok := (← checkEncoderErr "encodeDuplicate refuses relative index above 2^62 - 1"
    (Encoder.encodeDuplicate (prefixMax + 1))
    (.encoderStreamInstruction s!"duplicate: {Prefix.Error.describe Prefix.Error.overflow}")
    Http.H3.Error.Code.qpackEncoderStreamError) && ok
  -- encodeEncoderInstruction agrees with the per-instruction helpers.
  let agree (label : String) (instruction : Encoder.EncoderInstruction)
      (expected : Except Encoder.Error ByteArray) : IO Bool :=
    match expected with
    | .ok bytes =>
      match Encoder.encodeEncoderInstruction instruction with
      | .ok actual => checkBytes label actual bytes
      | .error e => fail label s!"expected [{hex bytes}], got error {e}"
    | .error e => fail label s!"expected control error {e}"
  ok := (← agree "encodeEncoderInstruction agrees on setCapacity 220"
    (.setCapacity 220)
    (Encoder.encodeSetCapacity 220)) && ok
  ok := (← agree "encodeEncoderInstruction agrees on insert with static name reference"
    (.insertWithNameReference true 0 "www.example.com".toUTF8)
    (Encoder.encodeInsertWithNameReference true 0 "www.example.com".toUTF8)) && ok
  ok := (← agree "encodeEncoderInstruction agrees on insert with dynamic name reference"
    (.insertWithNameReference false 1 "custom-value2".toUTF8)
    (Encoder.encodeInsertWithNameReference false 1 "custom-value2".toUTF8)) && ok
  ok := (← agree "encodeEncoderInstruction agrees on insert without name reference"
    (.insertWithoutNameReference "custom-key".toUTF8 "custom-value".toUTF8)
    (Encoder.encodeInsertWithoutNameReference "custom-key".toUTF8 "custom-value".toUTF8)) && ok
  ok := (← agree "encodeEncoderInstruction agrees on duplicate 2"
    (.duplicate 2) (Encoder.encodeDuplicate 2)) && ok
  match Encoder.encodeEncoderInstruction (.duplicate (prefixMax + 1)) with
  | .error e =>
    ok := (← checkTrue "encodeEncoderInstruction maps an over-range duplicate to QPACK_ENCODER_STREAM_ERROR"
      (Encoder.Error.h3Code e == Http.H3.Error.Code.qpackEncoderStreamError)
      s!"got code {reprStr (Encoder.Error.h3Code e)}") && ok
  | .ok bytes =>
    ok := (← fail "encodeEncoderInstruction maps an over-range duplicate to QPACK_ENCODER_STREAM_ERROR"
      s!"got success [{hex bytes}]") && ok
  pure ok

end QpackContract

open QpackContract

def main : IO Unit := do
  let mut ok := true
  ok := (← checkStaticGroup) && ok
  ok := (← checkPrefixGroup) && ok
  ok := (← checkHuffmanStringGroup) && ok
  ok := (← checkFieldSectionGroup) && ok
  ok := (← checkDecoderStreamGroup) && ok
  if ok then
    IO.println "QpackContract: all assertions passed"
  else
    throw (IO.userError "QpackContract: at least one assertion failed")

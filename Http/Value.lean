/-
  The HTTP exchange as values.

  No socket, no runtime, no wire codec: a `Request` is what a transport would put on the wire,
  and a `Response` is what it would read back. The adapters own the effects; keeping the exchange
  as data is what lets a request be built and a response be inspected without a network.

  A request body may instead be a `BodySource`, whose `openReader` effect this module only
  carries. Nothing here opens it: the transport calls it once per exchange attempt and pulls one
  piece at a time, so a retry or a body-preserving redirect can replay the same request.

  Two encoding rules are load-bearing:

  * `Url.path` is stored already percent-encoded and `Query.raw` is stored byte-for-byte. A
    parsed link is re-rendered exactly as it arrived, because a signed link carries its
    signature over the exact query string; decoding and re-encoding one can change the spelling
    of a percent escape and invalidate it. `Query.params` is the constructing form, and
    `Query.render` encodes those pairs. A present-but-empty query — the `?` that ends a link
    with nothing after it — is `Query.raw ""` and re-renders as that same `?`, distinct from
    `Query.empty` and an empty `Query.params`, which write no delimiter.
  * Path segments are encoded from UTF-8 bytes, with `/` preserved only where a path separator
    belongs. `String.length` is never a byte count.

  A `Header` has no public constructor. `Header.of?` checks a raw octet carrier,
  `Header.ofText?` encodes a UTF-8 text value into that carrier before checking it, and
  `Header.ofValid` takes a proof of the same check, so a name or value that could inject a
  second field or a second message never becomes a `Header` in the first place. The raw and the
  text route are distinct: `of?` stores the value's characters as octets, while `ofText?` stores
  the UTF-8 bytes of its text and `Header.textValue?` decodes them back.
-/

namespace Http

/-! ## Methods -/

/-- A method token outside the six built-in methods. The constructor is private, so every token
is built through `MethodToken.of?`, which admits a nonempty RFC 9110 token that is not one of the
built-in method spellings. Method names are case-sensitive: `get` is an extension token, distinct
from `GET`. -/
structure MethodToken where
  private mk ::
  /-- The token exactly as it appears in a request line. -/
  text : String
deriving Repr, BEq, DecidableEq

/-- An HTTP request method. The six built-in methods keep their own constructors, so an existing
value expression keeps its meaning and its canonical spelling; any other valid method token is
carried as a `MethodToken`. `Method.ofString?` is the parse boundary: it maps each exact built-in
spelling to its constructor and admits every other token as `.extension`. -/
inductive Method where
  | get
  | post
  | put
  | patch
  | delete
  | head
  /-- A method outside the six built-in methods, carried exactly as its token. -/
  | extension (token : MethodToken)
deriving Repr, BEq, DecidableEq

namespace Method

/-- The method as it appears in a request line. Total over valid method values: a built-in method
writes its canonical spelling, and an extension method writes its token unchanged. -/
def toString : Method → String
  | .get => "GET"
  | .post => "POST"
  | .put => "PUT"
  | .patch => "PATCH"
  | .delete => "DELETE"
  | .head => "HEAD"
  | .extension token => token.text

end Method

/-! ## Character classes -/

/-- A token character (RFC 9110 §5.6.2). A field name is one or more of these. -/
def isTokenChar (c : Char) : Bool :=
  let n := c.toNat
  (48 ≤ n && n ≤ 57) || (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)
    || c == '!' || c == '#' || c == '$' || c == '%' || c == '&' || c == '\''
    || c == '*' || c == '+' || c == '-' || c == '.' || c == '^' || c == '_'
    || c == '`' || c == '|' || c == '~'

/-- A field-value octet (RFC 9110 §5.5): HTAB, SP, visible ASCII, or obs-text. A control
character other than HTAB, and DEL, are not field content. This tests a `Header.value`
character, which is a one-to-one octet carrier: code point `n` denotes exactly octet `n`, so a
code point above 255 is not representable and a code point that is not a permitted octet is not
field content. -/
def isFieldValueChar (c : Char) : Bool :=
  let n := c.toNat
  n == 9 || (32 ≤ n && n ≤ 255 && n ≠ 127)

/-- An ASCII decimal digit. -/
def isDecimalDigit (c : Char) : Bool :=
  let n := c.toNat
  48 ≤ n && n ≤ 57

/-- A nonempty string of ASCII decimal digits. HTTP counts and versions do not admit a sign,
whitespace, or a Unicode digit. -/
def isDecimal (s : String) : Bool :=
  !s.isEmpty && s.toList.all isDecimalDigit

/-! ## Method tokens -/

namespace MethodToken

/-- The six spellings that have their own `Method` constructors. -/
private def isBuiltinSpelling (text : String) : Bool :=
  text == "GET" || text == "POST" || text == "PUT" || text == "PATCH"
    || text == "DELETE" || text == "HEAD"

/-- Whether `text` can be an extension-method token: a nonempty RFC 9110 token that is not a
built-in method spelling. Excluding the built-in spellings keeps one representation per method,
because `Method.ofString?` maps those spellings to their constructors. -/
private def valid (text : String) : Bool :=
  !text.isEmpty && text.toList.all isTokenChar && !isBuiltinSpelling text

/-- Build an extension-method token from its text, or refuse text that is empty, carries a
character outside the token alphabet, or spells a built-in method. -/
def of? (text : String) : Option MethodToken :=
  if valid text then some ⟨text⟩ else none

end MethodToken

namespace Method

/-- Parse a method from its request-line token: each exact built-in spelling maps to its
constructor, and every other valid token becomes `.extension`. The empty text, a character
outside the token alphabet, and any text that is not a whole token are refused. -/
def ofString? (text : String) : Option Method :=
  match text with
  | "GET" => some .get
  | "POST" => some .post
  | "PUT" => some .put
  | "PATCH" => some .patch
  | "DELETE" => some .delete
  | "HEAD" => some .head
  | _ => (MethodToken.of? text).map (fun token => Method.extension token)

end Method

/-! ## Versions -/

/-- An HTTP-version token: a decimal major and an optional decimal minor. The minor is absent
for the textual `HTTP/2` and `HTTP/3` status lines a peer or a curl dump may show; this records
the token, not HTTP/2 or HTTP/3 framing support. -/
structure Version where
  major : Nat
  minor : Option Nat := none
deriving Repr, BEq, DecidableEq

namespace Version

/-- The version this package writes in a request line. -/
def http11 : Version := { major := 1, minor := some 1 }

/-- Parse an `HTTP/<major>[.<minor>]` token, or reject it. -/
def ofString? (token : String) : Option Version :=
  match token.splitOn "/" with
  | ["HTTP", rest] =>
    match rest.splitOn "." with
    | [major] =>
      if isDecimal major then
        major.toNat?.map (fun m => { major := m, minor := none })
      else none
    | [major, minor] =>
      if isDecimal major && isDecimal minor then
        match major.toNat?, minor.toNat? with
        | some m, some n => some { major := m, minor := some n }
        | _, _ => none
      else none
    | _ => none
  | _ => none

/-- The version token as it appears in a status line. -/
def toString : Version → String
  | ⟨major, none⟩ => s!"HTTP/{major}"
  | ⟨major, some minor⟩ => s!"HTTP/{major}.{minor}"

end Version

/-! ## Status codes -/

/-- A response status code. Parsing admits 100 through 999, including the textual `HTTP/2` and
`HTTP/3` status lines a curl dump may carry. -/
structure Status where
  code : Nat
deriving Repr, BEq, DecidableEq

namespace Status

/-- A status code in the accepted range, or reject it. -/
def ofNat? (code : Nat) : Option Status :=
  if 100 ≤ code && code ≤ 999 then some { code } else none

/-- Whether the status is informational (1xx). An interim response is not the final response:
`Http.Wire.framingFor` selects `.noBody` for these statuses, except `101 Switching Protocols`,
which it refuses, and the incremental decoder skips their heads instead of delivering one. -/
def isInformational (s : Status) : Bool :=
  100 ≤ s.code && s.code < 200

/-- Whether a response with this status never carries body bytes (204 or 304). -/
def isNoBody (s : Status) : Bool :=
  s.code == 204 || s.code == 304

/-- The status code as decimal text. -/
def toString (s : Status) : String :=
  s!"{s.code}"

end Status

/-! ## Header fields -/

/-- Why a field name and value cannot form a header. -/
inductive HeaderError where
  /-- The name is empty. -/
  | emptyName
  /-- The name carries a character outside the token alphabet. -/
  | nonTokenName (name : String)
  /-- The value carries a control character, including CR, LF, NUL, and DEL. -/
  | controlInValue (name : String)
deriving Repr, BEq, DecidableEq

/-- One header field. The constructor is private, and every construction route establishes the
same name-and-value validity: `Header.of?` checks a raw octet carrier, `Header.ofText?` encodes a
UTF-8 text value into that carrier and checks it, and `Header.ofValid` takes a `Header.Valid`
proof. No route admits a name or value that could inject a second field.

`value` is a one-character-per-octet carrier, not a UTF-8 text view. Each stored `Char` has a
code point from 0 through 255 and denotes exactly that octet: a raw field octet `0x80` is the
character U+0080, not the two-octet UTF-8 spelling of that code point. ASCII callers keep their
text unchanged. -/
structure Header where
  private mk ::
  /-- The field name, in the token alphabet. -/
  name : String
  /-- The field value, one character per octet; code point `n` denotes octet `n`. -/
  value : String
deriving Repr, BEq

namespace Header

/-- The name-and-value check behind `Header.Valid`, `of?`, `ofText?`, and `validate`. -/
def validateNameValue (name value : String) : Except HeaderError Unit :=
  if name.isEmpty then
    .error .emptyName
  else if !name.toList.all isTokenChar then
    .error (.nonTokenName name)
  else if !value.toList.all isFieldValueChar then
    .error (.controlInValue name)
  else
    .ok ()

/-- The proposition that a name and a raw octet carrier pass `Header.validateNameValue`: the name
is a nonempty token, and every value character is a permitted field octet. Value validity is
about octets, not text: a raw obs-text carrier such as `String.singleton (Char.ofNat 0x80)`
satisfies this predicate even though it has no UTF-8 text decoding.

The proposition is decidable, so a builder that knows its literal pairs can collect headers
directly instead of threading `Except`:

```lean
def traceHeaders : Array Header :=
  #[Header.ofValid "X-Trace" "kept" (by decide),
    Header.ofValid "X-Mode" "raw" (by decide)]
```
-/
def Valid (name value : String) : Prop :=
  validateNameValue name value = .ok ()

/-- `Header.Valid` is decided by running the same validator, so `by decide` checks a literal
name and value in the kernel. -/
instance (name value : String) : Decidable (Valid name value) :=
  match h : validateNameValue name value with
  | .ok () => isTrue h
  | .error _ =>
      isFalse (by
        intro valid
        change validateNameValue name value = .ok () at valid
        rw [h] at valid
        cases valid)

/-- Build a header from a name and a raw octet carrier value, refusing anything that is not a
token name and permitted field value. The value is validated as its octet carrier: it may hold
HTAB, SP, VCHAR, or obs-text (code points `0x80` through `0xFF`), and a code point above `0xFF`
or a prohibited control such as CR, LF, NUL, or DEL is refused. For a UTF-8 text value, use
`Header.ofText?`, which encodes the text's bytes into this carrier first. -/
def of? (name value : String) : Except HeaderError Header :=
  match validateNameValue name value with
  | .error e => .error e
  | .ok () => .ok ⟨name, value⟩

/-- Build a header from a name, a raw octet carrier value, and a proof that both pass the same
check as `Header.of?`. The result is a `Header`, not an `Except`, so a builder that already knows
its literal pairs can collect them directly; dynamic input still goes through `Header.of?` or
`Header.ofText?`. The private constructor remains inaccessible. -/
def ofValid (name value : String) (_valid : Valid name value) : Header :=
  ⟨name, value⟩

/-- A text as the one-character-per-octet carrier: each UTF-8 byte becomes the character of the
same code point. -/
private def carrierOfText (text : String) : String :=
  String.ofList (text.toUTF8.toList.map fun b => Char.ofNat b.toNat)

/-- Build a header whose value is a UTF-8 text. The text's UTF-8 bytes become carrier characters
one for one, so non-ASCII text reaches the wire as its UTF-8 spelling and `Header.textValue?`
returns the same text. For example, `"café"` becomes the five characters `c`, `a`, `f`, U+00C3,
U+00A9, which render as the octets `63 61 66 C3 A9`; the raw constructor `Header.of?` would
instead store the four-character obs-text value ending in U+00E9.

The name is not encoded: it must already be a token. A value text whose bytes include a prohibited
field octet, such as CR, LF, NUL, or DEL, is refused with the same typed `HeaderError` as
`Header.of?`; an invalid name is refused as `.emptyName` or `.nonTokenName`. -/
def ofText? (name text : String) : Except HeaderError Header :=
  of? name (carrierOfText text)

/-- A carrier as its octets: each character's code point is the octet written. -/
private def carrierBytes (carrier : String) : ByteArray :=
  ByteArray.mk (carrier.toList.map fun c => UInt8.ofNat c.toNat).toArray

/-- Decode a header's raw carrier as UTF-8 text. Each carrier character is read as its octet and
the octet sequence is decoded only when it is valid UTF-8, so a raw obs-text carrier such as
`String.singleton (Char.ofNat 0x80)` yields `none` rather than a replacement character. A value
built by `Header.ofText?` decodes back to the text it was built from. -/
def textValue? (header : Header) : Option String :=
  String.fromUTF8? (carrierBytes header.value)

/-- Re-check a header. A `Header` is already validated by construction; a renderer calls this
before writing one so the check sits at the point the bytes leave. -/
def validate (h : Header) : Except HeaderError Unit :=
  validateNameValue h.name h.value

/-- Fold an ASCII `A`–`Z` byte to `a`–`z`, leaving every other byte unchanged. `Char.toLower`
changes no byte outside that range, so folding bytes matches `String.toLower`. -/
private def asciiLowerByte (b : UInt8) : UInt8 :=
  if 65 ≤ b && b ≤ 90 then b + 32 else b

/-- Compare the UTF-8 bytes of two equal-length strings at index `i`, with `remaining` bytes
left to check. Recursion is structural on `remaining`, so the compiled loop allocates nothing. -/
private def asciiCaseInsensitiveEqFrom (a b : String) (size i remaining : Nat)
    (hinv : i + remaining = size)
    (ha : size = a.utf8ByteSize) (hb : size = b.utf8ByteSize) : Bool :=
  match remaining with
  | 0 => true
  | remaining + 1 =>
    have hi : i < size := by omega
    have ha' : i < a.utf8ByteSize := ha ▸ hi
    have hb' : i < b.utf8ByteSize := hb ▸ hi
    let ca := asciiLowerByte (String.getUTF8Byte a ⟨i⟩ (by simpa [String.rawEndPos] using ha'))
    let cb := asciiLowerByte (String.getUTF8Byte b ⟨i⟩ (by simpa [String.rawEndPos] using hb'))
    if ca == cb then
      asciiCaseInsensitiveEqFrom a b size (i + 1) remaining (by omega) ha hb
    else
      false

/-- Whether two strings are equal ignoring ASCII case, walking their UTF-8 bytes in place.
Equal strings have equal byte lengths, and folding preserves the length of every byte, so the
byte-wise comparison matches comparing `toLower` character-wise without allocating. -/
private def asciiCaseInsensitiveEq (a b : String) : Bool :=
  if hlen : a.utf8ByteSize = b.utf8ByteSize then
    asciiCaseInsensitiveEqFrom a b a.utf8ByteSize 0 a.utf8ByteSize (by omega) rfl hlen
  else
    false

/-- Whether the field name equals `name`, ignoring ASCII case. The comparison walks both
strings' UTF-8 bytes in place, folding only `A`–`Z`, with no allocation. -/
def nameEq (h : Header) (name : String) : Bool :=
  asciiCaseInsensitiveEq h.name name

end Header

/-! ## URLs and queries -/

/-- The RFC 3986 unreserved set, by byte. -/
def isUnreserved (n : Nat) : Bool :=
  (48 ≤ n && n ≤ 57) || (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)
    || n == 45 || n == 46 || n == 95 || n == 126

/-- One hexadecimal digit of a percent escape. -/
def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (55 + n)

/-- One UTF-8 byte as its percent-encoded or literal spelling. -/
def encodeByte (b : UInt8) : String :=
  let n := b.toNat
  if isUnreserved n then
    String.singleton (Char.ofNat n)
  else
    "%" ++ String.singleton (hexDigit (n / 16))
      ++ String.singleton (hexDigit (n % 16))

/-- Percent-encode a string's UTF-8 bytes; `/` is encoded too. -/
def percentEncode (s : String) : String :=
  String.join (s.toUTF8.toList.map encodeByte)

/-- Percent-encode one URI path, preserving `/` as a separator. -/
def encodePath (s : String) : String :=
  String.join (s.toUTF8.toList.map fun b =>
    if b.toNat == 47 then "/" else encodeByte b)

/-- Encode one path segment, so a value that carries `/` cannot escape its segment. -/
def encodePathSegment (s : String) : String :=
  percentEncode s

/-- Split off the authority at the first `/` or `?`. -/
def splitAuthority (s : String) : String × String :=
  let rec go : List Char → List Char → String × String
    | [], acc => (String.ofList acc.reverse, "")
    | c :: cs, acc =>
      if c == '/' || c == '?' then
        (String.ofList acc.reverse, String.ofList (c :: cs))
      else go cs (c :: acc)
  go s.toList []

private def isHexDigitChar (c : Char) : Bool :=
  let n := c.toNat
  (48 ≤ n && n ≤ 57) || (65 ≤ n && n ≤ 70) || (97 ≤ n && n ≤ 102)

private def isH16 (s : String) : Bool :=
  !s.isEmpty && s.length ≤ 4 && s.toList.all isHexDigitChar

private def isDecOctet (s : String) : Bool :=
  if s.length > 1 && s.startsWith "0" then false
  else isDecimal s && (match s.toNat? with
                       | some n => n ≤ 255
                       | none => false)

private def isIPv4 (s : String) : Bool :=
  match s.splitOn "." with
  | [a, b, c, d] => isDecOctet a && isDecOctet b && isDecOctet c && isDecOctet d
  | _ => false

private def countH16Run (run : String) : Option Nat :=
  let groups := run.splitOn ":"
  if groups.all isH16 then some groups.length else none

private def countMixedRun (run : String) : Option Nat :=
  match (run.splitOn ":").reverse with
  | [] => some 0
  | last :: rest =>
    let init := rest.reverse
    if !init.all isH16 then none
    else if isH16 last then some (init.length + 1)
    else if isIPv4 last then some (init.length + 2)
    else none

private def isIPv6 (s : String) : Bool :=
  match s.splitOn "::" with
  | [left, right] =>
    match (if left.isEmpty then some 0 else countH16Run left),
          (if right.isEmpty then some 0 else countMixedRun right) with
    | some l, some r => l + r < 8
    | _, _ => false
  | [plain] => (match countMixedRun plain with
                | some 8 => true
                | _ => false)
  | _ => false

private def parsePort (host port : String) : Option (String × Option Nat) :=
  if isDecimal port then
    match port.toNat? with
    | some p => some (host, some p)
    | none => none
  else none

/-- Split a host and optional port, with IPv6 literals written in brackets. A bracketed address
is validated against RFC 3986's `IPv6address` grammar and stored without brackets for transport
use. A port consists of one or more ASCII decimal digits; leading zeros are accepted and its
numeric value renders canonically. Empty, signed, and non-decimal ports, malformed IPv6 literals,
and trailing authority text are refused. -/
def parseHostPort (authority : String) : Option (String × Option Nat) :=
  if authority.startsWith "[" then
    match authority.splitOn "]" with
    | [bracketed, suffix] =>
      let host := (bracketed.drop 1).toString
      if !isIPv6 host then none
      else if suffix.isEmpty then some (host, none)
      else if suffix.startsWith ":" then
        parsePort host (suffix.drop 1).toString
      else none
    | _ => none
  else
    match authority.splitOn ":" with
    | [host] => if host.isEmpty then none else some (host, none)
    | [host, port] => if host.isEmpty then none else parsePort host port
    | _ => none

/-- The query string. Its two constructing forms carry no delimiter when they have nothing to
write, while the received form always carries the one it arrived with. -/
inductive Query where
  /-- No query string; `render` writes no `?`. -/
  | empty
  /-- Decoded name/value pairs, encoded by `render`. An empty array writes no `?`. -/
  | params (pairs : Array (String × String))
  /-- An already-encoded query string, rendered verbatim after its `?`. `raw ""` is a
  present-but-empty query: it writes exactly `?`, which is how a parsed link ending in `?`
  re-renders byte-identically. -/
  | raw (text : String)
deriving Repr, BEq

namespace Query

/-- Render the query, including its leading `?`. The delimiter is absent only when a
constructing form has nothing to write: `Query.empty` and `Query.params #[]` both render `""`.
The received form always renders its delimiter, so `Query.raw ""` renders exactly `"?"`. -/
def render : Query → String
  | .empty => ""
  | .params pairs =>
    if pairs.isEmpty then ""
    else "?" ++ String.intercalate "&"
      (pairs.toList.map fun (k, v) => percentEncode k ++ "=" ++ percentEncode v)
  | .raw text => "?" ++ text

/-- The query's pairs, spelled as they reach the wire and in the order the query carries them.
`Query.empty` has no pairs, and neither has a received query whose text is empty, so `Query.raw ""`
yields `#[]` although it still renders its `?`. `Query.params` yields each name and value
percent-encoded exactly as `render` writes them, and every constructed pair is `some value`
because `render` writes the `=`.

`Query.raw` is not decoded: its text is split on `&` and each item at its first `=`, keeping the
spelling the message carried — percent escapes, `+`, and additional `=`. The option records
whether the item carried an `=`, which `flag` and `flag=` distinguish: an item with no `=` has no
value and is reported as `none`, while an item with an explicit `=` is `some` of everything after
it, including the empty text, so `flag=` is `("flag", some "")` and `a=b=c` is
`("a", some "b=c")`. -/
def encodedPairs : Query → Array (String × Option String)
  | .empty => #[]
  | .params pairs => pairs.map fun (k, v) => (percentEncode k, some (percentEncode v))
  | .raw text =>
    if text.isEmpty then #[]
    else
      (text.splitOn "&").toArray.map fun item =>
        match item.splitOn "=" with
        | [] => (item, none)
        | [name] => (name, none)
        | name :: rest => (name, some (String.intercalate "=" rest))

/-- Add one pair. An already-encoded query keeps its bytes and gains an encoded pair, which is
what a page token on a signed link needs. -/
def append (q : Query) (name value : String) : Query :=
  match q with
  | .empty => .params #[(name, value)]
  | .params pairs => .params (pairs.push (name, value))
  | .raw text =>
    let pair := percentEncode name ++ "=" ++ percentEncode value
    .raw (if text.isEmpty then pair else text ++ "&" ++ pair)

end Query

/-- An absolute URL. `path` is stored already percent-encoded, and `query` is either the
constructing form or the exact received text. An empty received query is `Query.raw ""`, which
is distinct from `Query.empty`: the former renders `?`, the latter nothing. -/
structure Url where
  scheme : String := "https"
  host : String
  port : Option Nat := none
  path : String := "/"
  query : Query := .empty
deriving Repr, BEq

namespace Url

/-- Whether the host text carries a colon. The scan is structural over the characters, so a
concrete host reduces definitionally; `String.contains` is opaque to the kernel and blocks the
request renderer's concrete byte checks. -/
private def hostHasColon : List Char → Bool
  | [] => false
  | c :: rest => c == ':' || hostHasColon rest

/-- Render host text as an authority host: colon-bearing host text is enclosed in brackets, and
any other host is emitted as stored. Parsed IPv6 address text is unbracketed for transport use. -/
def authorityHost (host : String) : String :=
  if hostHasColon host.toList then "[" ++ host ++ "]" else host

/-- Render the URL. The authority brackets colon-bearing host text and emits any numeric port in
canonical decimal form. `path` is emitted as stored; an empty path becomes `/`. The query
supplies its own delimiter: `Query.empty` and an empty `Query.params` add none, and
`Query.raw ""` adds exactly `?`. -/
def render (u : Url) : String :=
  u.scheme ++ "://" ++ authorityHost u.host
    ++ (match u.port with
        | some p => ":" ++ toString p
        | none => "")
    ++ (if u.path.isEmpty then "/" else u.path)
    ++ u.query.render

/-- Parse an absolute URL. The first `://` separates a nonempty scheme; once parsing reaches the
path or query, further occurrences are preserved as literal data. The authority ends at the
first `/` or `?`. A bracketed host must be a valid RFC 3986 `IPv6address`; its stored text omits
the brackets for transport use, and URL and HTTP `Host` rendering add them. A port must be
nonempty ASCII decimal text; leading zeros are accepted and the numeric port renders canonically.
An empty host, malformed authority, signed port, and non-decimal port are refused.

An absent or empty path becomes `/`. Path and query split at the first `?`, and any remainder is
kept verbatim as `Query.raw`, including later `?` and `://`. A trailing `?` is a present-but-empty
query. A `#fragment` is not recognised: it stays in the path or query because this type carries a
request target rather than a document reference.

The authority value written in `Host`, including IPv6 brackets and the numeric port, must pass
`Header.of? "Host"`. A control-bearing authority therefore parses to `none` and cannot inject a
field. -/
def parse? (s : String) : Option Url := do
  let (scheme, rest) ←
    match s.splitOn "://" with
    | scheme :: rest =>
      if scheme.isEmpty then none
      else some (scheme, String.intercalate "://" rest)
    | [] => none
  let (authority, pathAndQuery) := splitAuthority rest
  let (host, port) ← parseHostPort authority
  let renderedAuthority := authorityHost host ++
    (match port with
     | some p => ":" ++ toString p
     | none => "")
  match Header.of? "Host" renderedAuthority with
  | .error _ => none
  | .ok _ => pure ()
  let (path, query) :=
    match pathAndQuery.splitOn "?" with
    | [] => ("/", .empty)
    | [p] => (if p.isEmpty then "/" else p, .empty)
    | p :: qs => (if p.isEmpty then "/" else p, .raw (String.intercalate "?" qs))
  return { scheme, host, port, path, query }

/-- Add a query pair. -/
def withQuery (u : Url) (name value : String) : Url :=
  { u with query := u.query.append name value }

end Url

/-! ## Requests, responses, and streamed responses -/

/-- One observation from a request body cursor. -/
inductive BodyRead where
  /-- Body bytes as the source supplied them. -/
  | piece (bytes : ByteArray)
  /-- The source has no more pieces. -/
  | end
  /-- The source failed; the detail says why. -/
  | error (detail : String)
deriving BEq

/-- A fresh cursor over one request body source. The transport pulls `next` until it reports
`end` or `error`; a cursor advances only itself. Opening the source again starts a new cursor over
the same pieces, which is what a retry or a body-preserving redirect needs. -/
structure BodyReader where
  /-- The next observation from this cursor. -/
  next : IO BodyRead

namespace BodySource

/-! ### Attested eager bytes -/

private structure EagerBytesImpl where
  bytes : ByteArray

/-- The opaque attestation that a `BodySource` carries fixed eager bytes supplied to
`BodySource.ofBytes`. Its constructor and implementation are private, so no caller can construct
an attestation or read through it; one is created only by `BodySource.ofBytes`, and its bytes are
read only through `BodySource.eagerBytes?`.

`BodySource` keeps its public record constructor, projections, and record updates for existing
source compatibility. A caller that already holds an attestation can therefore move it to a source
with a different `openReader` or `length` through those public eliminators; that reports the moved
bytes as eager but does not create an attestation for other bytes. Only `BodySource.ofBytes`
creates an attestation, and it sets the length, reader, and attested bytes together. -/
structure EagerBytes where
  private mk ::
  private impl : EagerBytesImpl

namespace EagerBytes

private def ofBytes (bytes : ByteArray) : EagerBytes :=
  ⟨⟨bytes⟩⟩

private def bytes (e : EagerBytes) : ByteArray :=
  e.impl.bytes

end EagerBytes

private def fixedBytesReader (bytes : ByteArray) : IO BodyReader := do
  let delivered ← IO.mkRef bytes.isEmpty
  pure { next := do
    if ← delivered.get then
      pure .end
    else
      delivered.set true
      pure (.piece bytes) }

end BodySource

/-- A request body delivered piece by piece instead of as one array, so an upload need not be
materialised as a whole. `openReader` starts a fresh cursor over the same pieces and is called once
per exchange attempt; the adapter keeps only the piece it is writing. `length`, when present, is the
exact total byte count the transport writes in `Content-Length` and validates against the pieces
it pulls. When it is absent the transport frames the pieces with chunked transfer coding rather
than inventing a count. `openReader` is an effect the adapter performs; this value only carries
it.

`BodySource.ofBytes` builds the fixed-bytes form, whose `eagerBytes?` reports exactly those bytes;
a source built from a record literal has no eager attestation, so `eagerBytes?` is `none`. -/
structure BodySource where
  /-- The exact total byte count, when the source knows it. -/
  length : Option Nat := none
  /-- Open a fresh cursor over the pieces. -/
  openReader : IO BodyReader
  /-- The fixed-bytes attestation carried by a source constructed with `BodySource.ofBytes`. -/
  private eager? : Option BodySource.EagerBytes := none

namespace BodySource

/-- Build a fixed-bytes source whose `length` is `bytes.size`, whose `openReader` starts a fresh
cursor yielding `.piece bytes` once and then `.end` on every call (an empty array ends
immediately), and whose `eagerBytes?` is `some bytes`. -/
def ofBytes (bytes : ByteArray) : BodySource :=
  { length := some bytes.size
    openReader := fixedBytesReader bytes
    eager? := some (EagerBytes.ofBytes bytes) }

/-- The exact fixed bytes attested for a source built by `BodySource.ofBytes`, or `none` for an
ordinary source literal. -/
def eagerBytes? (source : BodySource) : Option ByteArray :=
  source.eager?.map EagerBytes.bytes

end BodySource

/-- A request as a transport would send it. A request carries exactly one body form: the whole-body
`body` array, or an incremental `bodySource`. `Request.bodyConflict?` reports a request that
carries both, and no route writes such a request. -/
structure Request where
  method : Method := .get
  url : Url
  headers : Array Header := #[]
  body : ByteArray := .empty
  /-- The incremental alternative to `body`; `none` keeps the whole-body form. -/
  bodySource : Option BodySource := none

/-- A response as a transport read it. -/
structure Response where
  version : Version := Version.http11
  status : Status
  headers : Array Header := #[]
  body : ByteArray := .empty
  /-- Trailing header fields the peer sent after the body, in wire order. Empty when the
  response carried no trailers. -/
  trailers : Array Header := #[]

/-- The head of a response whose body is delivered incrementally. The body bytes and trailing
fields follow as separate `StreamPiece` values, so the head is available before the body. -/
structure StreamResponse where
  version : Version := Version.http11
  status : Status
  headers : Array Header := #[]
deriving Repr, BEq

/-- One increment of a streamed response body. -/
inductive StreamPiece where
  /-- Body bytes as they arrived. -/
  | data (bytes : ByteArray)
  /-- Trailing fields, once the body has ended. -/
  | trailers (trailers : Array Header)

namespace Request

/-- Why a request's two body alternatives conflict, or `none` when at most one is present. An
empty whole-body array alongside a source is the ordinary source form; nonempty bytes alongside a
source describe two different bodies, so the request is refused rather than letting either form
silently win. -/
def bodyConflict? (r : Request) : Option String :=
  match r.bodySource with
  | none => none
  | some _ =>
      if r.body.isEmpty then none
      else some "the request carries both whole-body bytes and a body source"

/-- A header's first value, matched case-insensitively. Use `Request.headerValues` to read every
value of a repeated field. -/
def header? (r : Request) (name : String) : Option String :=
  r.headers.findSome? fun h => if h.nameEq name then some h.value else none

/-- Every value a header carries for `name`, matched case-insensitively and kept in the order the
message carried them. That is the wire order, which is also the order a canonical description
consumes. Nothing is trimmed, decoded, or combined, so a repeated field stays as many values as it
has field lines; `header?` returns only the first.

Multiple values are combined for interpretation the way RFC 9110 §§5.2–5.3 describes: append them
in received order separated by a comma and read the result as one field value. The canonical
spelling of that separator is a comma followed by a space (`, `), and the values themselves are
neither trimmed nor reordered. Combine only where the field's definition permits it, because a
field that is not defined as a list cannot be recovered from the concatenation: `Set-Cookie` is
not combinable, and a field the message expects once (a singleton such as `Content-Length`) must be
checked as a duplicate rather than folded together. This accessor therefore returns the separate
values, and a caller combines only the fields whose definitions allow it. -/
def headerValues (r : Request) (name : String) : Array String :=
  r.headers.filterMap fun h => if h.nameEq name then some h.value else none

/-- Replace a header, or add it when absent. -/
def withHeader? (r : Request) (name value : String) : Except HeaderError Request := do
  let header ← Header.of? name value
  pure { r with
    headers :=
      if r.headers.any (fun h => h.nameEq name) then
        r.headers.map fun h => if h.nameEq name then header else h
      else r.headers.push header }

end Request

namespace Response

/-- A header's first value, matched case-insensitively. Use `Response.headerValues` to read every
value of a repeated field. -/
def header? (r : Response) (name : String) : Option String :=
  r.headers.findSome? fun h => if h.nameEq name then some h.value else none

/-- Every value a header carries for `name`, matched case-insensitively and kept in the order the
message carried them. Nothing is trimmed, decoded, or combined, so a repeated field stays as many
values as it has field lines; `header?` returns only the first. See `Request.headerValues` for the
RFC 9110 §§5.2–5.3 rule on when separate values may be combined. -/
def headerValues (r : Response) (name : String) : Array String :=
  r.headers.filterMap fun h => if h.nameEq name then some h.value else none

/-- The body as text, when it is UTF-8. -/
def text? (r : Response) : Option String := String.fromUTF8? r.body

end Response

end Http

/-
  The server side of HTTP/1.1: one request head read from the bytes a connection delivered, and
  one response head written to bytes.

  An origin-form request target carries no scheme and no authority. The parsed `RequestHead` keeps
  the target exactly as it arrived — its path spelling, percent escapes, `+`, and query bytes are
  neither decoded nor re-encoded — so an adapter can sign, log, or forward what the client sent.
  The adapter supplies the scheme and the authority the connection reached it on; composing an
  absolute `Url` from those and this target is `Http.Server.urlOf`, and the shared `Url` stays the
  absolute-URL model it already was.

  The grammar is HTTP/1.1's: one request line, field lines, and a terminating empty line, bounded
  by the same `Http.Wire.Limits` a client response head uses. A refusal is typed and distinct per
  cause — an unfinished head, one past the caller's bounds, a bare LF, an obsolete folded line, a
  malformed request line, a method token, target, or version the grammar does not admit, and a
  field line that is not a field line — so an adapter answers or closes on the reason rather than
  on a guess.

  A request head's framing fields, not the connection's close, delimit its body.
  `requestBodyFraming` validates `Content-Length` and `Transfer-Encoding`, `RequestBody.step`
  consumes the body incrementally, and `readRequestBody` reads one body whole. A body is exactly
  its declared count or ends at its terminal chunk, while contradictory or unsupported framing is a
  typed refusal before any body byte is consumed. Bytes beyond the body belong to the next request
  on the connection, so they are returned rather than refused.

  This module opens nothing: no socket, no runtime, no clock. Bytes go in and come out.
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Body

namespace Http.H1

open Http
open Http.Wire

/-- Why bytes are not a request head this server accepts, or why a response head cannot be
written. -/
inductive Error where
  /-- The input ended before the terminating CRLFCRLF arrived. -/
  | headIncomplete
  /-- No complete head ends within `Limits.maxHeadBytes`: the terminating CRLFCRLF does not fit
  inside the bound. -/
  | headTooLarge (limit : Nat)
  /-- The head carries a line feed that is not part of a CRLF. -/
  | bareLf
  /-- The head carries more than `Limits.maxHeaderFields` field lines. -/
  | tooManyHeaderFields (limit : Nat)
  /-- The request line is not `<method> SP <target> SP HTTP-version`. -/
  | malformedRequestLine (detail : String)
  /-- The method token is empty or carries a character outside the token alphabet. -/
  | invalidMethod (token : String)
  /-- The request target is not an origin-form target: a slash-led path with an optional query,
  whose characters are RFC 3986 `pchar` or `/` (the query also `?`), and whose `%` characters each
  begin a two-hexadecimal-digit escape. The carried `target` is the complete original spelling. -/
  | invalidTarget (target : String)
  /-- The version token is not the H1 wire syntax `HTTP/`, one ASCII digit, `.`, one ASCII digit.
  The version values need not be ones this package serves. -/
  | invalidVersion (token : String)
  /-- A field line is not a field line. -/
  | malformedFieldLine (detail : String)
  /-- A field line starts with whitespace: obsolete line folding. -/
  | obsFold
  /-- A field cannot be written: its name or value is not a token or permitted field content.
  `Http.Header` is validated by construction, so this re-checks a field at the point its bytes
  leave. -/
  | invalidHeader (error : HeaderError)
  /-- The status code is outside 100 through 999. -/
  | statusOutOfRange (code : Nat)
  /-- The reason phrase carries a byte the status-line grammar does not admit. -/
  | invalidReasonPhrase (text : String)
deriving Repr, BEq, DecidableEq

/-- One request head: the method, the origin-form target exactly as it arrived, the version, and
the fields in received order. The target is the request line's bytes, not a parsed `Url`: an
adapter supplies the scheme and authority that an origin-form target does not carry. -/
structure RequestHead where
  /-- The request method. -/
  method : Method
  /-- The origin-form request target, exactly as it arrived. -/
  target : String
  /-- The version token from the request line. -/
  version : Version := Version.http11
  /-- The field lines, in received order. -/
  headers : Array Header := #[]
deriving Repr, BEq

namespace RequestHead

/-- A header's first value, matched case-insensitively. -/
def header? (head : RequestHead) (name : String) : Option String :=
  head.headers.findSome? fun h => if h.nameEq name then some h.value else none

end RequestHead

/-! ## Byte helpers -/

/-- The index of the first `target` byte at or after `start`. -/
private def findByte (bytes : ByteArray) (target : UInt8) (start : Nat := 0) : Option Nat :=
  Id.run do
    let mut i := start
    while i < bytes.size do
      if bytes.get! i == target then
        return some i
      i := i + 1
    return none

/-- Whether a byte is an RFC 9110 token character. -/
private def isTokenByte (b : UInt8) : Bool :=
  isTokenChar (Char.ofNat b.toNat)

/-- Whether a byte is an RFC 9110 field-value octet: HTAB, SP, VCHAR, or obs-text. -/
private def isFieldValueByte (b : UInt8) : Bool :=
  isFieldValueChar (Char.ofNat b.toNat)

/-- Optional whitespace at a field value's edge: SP or HTAB only. -/
private def isOptionalWhitespaceByte (b : UInt8) : Bool :=
  b == 32 || b == 9

/-- Trim only SP and HTAB from both ends of a field value. Bytes other than those two are
content, so a control octet at an edge is still malformed rather than trimmed away. -/
private def trimFieldWhitespace (bytes : ByteArray) : ByteArray :=
  Id.run do
    let mut start := 0
    let mut stop := bytes.size
    while start < stop && isOptionalWhitespaceByte (bytes.get! start) do
      start := start + 1
    while start < stop && isOptionalWhitespaceByte (bytes.get! (stop - 1)) do
      stop := stop - 1
    return bytes.extract start stop

/-- Field octets as the one-character-per-octet carrier `Header.value` stores: each octet becomes
the character of the same code point. No UTF-8 decoding happens, so a raw obs-text octet such as
`0x80` stays `0x80` rather than becoming its two-octet UTF-8 spelling. -/
private def octetsToFieldText (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.map fun b => Char.ofNat b.toNat)

/-- Decode bytes for an error diagnostic: valid UTF-8 text is preserved, and other bytes render as
their decimal values so the diagnostic still names what arrived. -/
private def bytesText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => String.intercalate " " (bytes.toList.map fun b => toString b.toNat)

/-- An ASCII hexadecimal digit, the only character a percent-encoded octet may name. -/
private def isAsciiHexDigit (c : Char) : Bool :=
  let n := c.toNat
  (0x30 ≤ n && n ≤ 0x39) || (0x41 ≤ n && n ≤ 0x46) || (0x61 ≤ n && n ≤ 0x66)

/-- An RFC 3986 `pchar`: an unreserved character, a sub-delimiter, `:`, or `@`. `%` is not one:
a percent sign begins an encoded octet and is checked with its two hexadecimal digits. -/
private def isPcharChar (c : Char) : Bool :=
  let n := c.toNat
  (0x41 ≤ n && n ≤ 0x5A) || (0x61 ≤ n && n ≤ 0x7A) || (0x30 ≤ n && n ≤ 0x39)
    || c == '-' || c == '.' || c == '_' || c == '~'
    || c == '!' || c == '$' || c == '&' || c == '\'' || c == '(' || c == ')'
    || c == '*' || c == '+' || c == ',' || c == ';' || c == '='
    || c == ':' || c == '@'

/-- Whether the characters after the leading `/` are the rest of an origin-form target: `pchar` or
`/`, plus `?`, which is admitted because the first `?` separates the path from a query whose own
grammar admits `?`. A `%` must begin exactly two hexadecimal digits. -/
private def isTargetTail : List Char → Bool
  | [] => true
  | '%' :: high :: low :: rest =>
    isAsciiHexDigit high && isAsciiHexDigit low && isTargetTail rest
  | '%' :: _ => false
  | c :: rest => (isPcharChar c || c == '/' || c == '?') && isTargetTail rest

/-- Whether a target is origin-form (RFC 9112 §3.2.1): a slash-led absolute path with an optional
query. A literal `#` would begin a fragment, which origin-form does not carry; a backslash, an
invalid visible octet such as `|`, a non-ASCII character, and a `%` that does not begin two
hexadecimal digits are outside the grammar. An accepted target is reported exactly as it arrived:
this predicate never decodes or normalizes it. -/
private def isOriginFormTarget (target : String) : Bool :=
  match target.toList with
  | '/' :: rest => isTargetTail rest
  | _ => false

/-- The H1 wire version syntax: `HTTP/`, one ASCII digit, `.`, and one ASCII digit. This is a
syntax rule only — `HTTP/2.0` matches it — and which versions a server serves is the adapter's
decision, not this token grammar's. -/
private def isH1VersionToken (token : String) : Bool :=
  match token.toList with
  | ['H', 'T', 'T', 'P', '/', major, '.', minor] =>
    isDecimalDigit major && isDecimalDigit minor
  | _ => false

/-! ## Request-head parsing -/

/-- Parse the request line: exactly three SP-separated pieces — a method token, an origin-form
target, and an HTTP-version token — each validated on its own. `String.splitOn` yields one more
piece than there are separators, so the three-piece pattern admits exactly the two single SP
octets the grammar has; a doubled or trailing separator is malformed rather than normalized. -/
private def parseRequestLine (line : ByteArray) : Except Error (Method × String × Version) := do
  let text ←
    match String.fromUTF8? line with
    | some text => pure text
    | none =>
      throw (.malformedRequestLine
        s!"the request line is not UTF-8: {reprStr (bytesText line)}")
  match text.splitOn " " with
  | [methodToken, target, versionToken] => do
    let method ←
      match Method.ofString? methodToken with
      | some method => pure method
      | none => throw (.invalidMethod methodToken)
    if !isOriginFormTarget target then
      throw (.invalidTarget target)
    if !isH1VersionToken versionToken then
      throw (.invalidVersion versionToken)
    let version ←
      match Version.ofString? versionToken with
      | some version => pure version
      | none => throw (.invalidVersion versionToken)
    pure (method, target, version)
  | _ =>
    throw (.malformedRequestLine
      s!"expected '<method> <target> HTTP-version': {reprStr text}")

/-- Parse one field line from its raw octets. A line starting with SP or HTAB is obsolete line
folding (RFC 9112 §5.2), which is refused rather than joined. The name must be a token and the
value may carry only permitted field octets; the value's edge whitespace is trimmed after
validation, and its remaining octets map one to one onto `Header.value` characters. -/
private def parseFieldLine (line : ByteArray) : Except Error Header := do
  if line.size == 0 then
    throw (.malformedFieldLine "an empty field line")
  if isOptionalWhitespaceByte (line.get! 0) then
    throw .obsFold
  let colon ←
    match findByte line 58 with
    | some colon => pure colon
    | none =>
      throw (.malformedFieldLine
        s!"a field line has no colon: {reprStr (bytesText line)}")
  let nameBytes := line.extract 0 colon
  let valueBytes := line.extract (colon + 1) line.size
  if nameBytes.size == 0 then
    throw (.malformedFieldLine
      s!"a field line has an empty name: {reprStr (bytesText line)}")
  if !nameBytes.toList.all isTokenByte then
    throw (.malformedFieldLine
      s!"a field name is not a token: {reprStr (bytesText nameBytes)}")
  if !valueBytes.toList.all isFieldValueByte then
    throw (.malformedFieldLine
      s!"a field value carries a control character: {reprStr (bytesText line)}")
  let name := octetsToFieldText nameBytes
  let value := octetsToFieldText (trimFieldWhitespace valueBytes)
  match Header.of? name value with
  | .ok header => pure header
  | .error (.emptyName) =>
    throw (.malformedFieldLine
      s!"a field line has an empty name: {reprStr (bytesText line)}")
  | .error (.nonTokenName name) =>
    throw (.malformedFieldLine s!"a field name is not a token: {reprStr name}")
  | .error (.controlInValue name) =>
    throw (.malformedFieldLine
      s!"a field value carries a control character: {reprStr name}")

/-- The index of the first CRLFCRLF whose four octets all lie inside the first `limit` input
octets. The scan walks indices only, so a large input is never copied to bound the head; a
terminator ending exactly at `limit` is eligible. -/
private def findHeadEndWithin (input : ByteArray) (limit : Nat) : Option Nat :=
  Id.run do
    let mut i := 0
    while i + 3 < limit do
      if input.get! i == 13 && input.get! (i + 1) == 10 &&
          input.get! (i + 2) == 13 && input.get! (i + 3) == 10 then
        return some i
      i := i + 1
    return none

/-- Parse one request head and return it with the bytes after it. The caller's `Limits` bound the
head octets through the terminating CRLFCRLF and the number of field lines. A terminator counts
only when all four of its octets lie within `Limits.maxHeadBytes`, so a head ending exactly at the
bound is complete and is never scanned past it. An input that ends inside the head is
`.headIncomplete`, a head with no terminator inside the octet bound is `.headTooLarge`, and bytes
after the head are returned as the remainder for the adapter's body reader or the connection
owner, however many they are. The target is returned exactly as the request line carried it. -/
def parseRequestHead (limits : Http.Wire.Limits) (input : ByteArray) :
    Except Error (RequestHead × ByteArray) := do
  let limit := min input.size limits.maxHeadBytes
  let (block, rest) ←
    match findHeadEndWithin input limit with
    | some idx =>
      let size := idx + 4
      if hasBareLf (input.extract 0 size) then
        throw .bareLf
      else
        pure (input.extract 0 size, input.extract size input.size)
    | none =>
      if input.size > limits.maxHeadBytes then
        throw (.headTooLarge limits.maxHeadBytes)
      else if hasBareLf input then
        throw .bareLf
      else
        throw .headIncomplete
  let lines := splitCrlf (block.extract 0 (block.size - 4))
  if lines.size - 1 > limits.maxHeaderFields then
    throw (.tooManyHeaderFields limits.maxHeaderFields)
  let (method, target, version) ← parseRequestLine (lines.getD 0 .empty)
  let headers ← (lines.extract 1 lines.size).mapM parseFieldLine
  let head : RequestHead :=
    { method := method, target := target, version := version, headers := headers }
  pure (head, rest)

/-! ## Request body framing and consumption -/

/-- The body framing a parsed request head announces, or why it is ambiguous or unsupported. A
head that parses is not thereby a message whose body can be read: the framing fields are checked
against RFC 9112 §6.3 before any body byte is consumed. -/
def requestBodyFraming (head : RequestHead) : Except WireError RequestFraming :=
  Http.Wire.requestFramingFor head.headers

/-- A body decoder positioned at the start of the body of `head`. The bytes `parseRequestHead`
returns as its remainder are the first input to `RequestBody.step`. A head whose framing is
refused yields no decoder, so a contradictory request never reaches a body reader. -/
def requestBodyDecoder (head : RequestHead) : Except WireError RequestBody.State := do
  let framing ← requestBodyFraming head
  pure (RequestBody.initial framing)

/-- Read one request body completely: validate the head's framing, consume the body through the
incremental decoder, and return the body bytes, the trailer fields, and the input beyond the
body. `input` is the bytes the connection delivered after the head, which `parseRequestHead`
returns as its remainder; a body that ends before the input does is not an error, because the
remaining bytes belong to the next request on the connection.

This is the whole-body convenience for a buffered route. A streaming route drives
`RequestBody.step` directly and never holds the body as one array. -/
def readRequestBody (limits : Http.Wire.Limits) (head : RequestHead) (input : ByteArray) :
    Except WireError (ByteArray × Array Header × ByteArray) :=
  match requestBodyDecoder head with
  | .error error => .error error
  | .ok initial =>
    Id.run do
      let mut state := initial
      let mut buf := input
      let mut pieces : Array ByteArray := #[]
      let mut trailers : Array Header := #[]
      let mut rest := ByteArray.empty
      let mut finished := false
      while !finished do
        match RequestBody.step limits state buf with
        | .error error => return .error error
        | .data bytes next =>
          pieces := pieces.push bytes
          state := next
          buf := ByteArray.empty
        | .completed bytes trailers' rest' =>
          pieces := pieces.push bytes
          trailers := trailers'
          rest := rest'
          finished := true
        | .needMore next =>
          match RequestBody.endOfInput next with
          | .error error => return .error error
          | .completed bytes trailers' rest' =>
            pieces := pieces.push bytes
            trailers := trailers'
            rest := rest'
            finished := true
          | .data _ _ =>
            return .error (.malformedFraming
              "the request body decoder reported data at end of input")
          | .needMore _ =>
            return .error (.malformedFraming
              "the request body decoder did not complete at end of input")
      return .ok (concatBytes pieces, trailers, rest)

/-! ## Response-head encoding -/

/-- A reason-phrase octet (RFC 9112 §4): HTAB, SP, VCHAR, or obs-text. -/
private def isReasonPhraseByte (b : UInt8) : Bool :=
  let n := b.toNat
  n == 9 || n == 32 || (33 ≤ n && n ≤ 126) || (128 ≤ n && n ≤ 255)

/-- Whether a byte is an RFC 9110 token character. A token name is ASCII, so checking a name's
UTF-8 bytes one at a time matches checking its characters. -/
private def isTokenOctet (b : UInt8) : Bool :=
  isTokenChar (Char.ofNat b.toNat)

/-- The exact octet count of every field line from index `i` on, plus `acc`: each field is its
name's UTF-8 octets, `": "`, the value's one-character-per-octet carrier length, and CRLF. The
accumulator keeps the index walk tail-recursive. -/
private def headersByteSize (headers : Array Header) (i acc : Nat) : Nat :=
  if h : i < headers.size then
    let header := headers[i]
    headersByteSize headers (i + 1)
      (acc + header.name.utf8ByteSize + 2 + header.value.length + 2)
  else
    acc
termination_by headers.size - i
decreasing_by omega

/-- Which part of the remaining response head the direct encoder is writing. -/
private inductive EncodePhase where
  | reason
  | name
  | value

/-- Validate and append the rest of a response head in one left-to-right pass: the reason
phrase's UTF-8 octets, each field's token name and one-character-per-octet value, and the
terminators. `out` has capacity for the whole head, so an accepted octet is appended in place and
the first refused octet returns its typed error, discarding the partial buffer. `phase` names the
part under inspection, `hi` names the field, and `pos` is the byte position in `reason`, `name`,
or `value` according to the phase. -/
private def encodeResponseHeadRest
    (reason : String) (headers : Array Header)
    (hi : Nat) (name value : String) (pos : String.Pos.Raw)
    (phase : EncodePhase) (out : ByteArray) : Except Error ByteArray :=
  match phase with
  | .reason =>
    if h : pos.byteIdx < reason.utf8ByteSize then
      let b := String.getUTF8Byte reason pos (by
        simpa [String.rawEndPos, String.Pos.Raw.lt_iff] using h)
      if isReasonPhraseByte b then
        encodeResponseHeadRest reason headers 0 "" "" ⟨pos.byteIdx + 1⟩ .reason
          (out.push b)
      else
        .error (.invalidReasonPhrase reason)
    else
      let out := (out.push 13).push 10
      if h0 : 0 < headers.size then
        let header := headers[0]
        if header.name.utf8ByteSize == 0 then
          .error (.invalidHeader .emptyName)
        else
          encodeResponseHeadRest reason headers 0 header.name header.value ⟨0⟩ .name out
      else
        .ok ((out.push 13).push 10)
  | .name =>
    if h : pos.byteIdx < name.utf8ByteSize then
      let b := String.getUTF8Byte name pos (by
        simpa [String.rawEndPos, String.Pos.Raw.lt_iff] using h)
      if isTokenOctet b then
        encodeResponseHeadRest reason headers hi name value ⟨pos.byteIdx + 1⟩ .name
          (out.push b)
      else
        .error (.invalidHeader (.nonTokenName name))
    else
      let out := (out.push 58).push 32
      encodeResponseHeadRest reason headers hi name value ⟨0⟩ .value out
  | .value =>
    if h : pos.byteIdx < value.utf8ByteSize then
      let c := String.Pos.Raw.get value pos
      have hc : 0 < (String.Pos.Raw.get value pos).utf8Size := Char.utf8Size_pos _
      let next := pos.byteIdx + c.utf8Size
      if isFieldValueChar c then
        encodeResponseHeadRest reason headers hi name value ⟨next⟩ .value
          (out.push (UInt8.ofNat c.toNat))
      else
        .error (.invalidHeader (.controlInValue name))
    else
      let out := (out.push 13).push 10
      let nextHi := hi + 1
      if hn : nextHi < headers.size then
        let header := headers[nextHi]
        if header.name.utf8ByteSize == 0 then
          .error (.invalidHeader .emptyName)
        else
          encodeResponseHeadRest reason headers nextHi header.name header.value ⟨0⟩ .name out
      else
        .ok ((out.push 13).push 10)
termination_by
  (match phase with | .reason => headers.size | _ => headers.size - hi,
   match phase with | .reason => 2 | .name => 1 | .value => 0,
   match phase with
   | .reason => reason.utf8ByteSize - pos.byteIdx
   | .name => name.utf8ByteSize - pos.byteIdx
   | .value => value.utf8ByteSize - pos.byteIdx)
decreasing_by
  all_goals
    first
    | apply Prod.Lex.left <;> omega
    | apply Prod.Lex.right
      first
      | apply Prod.Lex.left <;> omega
      | apply Prod.Lex.right <;> omega

/-- Write one response head: the status line, the fields in the order given, and the terminating
empty line. The status line is `<version> SP status-code SP reason-phrase CRLF`, with the separator
present even when the reason phrase is empty. The version must serialize to the H1 wire syntax
`HTTP/`, one ASCII digit, `.`, one ASCII digit; a version that does not is `.invalidVersion`
rather than a token this encoder writes. Each field is re-checked before its octets leave, so a
field that could inject another field is refused rather than written.

This encoder writes exactly the fields it is given. Body framing — `Content-Length`,
`Transfer-Encoding`, `Connection` — is the adapter's or the engine's decision, because only they
know how the body will be delivered, so this function neither adds nor removes a framing field. -/
def encodeResponseHead (status : Status) (headers : Array Header := #[])
    (version : Version := Version.http11) (reasonPhrase : String := "") :
    Except Error ByteArray :=
  let total := 15 + reasonPhrase.utf8ByteSize + 2 + headersByteSize headers 0 0
  let out := ByteArray.emptyWithCapacity total
  match version.minor with
  | some minor =>
    let major := version.major
    if major < 10 && minor < 10 then
      let out :=
        out.push 72 |>.push 84 |>.push 84 |>.push 80 |>.push 47
          |>.push (UInt8.ofNat (48 + major))
          |>.push 46
          |>.push (UInt8.ofNat (48 + minor))
          |>.push 32
      let code := status.code
      if 100 ≤ code && code ≤ 999 then
        let out :=
          out.push (UInt8.ofNat (48 + code / 100))
            |>.push (UInt8.ofNat (48 + (code / 10) % 10))
            |>.push (UInt8.ofNat (48 + code % 10))
            |>.push 32
        encodeResponseHeadRest reasonPhrase headers 0 "" "" ⟨0⟩ .reason out
      else
        .error (.statusOutOfRange code)
    else
      .error (.invalidVersion version.toString)
  | none =>
    .error (.invalidVersion version.toString)

end Http.H1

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

/-- The index of the first `target` byte in `[start, stop)`, or `none`. The scan walks indices
without copying, so no slice is allocated to search. -/
private def parseFindByteFrom (bytes : ByteArray) (target : UInt8) (i : Nat) (remaining : Nat) :
    Option Nat :=
  match remaining with
  | 0 => none
  | r + 1 =>
    if bytes.get! i == target then
      some i
    else
      parseFindByteFrom bytes target (i + 1) r

private def parseFindByteInRange (bytes : ByteArray) (target : UInt8) (start stop : Nat) :
    Option Nat :=
  parseFindByteFrom bytes target start (stop - start)

/-- Whether any octet in `[start, stop)` is outside ASCII (`≥ 0x80`). A line of ASCII octets is
valid UTF-8; a line carrying a higher octet takes the UTF-8 decoding path. -/
private def parseHasNonAsciiFrom (bytes : ByteArray) (i : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => false
  | r + 1 =>
    if 128 ≤ (bytes.get! i).toNat then true
    else parseHasNonAsciiFrom bytes (i + 1) r

private def parseHasNonAsciiInRange (bytes : ByteArray) (start stop : Nat) : Bool :=
  parseHasNonAsciiFrom bytes start (stop - start)

/-- Optional whitespace at a field value's edge: SP or HTAB only. -/
private def isOptionalWhitespaceByte (b : UInt8) : Bool :=
  b == 32 || b == 9

/-- Advance past leading SP and HTAB in `[i, i + remaining)`. -/
private def parseTrimLeftFrom (bytes : ByteArray) (i : Nat) (remaining : Nat) : Nat :=
  match remaining with
  | 0 => i
  | r + 1 =>
    if isOptionalWhitespaceByte (bytes.get! i) then
      parseTrimLeftFrom bytes (i + 1) r
    else i

/-- Retreat from `stop` over trailing SP and HTAB, taking at most `remaining` steps. -/
private def parseTrimRightFrom (bytes : ByteArray) (stop : Nat) (remaining : Nat) : Nat :=
  match remaining with
  | 0 => stop
  | r + 1 =>
    if isOptionalWhitespaceByte (bytes.get! (stop - 1)) then
      parseTrimRightFrom bytes (stop - 1) r
    else stop

/-- The characters of `[start, start + remaining)` in order, built by walking the range from its
last octet backward and consing each character onto the accumulator, so the recursion is
tail-recursive and each octet becomes the character of the same code point. -/
private def parseCharsFromBytesAux (bytes : ByteArray) (start : Nat) (remaining : Nat)
    (acc : List Char) : List Char :=
  match remaining with
  | 0 => acc
  | r + 1 =>
    let b := bytes.get! (start + r)
    parseCharsFromBytesAux bytes start r (Char.ofNat b.toNat :: acc)

private def parseCharsFromBytes (bytes : ByteArray) (start stop : Nat) : List Char :=
  parseCharsFromBytesAux bytes start (stop - start) []

/-- The octets of `[start, stop)` as the one-character-per-octet carrier `Header.value` stores:
each octet becomes the character of the same code point. No UTF-8 decoding happens, so a raw
obs-text octet such as `0x80` stays U+0080 rather than becoming its two-octet UTF-8 spelling. -/
private def parseRangeText (bytes : ByteArray) (start stop : Nat) : String :=
  String.ofList (parseCharsFromBytes bytes start stop)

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

/-- Whether a byte is an ASCII hexadecimal digit, the only digit a percent escape may carry. -/
private def parseIsAsciiHexDigitByte (b : UInt8) : Bool :=
  isAsciiHexDigit (Char.ofNat b.toNat)

/-- An RFC 3986 `pchar` tested on one octet. -/
private def parseIsPcharByte (b : UInt8) : Bool :=
  isPcharChar (Char.ofNat b.toNat)

/-- An ASCII decimal digit octet. -/
private def parseIsAsciiDecimalByte (b : UInt8) : Bool :=
  let n := b.toNat
  48 ≤ n && n ≤ 57

/-- Whether the octets after the leading `/` are the rest of an origin-form target: `pchar` or
`/`, plus `?`, and a `%` that begins exactly two hexadecimal digits. -/
private def parseIsTargetTailBytesFrom (bytes : ByteArray) (i : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => true
  | r + 1 =>
    let b := bytes.get! i
    if b == 37 then
      match r with
      | 0 => false
      | r1 + 1 =>
        match r1 with
        | 0 => false
        | r2 + 1 =>
          if parseIsAsciiHexDigitByte (bytes.get! (i + 1)) then
            if parseIsAsciiHexDigitByte (bytes.get! (i + 2)) then
              parseIsTargetTailBytesFrom bytes (i + 3) r2
            else false
          else false
    else if parseIsPcharByte b || b == 47 || b == 63 then
      parseIsTargetTailBytesFrom bytes (i + 1) r
    else false

/-- Whether `[start, stop)` is an origin-form target: a slash-led path with an optional query,
reported without decoding or normalizing. -/
private def parseIsOriginFormTargetRange (bytes : ByteArray) (start stop : Nat) : Bool :=
  if start < stop then
    if bytes.get! start == 47 then
      parseIsTargetTailBytesFrom bytes (start + 1) (stop - start - 1)
    else false
  else false

/-- The index of the first CRLFCRLF whose four octets all lie inside the first `limit` input
octets. The scan walks indices only, so a large input is never copied to bound the head; a
terminator ending exactly at `limit` is eligible. -/
private def parseFindHeadEndFrom (input : ByteArray) (i : Nat) (remaining : Nat) : Option Nat :=
  match remaining with
  | 0 => none
  | r + 1 =>
    if input.get! i == 13 && input.get! (i + 1) == 10 &&
        input.get! (i + 2) == 13 && input.get! (i + 3) == 10 then
      some i
    else
      parseFindHeadEndFrom input (i + 1) r

private def findHeadEndWithin (input : ByteArray) (limit : Nat) : Option Nat :=
  let bound := min input.size limit
  if bound < 4 then none
  else parseFindHeadEndFrom input 0 (bound - 3)

/-- Whether a line feed in `[0, stop)` is not immediately preceded by a carriage return. -/
private def parseHasBareLfFrom (input : ByteArray) (i : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => false
  | r + 1 =>
    if input.get! i == 10 && (i == 0 || input.get! (i - 1) != 13) then true
    else parseHasBareLfFrom input (i + 1) r

private def parseHasBareLfSlice (input : ByteArray) (stop : Nat) : Bool :=
  parseHasBareLfFrom input 0 stop

/-- Count line-feed octets in `[i, i + remaining)`. Callers have already refused any line feed
that is not part of a CRLF, so this equals the number of CRLF pairs separating the lines. -/
private def parseCountLfFrom (bytes : ByteArray) (i : Nat) (remaining : Nat) (acc : Nat) : Nat :=
  match remaining with
  | 0 => acc
  | r + 1 =>
    if bytes.get! i == 10 then
      parseCountLfFrom bytes (i + 1) r (acc + 1)
    else
      parseCountLfFrom bytes (i + 1) r acc

/-- The index of the carriage return of the first CRLF pair at or after `i` within `remaining`
bytes. Callers have already refused any line feed that is not part of a CRLF, so the first line
feed found starts a CRLF pair at the octet before it. -/
private def parseFindCrlfFrom (bytes : ByteArray) (i : Nat) (remaining : Nat) : Option Nat :=
  match parseFindByteFrom bytes 10 i remaining with
  | some lf => some (lf - 1)
  | none => none

/-- A successful byte scan returns an index inside `[i, i + remaining)`. -/
private theorem parseFindByteFrom_some_bounds (bytes : ByteArray) (target : UInt8) :
    ∀ (i remaining j : Nat),
      parseFindByteFrom bytes target i remaining = some j →
      i ≤ j ∧ j < i + remaining := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
      intro j h
      simp [parseFindByteFrom] at h
  | succ r ih =>
      intro j h
      unfold parseFindByteFrom at h
      by_cases hit : (bytes.get! i == target) = true
      · simp only [hit, ite_true, Option.some.injEq] at h
        subst h
        constructor <;> omega
      · simp only [hit, Bool.false_eq_true, ite_false] at h
        have hb := ih (i + 1) j h
        omega

/-- A successful range scan returns an index inside `[start, stop)`. -/
private theorem parseFindByteInRange_some_bounds (bytes : ByteArray) (target : UInt8)
    (start stop j : Nat)
    (h : parseFindByteInRange bytes target start stop = some j) :
    start ≤ j ∧ j < stop := by
  have hb := parseFindByteFrom_some_bounds bytes target start (stop - start) j h
  omega

/-- Whether an octet is an RFC 9110 token character. -/
private def parseIsTokenByte (b : UInt8) : Bool :=
  isTokenChar (Char.ofNat b.toNat)

/-- Whether an octet is a permitted field-value octet: HTAB, SP, VCHAR, or obs-text. -/
private def parseIsFieldValueByte (b : UInt8) : Bool :=
  isFieldValueChar (Char.ofNat b.toNat)

/-- Whether every octet in `[start, start + remaining)` is a token octet. -/
private def parseAllTokenBytesFrom (bytes : ByteArray) (start : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => true
  | r + 1 =>
    if parseIsTokenByte (bytes.get! (start + r)) then
      parseAllTokenBytesFrom bytes start r
    else false

/-- Whether every octet in `[start, start + remaining)` is a permitted field-value octet. -/
private def parseAllFieldValueBytesFrom (bytes : ByteArray) (start : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => true
  | r + 1 =>
    if parseIsFieldValueByte (bytes.get! (start + r)) then
      parseAllFieldValueBytesFrom bytes start r
    else false

/-- A token-byte range scan establishes that the character list built from that range carries
only token characters. -/
private theorem parseCharsAuxAllToken_of_bytes (bytes : ByteArray) (start : Nat) :
    ∀ (remaining : Nat) (acc : List Char),
      acc.all isTokenChar = true →
      parseAllTokenBytesFrom bytes start remaining = true →
      (parseCharsFromBytesAux bytes start remaining acc).all isTokenChar = true := by
  intro remaining
  induction remaining with
  | zero =>
      intro acc hAcc _
      exact hAcc
  | succ r ih =>
      intro acc hAcc hBytes
      unfold parseAllTokenBytesFrom at hBytes
      by_cases hByte : parseIsTokenByte (bytes.get! (start + r)) = true
      · simp only [hByte, ite_true] at hBytes
        have hAcc' : (Char.ofNat (bytes.get! (start + r)).toNat :: acc).all isTokenChar = true := by
          rw [List.all_cons]
          have h1 : isTokenChar (Char.ofNat (bytes.get! (start + r)).toNat) = true := by
            simpa [parseIsTokenByte] using hByte
          simp [h1, hAcc]
        have hTail := ih (Char.ofNat (bytes.get! (start + r)).toNat :: acc) hAcc' hBytes
        unfold parseCharsFromBytesAux
        exact hTail
      · simp [hByte] at hBytes

/-- A field-value-byte range scan establishes that the character list built from that range
carries only permitted field-value characters. -/
private theorem parseCharsAuxAllFieldValue_of_bytes (bytes : ByteArray) (start : Nat) :
    ∀ (remaining : Nat) (acc : List Char),
      acc.all isFieldValueChar = true →
      parseAllFieldValueBytesFrom bytes start remaining = true →
      (parseCharsFromBytesAux bytes start remaining acc).all isFieldValueChar = true := by
  intro remaining
  induction remaining with
  | zero =>
      intro acc hAcc _
      exact hAcc
  | succ r ih =>
      intro acc hAcc hBytes
      unfold parseAllFieldValueBytesFrom at hBytes
      by_cases hByte : parseIsFieldValueByte (bytes.get! (start + r)) = true
      · simp only [hByte, ite_true] at hBytes
        have hAcc' : (Char.ofNat (bytes.get! (start + r)).toNat :: acc).all isFieldValueChar = true := by
          rw [List.all_cons]
          have h1 : isFieldValueChar (Char.ofNat (bytes.get! (start + r)).toNat) = true := by
            simpa [parseIsFieldValueByte] using hByte
          simp [h1, hAcc]
        have hTail := ih (Char.ofNat (bytes.get! (start + r)).toNat :: acc) hAcc' hBytes
        unfold parseCharsFromBytesAux
        exact hTail
      · simp [hByte] at hBytes

/-- A successful field-value byte scan makes every scanned octet a permitted field-value octet. -/
private theorem parseAllFieldValueBytes_check (bytes : ByteArray) :
    ∀ (start remaining : Nat),
      parseAllFieldValueBytesFrom bytes start remaining = true →
      ∀ i, start ≤ i → i < start + remaining →
        parseIsFieldValueByte (bytes.get! i) = true := by
  intro start remaining
  induction remaining generalizing start with
  | zero =>
      intro _ i _ hlt
      omega
  | succ r ih =>
      intro h i hi hlt
      unfold parseAllFieldValueBytesFrom at h
      by_cases hByte : parseIsFieldValueByte (bytes.get! (start + r)) = true
      · simp only [hByte, ite_true] at h
        by_cases hEq : i = start + r
        · simpa [hEq] using hByte
        · exact ih start h i hi (by omega)
      · simp [hByte] at h

/-- A range whose every octet is a permitted field-value octet scans true. -/
private theorem parseAllFieldValueBytes_of_forall (bytes : ByteArray) :
    ∀ (start remaining : Nat),
      (∀ i, start ≤ i → i < start + remaining →
        parseIsFieldValueByte (bytes.get! i) = true) →
      parseAllFieldValueBytesFrom bytes start remaining = true := by
  intro start remaining
  induction remaining generalizing start with
  | zero =>
      intro _
      rfl
  | succ r ih =>
      intro h
      unfold parseAllFieldValueBytesFrom
      have hLast := h (start + r) (by omega) (by omega)
      simp only [hLast, ite_true]
      apply ih
      intro i hi hlt
      exact h i (by omega) (by omega)

/-- A subrange of a valid field-value byte range is valid. -/
private theorem parseAllFieldValueBytes_subrange (bytes : ByteArray) (a remaining : Nat)
    (hAll : parseAllFieldValueBytesFrom bytes a remaining = true)
    (a' count : Nat) (hle : a ≤ a') (hend : a' + count ≤ a + remaining) :
    parseAllFieldValueBytesFrom bytes a' count = true := by
  apply parseAllFieldValueBytes_of_forall bytes a' count
  intro i hi hlt
  exact parseAllFieldValueBytes_check bytes a remaining hAll i (by omega) (by omega)

/-- Leading SP/HTAB trimming never moves the start before its input index. -/
private theorem parseTrimLeftFrom_ge (bytes : ByteArray) (i remaining : Nat) :
    i ≤ parseTrimLeftFrom bytes i remaining := by
  induction remaining generalizing i with
  | zero => exact Nat.le_refl i
  | succ r ih =>
    unfold parseTrimLeftFrom
    by_cases hws : isOptionalWhitespaceByte (bytes.get! i) = true
    · simp only [hws, ite_true]
      exact Nat.le_trans (Nat.le_succ i) (ih (i + 1))
    · simp [hws]

/-- Leading SP/HTAB trimming consumes at most the given remaining octets. -/
private theorem parseTrimLeftFrom_le (bytes : ByteArray) (i remaining : Nat) :
    parseTrimLeftFrom bytes i remaining ≤ i + remaining := by
  induction remaining generalizing i with
  | zero => exact Nat.le_refl i
  | succ r ih =>
    unfold parseTrimLeftFrom
    by_cases hws : isOptionalWhitespaceByte (bytes.get! i) = true
    · simp only [hws, ite_true]
      have := ih (i + 1)
      omega
    · simp [hws]

/-- Trailing SP/HTAB trimming never moves the stop past its input index. -/
private theorem parseTrimRightFrom_le (bytes : ByteArray) (stop remaining : Nat) :
    parseTrimRightFrom bytes stop remaining ≤ stop := by
  induction remaining generalizing stop with
  | zero => exact Nat.le_refl stop
  | succ r ih =>
    unfold parseTrimRightFrom
    by_cases hws : isOptionalWhitespaceByte (bytes.get! (stop - 1)) = true
    · simp only [hws, ite_true]
      have := ih (stop - 1)
      omega
    · simp [hws]

/-- Trailing SP/HTAB trimming consumes at most the given remaining octets. -/
private theorem parseTrimRightFrom_ge (bytes : ByteArray) (stop remaining : Nat)
    (h : remaining ≤ stop) : stop - remaining ≤ parseTrimRightFrom bytes stop remaining := by
  induction remaining generalizing stop with
  | zero => simp [parseTrimRightFrom]
  | succ r ih =>
    have hpos : 1 ≤ stop := by omega
    unfold parseTrimRightFrom
    by_cases hws : isOptionalWhitespaceByte (bytes.get! (stop - 1)) = true
    · simp only [hws, ite_true]
      have h1 : r ≤ stop - 1 := by omega
      have hres := ih (stop - 1) h1
      omega
    · simp [hws]

/-- A positive-length character range is nonempty. -/
private theorem parseCharsFromBytesAux_ne_nil (bytes : ByteArray) (start : Nat) :
    ∀ (remaining : Nat) (acc : List Char), 0 < remaining →
      parseCharsFromBytesAux bytes start remaining acc ≠ [] := by
  intro remaining
  induction remaining with
  | zero => intro acc h; omega
  | succ r ih =>
    intro acc _
    cases r with
    | zero =>
      simp [parseCharsFromBytesAux]
    | succ r' =>
      unfold parseCharsFromBytesAux
      exact ih (Char.ofNat (bytes.get! (start + (r' + 1))).toNat :: acc) (by omega)

/-- The validity proof for a header whose name and value char lists have already been checked:
a nonempty token name and a value list whose every character is a permitted field octet.
`String.toList_ofList` connects the `String.ofList` carrier back to those checked lists. -/
private theorem parseHeaderValidOfLists (nameList valueList : List Char)
    (hNonEmpty : nameList ≠ [])
    (hToken : nameList.all isTokenChar = true)
    (hValue : valueList.all isFieldValueChar = true) :
    Header.Valid (String.ofList nameList) (String.ofList valueList) := by
  unfold Header.Valid Header.validateNameValue
  rw [String.toList_ofList, String.toList_ofList]
  have hNotEmp : (String.ofList nameList).isEmpty = false := by
    rw [String.isEmpty_eq_false_iff]
    intro hEq
    exact hNonEmpty ((String.ofList_eq_empty_iff (l := nameList)).mp hEq)
  simp [hNotEmp, hToken, hValue]

/-- Parse one field line range `[start, stop)` from its raw octets. A line starting with SP or
HTAB is obsolete line folding (RFC 9112 §5.2), which is refused rather than joined. The name byte
range must be a token and the raw value byte range may carry only permitted field octets; the raw
value is validated before SP/HTAB are trimmed from its edges, and the trimmed value octets map one
to one onto `Header.value` characters. Each final string is built once from its validated range,
and the header is constructed through the validated public route with the proof of the byte-range
checks. -/
private def parseFieldLineAt (input : ByteArray) (start stop : Nat) : Except Error Header :=
  if start == stop then
    .error (.malformedFieldLine "an empty field line")
  else if isOptionalWhitespaceByte (input.get! start) then
    .error .obsFold
  else
    match hColon : parseFindByteInRange input 58 start stop with
    | none =>
      .error (.malformedFieldLine
        s!"a field line has no colon: {reprStr (bytesText (input.extract start stop))}")
    | some colon =>
      have hBounds : start ≤ colon ∧ colon < stop :=
        parseFindByteInRange_some_bounds input 58 start stop colon hColon
      if hColonStart : colon = start then
        .error (.malformedFieldLine
          s!"a field line has an empty name: {reprStr (bytesText (input.extract start stop))}")
      else
        have hStartLtColon : start < colon := by omega
        let nameLen := colon - start
        if hTokenBytes : parseAllTokenBytesFrom input start nameLen then
          let valueStart := colon + 1
          let rawValueLen := stop - valueStart
          if hRawValueBytes : parseAllFieldValueBytesFrom input valueStart rawValueLen then
            let trimmedStart := parseTrimLeftFrom input valueStart rawValueLen
            let trimmedStop := parseTrimRightFrom input stop (stop - trimmedStart)
            have hStartGe : valueStart ≤ trimmedStart :=
              parseTrimLeftFrom_ge input valueStart rawValueLen
            have hStartLeStop : trimmedStart ≤ stop := by
              have hle := parseTrimLeftFrom_le input valueStart rawValueLen
              omega
            have hStopLe : trimmedStop ≤ stop :=
              parseTrimRightFrom_le input stop (stop - trimmedStart)
            have hOrder : trimmedStart ≤ trimmedStop := by
              have hge := parseTrimRightFrom_ge input stop (stop - trimmedStart)
                (Nat.sub_le stop trimmedStart)
              omega
            have hTrimmedBytes : parseAllFieldValueBytesFrom input trimmedStart
                (trimmedStop - trimmedStart) = true := by
              apply parseAllFieldValueBytes_subrange input valueStart rawValueLen hRawValueBytes
                trimmedStart (trimmedStop - trimmedStart) hStartGe
              omega
            let nameList := parseCharsFromBytes input start colon
            have hNameList :=
              parseCharsAuxAllToken_of_bytes input start nameLen [] (by rfl) hTokenBytes
            let valueList := parseCharsFromBytes input trimmedStart trimmedStop
            have hValueList :=
              parseCharsAuxAllFieldValue_of_bytes input trimmedStart (trimmedStop - trimmedStart)
                [] (by rfl) hTrimmedBytes
            have hNameNonEmpty : nameList ≠ [] :=
              parseCharsFromBytesAux_ne_nil input start nameLen [] (by omega)
            let name := String.ofList nameList
            let value := String.ofList valueList
            .ok (Header.ofValid name value
              (parseHeaderValidOfLists nameList valueList hNameNonEmpty hNameList hValueList))
          else
            .error (.malformedFieldLine
              s!"a field value carries a control character: {reprStr (bytesText (input.extract start stop))}")
        else
          .error (.malformedFieldLine
            s!"a field name is not a token: {reprStr (bytesText (input.extract start colon))}")

/-- Parse `remaining` field lines in order from `cursor` within `[cursor, limit)`, appending each
successful header and stopping at the first refusal. -/
private def parseFieldLinesAt (input : ByteArray) (cursor limit : Nat) (remaining : Nat)
    (headers : Array Header) : Except Error (Array Header) :=
  match remaining with
  | 0 => .ok headers
  | r + 1 =>
    match parseFindCrlfFrom input cursor (limit - cursor) with
    | some c =>
      match parseFieldLineAt input cursor c with
      | .error e => .error e
      | .ok header => parseFieldLinesAt input (c + 2) limit r (headers.push header)
    | none =>
      match parseFieldLineAt input cursor limit with
      | .error e => .error e
      | .ok header => parseFieldLinesAt input limit limit r (headers.push header)

/-- A built-in method matching the exact ASCII spelling in `[start, stop)`, or `none`. -/
private def parseBuiltinMethodFromRange (bytes : ByteArray) (start stop : Nat) : Option Method :=
  match stop - start with
  | 3 =>
    let b0 := bytes.get! start
    let b1 := bytes.get! (start + 1)
    let b2 := bytes.get! (start + 2)
    if b0 == 71 && b1 == 69 && b2 == 84 then some .get
    else if b0 == 80 && b1 == 85 && b2 == 84 then some .put
    else none
  | 4 =>
    let b0 := bytes.get! start
    let b1 := bytes.get! (start + 1)
    let b2 := bytes.get! (start + 2)
    let b3 := bytes.get! (start + 3)
    if b0 == 80 && b1 == 79 && b2 == 83 && b3 == 84 then some .post
    else if b0 == 72 && b1 == 69 && b2 == 65 && b3 == 68 then some .head
    else none
  | 5 =>
    if bytes.get! start == 80 && bytes.get! (start + 1) == 65 &&
        bytes.get! (start + 2) == 84 && bytes.get! (start + 3) == 67 &&
        bytes.get! (start + 4) == 72 then some .patch
    else none
  | 6 =>
    if bytes.get! start == 68 && bytes.get! (start + 1) == 69 &&
        bytes.get! (start + 2) == 76 && bytes.get! (start + 3) == 69 &&
        bytes.get! (start + 4) == 84 && bytes.get! (start + 5) == 69 then some .delete
    else none
  | _ => none

/-- The version for an exact `HTTP/<digit>.<digit>` token in `[start, stop)`, or `none`. -/
private def parseH1VersionRange (bytes : ByteArray) (start stop : Nat) : Option Version :=
  match stop - start with
  | 8 =>
    if bytes.get! start == 72 && bytes.get! (start + 1) == 84 &&
        bytes.get! (start + 2) == 84 && bytes.get! (start + 3) == 80 &&
        bytes.get! (start + 4) == 47 && bytes.get! (start + 6) == 46 then
      let major := bytes.get! (start + 5)
      let minor := bytes.get! (start + 7)
      if parseIsAsciiDecimalByte major && parseIsAsciiDecimalByte minor then
        some { major := major.toNat - 48, minor := some (minor.toNat - 48) }
      else none
    else none
  | _ => none

/-- Parse a request line carrying a non-ASCII octet or invalid UTF-8 by decoding the whole line,
preserving the exact UTF-8 diagnostic and the `String.splitOn` / string-validation behavior of
the text path. Accepted request lines are pure ASCII, so the byte scanner handles every accepted
line. -/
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

/-- Validate the request-line method token in `[start, stop)`: match a built-in spelling on
bytes, otherwise build the token and take the validated extension route. -/
private def parseRequestLineMethod (input : ByteArray) (start stop : Nat) :
    Except Error Method :=
  match parseBuiltinMethodFromRange input start stop with
  | some method => .ok method
  | none =>
    let token := parseRangeText input start stop
    match MethodToken.of? token with
    | some methodToken => .ok (Method.extension methodToken)
    | none => .error (.invalidMethod token)

/-- Parse the request line range `[start, stop)`: exactly two SP octets separating a method
token, origin-form target, and version token, each validated on its own. Any line carrying a
non-ASCII octet takes the decoding path. -/
private def parseRequestLineAt (input : ByteArray) (start stop : Nat) :
    Except Error (Method × String × Version) :=
  if parseHasNonAsciiInRange input start stop then
    parseRequestLine (input.extract start stop)
  else
    match parseFindByteInRange input 32 start stop with
    | none =>
      .error (.malformedRequestLine
        s!"expected '<method> <target> HTTP-version': {reprStr (parseRangeText input start stop)}")
    | some sp1 =>
      match parseFindByteInRange input 32 (sp1 + 1) stop with
      | none =>
        .error (.malformedRequestLine
          s!"expected '<method> <target> HTTP-version': {reprStr (parseRangeText input start stop)}")
      | some sp2 =>
        match parseFindByteInRange input 32 (sp2 + 1) stop with
        | some _ =>
          .error (.malformedRequestLine
            s!"expected '<method> <target> HTTP-version': {reprStr (parseRangeText input start stop)}")
        | none =>
          match parseRequestLineMethod input start sp1 with
          | .error e => .error e
          | .ok method =>
            if parseIsOriginFormTargetRange input (sp1 + 1) sp2 then
              match parseH1VersionRange input (sp2 + 1) stop with
              | some version =>
                .ok (method, parseRangeText input (sp1 + 1) sp2, version)
              | none =>
                .error (.invalidVersion (parseRangeText input (sp2 + 1) stop))
            else
              .error (.invalidTarget (parseRangeText input (sp1 + 1) sp2))

/-- Parse the head content before its terminating CRLFCRLF: refuse more field lines than the
caller allows before validating the request line or any field line, then parse the request line
and each field line in received order. -/
private def parseHeadContent (input : ByteArray) (idx fieldCount maxHeaderFields : Nat) :
    Except Error RequestHead :=
  if fieldCount > maxHeaderFields then
    .error (.tooManyHeaderFields maxHeaderFields)
  else
    match parseFindCrlfFrom input 0 idx with
    | none =>
      match parseRequestLineAt input 0 idx with
      | .error e => .error e
      | .ok (method, target, version) =>
        .ok ({ method := method, target := target, version := version, headers := #[] } : RequestHead)
    | some firstCrlf =>
      match parseRequestLineAt input 0 firstCrlf with
      | .error e => .error e
      | .ok (method, target, version) =>
        match parseFieldLinesAt input (firstCrlf + 2) idx fieldCount #[] with
        | .error e => .error e
        | .ok headers =>
          .ok { method := method, target := target, version := version, headers := headers }

/-- Handle a head whose terminating CRLFCRLF starts at `idx`: refuse a bare LF in the head
before counting field lines, then parse the head content and return the remaining bytes. -/
private def parseRequestHeadFound (input : ByteArray) (maxHeaderFields idx : Nat) :
    Except Error (RequestHead × ByteArray) :=
  let size := idx + 4
  if parseHasBareLfSlice input size then
    .error .bareLf
  else
    let fieldCount := parseCountLfFrom input 0 idx 0
    match parseHeadContent input idx fieldCount maxHeaderFields with
    | .error e => .error e
    | .ok head =>
      let rest := if size == input.size then ByteArray.empty else input.extract size input.size
      .ok (head, rest)

/-- Refuse an input with no head terminator inside `maxHeadBytes`: past the octet bound is
`.headTooLarge` even when a bare line feed is present, otherwise a bare line feed is `.bareLf`
and a short input is `.headIncomplete`. -/
private def parseRequestHeadNotFound (input : ByteArray) (maxHeadBytes : Nat) :
    Except Error (RequestHead × ByteArray) :=
  if input.size > maxHeadBytes then
    .error (.headTooLarge maxHeadBytes)
  else if parseHasBareLfSlice input input.size then
    .error .bareLf
  else
    .error .headIncomplete

/-- Parse one request head and return it with the bytes after it. The caller's `Limits` bound the
head octets through the terminating CRLFCRLF and the number of field lines. A terminator counts
only when all four of its octets lie within `Limits.maxHeadBytes`, so a head ending exactly at the
bound is complete and is never scanned past it. An input that ends inside the head is
`.headIncomplete`, a head with no terminator inside the octet bound is `.headTooLarge`, and bytes
after the head are returned as the remainder for the adapter's body reader or the connection
owner, however many they are. The target is returned exactly as the request line carried it. -/
def parseRequestHead (limits : Http.Wire.Limits) (input : ByteArray) :
    Except Error (RequestHead × ByteArray) :=
  let limit := min input.size limits.maxHeadBytes
  match findHeadEndWithin input limit with
  | some idx => parseRequestHeadFound input limits.maxHeaderFields idx
  | none => parseRequestHeadNotFound input limits.maxHeadBytes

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

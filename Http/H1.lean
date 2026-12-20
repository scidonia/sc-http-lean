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

/-- Whether an octet is outside ASCII (`≥ 0x80`). A line of ASCII octets is valid UTF-8; a line
carrying a higher octet takes the UTF-8 decoding path. -/
private def parseIsNonAsciiByte (b : UInt8) : Bool :=
  if 128 ≤ b.toNat then true else false

private theorem parseIsNonAsciiByte_eq_false (b : UInt8) :
    parseIsNonAsciiByte b = false ↔ b.toNat < 128 := by
  unfold parseIsNonAsciiByte
  split <;> simp_all <;> omega

/-- Optional whitespace at a field value's edge: SP or HTAB only. -/
private def isOptionalWhitespaceByte (b : UInt8) : Bool :=
  b == 32 || b == 9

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

private theorem charOfNat_toNat_of_valid (n : Nat) (h : n.isValidChar) :
    (Char.ofNat n).toNat = n := by
  rw [Char.ofNat]
  rw [dite_eq_left h]
  simp [Char.ofNatAux]

private theorem charOfNat_byte_toNat (b : UInt8) :
    (Char.ofNat b.toNat).toNat = b.toNat := by
  apply charOfNat_toNat_of_valid
  unfold Nat.isValidChar
  have hb : b.toNat < 256 := b.toNat_lt
  omega

private theorem charEqOfNat (b : UInt8) (lit : Char) :
    (Char.ofNat b.toNat == lit) = (b.toNat == lit.toNat) := by
  apply Bool.eq_iff_iff.mpr
  simp only [beq_iff_eq]
  constructor
  · intro h; rw [← charOfNat_byte_toNat b, h]
  · intro h; apply Char.toNat_inj.mp; rw [charOfNat_byte_toNat b]; exact h

private theorem asciiChar_encode (n : Nat) (h : n < 128) :
    String.utf8EncodeChar (Char.ofNat n) = [UInt8.ofNat n] := by
  unfold String.utf8EncodeChar
  have hval : (Char.ofNat n).val.toNat = n := charOfNat_toNat_of_valid n (by
    unfold Nat.isValidChar; omega)
  rw [hval]
  simp [show n ≤ 127 by omega]

private theorem asciiByte_encode (b : UInt8) (h : b.toNat < 128) :
    String.utf8EncodeChar (Char.ofNat b.toNat) = [b] := by
  rw [asciiChar_encode b.toNat h, UInt8.ofNat_toNat]

private theorem get!_of_inBounds (bytes : ByteArray) (i : Nat) (h : i < bytes.size) :
    bytes.get! i = bytes[i] := by
  cases bytes with
  | mk data =>
    simp only [ByteArray.get!]
    have hd : i < data.size := by
      change i < (ByteArray.mk data).size at h
      exact h
    rw [getElem!_pos data i hd]
    rfl

/-- An ASCII range's octets are exactly the UTF-8 encoding of the one-character-per-octet list
built from them. The proof only names that list; the runtime construction uses
`String.ofByteArray`. -/
private theorem parseCharsFromBytesAux_utf8Encode (bytes : ByteArray) (start : Nat) :
    ∀ (remaining : Nat) (acc : List Char),
      start + remaining ≤ bytes.size →
      (∀ j, start ≤ j → j < start + remaining → (bytes.get! j).toNat < 128) →
      (parseCharsFromBytesAux bytes start remaining acc).utf8Encode =
        bytes.extract start (start + remaining) ++ acc.utf8Encode := by
  intro remaining
  induction remaining with
  | zero =>
    intro acc _ _
    simp [parseCharsFromBytesAux]
  | succ r ih =>
    intro acc hbound hAscii
    unfold parseCharsFromBytesAux
    have hboundr : start + r ≤ bytes.size := by omega
    have hAsciir : ∀ j, start ≤ j → j < start + r → (bytes.get! j).toNat < 128 := by
      intro j hj hjlt; exact hAscii j hj (by omega)
    have hlast := hAscii (start + r) (by omega) (by omega)
    let b := bytes.get! (start + r)
    have hpos : start + r < bytes.size := by omega
    have hbget : b = bytes[start + r] := by
      dsimp [b]
      exact get!_of_inBounds bytes (start + r) hpos
    have hrec := ih (Char.ofNat b.toNat :: acc) hboundr hAsciir
    rw [hrec]
    have hcons : (Char.ofNat b.toNat :: acc).utf8Encode =
        (String.utf8EncodeChar (Char.ofNat b.toNat)).toByteArray ++ acc.utf8Encode := by
      rw [List.utf8Encode_cons]
      simp [List.utf8Encode_singleton]
    rw [hcons]
    have henc : (String.utf8EncodeChar (Char.ofNat b.toNat)).toByteArray =
        [bytes[start + r]].toByteArray := by
      rw [asciiByte_encode b hlast, hbget]
    rw [henc]
    rw [← ByteArray.append_assoc]
    rw [ByteArray.extract_eq_extract_append_extract (a := bytes) (i := start)
      (k := start + (r + 1)) (start + r) (by omega) (by omega)]
    rw [show start + (r + 1) = start + r + 1 by omega]
    rw [ByteArray.extract_add_one hpos]

private theorem parseAsciiRange_eq_utf8Encode (bytes : ByteArray) (start stop : Nat)
    (hstop : stop ≤ bytes.size)
    (hAscii : ∀ j, start ≤ j → j < stop → (bytes.get! j).toNat < 128) :
    bytes.extract start stop = (parseCharsFromBytes bytes start stop).utf8Encode := by
  by_cases hle : start ≤ stop
  · unfold parseCharsFromBytes
    rw [parseCharsFromBytesAux_utf8Encode bytes start (stop - start) [] (by omega) (by
      intro j hj hjlt
      exact hAscii j hj (by omega))]
    rw [show start + (stop - start) = stop by omega]
    simp
  · have hrem : stop - start = 0 := by omega
    unfold parseCharsFromBytes
    rw [hrem]
    simp only [parseCharsFromBytesAux, List.utf8Encode_nil]
    rw [ByteArray.extract_eq_empty_iff]
    exact Nat.le_trans (Nat.min_le_left _ _) (by omega)

/-- A validated ASCII range is valid UTF-8, so `String.ofByteArray` is total on it without a
runtime validation pass. -/
private theorem parseAsciiRange_isValidUTF8 (bytes : ByteArray) (start stop : Nat)
    (hstop : stop ≤ bytes.size)
    (hAscii : ∀ j, start ≤ j → j < stop → (bytes.get! j).toNat < 128) :
    (bytes.extract start stop).IsValidUTF8 :=
  ByteArray.IsValidUTF8.intro (parseCharsFromBytes bytes start stop)
    (parseAsciiRange_eq_utf8Encode bytes start stop hstop hAscii)

/-- Constructing a string from a validated ASCII range equals the one-character-per-octet list,
so character-list validity proofs carry over to the byte-constructed string. -/
private theorem parseAsciiRange_string (bytes : ByteArray) (start stop : Nat)
    (hstop : stop ≤ bytes.size)
    (hAscii : ∀ j, start ≤ j → j < stop → (bytes.get! j).toNat < 128) :
    String.ofByteArray (bytes.extract start stop)
        (parseAsciiRange_isValidUTF8 bytes start stop hstop hAscii) =
      String.ofList (parseCharsFromBytes bytes start stop) := by
  apply String.toByteArray_inj.mp
  simp only [String.toByteArray_ofList]
  exact parseAsciiRange_eq_utf8Encode bytes start stop hstop hAscii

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
  let n := b.toNat
  (48 ≤ n && n ≤ 57) || (65 ≤ n && n ≤ 70) || (97 ≤ n && n ≤ 102)

/-- An RFC 3986 `pchar` tested on one octet. -/
private def parseIsPcharByte (b : UInt8) : Bool :=
  let n := b.toNat
  (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122) || (48 ≤ n && n ≤ 57)
    || n == 45 || n == 46 || n == 95 || n == 126
    || n == 33 || n == 36 || n == 38 || n == 39 || n == 40 || n == 41
    || n == 42 || n == 43 || n == 44 || n == 59 || n == 61 || n == 58 || n == 64

/-- An ASCII decimal digit octet. -/
private def parseIsAsciiDecimalByte (b : UInt8) : Bool :=
  let n := b.toNat
  48 ≤ n && n ≤ 57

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

private theorem parseFindHeadEndFrom_some_bounds (input : ByteArray) :
    ∀ (i remaining j : Nat),
      parseFindHeadEndFrom input i remaining = some j →
      i ≤ j ∧ j < i + remaining := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro j h
    simp [parseFindHeadEndFrom] at h
  | succ r ih =>
    intro j h
    unfold parseFindHeadEndFrom at h
    by_cases hit :
        (input.get! i == 13 && input.get! (i + 1) == 10 &&
          input.get! (i + 2) == 13 && input.get! (i + 3) == 10) = true
    · simp only [hit, ite_true, Option.some.injEq] at h
      subst h
      omega
    · simp only [hit, Bool.false_eq_true, ite_false] at h
      have := ih (i + 1) j h
      omega

private def findHeadEndWithin (input : ByteArray) (limit : Nat) : Option Nat :=
  let bound := min input.size limit
  if bound < 4 then none
  else parseFindHeadEndFrom input 0 (bound - 3)

private theorem findHeadEndWithin_some_bound (input : ByteArray) (limit idx : Nat)
    (h : findHeadEndWithin input limit = some idx) : idx + 4 ≤ input.size := by
  unfold findHeadEndWithin at h
  by_cases hsmall : min input.size limit < 4
  · simp only [hsmall, ite_true] at h
    cases h
  · simp only [hsmall, ite_false] at h
    have hb := parseFindHeadEndFrom_some_bounds input 0 (min input.size limit - 3) idx h
    have hmin : min input.size limit ≤ input.size := Nat.min_le_left _ _
    omega

private theorem parseFindByteFrom_some_hit (bytes : ByteArray) (target : UInt8) :
    ∀ (i remaining j : Nat),
      parseFindByteFrom bytes target i remaining = some j →
      bytes.get! j == target := by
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
      exact hit
    · simp only [hit, Bool.false_eq_true, ite_false] at h
      exact ih (i + 1) j h

/-- Whether a line feed in `[0, stop)` is not immediately preceded by a carriage return. -/
private def parseHasBareLfFrom (input : ByteArray) (i : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => false
  | r + 1 =>
    if input.get! i == 10 && (i == 0 || input.get! (i - 1) != 13) then true
    else parseHasBareLfFrom input (i + 1) r

private def parseHasBareLfSlice (input : ByteArray) (stop : Nat) : Bool :=
  parseHasBareLfFrom input 0 stop

private theorem parseHasBareLfFrom_false_no_bare (input : ByteArray) :
    ∀ (i remaining j : Nat),
      parseHasBareLfFrom input i remaining = false →
      i ≤ j → j < i + remaining → input.get! j == 10 → 0 < j := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro j _ _ hlt _
    omega
  | succ r ih =>
    intro j h hj hjlt h10
    unfold parseHasBareLfFrom at h
    by_cases hcond :
        (input.get! i == 10 && (i == 0 || input.get! (i - 1) != 13)) = true
    · simp only [hcond, ite_true, Bool.true_eq_false] at h
    · simp only [hcond, Bool.false_eq_true, ite_false] at h
      by_cases hji : j = i
      · subst j
        have hnot : ¬(i == 0 || input.get! (i - 1) != 13) := by
          intro h2
          apply hcond
          simp [h10, h2]
        have hi0 : ¬ i = 0 := by
          intro h0
          apply hnot
          simp [h0]
        omega
      · exact ih (i + 1) j h (by omega) (by omega) h10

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

private theorem parseFindCrlfFrom_some_bounds (bytes : ByteArray) (i remaining crlf : Nat)
    (h : parseFindCrlfFrom bytes i remaining = some crlf) :
    crlf < i + remaining := by
  unfold parseFindCrlfFrom at h
  cases hf : parseFindByteFrom bytes 10 i remaining with
  | none =>
    rw [hf] at h
    cases h
  | some lf =>
    rw [hf] at h
    simp only [Option.some.injEq] at h
    have hb := parseFindByteFrom_some_bounds bytes 10 i remaining lf hf
    omega

private theorem parseFindCrlfFrom_some_pos (bytes : ByteArray) (i remaining crlf : Nat)
    (hi : 0 < i) (h : parseFindCrlfFrom bytes i remaining = some crlf) :
    crlf + 1 < i + remaining := by
  unfold parseFindCrlfFrom at h
  cases hf : parseFindByteFrom bytes 10 i remaining with
  | none =>
    rw [hf] at h
    cases h
  | some lf =>
    rw [hf] at h
    simp only [Option.some.injEq] at h
    have hb := parseFindByteFrom_some_bounds bytes 10 i remaining lf hf
    omega

/-- Whether an octet is an RFC 9110 token character. -/
private def parseIsTokenByte (b : UInt8) : Bool :=
  let n := b.toNat
  (48 ≤ n && n ≤ 57) || (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)
    || n == 33 || n == 35 || n == 36 || n == 37 || n == 38 || n == 39
    || n == 42 || n == 43 || n == 45 || n == 46 || n == 94 || n == 95
    || n == 96 || n == 124 || n == 126

private theorem parseIsTokenByte_eq (b : UInt8) :
    parseIsTokenByte b = isTokenChar (Char.ofNat b.toNat) := by
  unfold parseIsTokenByte isTokenChar
  rw [charOfNat_byte_toNat b]
  simp only [charEqOfNat]
  simp only [Char.toNat]
  simp

private theorem parseIsTokenByte_ascii (b : UInt8) (h : parseIsTokenByte b = true) :
    b.toNat < 128 := by
  unfold parseIsTokenByte at h
  simp only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq] at h
  omega

/-- Whether an octet is a permitted field-value octet: HTAB, SP, VCHAR, or obs-text. -/
private def parseIsFieldValueByte (b : UInt8) : Bool :=
  let n := b.toNat
  n == 9 || (32 ≤ n && n ≤ 255 && n ≠ 127)

private theorem parseIsFieldValueByte_eq (b : UInt8) :
    parseIsFieldValueByte b = isFieldValueChar (Char.ofNat b.toNat) := by
  unfold parseIsFieldValueByte isFieldValueChar
  rw [charOfNat_byte_toNat b]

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
            rw [← parseIsTokenByte_eq]
            exact hByte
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
            rw [← parseIsFieldValueByte_eq]
            exact hByte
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

/-- A range whose every octet is a token octet scans true. -/
private theorem parseAllTokenBytes_of_forall (bytes : ByteArray) :
    ∀ (start remaining : Nat),
      (∀ i, start ≤ i → i < start + remaining →
        parseIsTokenByte (bytes.get! i) = true) →
      parseAllTokenBytesFrom bytes start remaining = true := by
  intro start remaining
  induction remaining generalizing start with
  | zero =>
      intro _
      rfl
  | succ r ih =>
      intro h
      unfold parseAllTokenBytesFrom
      have hLast := h (start + r) (by omega) (by omega)
      simp only [hLast, ite_true]
      apply ih
      intro i hi hlt
      exact h i (by omega) (by omega)

/-- The result of scanning a field value's raw octets, validating it, and tracking its trimmed
edges and whether any octet is outside ASCII, all in one pass. -/
private structure FieldValueScan where
  ok : Bool
  trimmedStart : Nat
  trimmedStop : Nat
  hasNonAscii : Bool

/-- Scan `[i, i + remaining)` as field-value octets, recording validity, the first and last
non-whitespace octets' bounds, and whether an obs-text octet is present. All octets are visited
once. -/
private def parseScanFieldValueFrom (bytes : ByteArray) (i remaining : Nat)
    (ok : Bool) (started : Bool) (trimmedStart trimmedStop : Nat)
    (hasNonAscii : Bool) : FieldValueScan :=
  match remaining with
  | 0 => { ok := ok, trimmedStart := trimmedStart, trimmedStop := trimmedStop,
           hasNonAscii := hasNonAscii }
  | r + 1 =>
    let b := bytes.get! i
    let ok' := ok && parseIsFieldValueByte b
    let na' := hasNonAscii || parseIsNonAsciiByte b
    if isOptionalWhitespaceByte b then
      parseScanFieldValueFrom bytes (i + 1) r ok' started trimmedStart trimmedStop na'
    else if started then
      parseScanFieldValueFrom bytes (i + 1) r ok' true trimmedStart (i + 1) na'
    else
      parseScanFieldValueFrom bytes (i + 1) r ok' true i (i + 1) na'

/-- A successful field-value scan proves every scanned octet is a permitted field-value octet. -/
private theorem parseScanFieldValueFrom_ok (bytes : ByteArray) :
    ∀ (i remaining : Nat) (ok : Bool) (started : Bool) (ts te : Nat) (na : Bool),
      (parseScanFieldValueFrom bytes i remaining ok started ts te na).ok = true →
      ok = true ∧ ∀ j, i ≤ j → j < i + remaining →
        parseIsFieldValueByte (bytes.get! j) = true := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro ok started ts te na h
    simp only [parseScanFieldValueFrom] at h
    refine ⟨h, by intro j hj hjlt; omega⟩
  | succ r ih =>
    intro ok started ts te na h
    simp only [parseScanFieldValueFrom] at h
    by_cases hws : isOptionalWhitespaceByte (bytes.get! i) = true
    · simp only [hws, ite_true] at h
      have hrec := ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) started ts te
        (na || parseIsNonAsciiByte (bytes.get! i)) h
      rcases hrec with ⟨hok', htail⟩
      have hok : ok = true := (Bool.and_eq_true_iff.mp hok').1
      have hchk : parseIsFieldValueByte (bytes.get! i) = true :=
        (Bool.and_eq_true_iff.mp hok').2
      refine ⟨hok, ?_⟩
      intro j hj hjlt
      by_cases hji : j = i
      · subst j; exact hchk
      · exact htail j (by omega) (by omega)
    · simp only [hws, Bool.false_eq_true, ite_false] at h
      by_cases hst : started = true
      · simp only [hst, ite_true] at h
        have hrec := ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) true ts (i + 1)
          (na || parseIsNonAsciiByte (bytes.get! i)) h
        rcases hrec with ⟨hok', htail⟩
        have hok : ok = true := (Bool.and_eq_true_iff.mp hok').1
        have hchk : parseIsFieldValueByte (bytes.get! i) = true :=
          (Bool.and_eq_true_iff.mp hok').2
        refine ⟨hok, ?_⟩
        intro j hj hjlt
        by_cases hji : j = i
        · subst j; exact hchk
        · exact htail j (by omega) (by omega)
      · simp only [hst, Bool.false_eq_true, ite_false] at h
        have hrec := ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) true i (i + 1)
          (na || parseIsNonAsciiByte (bytes.get! i)) h
        rcases hrec with ⟨hok', htail⟩
        have hok : ok = true := (Bool.and_eq_true_iff.mp hok').1
        have hchk : parseIsFieldValueByte (bytes.get! i) = true :=
          (Bool.and_eq_true_iff.mp hok').2
        refine ⟨hok, ?_⟩
        intro j hj hjlt
        by_cases hji : j = i
        · subst j; exact hchk
        · exact htail j (by omega) (by omega)

/-- A scan reporting no obs-text octet proves every scanned octet is ASCII. -/
private theorem parseScanFieldValueFrom_ascii (bytes : ByteArray) :
    ∀ (i remaining : Nat) (ok : Bool) (started : Bool) (ts te : Nat) (na : Bool),
      (parseScanFieldValueFrom bytes i remaining ok started ts te na).hasNonAscii = false →
      na = false ∧ ∀ j, i ≤ j → j < i + remaining →
        (bytes.get! j).toNat < 128 := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro ok started ts te na h
    simp only [parseScanFieldValueFrom] at h
    refine ⟨h, by intro j hj hjlt; omega⟩
  | succ r ih =>
    intro ok started ts te na h
    simp only [parseScanFieldValueFrom] at h
    by_cases hws : isOptionalWhitespaceByte (bytes.get! i) = true
    · simp only [hws, ite_true] at h
      have hrec := ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) started ts te
        (na || parseIsNonAsciiByte (bytes.get! i)) h
      rcases hrec with ⟨hna', htail⟩
      rw [Bool.or_eq_false_iff] at hna'
      have hb : (bytes.get! i).toNat < 128 :=
        (parseIsNonAsciiByte_eq_false (bytes.get! i)).mp hna'.2
      refine ⟨hna'.1, ?_⟩
      intro j hj hjlt
      by_cases hji : j = i
      · subst j; exact hb
      · exact htail j (by omega) (by omega)
    · simp only [hws, Bool.false_eq_true, ite_false] at h
      by_cases hst : started = true
      · simp only [hst, ite_true] at h
        have hrec := ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) true ts (i + 1)
          (na || parseIsNonAsciiByte (bytes.get! i)) h
        rcases hrec with ⟨hna', htail⟩
        rw [Bool.or_eq_false_iff] at hna'
        have hb : (bytes.get! i).toNat < 128 :=
          (parseIsNonAsciiByte_eq_false (bytes.get! i)).mp hna'.2
        refine ⟨hna'.1, ?_⟩
        intro j hj hjlt
        by_cases hji : j = i
        · subst j; exact hb
        · exact htail j (by omega) (by omega)
      · simp only [hst, Bool.false_eq_true, ite_false] at h
        have hrec := ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) true i (i + 1)
          (na || parseIsNonAsciiByte (bytes.get! i)) h
        rcases hrec with ⟨hna', htail⟩
        rw [Bool.or_eq_false_iff] at hna'
        have hb : (bytes.get! i).toNat < 128 :=
          (parseIsNonAsciiByte_eq_false (bytes.get! i)).mp hna'.2
        refine ⟨hna'.1, ?_⟩
        intro j hj hjlt
        by_cases hji : j = i
        · subst j; exact hb
        · exact htail j (by omega) (by omega)

/-- The trimmed bounds produced by the fused scan stay inside the scanned range in order. -/
private theorem parseScanFieldValueFrom_trim_bounds (bytes : ByteArray) :
    ∀ (stop lo i remaining : Nat) (ok : Bool) (started : Bool) (ts te : Nat) (na : Bool),
      lo ≤ i →
      i + remaining ≤ stop →
      (started = false → ts = stop ∧ te = stop) →
      (started = true → lo ≤ ts ∧ ts < te ∧ te ≤ i) →
      let r := parseScanFieldValueFrom bytes i remaining ok started ts te na
      lo ≤ r.trimmedStart ∧ r.trimmedStart ≤ r.trimmedStop ∧ r.trimmedStop ≤ stop := by
  intro stop lo i remaining
  induction remaining generalizing i with
  | zero =>
    intro ok started ts te na hlo hbound hfalse htrue
    simp only [parseScanFieldValueFrom]
    cases started with
    | false =>
      rcases hfalse rfl with ⟨hts, hte⟩
      rw [hts, hte]
      have hle : lo ≤ stop := by omega
      exact ⟨hle, Nat.le_refl stop, Nat.le_refl stop⟩
    | true =>
      rcases htrue rfl with ⟨h1, h2, h3⟩
      have hle : i ≤ stop := by omega
      exact ⟨h1, Nat.le_of_lt h2, by omega⟩
  | succ r ih =>
    intro ok started ts te na hlo hbound hfalse htrue
    simp only [parseScanFieldValueFrom]
    by_cases hws : isOptionalWhitespaceByte (bytes.get! i) = true
    · simp only [hws, ite_true]
      apply ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) started ts te
        (na || parseIsNonAsciiByte (bytes.get! i))
      · omega
      · omega
      · exact hfalse
      · intro hs
        rcases htrue hs with ⟨h1, h2, h3⟩
        exact ⟨h1, h2, by omega⟩
    · simp only [hws, Bool.false_eq_true, ite_false]
      by_cases hst : started = true
      · simp only [hst, ite_true]
        apply ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) true ts (i + 1)
          (na || parseIsNonAsciiByte (bytes.get! i))
        · omega
        · omega
        · intro hnf; contradiction
        · intro _
          rcases htrue hst with ⟨h1, h2, h3⟩
          exact ⟨h1, by omega, by omega⟩
      · simp only [hst, Bool.false_eq_true, ite_false]
        apply ih (i + 1) (ok && parseIsFieldValueByte (bytes.get! i)) true i (i + 1)
          (na || parseIsNonAsciiByte (bytes.get! i))
        · omega
        · omega
        · intro hnf; contradiction
        · intro _
          exact ⟨hlo, by omega, by omega⟩

/-- Find the first colon in `[i, i + remaining)` while checking that every octet before it is a
token octet: one pass over the field name. -/
private def parseFindColonAndNameTokenFrom (bytes : ByteArray) (i remaining : Nat)
    (tokenOk : Bool) : Option (Nat × Bool) :=
  match remaining with
  | 0 => none
  | r + 1 =>
    let b := bytes.get! i
    if b == 58 then some (i, tokenOk)
    else parseFindColonAndNameTokenFrom bytes (i + 1) r
      (tokenOk && parseIsTokenByte b)

/-- A found colon lies inside the scanned name range. -/
private theorem parseFindColonAndNameTokenFrom_bounds (bytes : ByteArray) :
    ∀ (i remaining : Nat) (tokenOk : Bool) (colon : Nat) (ok : Bool),
      parseFindColonAndNameTokenFrom bytes i remaining tokenOk = some (colon, ok) →
      i ≤ colon ∧ colon < i + remaining := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro tokenOk colon ok h
    simp only [parseFindColonAndNameTokenFrom] at h
    cases h
  | succ r ih =>
    intro tokenOk colon ok h
    simp only [parseFindColonAndNameTokenFrom] at h
    by_cases hc : (bytes.get! i == 58) = true
    · simp only [hc, ite_true, Option.some.injEq, Prod.mk.injEq] at h
      omega
    · simp only [hc, Bool.false_eq_true, ite_false] at h
      have := ih (i + 1) _ colon ok h
      omega

/-- A name scan that reports the token check passed proves every octet before the colon is a
token octet. -/
private theorem parseFindColonAndNameTokenFrom_token (bytes : ByteArray) :
    ∀ (i remaining : Nat) (tokenOk : Bool) (colon : Nat) (ok : Bool),
      parseFindColonAndNameTokenFrom bytes i remaining tokenOk = some (colon, ok) →
      ok = true →
      tokenOk = true ∧
        ∀ j, i ≤ j → j < colon → parseIsTokenByte (bytes.get! j) = true := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro tokenOk colon ok h
    simp only [parseFindColonAndNameTokenFrom] at h
    cases h
  | succ r ih =>
    intro tokenOk colon ok h hok
    simp only [parseFindColonAndNameTokenFrom] at h
    by_cases hc : (bytes.get! i == 58) = true
    · simp only [hc, ite_true, Option.some.injEq, Prod.mk.injEq] at h
      rcases h with ⟨rfl, rfl⟩
      exact ⟨hok, by intro j hj hjlt; omega⟩
    · simp only [hc, Bool.false_eq_true, ite_false] at h
      have hrec := ih (i + 1) _ colon ok h hok
      rcases hrec with ⟨htok, htail⟩
      have hparts : tokenOk = true ∧ parseIsTokenByte (bytes.get! i) = true :=
        Bool.and_eq_true_iff.mp htok
      refine ⟨hparts.1, ?_⟩
      intro j hj hjlt
      by_cases hji : j = i
      · subst j; exact hparts.2
      · exact htail j (by omega) (by omega)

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

/-- Parse one field line range `[start, stop)` from its raw octets in one pass. A line starting
with SP or HTAB is obsolete line folding (RFC 9112 §5.2), which is refused rather than joined. The
colon location and token check share one pass over the name, and the raw value check, left/right
SP/HTAB trim tracking, and obs-text detection share one pass over the value. Each string is built
once from its validated range: token names and ASCII values through `String.ofByteArray`, and
trimmed values carrying obs-text through the one-character-per-octet carrier. -/
private def parseFieldLineAt (input : ByteArray) (start stop : Nat)
    (hstop : stop ≤ input.size) : Except Error Header :=
  if start == stop then
    .error (.malformedFieldLine "an empty field line")
  else if isOptionalWhitespaceByte (input.get! start) then
    .error .obsFold
  else
    match hColon : parseFindColonAndNameTokenFrom input start (stop - start) true with
    | none =>
      .error (.malformedFieldLine
        s!"a field line has no colon: {reprStr (bytesText (input.extract start stop))}")
    | some (colon, nameTokenOk) =>
      have hColonBounds : start ≤ colon ∧ colon < stop := by
        have hb := parseFindColonAndNameTokenFrom_bounds input start (stop - start) true
          colon nameTokenOk hColon
        omega
      if hColonStart : colon = start then
        .error (.malformedFieldLine
          s!"a field line has an empty name: {reprStr (bytesText (input.extract start stop))}")
      else
        have hStartLtColon : start < colon := by omega
        let nameLen := colon - start
        if hNameTokenOk : nameTokenOk = true then
          have hNameTokenPoint : ∀ j, start ≤ j → j < colon →
              parseIsTokenByte (input.get! j) = true :=
            (parseFindColonAndNameTokenFrom_token input start (stop - start) true colon
              nameTokenOk hColon hNameTokenOk).2
          let valueStart := colon + 1
          have hValueStartLe : valueStart ≤ stop := by omega
          let valueScan := parseScanFieldValueFrom input valueStart (stop - valueStart)
            true false stop stop false
          if hValueOk : valueScan.ok = true then
            have hValueOkExpr :
                (parseScanFieldValueFrom input valueStart (stop - valueStart)
                  true false stop stop false).ok = true := by
              simpa only [valueScan] using hValueOk
            have hBounds : valueStart ≤ valueScan.trimmedStart ∧
                valueScan.trimmedStart ≤ valueScan.trimmedStop ∧
                valueScan.trimmedStop ≤ stop := by
              have hRaw := parseScanFieldValueFrom_trim_bounds input stop valueStart
                valueStart (stop - valueStart) true false stop stop false
                (Nat.le_refl valueStart) (by omega) (by intro _; exact ⟨rfl, rfl⟩)
                (by intro h; cases h)
              simpa only [valueScan] using hRaw
            have hRawAll : ∀ j, valueStart ≤ j → j < stop →
                parseIsFieldValueByte (input.get! j) = true := by
              have hres := parseScanFieldValueFrom_ok input valueStart (stop - valueStart)
                true false stop stop false hValueOkExpr
              intro j hj hjlt
              exact hres.2 j hj (by omega)
            let trimmedStart := valueScan.trimmedStart
            let trimmedStop := valueScan.trimmedStop
            have hTrimStartGe : valueStart ≤ trimmedStart := hBounds.1
            have hTrimOrder : trimmedStart ≤ trimmedStop := hBounds.2.1
            have hTrimStopLe : trimmedStop ≤ stop := hBounds.2.2
            have hNameBytes : parseAllTokenBytesFrom input start nameLen = true := by
              apply parseAllTokenBytes_of_forall input start nameLen
              intro i hi hilt
              exact hNameTokenPoint i hi (by omega)
            have hTrimmedBytes : parseAllFieldValueBytesFrom input trimmedStart
                (trimmedStop - trimmedStart) = true := by
              apply parseAllFieldValueBytes_of_forall input trimmedStart
                (trimmedStop - trimmedStart)
              intro i hi hilt
              exact hRawAll i (by omega) (by omega)
            let nameList := parseCharsFromBytes input start colon
            let valueList := parseCharsFromBytes input trimmedStart trimmedStop
            have hNameList : nameList.all isTokenChar = true :=
              parseCharsAuxAllToken_of_bytes input start nameLen [] (by rfl) hNameBytes
            have hValueList : valueList.all isFieldValueChar = true :=
              parseCharsAuxAllFieldValue_of_bytes input trimmedStart
                (trimmedStop - trimmedStart) [] (by rfl) hTrimmedBytes
            have hNameNonEmpty : nameList ≠ [] :=
              parseCharsFromBytesAux_ne_nil input start nameLen [] (by omega)
            have hNameAscii : ∀ j, start ≤ j → j < colon →
                (input.get! j).toNat < 128 := by
              intro j hj hjlt
              exact parseIsTokenByte_ascii (input.get! j) (hNameTokenPoint j hj hjlt)
            let name := String.ofByteArray (input.extract start colon)
              (parseAsciiRange_isValidUTF8 input start colon (by omega) hNameAscii)
            have hNameStr : name = String.ofList nameList :=
              parseAsciiRange_string input start colon (by omega) hNameAscii
            have hAsciiOfFalse : valueScan.hasNonAscii = false →
                ∀ j, valueStart ≤ j → j < stop →
                  (input.get! j).toNat < 128 := by
              intro hna j hj hjlt
              have hnaExpr :
                  (parseScanFieldValueFrom input valueStart (stop - valueStart)
                    true false stop stop false).hasNonAscii = false := by
                simpa only [valueScan] using hna
              exact (parseScanFieldValueFrom_ascii input valueStart (stop - valueStart)
                true false stop stop false hnaExpr).2 j hj (by omega)
            let value :=
              if hObs : valueScan.hasNonAscii = true then
                parseRangeText input trimmedStart trimmedStop
              else
                String.ofByteArray (input.extract trimmedStart trimmedStop)
                  (parseAsciiRange_isValidUTF8 input trimmedStart trimmedStop (by omega)
                    (by
                      intro j hj hjlt
                      have hnaFalse : valueScan.hasNonAscii = false := by
                        cases hval : valueScan.hasNonAscii <;> simp_all
                      exact hAsciiOfFalse hnaFalse j (by omega) (by omega)))
            have hValueStr : value = String.ofList valueList := by
              dsimp only [value]
              by_cases hObs : valueScan.hasNonAscii = true
              · simp only [hObs]
                rfl
              · simp only [hObs]
                have hnaFalse : valueScan.hasNonAscii = false := by
                  cases hval : valueScan.hasNonAscii <;> simp_all
                exact parseAsciiRange_string input trimmedStart trimmedStop (by omega)
                  (by
                    intro j hj hjlt
                    exact hAsciiOfFalse hnaFalse j (by omega) (by omega))
            have hValid : Header.Valid name value := by
              rw [hNameStr, hValueStr]
              exact parseHeaderValidOfLists nameList valueList hNameNonEmpty hNameList hValueList
            .ok (Header.ofValid name value hValid)
          else
            .error (.malformedFieldLine
              s!"a field value carries a control character: {reprStr (bytesText (input.extract start stop))}")
        else
          .error (.malformedFieldLine
            s!"a field name is not a token: {reprStr (bytesText (input.extract start colon))}")

/-- Parse `remaining` field lines in order from `cursor` within `[cursor, limit)`, appending each
successful header and stopping at the first refusal. -/
private def parseFieldLinesAt (input : ByteArray) (cursor limit : Nat)
    (hlimit : limit ≤ input.size) (hcursorLe : cursor ≤ limit) (hcursorPos : 0 < cursor)
    (remaining : Nat) (headers : Array Header) : Except Error (Array Header) :=
  match remaining with
  | 0 => .ok headers
  | r + 1 =>
    match hCrlf : parseFindCrlfFrom input cursor (limit - cursor) with
    | some c =>
      have hcLt : c < limit := by
        have hb := parseFindCrlfFrom_some_bounds input cursor (limit - cursor) c hCrlf
        omega
      have hc2 : c + 2 ≤ limit := by
        have hb := parseFindCrlfFrom_some_pos input cursor (limit - cursor) c hcursorPos hCrlf
        omega
      match parseFieldLineAt input cursor c (by omega) with
      | .error e => .error e
      | .ok header =>
        parseFieldLinesAt input (c + 2) limit hlimit hc2 (by omega) r (headers.push header)
    | none =>
      match parseFieldLineAt input cursor limit hlimit with
      | .error e => .error e
      | .ok header =>
        parseFieldLinesAt input limit limit hlimit (Nat.le_refl limit)
          (by omega) r (headers.push header)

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

/-- One left-to-right pass state over a request line: separator positions, non-ASCII detection,
and the validation states of the method, target, and version segments. -/
private structure RequestLineScan where
  hasNonAscii : Bool
  spaceCount : Nat
  sp1 : Nat
  sp2 : Nat
  methodOk : Bool
  targetOk : Bool
  targetLen : Nat
  targetPercent : Nat
  versionOk : Bool
  versionLen : Nat

private def RequestLineScan.initial : RequestLineScan where
  hasNonAscii := false
  spaceCount := 0
  sp1 := 0
  sp2 := 0
  methodOk := true
  targetOk := true
  targetLen := 0
  targetPercent := 0
  versionOk := true
  versionLen := 0

/-- The expected octet of an `HTTP/<digit>.<digit>` version token at each position. -/
private def parseVersionExpectedByte (index : Nat) (b : UInt8) : Bool :=
  match index with
  | 0 => b == 72
  | 1 => b == 84
  | 2 => b == 84
  | 3 => b == 80
  | 4 => b == 47
  | 5 => parseIsAsciiDecimalByte b
  | 6 => b == 46
  | 7 => parseIsAsciiDecimalByte b
  | _ => false

/-- Advance the fused request-line scan by one octet: detect non-ASCII, locate the first two
spaces, and validate the current method, target, or version segment in place. A third space is
counted so the caller refuses any line that does not have exactly two separators. -/
private def parseRequestLineScanStep (bytes : ByteArray) (i : Nat) (st : RequestLineScan) :
    RequestLineScan :=
  let b := bytes.get! i
  let nonAscii := st.hasNonAscii || parseIsNonAsciiByte b
  let updated :=
    if b == 32 then
      if st.spaceCount == 0 then
        { st with sp1 := i, spaceCount := 1 }
      else if st.spaceCount == 1 then
        let targetOk := st.targetOk && (st.targetLen != 0) && (st.targetPercent == 0)
        { st with sp2 := i, spaceCount := 2, targetOk := targetOk, targetPercent := 0 }
      else
        { st with spaceCount := st.spaceCount + 1 }
    else if st.spaceCount == 0 then
      { st with methodOk := st.methodOk && parseIsTokenByte b }
    else if st.spaceCount == 1 then
      let atStart := st.targetLen == 0
      let okByte :=
        if atStart then b == 47
        else if st.targetPercent > 0 then parseIsAsciiHexDigitByte b
        else if b == 37 then true
        else parseIsPcharByte b || b == 47 || b == 63
      let nextPercent :=
        if atStart then 0
        else if st.targetPercent > 0 then st.targetPercent - 1
        else if b == 37 then 2
        else 0
      { st with targetOk := st.targetOk && okByte, targetLen := st.targetLen + 1, targetPercent := nextPercent }
    else if st.spaceCount == 2 then
      { st with versionOk := st.versionOk && (st.versionLen < 8) && parseVersionExpectedByte st.versionLen b, versionLen := st.versionLen + 1 }
    else
      st
  { updated with hasNonAscii := nonAscii }

private def parseRequestLineScanFrom (bytes : ByteArray) (i remaining : Nat)
    (st : RequestLineScan) : RequestLineScan :=
  match remaining with
  | 0 => st
  | r + 1 => parseRequestLineScanFrom bytes (i + 1) r (parseRequestLineScanStep bytes i st)

private theorem parseRequestLineScanStep_ascii (bytes : ByteArray) (i : Nat)
    (st : RequestLineScan) :
    (parseRequestLineScanStep bytes i st).hasNonAscii = false →
    st.hasNonAscii = false ∧ (bytes.get! i).toNat < 128 := by
  intro h
  unfold parseRequestLineScanStep at h
  simp only at h
  rw [Bool.or_eq_false_iff] at h
  exact ⟨h.1, (parseIsNonAsciiByte_eq_false (bytes.get! i)).mp h.2⟩

/-- A scan that reports no non-ASCII octet proves every scanned octet is ASCII. -/
private theorem parseRequestLineScanFrom_ascii (bytes : ByteArray) :
    ∀ (i remaining : Nat) (st : RequestLineScan),
      (parseRequestLineScanFrom bytes i remaining st).hasNonAscii = false →
      st.hasNonAscii = false ∧
      ∀ j, i ≤ j → j < i + remaining → (bytes.get! j).toNat < 128 := by
  intro i remaining
  induction remaining generalizing i with
  | zero =>
    intro st h
    simp only [parseRequestLineScanFrom] at h
    refine ⟨h, by intro j hj hjlt; omega⟩
  | succ r ih =>
    intro st h
    simp only [parseRequestLineScanFrom] at h
    have hrec := ih (i + 1) (parseRequestLineScanStep bytes i st) h
    rcases hrec with ⟨hstep, htail⟩
    have hb := parseRequestLineScanStep_ascii bytes i st hstep
    refine ⟨hb.1, ?_⟩
    intro j hj hjlt
    by_cases hji : j = i
    · subst j; exact hb.2
    · exact htail j (by omega) (by omega)

private theorem parseRequestLineScanStep_spaces (bytes : ByteArray) (start i : Nat)
    (st : RequestLineScan)
    (hs_le : start ≤ i)
    (hinv1 : st.spaceCount = 1 → start ≤ st.sp1 ∧ st.sp1 < i)
    (hinv2 : 2 ≤ st.spaceCount → start ≤ st.sp1 ∧ st.sp1 < st.sp2 ∧ st.sp2 < i) :
    let st' := parseRequestLineScanStep bytes i st
    (st'.spaceCount = 1 → start ≤ st'.sp1 ∧ st'.sp1 < i + 1) ∧
    (2 ≤ st'.spaceCount → start ≤ st'.sp1 ∧ st'.sp1 < st'.sp2 ∧ st'.sp2 < i + 1) := by
  unfold parseRequestLineScanStep
  simp only
  by_cases hb : (bytes.get! i == 32) = true
  · simp only [hb, ite_true]
    by_cases h0 : (st.spaceCount == 0) = true
    · simp only [h0, ite_true]
      constructor
      · intro _; exact ⟨hs_le, by omega⟩
      · intro h; omega
    · simp only [h0, Bool.false_eq_true, ite_false]
      by_cases h1 : (st.spaceCount == 1) = true
      · simp only [h1, ite_true]
        have hsc : st.spaceCount = 1 := by simpa using h1
        have hprev := hinv1 hsc
        constructor
        · intro h; omega
        · intro _; exact ⟨hprev.1, hprev.2, by omega⟩
      · simp only [h1, Bool.false_eq_true, ite_false]
        have hsc0 : st.spaceCount ≠ 0 := by simpa using h0
        have hsc1 : st.spaceCount ≠ 1 := by simpa using h1
        have hsc2 : 2 ≤ st.spaceCount := by omega
        have hprev := hinv2 hsc2
        constructor
        · intro h; omega
        · intro _; exact ⟨hprev.1, hprev.2.1, by omega⟩
  · simp only [hb, Bool.false_eq_true, ite_false]
    by_cases h0 : (st.spaceCount == 0) = true
    · simp only [h0, ite_true]
      have hsc0 : st.spaceCount = 0 := by simpa using h0
      constructor
      · intro h; omega
      · intro h; omega
    · simp only [h0, Bool.false_eq_true, ite_false]
      by_cases h1 : (st.spaceCount == 1) = true
      · simp only [h1, ite_true]
        have hsc : st.spaceCount = 1 := by simpa using h1
        have hprev := hinv1 hsc
        constructor
        · intro _; exact ⟨hprev.1, by omega⟩
        · intro h; omega
      · simp only [h1, Bool.false_eq_true, ite_false]
        by_cases h2 : (st.spaceCount == 2) = true
        · simp only [h2, ite_true]
          have hsc : st.spaceCount = 2 := by simpa using h2
          have hprev := hinv2 (by omega)
          constructor
          · intro h; omega
          · intro _; exact ⟨hprev.1, hprev.2.1, by omega⟩
        · simp only [h2, Bool.false_eq_true, ite_false]
          have hsc0 : st.spaceCount ≠ 0 := by simpa using h0
          have hsc1 : st.spaceCount ≠ 1 := by simpa using h1
          have hsc2 : st.spaceCount ≠ 2 := by simpa using h2
          have hge : 2 ≤ st.spaceCount := by omega
          have hprev := hinv2 hge
          constructor
          · intro h; omega
          · intro _; exact ⟨hprev.1, hprev.2.1, by omega⟩

/-- A scan that counted exactly two spaces reports ordered space positions inside its range. -/
private theorem parseRequestLineScanFrom_spaces (bytes : ByteArray) :
    ∀ (start i remaining : Nat) (st : RequestLineScan),
      start ≤ i →
      (st.spaceCount = 1 → start ≤ st.sp1 ∧ st.sp1 < i) →
      (2 ≤ st.spaceCount → start ≤ st.sp1 ∧ st.sp1 < st.sp2 ∧ st.sp2 < i) →
      let st' := parseRequestLineScanFrom bytes i remaining st
      (st'.spaceCount = 1 → start ≤ st'.sp1 ∧ st'.sp1 < i + remaining) ∧
      (2 ≤ st'.spaceCount → start ≤ st'.sp1 ∧ st'.sp1 < st'.sp2 ∧
        st'.sp2 < i + remaining) := by
  intro start i remaining
  induction remaining generalizing i with
  | zero =>
    intro st _ h1 h2
    simp only [parseRequestLineScanFrom]
    exact ⟨h1, h2⟩
  | succ r ih =>
    intro st hile h1 h2
    simp only [parseRequestLineScanFrom]
    have hstep := parseRequestLineScanStep_spaces bytes start i st hile h1 h2
    have hrec := ih (i + 1) (parseRequestLineScanStep bytes i st) (by omega) hstep.1 hstep.2
    simpa [Nat.add_assoc, Nat.add_comm 1 r] using hrec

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

/-- Parse the request line range `[start, stop)` in one left-to-right pass: detect any
non-ASCII octet (taking the text decoding path when present), count the two SP separators while
validating the method token, origin-form target, and version token on byte predicates, then apply
the error precedence `malformedRequestLine`, `invalidMethod`, `invalidTarget`, `invalidVersion`.
Accepted ASCII method, target, and version tokens are constructed once from validated ranges. -/
private def parseRequestLineAt (input : ByteArray) (start stop : Nat)
    (hstop : stop ≤ input.size) : Except Error (Method × String × Version) :=
  let scan := parseRequestLineScanFrom input start (stop - start) RequestLineScan.initial
  if hNonAscii : scan.hasNonAscii = true then
    parseRequestLine (input.extract start stop)
  else
    have hScanFalse : scan.hasNonAscii = false := by
      cases hval : scan.hasNonAscii <;> simp_all
    have hAscii : ∀ j, start ≤ j → j < stop → (input.get! j).toNat < 128 := by
      have hres := parseRequestLineScanFrom_ascii input start (stop - start)
        RequestLineScan.initial (by simpa only [scan] using hScanFalse)
      intro j hj hjlt
      exact hres.2 j hj (by omega)
    if hSpaceCount : scan.spaceCount = 2 then
      have hSpacesRaw := parseRequestLineScanFrom_spaces input start start (stop - start)
        RequestLineScan.initial (Nat.le_refl start)
        (by intro h; simp [RequestLineScan.initial] at h)
        (by intro h; simp [RequestLineScan.initial] at h)
      have hSpaces := hSpacesRaw.2 (by
        change 2 ≤ scan.spaceCount
        rw [hSpaceCount]
        exact Nat.le_refl 2)
      have hSpacesScan : start ≤ scan.sp1 ∧ scan.sp1 < scan.sp2 ∧
          scan.sp2 < start + (stop - start) := by
        simpa only [scan] using hSpaces
      have hsp1Le : start ≤ scan.sp1 := hSpacesScan.1
      have hsp1Lt : scan.sp1 < scan.sp2 := hSpacesScan.2.1
      have hStartLeStop : start ≤ stop := by
        by_cases hle : start ≤ stop
        · exact hle
        · have hSub : stop - start = 0 := Nat.sub_eq_zero_of_le (Nat.le_of_not_ge hle)
          have h := hSpacesScan.2.2
          omega
      have hSum : start + (stop - start) = stop := Nat.add_sub_of_le hStartLeStop
      have hsp2Lt : scan.sp2 < stop := by
        have h := hSpacesScan.2.2
        omega
      have hMethodAscii : ∀ j, start ≤ j → j < scan.sp1 →
          (input.get! j).toNat < 128 := by
        intro j hj hjlt
        exact hAscii j hj (by omega)
      let methodResult : Except Error Method :=
        match parseBuiltinMethodFromRange input start scan.sp1 with
        | some method => .ok method
        | none =>
          let token := String.ofByteArray (input.extract start scan.sp1)
            (parseAsciiRange_isValidUTF8 input start scan.sp1 (by omega) hMethodAscii)
          if scan.methodOk then
            match MethodToken.of? token with
            | some methodToken => .ok (Method.extension methodToken)
            | none => .error (.invalidMethod token)
          else
            .error (.invalidMethod token)
      match methodResult with
      | .error e => .error e
      | .ok method =>
        let targetStart := scan.sp1 + 1
        let versionStart := scan.sp2 + 1
        have hTargetAscii : ∀ j, targetStart ≤ j → j < scan.sp2 →
            (input.get! j).toNat < 128 := by
          intro j hj hjlt
          exact hAscii j (by omega) (by omega)
        let target := String.ofByteArray (input.extract targetStart scan.sp2)
          (parseAsciiRange_isValidUTF8 input targetStart scan.sp2 (by omega) hTargetAscii)
        if scan.targetOk then
          if scan.versionOk && (scan.versionLen == 8) then
            let major := (input.get! (versionStart + 5)).toNat - 48
            let minor := (input.get! (versionStart + 7)).toNat - 48
            .ok (method, target, { major := major, minor := some minor })
          else
            have hVersionAscii : ∀ j, versionStart ≤ j → j < stop →
                (input.get! j).toNat < 128 := by
              intro j hj hjlt
              exact hAscii j (by omega) hjlt
            .error (.invalidVersion
              (String.ofByteArray (input.extract versionStart stop)
                (parseAsciiRange_isValidUTF8 input versionStart stop hstop hVersionAscii)))
        else
          .error (.invalidTarget target)
    else
      .error (.malformedRequestLine
        s!"expected '<method> <target> HTTP-version': {reprStr (parseRangeText input start stop)}")

/-- Parse the head content before its terminating CRLFCRLF: refuse more field lines than the
caller allows before validating the request line or any field line, then parse the request line
and each field line in received order. -/
private def parseHeadContent (input : ByteArray) (idx fieldCount maxHeaderFields : Nat)
    (hidx : idx ≤ input.size) (hNoBare : parseHasBareLfSlice input (idx + 4) = false) :
    Except Error RequestHead :=
  if fieldCount > maxHeaderFields then
    .error (.tooManyHeaderFields maxHeaderFields)
  else
    match hCrlf : parseFindCrlfFrom input 0 idx with
    | none =>
      match parseRequestLineAt input 0 idx hidx with
      | .error e => .error e
      | .ok (method, target, version) =>
        .ok ({ method := method, target := target, version := version, headers := #[] } : RequestHead)
    | some firstCrlf =>
      have hFirstPlus2 : firstCrlf + 2 ≤ idx := by
        unfold parseFindCrlfFrom at hCrlf
        cases hfind : parseFindByteFrom input 10 0 idx with
        | none =>
          rw [hfind] at hCrlf
          cases hCrlf
        | some lf =>
          rw [hfind] at hCrlf
          simp only [Option.some.injEq] at hCrlf
          have hb := parseFindByteFrom_some_bounds input 10 0 idx lf hfind
          have h10 := parseFindByteFrom_some_hit input 10 0 idx lf hfind
          have hlfLt : lf < idx := by omega
          have hlfPos : 0 < lf :=
            parseHasBareLfFrom_false_no_bare input 0 (idx + 4) lf hNoBare
              (Nat.zero_le lf) (by omega) h10
          omega
      match parseRequestLineAt input 0 firstCrlf (by omega) with
      | .error e => .error e
      | .ok (method, target, version) =>
        match parseFieldLinesAt input (firstCrlf + 2) idx hidx hFirstPlus2 (by omega)
            fieldCount #[] with
        | .error e => .error e
        | .ok headers =>
          .ok { method := method, target := target, version := version, headers := headers }

/-- Handle a head whose terminating CRLFCRLF starts at `idx`: refuse a bare LF in the head
before counting field lines, then parse the head content and return the remaining bytes. -/
private def parseRequestHeadFound (input : ByteArray) (maxHeaderFields idx : Nat)
    (hBound : idx + 4 ≤ input.size) : Except Error (RequestHead × ByteArray) :=
  let size := idx + 4
  if hBare : parseHasBareLfSlice input size = true then
    .error .bareLf
  else
    have hNoBare : parseHasBareLfSlice input (idx + 4) = false := by
      cases hv : parseHasBareLfSlice input size <;> simp_all
    let fieldCount := parseCountLfFrom input 0 idx 0
    match parseHeadContent input idx fieldCount maxHeaderFields (by omega) hNoBare with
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
  match hFind : findHeadEndWithin input limit with
  | some idx =>
    have hBound : idx + 4 ≤ input.size := findHeadEndWithin_some_bound input limit idx hFind
    parseRequestHeadFound input limits.maxHeaderFields idx hBound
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

/-- Whether a byte is an RFC 9110 field-value octet: HTAB, SP, visible ASCII, or obs-text. For
an ASCII octet this matches `isFieldValueChar`; non-ASCII carrier characters take the character
fallback so each still maps to the single octet its code point names. -/
private def isFieldValueOctet (b : UInt8) : Bool :=
  let n := b.toNat
  n == 9 || (32 ≤ n && n ≤ 255 && n ≠ 127)

/-- A zero-filled output buffer of exactly `size` octets. Emission writes each validated octet at
its direct index, so the write pass performs no per-octet capacity check or growth. -/
private def preallocatedBytes (size : Nat) : ByteArray :=
  ByteArray.mk (Array.replicate size (0 : UInt8))

/-- Write CRLF at `pos` and `pos + 1`. The caller's exact sizing guarantees both indices are in
bounds of the preallocated buffer. -/
private def writeCrlf (out : ByteArray) (pos : Nat) : ByteArray :=
  (out.set! pos 13).set! (pos + 1) 10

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

/-- Validate and write the rest of a response head in one left-to-right pass per component: the
reason phrase's UTF-8 octets, each field's token name and one-character-per-octet value, and the
terminators. `out` is preallocated to the exact total octet count, and every accepted octet is
written at `outPos` directly; the first refused octet returns its typed error, discarding the
partial buffer. `phase` names the part under inspection, `hi` names the field, `pos` is the byte
position in `reason`, `name`, or `value` according to the phase, and `outPos` is the next output
index. -/
private def encodeResponseHeadRest
    (reason : String) (headers : Array Header)
    (hi : Nat) (name value : String) (pos : String.Pos.Raw) (outPos : Nat)
    (phase : EncodePhase) (out : ByteArray) : Except Error ByteArray :=
  match phase with
  | .reason =>
    if h : pos.byteIdx < reason.utf8ByteSize then
      let b := String.getUTF8Byte reason pos (by
        simpa [String.rawEndPos, String.Pos.Raw.lt_iff] using h)
      if b.toNat < 128 then
        if isReasonPhraseByte b then
          encodeResponseHeadRest reason headers 0 "" "" ⟨pos.byteIdx + 1⟩ (outPos + 1) .reason
            (out.set! outPos b)
        else
          .error (.invalidReasonPhrase reason)
      else
        -- Every obs-text octet is a reason-phrase octet.
        encodeResponseHeadRest reason headers 0 "" "" ⟨pos.byteIdx + 1⟩ (outPos + 1) .reason
          (out.set! outPos b)
    else
      let out := writeCrlf out outPos
      let outPos := outPos + 2
      if h0 : 0 < headers.size then
        let header := headers[0]
        if header.name.utf8ByteSize == 0 then
          .error (.invalidHeader .emptyName)
        else
          encodeResponseHeadRest reason headers 0 header.name header.value ⟨0⟩ outPos .name out
      else
        .ok (writeCrlf out outPos)
  | .name =>
    if h : pos.byteIdx < name.utf8ByteSize then
      let b := String.getUTF8Byte name pos (by
        simpa [String.rawEndPos, String.Pos.Raw.lt_iff] using h)
      if b.toNat < 128 then
        if isTokenOctet b then
          encodeResponseHeadRest reason headers hi name value ⟨pos.byteIdx + 1⟩ (outPos + 1)
            .name (out.set! outPos b)
        else
          .error (.invalidHeader (.nonTokenName name))
      else
        .error (.invalidHeader (.nonTokenName name))
    else
      let out := (out.set! outPos 58).set! (outPos + 1) 32
      encodeResponseHeadRest reason headers hi name value ⟨0⟩ (outPos + 2) .value out
  | .value =>
    if h : pos.byteIdx < value.utf8ByteSize then
      let b := String.getUTF8Byte value pos (by
        simpa [String.rawEndPos, String.Pos.Raw.lt_iff] using h)
      if b.toNat < 128 then
        if isFieldValueOctet b then
          encodeResponseHeadRest reason headers hi name value ⟨pos.byteIdx + 1⟩ (outPos + 1)
            .value (out.set! outPos b)
        else
          .error (.invalidHeader (.controlInValue name))
      else
        -- Non-ASCII carrier: decode the character and write the single octet its code point
        -- names, preserving raw obs-text rather than its UTF-8 spelling.
        let c := String.Pos.Raw.get value pos
        have hc : 0 < (String.Pos.Raw.get value pos).utf8Size := Char.utf8Size_pos _
        let next := pos.byteIdx + c.utf8Size
        if isFieldValueChar c then
          encodeResponseHeadRest reason headers hi name value ⟨next⟩ (outPos + 1) .value
            (out.set! outPos (UInt8.ofNat c.toNat))
        else
          .error (.invalidHeader (.controlInValue name))
    else
      let out := writeCrlf out outPos
      let outPos := outPos + 2
      let nextHi := hi + 1
      if hn : nextHi < headers.size then
        let header := headers[nextHi]
        if header.name.utf8ByteSize == 0 then
          .error (.invalidHeader .emptyName)
        else
          encodeResponseHeadRest reason headers nextHi header.name header.value ⟨0⟩ outPos .name
            out
      else
        .ok (writeCrlf out outPos)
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
  match version.minor with
  | some minor =>
    let major := version.major
    if major < 10 && minor < 10 then
      let code := status.code
      if 100 ≤ code && code ≤ 999 then
        let total := 15 + reasonPhrase.utf8ByteSize + 2 + headersByteSize headers 0 0
        let out := preallocatedBytes total
        let out :=
          out.set! 0 72 |>.set! 1 84 |>.set! 2 84 |>.set! 3 80 |>.set! 4 47
            |>.set! 5 (UInt8.ofNat (48 + major))
            |>.set! 6 46
            |>.set! 7 (UInt8.ofNat (48 + minor))
            |>.set! 8 32
            |>.set! 9 (UInt8.ofNat (48 + code / 100))
            |>.set! 10 (UInt8.ofNat (48 + (code / 10) % 10))
            |>.set! 11 (UInt8.ofNat (48 + code % 10))
            |>.set! 12 32
        encodeResponseHeadRest reasonPhrase headers 0 "" "" ⟨0⟩ 13 .reason out
      else
        .error (.statusOutOfRange code)
    else
      .error (.invalidVersion version.toString)
  | none =>
    .error (.invalidVersion version.toString)

end Http.H1

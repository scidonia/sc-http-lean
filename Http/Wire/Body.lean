/-
  Response-head parsing, body framing, and the incremental decoder.

  The decoder is one pure, total transition: bytes in, exactly one of "need more", "here are body
  bytes", "the body ended", or a typed error out. It retains only the unfinished line it is
  reading — the head prefix, a chunk-size line, a chunk-data terminator, or a trailer field —
  and never more than the caller's `Limits.maxHeadBytes`. Body bytes leave as data outcomes and
  are not retained.

  A request body is framed from its head's `Content-Length` or `Transfer-Encoding` fields and
  consumed by the same chunk scanner. Its decoder has no head to read and no close to wait for, so
  bytes after the body are returned as the next request's rather than refused as trailing.

  The head and the decoder share this module because the decoder must recognize the head it
  parses. `Http.Wire.Head` exposes the complete-head and request-head entry points on top of it.
-/
import Http.Value
import Http.Wire.Types

namespace Http.Wire

open Http

/-! ## Byte helpers -/

/-- Whether two bytes at `i` are CRLF. -/
def isCrlfAt (b : ByteArray) (i : Nat) : Bool :=
  i + 1 < b.size && b.get! i == 13 && b.get! (i + 1) == 10

/-- The index of the first CRLFCRLF at or after `start`, which is where a head ends. -/
def findHeadEnd (b : ByteArray) (start : Nat := 0) : Option Nat := Id.run do
  let mut i := start
  while i + 3 < b.size do
    if isCrlfAt b i && isCrlfAt b (i + 2) then
      return some i
    i := i + 1
  return none

/-- The index of the first CRLF at or after `start`, which is where one line ends. -/
def findCrlf (b : ByteArray) (start : Nat := 0) : Option Nat := Id.run do
  let mut i := start
  while i + 1 < b.size do
    if isCrlfAt b i then
      return some i
    i := i + 1
  return none

/-- Split on CRLF. A trailing CRLF yields a final empty piece. -/
def splitCrlf (b : ByteArray) : Array ByteArray := Id.run do
  let mut acc : Array ByteArray := #[]
  let mut start := 0
  let mut i := 0
  while i + 1 < b.size do
    if isCrlfAt b i then
      acc := acc.push (b.extract start i)
      start := i + 2
      i := i + 2
    else
      i := i + 1
  acc := acc.push (b.extract start b.size)
  return acc

/-- Whether a line feed appears without a preceding carriage return. -/
def hasBareLf (b : ByteArray) : Bool := Id.run do
  let mut i := 0
  while i < b.size do
    if b.get! i == 10 && (i == 0 || b.get! (i - 1) != 13) then
      return true
    i := i + 1
  return false

/-- Concatenate body pieces in one pass, so a chunked body is not copied once per chunk. -/
def concatBytes (pieces : Array ByteArray) : ByteArray :=
  ByteArray.mk ((pieces.toList.map (fun piece => piece.toList)).flatten.toArray)

/-- Parse a hexadecimal chunk size, ignoring a chunk extension. -/
def toHexNat? (s : String) : Option Nat :=
  let digit (c : Char) : Option Nat :=
    let n := c.toNat
    if 48 ≤ n && n ≤ 57 then some (n - 48)
    else if 97 ≤ n && n ≤ 102 then some (n - 87)
    else if 65 ≤ n && n ≤ 70 then some (n - 55)
    else none
  let rec go (cs : List Char) (acc : Nat) : Option Nat :=
    match cs with
    | [] => some acc
    | c :: rest =>
      match digit c with
      | some d => go rest (acc * 16 + d)
      | none => none
  if s.isEmpty then none else go s.toList 0

/-! ## Field lines and status lines -/

/-- The index of the first `target` byte in `[i, i + remaining)`, or `none`. The scan walks
indices without copying, so no slice is allocated to search. -/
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

/-- Whether an octet is outside ASCII (`≥ 0x80`). -/
private def parseIsNonAsciiByte (b : UInt8) : Bool :=
  if 128 ≤ b.toNat then true else false

private theorem parseIsNonAsciiByte_eq_false (b : UInt8) :
    parseIsNonAsciiByte b = false ↔ b.toNat < 128 := by
  unfold parseIsNonAsciiByte
  split <;> simp_all <;> omega

/-- An ASCII decimal digit byte. -/
private def isDecimalByte (b : UInt8) : Bool :=
  let n := b.toNat
  48 ≤ n && n ≤ 57

/-- An octet below `0x80`, the range whose UTF-8 encoding is the octet itself. -/
private def isAsciiByte (b : UInt8) : Bool :=
  decide (b.toNat < 128)

private theorem isAsciiByte_true (b : UInt8) : isAsciiByte b = true ↔ b.toNat < 128 := by
  unfold isAsciiByte
  simp

/-- Optional whitespace at a field value's edge: SP or HTAB only. -/
private def isOptionalWhitespaceByte (b : UInt8) : Bool :=
  b == 32 || b == 9

/-- A reason-phrase byte (RFC 9112 §4): HTAB, SP, VCHAR, or obs-text. Every other control
character, including NUL and DEL, is outside the grammar. -/
private def isReasonPhraseByte (b : UInt8) : Bool :=
  let n := b.toNat
  n == 9 || n == 32 || (33 ≤ n && n ≤ 126) || (128 ≤ n && n ≤ 255)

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
  | some s => s
  | none => String.intercalate " " (bytes.toList.map fun b => toString b.toNat)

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
a nonempty token name and a value list whose every character is a permitted field octet. -/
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

/-- Whether every octet in `[start, start + remaining)` is ASCII (`< 0x80`). -/
private def allAsciiBytesFrom (bytes : ByteArray) (start : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => true
  | r + 1 =>
    if isAsciiByte (bytes.get! (start + r)) then
      allAsciiBytesFrom bytes start r
    else false

private theorem allAsciiBytesFrom_ascii (bytes : ByteArray) :
    ∀ (start remaining : Nat),
      allAsciiBytesFrom bytes start remaining = true →
      ∀ j, start ≤ j → j < start + remaining → (bytes.get! j).toNat < 128 := by
  intro start remaining
  induction remaining with
  | zero =>
    intro _ j hj hjlt
    omega
  | succ r ih =>
    intro h j hj hjlt
    unfold allAsciiBytesFrom at h
    by_cases hb : isAsciiByte (bytes.get! (start + r)) = true
    · simp only [hb, ite_true] at h
      by_cases hEq : j = start + r
      · subst hEq
        exact (isAsciiByte_true _).mp hb
      · exact ih h j hj (by omega)
    · simp only [hb, Bool.false_eq_true, ite_false] at h

/-- Whether every octet in `[start, start + remaining)` is a reason-phrase byte. -/
private def allReasonPhraseBytesFrom (bytes : ByteArray) (start : Nat) (remaining : Nat) : Bool :=
  match remaining with
  | 0 => true
  | r + 1 =>
    if isReasonPhraseByte (bytes.get! (start + r)) then
      allReasonPhraseBytesFrom bytes start r
    else false

/-- Parse one field line range `[start, stop)` from its raw octets in one pass. A line starting
with SP or HTAB is obsolete line folding (RFC 9112 §5.2), which is refused rather than joined.
The colon location and token check share one pass over the name, and the raw value check, left/right
SP/HTAB trim tracking, and obs-text detection share one pass over the value. Each string is built
once from its validated range: token names and ASCII values through `String.ofByteArray`, and
trimmed values carrying obs-text through the one-character-per-octet carrier. -/
private def parseFieldLineRange (bytes : ByteArray) (start stop : Nat)
    (hstop : stop ≤ bytes.size) : Except WireError Header :=
  if start == stop then
    .error (.malformedFieldLine "an empty line inside the response head")
  else if isOptionalWhitespaceByte (bytes.get! start) then
    .error .obsFold
  else
    match hColon : parseFindColonAndNameTokenFrom bytes start (stop - start) true with
    | none =>
      .error (.malformedFieldLine
        s!"a field line has no colon: {reprStr (bytesText (bytes.extract start stop))}")
    | some (colon, nameTokenOk) =>
      have hColonBounds : start ≤ colon ∧ colon < stop := by
        have hb := parseFindColonAndNameTokenFrom_bounds bytes start (stop - start) true
          colon nameTokenOk hColon
        omega
      if hColonStart : colon = start then
        .error (.malformedFieldLine
          s!"a field line has an empty name: {reprStr (bytesText (bytes.extract start stop))}")
      else
        have hStartLtColon : start < colon := by omega
        let nameLen := colon - start
        if hNameTokenOk : nameTokenOk = true then
          have hNameTokenPoint : ∀ j, start ≤ j → j < colon →
              parseIsTokenByte (bytes.get! j) = true :=
            (parseFindColonAndNameTokenFrom_token bytes start (stop - start) true colon
              nameTokenOk hColon hNameTokenOk).2
          let valueStart := colon + 1
          have hValueStartLe : valueStart ≤ stop := by omega
          let valueScan := parseScanFieldValueFrom bytes valueStart (stop - valueStart)
            true false stop stop false
          if hValueOk : valueScan.ok = true then
            have hValueOkExpr :
                (parseScanFieldValueFrom bytes valueStart (stop - valueStart)
                  true false stop stop false).ok = true := by
              simpa only [valueScan] using hValueOk
            have hBounds : valueStart ≤ valueScan.trimmedStart ∧
                valueScan.trimmedStart ≤ valueScan.trimmedStop ∧
                valueScan.trimmedStop ≤ stop := by
              have hRaw := parseScanFieldValueFrom_trim_bounds bytes stop valueStart
                valueStart (stop - valueStart) true false stop stop false
                (Nat.le_refl valueStart) (by omega) (by intro _; exact ⟨rfl, rfl⟩)
                (by intro h; cases h)
              simpa only [valueScan] using hRaw
            have hRawAll : ∀ j, valueStart ≤ j → j < stop →
                parseIsFieldValueByte (bytes.get! j) = true := by
              have hres := parseScanFieldValueFrom_ok bytes valueStart (stop - valueStart)
                true false stop stop false hValueOkExpr
              intro j hj hjlt
              exact hres.2 j hj (by omega)
            let trimmedStart := valueScan.trimmedStart
            let trimmedStop := valueScan.trimmedStop
            have hTrimStartGe : valueStart ≤ trimmedStart := hBounds.1
            have hTrimOrder : trimmedStart ≤ trimmedStop := hBounds.2.1
            have hTrimStopLe : trimmedStop ≤ stop := hBounds.2.2
            have hNameBytes : parseAllTokenBytesFrom bytes start nameLen = true := by
              apply parseAllTokenBytes_of_forall bytes start nameLen
              intro i hi hilt
              exact hNameTokenPoint i hi (by omega)
            have hTrimmedBytes : parseAllFieldValueBytesFrom bytes trimmedStart
                (trimmedStop - trimmedStart) = true := by
              apply parseAllFieldValueBytes_of_forall bytes trimmedStart
                (trimmedStop - trimmedStart)
              intro i hi hilt
              exact hRawAll i (by omega) (by omega)
            let nameList := parseCharsFromBytes bytes start colon
            let valueList := parseCharsFromBytes bytes trimmedStart trimmedStop
            have hNameList : nameList.all isTokenChar = true :=
              parseCharsAuxAllToken_of_bytes bytes start nameLen [] (by rfl) hNameBytes
            have hValueList : valueList.all isFieldValueChar = true :=
              parseCharsAuxAllFieldValue_of_bytes bytes trimmedStart
                (trimmedStop - trimmedStart) [] (by rfl) hTrimmedBytes
            have hNameNonEmpty : nameList ≠ [] :=
              parseCharsFromBytesAux_ne_nil bytes start nameLen [] (by omega)
            have hNameAscii : ∀ j, start ≤ j → j < colon →
                (bytes.get! j).toNat < 128 := by
              intro j hj hjlt
              exact parseIsTokenByte_ascii (bytes.get! j) (hNameTokenPoint j hj hjlt)
            let name := String.ofByteArray (bytes.extract start colon)
              (parseAsciiRange_isValidUTF8 bytes start colon (by omega) hNameAscii)
            have hNameStr : name = String.ofList nameList :=
              parseAsciiRange_string bytes start colon (by omega) hNameAscii
            have hAsciiOfFalse : valueScan.hasNonAscii = false →
                ∀ j, valueStart ≤ j → j < stop →
                  (bytes.get! j).toNat < 128 := by
              intro hna j hj hjlt
              have hnaExpr :
                  (parseScanFieldValueFrom bytes valueStart (stop - valueStart)
                    true false stop stop false).hasNonAscii = false := by
                simpa only [valueScan] using hna
              exact (parseScanFieldValueFrom_ascii bytes valueStart (stop - valueStart)
                true false stop stop false hnaExpr).2 j hj (by omega)
            let value :=
              if hObs : valueScan.hasNonAscii = true then
                parseRangeText bytes trimmedStart trimmedStop
              else
                String.ofByteArray (bytes.extract trimmedStart trimmedStop)
                  (parseAsciiRange_isValidUTF8 bytes trimmedStart trimmedStop (by omega)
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
                exact parseAsciiRange_string bytes trimmedStart trimmedStop (by omega)
                  (by
                    intro j hj hjlt
                    exact hAsciiOfFalse hnaFalse j (by omega) (by omega))
            have hValid : Header.Valid name value := by
              rw [hNameStr, hValueStr]
              exact parseHeaderValidOfLists nameList valueList hNameNonEmpty hNameList hValueList
            .ok (Header.ofValid name value hValid)
          else
            .error (.malformedFieldLine
              s!"a field value carries a control character: {reprStr (bytesText (bytes.extract start stop))}")
        else
          .error (.malformedFieldLine
            s!"a field name is not a token: {reprStr (bytesText (bytes.extract start colon))}")

/-- Parse one field line whose bytes are its UTF-8 text. -/
private def parseHeaderLineBytes (line : ByteArray) : Except WireError Header :=
  parseFieldLineRange line 0 line.size (Nat.le_refl line.size)

/-- Parse one field line whose text is its octets' UTF-8 encoding. -/
def parseHeaderLine (line : String) : Except WireError Header :=
  parseHeaderLineBytes line.toUTF8

/-- Parse a status-line version token from `[start, stop)`. An ASCII token is built once through
`String.ofByteArray`; a token with an octet above `0x7F` takes the UTF-8 decoding path so the
diagnostic and refusal match the text grammar. -/
private def parseVersionToken (bytes : ByteArray) (start stop : Nat)
    (hstop : stop ≤ bytes.size) : Except WireError Version :=
  match hAscii : allAsciiBytesFrom bytes start (stop - start) with
  | true =>
    have hAscii' : allAsciiBytesFrom bytes start (stop - start) = true := hAscii
    have hAsciiRange : ∀ j, start ≤ j → j < stop → (bytes.get! j).toNat < 128 := by
      intro j hj hjlt
      have hstartLe : start ≤ stop := by omega
      exact allAsciiBytesFrom_ascii bytes start (stop - start) hAscii' j hj (by omega)
    let token := String.ofByteArray (bytes.extract start stop)
      (parseAsciiRange_isValidUTF8 bytes start stop hstop hAsciiRange)
    match Version.ofString? token with
    | some v => .ok v
    | none => .error (.invalidVersion token)
  | false =>
    match String.fromUTF8? (bytes.extract start stop) with
    | none => .error (.malformedStatusLine "the status-line version token is not UTF-8")
    | some token =>
      match Version.ofString? token with
      | some v => .ok v
      | none => .error (.invalidVersion token)

/-- Parse a status line from the byte range `[lineStart, lineStop)`. The scan finds the version
separator, the optional code separator, and validates the reason phrase over byte ranges without
extracting a line copy. -/
private def parseStatusLineRange (bytes : ByteArray) (lineStart lineStop : Nat)
    (hstop : lineStop ≤ bytes.size) (hline : lineStart ≤ lineStop) :
    Except WireError (Version × Status) :=
  match hfind : parseFindByteFrom bytes 32 lineStart (lineStop - lineStart) with
  | none =>
    .error (.malformedStatusLine
      s!"the status line has no version separator: {reprStr (bytesText (bytes.extract lineStart lineStop))}")
  | some versionEnd =>
    have hb := parseFindByteFrom_some_bounds bytes 32 lineStart
      (lineStop - lineStart) versionEnd hfind
    do
      let version ← parseVersionToken bytes lineStart versionEnd (by omega)
      let codeStart := versionEnd + 1
      let separator? := parseFindByteFrom bytes 32 codeStart (lineStop - codeStart)
      let codeStop := Option.getD separator? lineStop
      if codeStop - codeStart != 3 || !(isDecimalByte (bytes.get! codeStart)
          && isDecimalByte (bytes.get! (codeStart + 1))
          && isDecimalByte (bytes.get! (codeStart + 2))) then
        throw (.invalidStatusCode (bytesText (bytes.extract codeStart codeStop)))
      let b0 := bytes.get! codeStart
      let b1 := bytes.get! (codeStart + 1)
      let b2 := bytes.get! (codeStart + 2)
      let n := (b0.toNat - 48) * 100 + (b1.toNat - 48) * 10 + (b2.toNat - 48)
      let status ←
        match Status.ofNat? n with
        | some status => pure status
        | none => throw (.statusOutOfRange n)
      let reasonStart ←
        match separator? with
        | some i => pure (i + 1)
        | none =>
          throw (.malformedStatusLine "the status line has no separator after the status code")
      if !allReasonPhraseBytesFrom bytes reasonStart (lineStop - reasonStart) then
        throw (.malformedStatusLine
          s!"the reason phrase carries a control character: {reprStr (bytesText (bytes.extract lineStart lineStop))}")
      pure (version, status)

/-- Parse a status line from its bytes. RFC 9112 §4 defines
`status-line = HTTP-version SP status-code SP [ reason-phrase ] CRLF`, where the separator after
the status code is present even when the reason phrase is empty and
`reason-phrase = *( HTAB / SP / VCHAR / obs-text )`. The reason phrase is validated as bytes, so
a raw obs-text octet that is not UTF-8 is content rather than a decoding failure. The status code
is exactly three ASCII digits; a run of digits of any other length, and a non-digit, are malformed
spelling rather than a value to normalize. The version grammar admits the textual `HTTP/2` and
`HTTP/3` status lines because a curl dump can carry them; that is version spelling only and does
not claim HTTP/2 or HTTP/3 framing. -/
private def parseStatusLineBytes (line : ByteArray) : Except WireError (Version × Status) :=
  parseStatusLineRange line 0 line.size (Nat.le_refl line.size) (Nat.zero_le line.size)

/-- Parse a status line from text through the byte parser. -/
def parseStatusLine (line : String) : Except WireError (Version × Status) :=
  parseStatusLineBytes line.toUTF8

/-- The deferred observations of one head pass: the status line, the field lines in order, the
field count, and the first syntax error in each section. Precedence is applied once at the end. -/
private structure HeadPassState where
  statusDone : Bool := false
  statusValue? : Option (Version × Status) := none
  statusError? : Option WireError := none
  fieldError? : Option WireError := none
  headers : Array Header := #[]
  fieldCount : Nat := 0

/-- What one head pass found: the terminator's head end (when discovered), its bounds relative to
the scan start, whether a bare LF occurred in the scanned head, and the deferred line
observations. -/
private structure HeadScan (bytes : ByteArray) (start : Nat) where
  headEnd? : Option Nat
  headEndBounds : ∀ n, headEnd? = some n → start < n ∧ n ≤ bytes.size
  bareLf : Bool
  pass : HeadPassState

/-- Parse one head line range `[start, stop)` from the pass's byte offsets and fold the result
into the deferred pass state. The first line is the status line and every later line is a field
line; the field count limit suppresses further field parsing but the count still drives final
precedence. -/
private def processHeadLine (limits : Limits) (bytes : ByteArray)
    (start stop : Nat) (hstop : stop ≤ bytes.size) (hline : start ≤ stop)
    (st : HeadPassState) : HeadPassState :=
  if !st.statusDone then
    match parseStatusLineRange bytes start stop hstop hline with
    | .error e => { st with statusDone := true, statusError? := some e }
    | .ok value => { st with statusDone := true, statusValue? := some value }
  else
    let count := st.fieldCount + 1
    if count > limits.maxHeaderFields then
      { st with fieldCount := count }
    else
      match st.fieldError? with
      | some _ => { st with fieldCount := count }
      | none =>
        match parseFieldLineRange bytes start stop hstop with
        | .error e => { st with fieldCount := count, fieldError? := some e }
        | .ok header => { st with fieldCount := count, headers := st.headers.push header }

/-- Apply the head error precedence to one pass: field count, then status line, then field lines. -/
private def finishHeadPass (limits : Limits) (st : HeadPassState) :
    Except WireError ResponseHead :=
  if st.fieldCount > limits.maxHeaderFields then
    .error (.tooManyHeaderFields limits.maxHeaderFields)
  else
    match st.statusError? with
    | some e => .error e
    | none =>
      match st.statusValue? with
      | some (version, status) =>
        match st.fieldError? with
        | some e => .error e
        | none => .ok { version := version, status := status, headers := st.headers }
      | none => .error (.malformedStatusLine "a response head has no status line")

/-- One left-to-right pass over `[i, limit)` of `bytes`. It finds CRLF line ends, the terminating
CRLFCRLF when `discover` is true, bare LF bytes, and parses each completed line range as it is
found, deferring errors for precedence. In the bounded case the caller has already validated the
terminating CRLFCRLF, so the final segment after the last CRLF is parsed and no terminator head
end is reported. -/
private def scanPassFrom (limits : Limits) (bytes : ByteArray)
    (limit : Nat) (hlimit : limit ≤ bytes.size) (discover : Bool) (scanStart : Nat)
    (i lineStart : Nat) (bareLf : Bool) (st : HeadPassState)
    (hi : i ≤ limit) (hlineStart : lineStart ≤ i) (hscanI : scanStart ≤ i) :
    HeadScan bytes scanStart :=
  if hlt : i < limit then
    let b := bytes.get! i
    let bareLf' := bareLf || (b == 10 && (i == scanStart || bytes.get! (i - 1) != 13))
    if hcrlf : (b == 13) = true ∧ i + 1 < limit ∧ (bytes.get! (i + 1) == 10) = true then
      have hstop : i ≤ bytes.size := by omega
      let st' := processHeadLine limits bytes lineStart i hstop hlineStart st
      if hterm : discover = true ∧ i + 3 < bytes.size
          ∧ (bytes.get! (i + 2) == 13) = true ∧ (bytes.get! (i + 3) == 10) = true then
        { headEnd? := some (i + 4)
          headEndBounds := by
            intro n hn
            simp only [Option.some.injEq] at hn
            subst hn
            constructor <;> omega
          bareLf := bareLf'
          pass := st' }
      else
        scanPassFrom limits bytes limit hlimit discover scanStart (i + 2) (i + 2) bareLf' st'
          (by omega) (Nat.le_refl _) (by omega)
    else
      scanPassFrom limits bytes limit hlimit discover scanStart (i + 1) lineStart bareLf' st
        (by omega) (by omega) (by omega)
  else
    if discover then
      { headEnd? := none
        headEndBounds := by intro n hn; cases hn
        bareLf := bareLf
        pass := st }
    else
      have hlineFinal : lineStart ≤ limit := by omega
      let st' := processHeadLine limits bytes lineStart limit hlimit hlineFinal st
      { headEnd? := none
        headEndBounds := by intro n hn; cases hn
        bareLf := bareLf
        pass := st' }
termination_by limit - i
decreasing_by all_goals omega

/-- Run the shared discover pass over the whole input. -/
private def scanHeadScan (limits : Limits) (bytes : ByteArray) : HeadScan bytes 0 :=
  scanPassFrom limits bytes bytes.size (Nat.le_refl _) true 0 0 0 false {}
    (Nat.zero_le bytes.size) (Nat.le_refl 0) (Nat.le_refl 0)

/-- Parse one complete head block: the status line, the field lines, and the terminating empty
line. The block must end with CRLFCRLF. -/
def parseHeadBlock (limits : Limits) (block : ByteArray) : Except WireError ResponseHead := do
  if block.size < 4 then
    throw (.malformedHead "a response head is shorter than its terminating CRLFCRLF")
  if !(block.get! (block.size - 4) == 13 && block.get! (block.size - 3) == 10
      && block.get! (block.size - 2) == 13 && block.get! (block.size - 1) == 10) then
    throw (.malformedHead "a response head does not end with CRLFCRLF")
  let prefixEnd := block.size - 4
  let scan := scanPassFrom limits block prefixEnd (Nat.sub_le block.size 4) false 0
    0 0 false {} (Nat.zero_le prefixEnd) (Nat.le_refl 0) (Nat.le_refl 0)
  finishHeadPass limits scan.pass

/-! ## Body framing -/

/-- Every value a header carries for `name`, compared case-insensitively. -/
def headerValues (headers : Array Header) (name : String) : Array String :=
  headers.filterMap fun h => if h.nameEq name then some h.value else none

/-- The first value a header carries for `name`, compared case-insensitively. -/
def headerValue? (headers : Array Header) (name : String) : Option String :=
  (headerValues headers name)[0]?

/-- The transfer codings a `Transfer-Encoding` field section declares: each field value split on
commas, each coding trimmed and lowercased, in received order. -/
private def parseTransferCodings (values : Array String) : List String :=
  values.toList.flatMap fun value =>
    (value.splitOn ",").map fun coding => coding.trimAscii.toString.toLower

/-- Whether a declared coding list is one this library decodes in a response: exactly `chunked`,
or the obsolete `identity, chunked` some peers still emit. Any other list — another coding, a
repeated `chunked`, or `chunked` that is not the final coding — is refused, because the body's
length cannot be decided from it. -/
private def responseChunkedTransferCoding? (codings : List String) : Bool :=
  match codings with
  | ["chunked"] => true
  | ["identity", "chunked"] => true
  | _ => false

/-- Whether a declared coding list is one this library decodes in a request: exactly `chunked`.
The obsolete `identity` prefix is accepted for a response only, so a request that carries it is
refused along with every other list that is not the single coding. -/
private def requestChunkedTransferCoding? (codings : List String) : Bool :=
  match codings with
  | ["chunked"] => true
  | _ => false

/-- The body framing the message announces, or why it is ambiguous: at most one `Content-Length`,
a decimal value, no `Content-Length` together with `Transfer-Encoding`, and transfer codings that
are exactly one `chunked` (an obsolete `identity` may precede it). Any other coding is refused
because this library does not decode it, and a repeated `chunked` is refused because the framing
would be ambiguous (RFC 9112 §6.3, §7).

The framing is validated before the no-body cases are considered. A response that announces
contradictory framing is refused even where no body will be read.

An interim response never carries a final body: statuses 100 through 199 select `.noBody`, and
`.untilClose` is never selected for one. `101 Switching Protocols` is refused outright with
`.unsupportedProtocolSwitch` rather than framed, because this package does not implement a
protocol upgrade. -/
def framingFor (method : Method) (status : Status) (headers : Array Header) :
    Except WireError BodyFraming := do
  let contentLengths := headerValues headers "content-length"
  let transferCodings := headerValues headers "transfer-encoding"
  if contentLengths.size > 1 then
    throw .duplicateContentLength
  let length? ←
    match contentLengths[0]? with
    | none => pure none
    | some text =>
      let trimmed := text.trimAscii.toString
      if !isDecimal trimmed then
        throw (.invalidContentLength text)
      else
        match trimmed.toNat? with
        | some n => pure (some n)
        | none => throw (.invalidContentLength text)
  let chunked ←
    if transferCodings.isEmpty then
      pure false
    else
      match length? with
      | some _ => throw .conflictingFraming
      | none =>
        let codings := parseTransferCodings transferCodings
        if responseChunkedTransferCoding? codings then pure true
        else throw (.unsupportedTransferCoding codings.toArray)
  if status.code == 101 then
    throw .unsupportedProtocolSwitch
  else if method == .head || status.isNoBody || status.isInformational then
    pure .noBody
  else if chunked then
    pure .chunked
  else
    match length? with
    | some n => pure (.fixed n)
    | none => pure .untilClose

/-! ## Recognizing one head -/

/-- What a scan for one head found. -/
inductive HeadProgress where
  /-- The head is complete; `rest` is the input after its terminating CRLFCRLF. -/
  | complete (head : ResponseHead) (rest : ByteArray)
  /-- The input ended inside the head; `retained` is what has arrived. -/
  | incomplete (retained : ByteArray)

/-- What resolving the final response head from a byte stream found. `finalHead` returns a
syntactically valid final head and the bytes after it. A syntactically valid `101` is returned as
a final head without framing validation so the caller applies switch policy; other informational
heads are validated with `framingFor` and skipped before resolution continues. -/
inductive HeadResolution where
  /-- The head scan or an interim head's framing validation failed. -/
  | error (error : WireError)
  /-- Input ended inside the final head; `retained` is its exact unfinished tail. -/
  | incomplete (retained : ByteArray)
  /-- The final response head and the exact bytes after its terminator. -/
  | finalHead (head : ResponseHead) (rest : ByteArray)

/-- Recognize one head in `bytes` through the shared single-pass scanner: one left-to-right byte
pass finds the terminator, bare LF, and every line range and parses each line range from its
offsets with deferred precedence. The terminator size cap, bare-LF check, and parse errors are
applied after the pass in their exact precedence order; no full-head copy is taken on the
accepted path, only the remainder after the head. -/
def scanHead (limits : Limits) (bytes : ByteArray) : Except WireError HeadProgress :=
  match scanHeadScan limits bytes with
  | ⟨headEnd?, _, bareLf, pass⟩ =>
    match headEnd? with
    | some headEnd =>
      if headEnd > limits.maxHeadBytes then
        .error (.headTooLarge limits.maxHeadBytes)
      else if bareLf then
        .error .bareLf
      else
        match finishHeadPass limits pass with
        | .error e => .error e
        | .ok head =>
          let rest := if headEnd == bytes.size then ByteArray.empty
            else bytes.extract headEnd bytes.size
          .ok (.complete head rest)
    | none =>
      if bytes.size > limits.maxHeadBytes then
        .error (.headTooLarge limits.maxHeadBytes)
      else if bareLf then
        .error .bareLf
      else
        .ok (.incomplete bytes)

/-! ## Decoder state and outcomes -/

/-- Where the incremental decoder is. -/
inductive DecoderPhase where
  /-- Reading the response head. -/
  | head
  /-- Reading a Content-Length body; `remaining` bytes are still owed. -/
  | fixed (remaining : Nat)
  /-- Reading a chunk-size line. -/
  | chunkSize
  /-- Reading chunk data; `remaining` bytes are still owed in this chunk. -/
  | chunkData (remaining : Nat)
  /-- Reading the CRLF that ends chunk data. -/
  | chunkDataEnd
  /-- Reading trailer fields until an empty line. -/
  | trailers
  /-- Reading a body that runs to the end of the connection. -/
  | untilClose
  /-- The body ended; the next transition reports the trailer section. -/
  | complete
  /-- The decoder is done and absorbing. -/
  | terminal
deriving Repr, BEq, DecidableEq

/-- The decoder's continuation state. `retainedHead` holds the bytes of an unfinished line — the
head prefix, a chunk-size line, a chunk-data terminator, or a trailer field — and is never larger
than `Limits.maxHeadBytes`. The parsed head is delivered to the caller through `head?` on the
state carried by an outcome. -/
structure DecoderState where
  /-- The request method, which decides a HEAD response's no-body framing. -/
  method : Method := .get
  /-- Where the decoder is. -/
  phase : DecoderPhase := .head
  /-- The unfinished line's bytes, and nothing else. -/
  retainedHead : ByteArray := .empty
  /-- The parsed response head, once one has completed. -/
  head? : Option ResponseHead := none
  /-- Trailer fields accumulated so far. -/
  trailers : Array Header := #[]

namespace DecoderState

/-- A decoder at the start of a response to a `GET` request. Use `initialFor` for another
method. -/
def initial : DecoderState := {}

/-- A decoder at the start of a response to `method`. -/
def initialFor (method : Method) : DecoderState := { method }

/-- A terminal state with no retained head. An empty later input repeats the terminal
observation; any later byte is refused as trailing. -/
def terminal : DecoderState := { phase := .terminal }

end DecoderState

/-- One transition's result. The head, when it has just completed, is on the successor state of
`.needMore` or `.data`; `.terminal` and `.error` carry no successor. -/
inductive DecodeOutcome where
  /-- The input ended before the current line or framing unit completed. -/
  | needMore (next : DecoderState)
  /-- Body bytes, and the state to continue from. The bytes are empty only when a head has just
  become available and the message has nothing to emit before completing. -/
  | data (bytes : ByteArray) (next : DecoderState)
  /-- The body ended; the trailer fields, empty when there were none. -/
  | terminal (trailers : Array Header)
  /-- The input is not a message this framing accepts. -/
  | error (error : WireError)

namespace DecodeOutcome

/-- The successor state of `.needMore` and `.data`; none for `.terminal` and `.error`. -/
def nextState? : DecodeOutcome → Option DecoderState
  | .needMore next => some next
  | .data _ next => some next
  | .terminal _ => none
  | .error _ => none

/-- The body bytes of a `.data` outcome; empty for every other outcome. -/
def emittedBody : DecodeOutcome → ByteArray
  | .data bytes _ => bytes
  | _ => .empty

end DecodeOutcome

namespace Decoder

/-- Read a Content-Length body. Every byte in `input` is body, and bytes beyond the declared
length in the same input are refused rather than silently discarded. -/
def stepFixed (state : DecoderState) (remaining : Nat) (input : ByteArray) : DecodeOutcome :=
  if remaining == 0 then
    if input.size == 0 then
      .data .empty { state with phase := .complete }
    else
      .error (.trailingBytes input.size)
  else if input.size == 0 then
    .needMore { state with phase := .fixed remaining, retainedHead := .empty }
  else if input.size > remaining then
    .error (.trailingBytes (input.size - remaining))
  else
    let next := { state with
      phase := if input.size == remaining then .complete else .fixed (remaining - input.size)
      retainedHead := .empty }
    .data input next

/-- Read a body that runs to the end of the connection. Completion is reported by
`Decoder.endOfInput`. -/
def stepUntilClose (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  if input.size == 0 then
    .needMore { state with phase := .untilClose, retainedHead := .empty }
  else
    .data input { state with phase := .untilClose, retainedHead := .empty }

/-- What one pass over the chunked body found. -/
inductive ChunkScan where
  /-- The input ended inside a chunk-size line, a chunk-data terminator, or a trailer field. -/
  | needMore (phase : DecoderPhase) (retained : ByteArray) (pieces : Array ByteArray)
      (trailers : Array Header)
  /-- The terminal chunk and its trailer section completed; `stop` is the index after it. -/
  | finished (stop : Nat) (pieces : Array ByteArray) (trailers : Array Header)
  /-- The chunked grammar was violated. -/
  | failed (error : WireError)

/-- Consume the chunked body in `bytes` from `start`. It stops at the terminal chunk, at an
incomplete line, or at an error, and returns the body pieces decoded so far. -/
def chunkScan (limits : Limits) (bytes : ByteArray) (start : Nat)
    (phase : DecoderPhase) (trailers : Array Header) (pieces : Array ByteArray) : ChunkScan :=
  Id.run do
    let mut start := start
    let mut phase := phase
    let mut trailers := trailers
    let mut pieces := pieces
    while true do
      match phase with
      | .chunkSize =>
        match findCrlf bytes start with
        | none =>
          let retained := bytes.extract start bytes.size
          if retained.size > limits.maxHeadBytes then
            return .failed (.lineTooLarge limits.maxHeadBytes)
          return .needMore .chunkSize retained pieces trailers
        | some idx =>
          let lineBytes := bytes.extract start idx
          match String.fromUTF8? lineBytes with
          | none => return .failed (.invalidChunkSize "<non-UTF-8 chunk size>")
          | some line =>
            let sizeText := (line.splitOn ";").headD "" |>.trimAscii.toString
            match toHexNat? sizeText with
            | none => return .failed (.invalidChunkSize line)
            | some 0 =>
              start := idx + 2
              phase := .trailers
            | some n =>
              start := idx + 2
              phase := .chunkData n
      | .chunkData remaining =>
        if remaining == 0 then
          return .failed (.invalidChunkSize "0")
        else if start >= bytes.size then
          return .needMore (.chunkData remaining) .empty pieces trailers
        else
          let take := min remaining (bytes.size - start)
          pieces := pieces.push (bytes.extract start (start + take))
          start := start + take
          if take == remaining then
            phase := .chunkDataEnd
          else
            phase := .chunkData (remaining - take)
      | .chunkDataEnd =>
        if start >= bytes.size then
          return .needMore .chunkDataEnd .empty pieces trailers
        else if bytes.get! start != 13 then
          return .failed .chunkDataNotCrlf
        else if start + 1 >= bytes.size then
          let retained := bytes.extract start bytes.size
          if retained.size > limits.maxHeadBytes then
            return .failed (.lineTooLarge limits.maxHeadBytes)
          return .needMore .chunkDataEnd retained pieces trailers
        else if bytes.get! (start + 1) != 10 then
          return .failed .chunkDataNotCrlf
        else
          start := start + 2
          phase := .chunkSize
      | .trailers =>
        match findCrlf bytes start with
        | none =>
          let retained := bytes.extract start bytes.size
          if retained.size > limits.maxHeadBytes then
            return .failed (.lineTooLarge limits.maxHeadBytes)
          return .needMore .trailers retained pieces trailers
        | some idx =>
          if idx == start then
            return .finished (idx + 2) pieces trailers
          else
            let lineBytes := bytes.extract start idx
            match parseHeaderLineBytes lineBytes with
            | .error e => return .failed e
            | .ok header =>
              if trailers.size >= limits.maxHeaderFields then
                return .failed (.tooManyHeaderFields limits.maxHeaderFields)
              trailers := trailers.push header
              start := idx + 2
      | _ =>
        return .failed (.malformedFraming
          "the chunked decoder is in a phase outside the chunk grammar")
    return .failed (.malformedFraming "the chunked decoder stopped without a result")

/-- Read a chunked body from `state`. The head has already completed, so the first outcome for a
body with no data is a `.data` with empty bytes, which carries the head on its successor. -/
def stepChunked (limits : Limits) (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  let bytes := state.retainedHead ++ input
  let base := { state with retainedHead := .empty }
  match chunkScan limits bytes 0 state.phase state.trailers #[] with
  | .failed e => .error e
  | .finished stop pieces trailers =>
    if stop < bytes.size then
      .error (.trailingBytes (bytes.size - stop))
    else
      let data := concatBytes pieces
      let next := { base with phase := .complete, trailers := trailers }
      if data.size == 0 then .data .empty next else .data data next
  | .needMore phase retained pieces trailers =>
    if retained.size > limits.maxHeadBytes then
      .error (.lineTooLarge limits.maxHeadBytes)
    else
      let data := concatBytes pieces
      let next := { base with phase := phase, retainedHead := retained, trailers := trailers }
      if data.size == 0 then .needMore next else .data data next

/-- The resolution result with a proof that an incomplete tail stays within `maxHeadBytes`. -/
private structure ResolveResult (limits : Limits) where
  resolution : HeadResolution
  incompleteBound : ∀ retained, resolution = .incomplete retained →
    retained.size ≤ limits.maxHeadBytes

/-- Resolve the final head starting at byte offset `start`, through the shared single-pass head
scanner. Each head uses its own `maxHeadBytes` and bare-LF checks; up to the first complete head
the cap/bare-LF/parse errors keep `scanHead`'s precedence. A syntactically valid `101` is returned
as `finalHead` without framing validation; any other informational head is validated with
`framingFor` before skipping; a non-informational head is returned as `finalHead`; an unfinished
final tail is returned as exact retained bytes. -/
private def resolveHeadFrom (limits : Limits) (method : Method) (bytes : ByteArray)
    (start : Nat) (hstart : start ≤ bytes.size) : ResolveResult limits :=
  let scan := scanPassFrom limits bytes bytes.size (Nat.le_refl bytes.size) true start
    start start false {} hstart (Nat.le_refl start) (Nat.le_refl start)
  match scan with
  | ⟨headEnd?, headEndBounds, bareLf, pass⟩ =>
    match headEnd? with
    | some headEnd =>
      have hbounds := headEndBounds headEnd rfl
      have hheadEndLe : headEnd ≤ bytes.size := hbounds.2
      if headEnd - start > limits.maxHeadBytes then
        { resolution := .error (.headTooLarge limits.maxHeadBytes)
          incompleteBound := by intro retained h; cases h }
      else if bareLf then
        { resolution := .error .bareLf
          incompleteBound := by intro retained h; cases h }
      else
        match finishHeadPass limits pass with
        | .error e =>
          { resolution := .error e
            incompleteBound := by intro retained h; cases h }
        | .ok head =>
          if head.status.code == 101 then
            let rest := if headEnd == bytes.size then ByteArray.empty
              else bytes.extract headEnd bytes.size
            { resolution := .finalHead head rest
              incompleteBound := by intro retained h; cases h }
          else if head.status.isInformational then
            match framingFor method head.status head.headers with
            | .error e =>
              { resolution := .error e
                incompleteBound := by intro retained h; cases h }
            | .ok _ => resolveHeadFrom limits method bytes headEnd hheadEndLe
          else
            let rest := if headEnd == bytes.size then ByteArray.empty
              else bytes.extract headEnd bytes.size
            { resolution := .finalHead head rest
              incompleteBound := by intro retained h; cases h }
    | none =>
      if hcap : bytes.size - start > limits.maxHeadBytes then
        { resolution := .error (.headTooLarge limits.maxHeadBytes)
          incompleteBound := by intro retained h; cases h }
      else if bareLf then
        { resolution := .error .bareLf
          incompleteBound := by intro retained h; cases h }
      else
        let retained := if start = 0 then bytes else bytes.extract start bytes.size
        { resolution := .incomplete retained
          incompleteBound := by
            intro other hother
            simp only [HeadResolution.incomplete.injEq] at hother
            subst hother
            by_cases h0 : start = 0
            · simp only [retained]
              rw [ite_eq_left h0]
              omega
            · simp only [retained]
              rw [ite_eq_right h0]
              rw [ByteArray.size_extract]
              rw [Nat.min_self]
              omega }
termination_by bytes.size - start
decreasing_by omega

/-- Resolve the final response head from `bytes` through one pass per head, returning the final
head and its exact remainder, the exact unfinished tail, or a typed error. -/
def resolveHead (limits : Limits) (method : Method) (bytes : ByteArray) : HeadResolution :=
  (resolveHeadFrom limits method bytes 0 (Nat.zero_le bytes.size)).resolution

/-- An unresolved final tail returned by `resolveHead` is within the configured head cap. -/
private theorem resolveHead_incomplete_bound (limits : Limits) (method : Method)
    (bytes retained : ByteArray)
    (hr : resolveHead limits method bytes = .incomplete retained) :
    retained.size ≤ limits.maxHeadBytes := by
  unfold resolveHead at hr
  exact (resolveHeadFrom limits method bytes 0 (Nat.zero_le bytes.size)).incompleteBound retained hr

/-- Apply the body transition for an already-parsed final head and its exact remainder, without
re-parsing the head. The head's framing is validated here, so a public decoder still refuses
`101` through `framingFor`. -/
def stepResolvedHead (limits : Limits) (state : DecoderState) (head : ResponseHead)
    (rest : ByteArray) : DecodeOutcome :=
  let next := { state with retainedHead := .empty, head? := some head }
  match framingFor state.method head.status head.headers with
  | .error e => .error e
  | .ok framing =>
    match framing with
    | .noBody =>
      if rest.size == 0 then
        .data .empty { next with phase := .complete }
      else
        .error (.trailingBytes rest.size)
    | .fixed 0 =>
      if rest.size == 0 then
        .data .empty { next with phase := .complete }
      else
        .error (.trailingBytes rest.size)
    | .fixed n => stepFixed { next with phase := .fixed n } n rest
    | .chunked => stepChunked limits { next with phase := .chunkSize, trailers := #[] } rest
    | .untilClose => stepUntilClose next rest

/-- Read the final response head, then choose the body framing and read whatever body bytes the
same input carries. Complete informational heads before the final one — 100 through 199, except
`101 Switching Protocols`, which is refused — are validated and discarded: they are not exposed
through `head?`, their bytes are not retained, and they are never emitted as body. The final head
that completes in this transition is delivered on the successor state of the returned
`.needMore` or `.data`, never on `.terminal`, so the caller always sees it. -/
def stepHead (limits : Limits) (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  let bytes := state.retainedHead ++ input
  match resolveHead limits state.method bytes with
  | .error e => .error e
  | .incomplete retained =>
    .needMore { state with retainedHead := retained }
  | .finalHead head rest => stepResolvedHead limits state head rest

/-- The decoder's one transition. A terminal state returns `.terminal #[]` for empty input and
refuses any later byte as trailing. A `.complete` state reports its trailer section once; bytes
arriving after the message ended are refused rather than discarded. -/
def step (limits : Limits) (state : DecoderState) (input : ByteArray) : DecodeOutcome :=
  match state.phase with
  | .terminal =>
    if input.size == 0 then .terminal #[]
    else .error (.trailingBytes input.size)
  | .complete =>
    if input.size == 0 then .terminal state.trailers
    else .error (.trailingBytes input.size)
  | .head => stepHead limits state input
  | .fixed remaining => stepFixed state remaining input
  | .untilClose => stepUntilClose state input
  | .chunkSize => stepChunked limits state input
  | .chunkData _ => stepChunked limits state input
  | .chunkDataEnd => stepChunked limits state input
  | .trailers => stepChunked limits state input

/-- The transition the peer's end of input causes. A close-delimited body completes here; every
other incomplete framing is a typed error. -/
def endOfInput (state : DecoderState) : DecodeOutcome :=
  match state.phase with
  | .terminal => .terminal #[]
  | .complete => .terminal state.trailers
  | .head => .error .headIncomplete
  | .fixed 0 => .terminal #[]
  | .fixed remaining => .error (.bodyTooShort remaining)
  | .untilClose => .terminal #[]
  | .chunkSize => .error .chunkIncomplete
  | .chunkData _ => .error .chunkIncomplete
  | .chunkDataEnd => .error .chunkIncomplete
  | .trailers => .error .chunkIncomplete

end Decoder

/-! ## Request body framing and decoding -/

/-- How a request announces its body. Absent framing fields mean the request carries no body
bytes, a `Content-Length` fixes the count, and a transfer coding selects chunked framing. This
differs from a response, where absent framing means the body runs to the end of the connection: a
request body on a connection the server keeps cannot be delimited by a close it does not own, so
RFC 9112 §6.3 gives it length zero instead. -/
inductive RequestFraming where
  /-- No body bytes: neither `Content-Length` nor `Transfer-Encoding` is present. -/
  | none
  /-- Exactly `length` body bytes follow the head. -/
  | fixed (length : Nat)
  /-- Chunked transfer coding. -/
  | chunked
deriving Repr, BEq, DecidableEq

/-- The body framing a request's field lines select, or why it is ambiguous or unsupported. The
rules are the request half of RFC 9112 §6.3: at most one `Content-Length`, a decimal count, and
never a `Content-Length` together with a `Transfer-Encoding`. A request's transfer coding must be
exactly one `chunked`; any other list — another coding, a repeated `chunked`, an obsolete
`identity` prefix, or `chunked` that is not the final coding — is refused as unsupported, because
this library decodes nothing else and the framing would otherwise be ambiguous. This verdict is
stricter than the response verdict, which tolerates the obsolete `identity, chunked` some peers
emit. The framing is validated before an absent field can select a body, so a message that
announces contradictory framing is refused rather than read as bodyless.

This verdict reads the framing fields alone, not the request line's version. `Transfer-Encoding`
is defined only for HTTP/1.1 (RFC 9112 §6.1), so a serving adapter that accepts an older request
version must refuse that field itself rather than selecting chunked framing from it. -/
def requestFramingFor (headers : Array Header) : Except WireError RequestFraming := do
  let contentLengths := headerValues headers "content-length"
  let transferCodings := headerValues headers "transfer-encoding"
  if contentLengths.size > 1 then
    throw .duplicateContentLength
  let length? ←
    match contentLengths[0]? with
    | none => pure none
    | some text =>
      let trimmed := text.trimAscii.toString
      if !isDecimal trimmed then
        throw (.invalidContentLength text)
      else
        match trimmed.toNat? with
        | some n => pure (some n)
        | none => throw (.invalidContentLength text)
  if transferCodings.isEmpty then
    match length? with
    | some n => pure (.fixed n)
    | none => pure .none
  else
    match length? with
    | some _ => throw .conflictingFraming
    | none =>
      let codings := parseTransferCodings transferCodings
      if requestChunkedTransferCoding? codings then pure .chunked
      else throw (.unsupportedTransferCoding codings.toArray)

/- An incremental decoder for one request body, framed by `requestFramingFor`. Unlike the response
decoder, its body is bounded by the head's own framing, so no head is read here and no close
delimits a body: bytes after the body belong to the next request on the connection and leave as
`Outcome.completed`'s `rest` rather than as a refusal. -/
namespace RequestBody

/-- The decoder's continuation state. `phase` is one of the framing phases a request body can
reach: `.fixed`, `.chunkSize`, `.chunkData`, `.chunkDataEnd`, `.trailers`, or `.complete`. A
request body has no head to read and no close to wait for, so the response-only phases are never
selected by `initial`; a transition that finds one refuses it with a typed error instead of
guessing a framing. `retained` holds the unfinished line it is reading — a chunk-size line, a
chunk-data terminator, or a trailer field — and never more than `Limits.maxHeadBytes`. Body bytes
leave as `Outcome.data` and are not retained. -/
structure State where
  /-- Where the decoder is. -/
  phase : DecoderPhase := .complete
  /-- The unfinished line's bytes, and nothing else. -/
  retained : ByteArray := .empty
  /-- Trailer fields accumulated so far. -/
  trailers : Array Header := #[]

/-- A decoder at the start of a request body framed by `framing`. A body with no bytes starts at
`.complete`, whose first transition reports its (empty) end. -/
def initial : RequestFraming → State
  | .none => { phase := .complete }
  | .fixed 0 => { phase := .complete }
  | .fixed n => { phase := .fixed n }
  | .chunked => { phase := .chunkSize }

/-- One transition's result. `needMore` and `data` consume all of the input they are given;
`data` is never empty because nothing is written when a framing unit completes without bytes.
`completed` carries the body's final bytes, the trailer fields, and the input beyond the body, which
belongs to the next request on the connection and is not a refusal. -/
inductive Outcome where
  /-- The input ended before the body's framing unit completed. -/
  | needMore (next : State)
  /-- Body bytes, and the state to continue from. -/
  | data (bytes : ByteArray) (next : State)
  /-- The body ended: its final bytes, its trailer fields, and the input beyond it. -/
  | completed (bytes : ByteArray) (trailers : Array Header) (rest : ByteArray)
  /-- The input is not a request body this framing accepts. -/
  | error (error : WireError)

/-- Read a `Content-Length` body. Every input byte up to the declared count is body; bytes beyond
the count are the next request's, so they leave as `end`'s `rest` instead of being discarded or
refused. -/
def stepFixed (state : State) (remaining : Nat) (input : ByteArray) : Outcome :=
  if remaining == 0 then
    .completed .empty #[] input
  else if input.size == 0 then
    .needMore { state with phase := .fixed remaining }
  else if input.size >= remaining then
    .completed (input.extract 0 remaining) #[] (input.extract remaining input.size)
  else
    .data input { state with phase := .fixed (remaining - input.size) }

/-- Read a chunked body from `state` through the shared chunk scanner, which already enforces the
chunk grammar, the trailer field cap, and the retained-line bound. The scan stops at the terminal
chunk, at an incomplete line, or at an error; whatever follows the terminal chunk is the next
request's bytes. -/
def stepChunked (limits : Limits) (state : State) (input : ByteArray) : Outcome :=
  let bytes := state.retained ++ input
  match Decoder.chunkScan limits bytes 0 state.phase state.trailers #[] with
  | .failed e => .error e
  | .finished stop pieces trailers =>
    .completed (concatBytes pieces) trailers (bytes.extract stop bytes.size)
  | .needMore phase retained pieces trailers =>
    let next := { state with phase := phase, retained := retained, trailers := trailers }
    let data := concatBytes pieces
    if data.size == 0 then .needMore next else .data data next

/-- The decoder's one transition. A `.complete` state reports the body's end, with all of the
input as the next request's bytes. The response-only phases are refused: a request body is never
close-delimited, and a request body decoder never reads a head. -/
def step (limits : Limits) (state : State) (input : ByteArray) : Outcome :=
  match state.phase with
  | .complete => .completed .empty state.trailers input
  | .fixed remaining => stepFixed state remaining input
  | .chunkSize => stepChunked limits state input
  | .chunkData _ => stepChunked limits state input
  | .chunkDataEnd => stepChunked limits state input
  | .trailers => stepChunked limits state input
  | .terminal =>
    if input.size == 0 then .completed .empty #[] .empty
    else .error (.trailingBytes input.size)
  | .head =>
    .error (.malformedFraming "the request body decoder cannot be reading a response head")
  | .untilClose =>
    .error (.malformedFraming "a request body is never delimited by the connection's close")

/-- The transition the peer's end of input causes. A body whose framing unit is complete ends
here; a fixed body that still owes bytes and a chunked body inside its grammar are typed errors,
so a truncated body is never passed off as a short one. -/
def endOfInput (state : State) : Outcome :=
  match state.phase with
  | .complete => .completed .empty state.trailers .empty
  | .fixed 0 => .completed .empty #[] .empty
  | .fixed remaining => .error (.bodyTooShort remaining)
  | .chunkSize => .error .chunkIncomplete
  | .chunkData _ => .error .chunkIncomplete
  | .chunkDataEnd => .error .chunkIncomplete
  | .trailers => .error .chunkIncomplete
  | .terminal => .completed .empty #[] .empty
  | .head =>
    .error (.malformedFraming "the request body decoder cannot be reading a response head")
  | .untilClose =>
    .error (.malformedFraming "a request body is never delimited by the connection's close")

end RequestBody

/-! ## Bounds and absorption -/

/-- The head scan keeps an unfinished head within the configured cap, or reports a typed error. -/
private theorem scanHead_incomplete_bound (limits : Limits) (bytes retained : ByteArray)
    (hr : scanHead limits bytes = .ok (.incomplete retained)) :
    retained.size ≤ limits.maxHeadBytes := by
  unfold scanHead at hr
  cases hf : scanHeadScan limits bytes with
  | mk headEnd? _ bareLf pass =>
    cases headEnd? with
    | some headEnd =>
        rw [hf] at hr
        dsimp only at hr
        by_cases h1 : headEnd > limits.maxHeadBytes
        · rw [ite_eq_left h1] at hr
          simp at hr
        · rw [ite_eq_right h1] at hr
          by_cases h2 : bareLf = true
          · rw [ite_eq_left h2] at hr
            simp at hr
          · rw [ite_eq_right h2] at hr
            cases hp : finishHeadPass limits pass with
            | error e =>
                rw [hp] at hr
                simp at hr
            | ok head =>
                rw [hp] at hr
                simp at hr
    | none =>
        rw [hf] at hr
        dsimp only at hr
        by_cases h1 : bytes.size > limits.maxHeadBytes
        · rw [ite_eq_left h1] at hr
          simp at hr
        · rw [ite_eq_right h1] at hr
          by_cases h2 : bareLf = true
          · rw [ite_eq_left h2] at hr
            simp at hr
          · rw [ite_eq_right h2] at hr
            simp only [Except.ok.injEq, HeadProgress.incomplete.injEq] at hr
            subst hr
            omega

/-- A Content-Length step never retains more head octets than its incoming state did. -/
private theorem stepFixed_preserves_bound (limits : Limits) (state : DecoderState)
    (remaining : Nat) (input : ByteArray)
    (h : state.retainedHead.size ≤ limits.maxHeadBytes) :
    (match (Decoder.stepFixed state remaining input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepFixed
  by_cases h0 : (remaining == 0) = true
  · rw [ite_eq_left h0]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
      simpa using h
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]
  · rw [ite_eq_right h0]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
      simp
    · rw [ite_eq_right hi]
      by_cases hgt : input.size > remaining
      · rw [ite_eq_left hgt]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right hgt]
        simp only [DecodeOutcome.nextState?]
        simp

/-- A close-delimited step retains no head bytes at all. -/
private theorem stepUntilClose_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepUntilClose state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepUntilClose
  by_cases hi : (input.size == 0) = true
  · rw [ite_eq_left hi]
    simp only [DecodeOutcome.nextState?]
    simp
  · rw [ite_eq_right hi]
    simp only [DecodeOutcome.nextState?]
    simp

/-- A chunked step either finishes with no retained head or keeps an unfinished line only after
checking it against the cap. -/
private theorem stepChunked_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepChunked limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepChunked
  dsimp only
  cases hs : Decoder.chunkScan limits (state.retainedHead ++ input) 0 state.phase
      state.trailers #[] with
  | failed e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | finished stop pieces trailers =>
      dsimp only
      by_cases ht : stop < (state.retainedHead ++ input).size
      · rw [ite_eq_left ht]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right ht]
        by_cases hd : ((concatBytes pieces).size == 0) = true
        · rw [ite_eq_left hd]
          simp only [DecodeOutcome.nextState?]
          simp
        · rw [ite_eq_right hd]
          simp only [DecodeOutcome.nextState?]
          simp
  | needMore phase retained pieces trailers =>
      dsimp only
      by_cases hb : retained.size > limits.maxHeadBytes
      · rw [ite_eq_left hb]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right hb]
        by_cases hd : ((concatBytes pieces).size == 0) = true
        · rw [ite_eq_left hd]
          simp only [DecodeOutcome.nextState?]
          omega
        · rw [ite_eq_right hd]
          simp only [DecodeOutcome.nextState?]
          omega

/-- A resolved-head body step retains no head bytes except what its body transition keeps within
the cap (chunked/trailer bounds). -/
private theorem stepResolvedHead_preserves_bound (limits : Limits) (state : DecoderState)
    (head : ResponseHead) (rest : ByteArray) :
    (match (Decoder.stepResolvedHead limits state head rest).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepResolvedHead
  dsimp only
  cases hf : framingFor state.method head.status head.headers with
  | error e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | ok framing =>
      cases framing with
      | noBody =>
          dsimp only
          by_cases hr : (rest.size == 0) = true
          · rw [ite_eq_left hr]
            simp only [DecodeOutcome.nextState?]
            simp
          · rw [ite_eq_right hr]
            simp only [DecodeOutcome.nextState?]
      | fixed n =>
          cases n with
          | zero =>
              dsimp only
              by_cases hr : (rest.size == 0) = true
              · rw [ite_eq_left hr]
                simp only [DecodeOutcome.nextState?]
                simp
              · rw [ite_eq_right hr]
                simp only [DecodeOutcome.nextState?]
          | succ k =>
              dsimp only
              exact stepFixed_preserves_bound limits
                { method := state.method, phase := DecoderPhase.fixed (Nat.succ k),
                  retainedHead := ByteArray.empty, head? := some head,
                  trailers := state.trailers } (Nat.succ k) rest (by simp)
      | chunked =>
          dsimp only
          exact stepChunked_preserves_bound limits
            { method := state.method, phase := DecoderPhase.chunkSize,
              retainedHead := ByteArray.empty, head? := some head,
              trailers := #[] } rest
      | untilClose =>
          dsimp only
          exact stepUntilClose_preserves_bound limits
            { method := state.method, phase := state.phase,
              retainedHead := ByteArray.empty, head? := some head,
              trailers := state.trailers } rest

/-- A head step either keeps the incomplete head within the cap or hands the body to framing
whose successors retain no head bytes. -/
private theorem stepHead_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepHead limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepHead
  dsimp only
  cases hres : Decoder.resolveHead limits state.method (state.retainedHead ++ input) with
  | error e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | incomplete retained =>
      dsimp only
      have hb := Decoder.resolveHead_incomplete_bound limits state.method
        (state.retainedHead ++ input) retained hres
      simp only [DecodeOutcome.nextState?]
      simpa using hb
  | finalHead head rest =>
      dsimp only
      exact stepResolvedHead_preserves_bound limits state head rest

/-- An incremental transition never retains more head octets than the caller-configured cap;
excess input becomes a typed size-limit error rather than retained memory.

This bounds the successor state's retained head only. Transient slices the scan takes from the
current input — a chunk-size line or a field line it inspects before deciding — are bounded by
the input chunk the caller supplies, the adapter's configured read size, and are not kept on any
continuation. -/
theorem step_preserves_head_bound
    (limits : Limits) (state : DecoderState) (input : ByteArray)
    (h : state.retainedHead.size ≤ limits.maxHeadBytes) :
    (match (Decoder.step limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  obtain ⟨method, phase, retainedHead, head?, trailers⟩ := state
  have h' : retainedHead.size ≤ limits.maxHeadBytes := h
  cases phase
  · exact stepHead_preserves_bound limits
      { method := method, phase := DecoderPhase.head, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepFixed_preserves_bound limits
      { method := method, phase := DecoderPhase.fixed _, retainedHead := retainedHead,
        head? := head?, trailers := trailers } _ input h'
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.chunkSize, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.chunkData _, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.chunkDataEnd, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepChunked_preserves_bound limits
      { method := method, phase := DecoderPhase.trailers, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · exact stepUntilClose_preserves_bound limits
      { method := method, phase := DecoderPhase.untilClose, retainedHead := retainedHead,
        head? := head?, trailers := trailers } input
  · dsimp only [Decoder.step]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]
  · dsimp only [Decoder.step]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]

/-- A terminal decoder has no message remainder to consume: empty input repeats the terminal
observation, while every non-empty later input is refused as bytes beyond this one exchange.
It never emits another body event. -/
theorem step_from_terminal_rejects_later_bytes
    (limits : Limits) (state : DecoderState) (input : ByteArray)
    (h : state.phase = DecoderPhase.terminal) :
    Decoder.step limits state input =
      if input.size == 0 then .terminal #[]
      else .error (.trailingBytes input.size) := by
  unfold Decoder.step
  rw [h]

end Http.Wire

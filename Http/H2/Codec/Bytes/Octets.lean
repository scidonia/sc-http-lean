/-
  Byte-range octet conversion and ASCII comparison helpers for the pure HTTP/2 core.

  `Http.Header` stores a field value as one character per octet, while HPACK and the wire carry
  raw octets. These helpers convert between the two representations without building
  intermediate character lists: an all-ASCII byte array becomes a string directly, and a byte
  above 0x7F becomes the character of the same code point. `storedOctets` is the inverse for
  the octet carrier, using the string's UTF-8 bytes when every character is ASCII and
  truncating each code point to its low octet otherwise.
-/
namespace Http.H2.Codec.Bytes

/-- Whether every byte of the array is at most 0x7F. -/
def isAsciiBytes (bytes : ByteArray) : Bool :=
  Id.run do
    for i in [:bytes.size] do
      if bytes.get! i > 0x7F then
        return false
    return true

/-- Whether the array is nonempty and starts with `byte`. -/
def startsWithByte (bytes : ByteArray) (byte : UInt8) : Bool :=
  bytes.size != 0 && bytes.get! 0 == byte

/-- Raw octets as the one-character-per-octet carrier: each byte becomes the character of the
same code point, so a byte above 0x7F is not decoded as UTF-8. The all-ASCII input takes the
direct string constructor; otherwise each code point is written to its UTF-8 bytes in one
buffer. -/
def octetCarrier (bytes : ByteArray) : String :=
  if isAsciiBytes bytes then
    String.fromUTF8! bytes
  else
    Id.run do
      let mut out : ByteArray := ByteArray.empty
      for i in [:bytes.size] do
        let b := bytes.get! i
        let n := b.toNat
        if n ≤ 0x7F then
          out := out.push b
        else
          out := out.push (0xC0 + n / 64).toUInt8
          out := out.push (0x80 + n % 64).toUInt8
      return String.fromUTF8! out

/-- A string's characters as octets, one byte per character with each code point truncated to
its low octet. When every character is ASCII the string's UTF-8 bytes are already that byte
sequence; otherwise each character contributes one byte. -/
def storedOctets (text : String) : ByteArray :=
  if text.utf8ByteSize == text.length then
    text.toUTF8
  else
    String.foldl (fun acc c => acc.push c.toNat.toUInt8) ByteArray.empty text

/-- The UTF-8 bytes of `text` with each ASCII uppercase letter replaced by its lowercase
spelling. Lowercasing only affects the ASCII letters A-Z, which are single-byte UTF-8, so the
transformation is byte-wise on the UTF-8 encoding. -/
def asciiLowerBytes (text : String) : ByteArray :=
  let bytes := text.toUTF8
  let hasUpper := Id.run do
    for i in [:bytes.size] do
      let n := (bytes.get! i).toNat
      if 65 ≤ n && n ≤ 90 then
        return true
    return false
  if !hasUpper then bytes
  else
    Id.run do
      let mut out : ByteArray := ByteArray.empty
      for i in [:bytes.size] do
        let b := bytes.get! i
        let n := b.toNat
        out := out.push (if 65 ≤ n && n ≤ 90 then (n + 32).toUInt8 else b)
      return out

/-- Whether `bytes` equals the UTF-8 bytes of the ASCII `text`, comparing lengths before
materializing the text's bytes. -/
def equalsAscii (bytes : ByteArray) (text : String) : Bool :=
  if bytes.size != text.utf8ByteSize then
    false
  else
    let target := text.toUTF8
    Id.run do
      for i in [:bytes.size] do
        if bytes.get! i != target.get! i then
          return false
      return true

/-- Whether the range `[start, stop)` of `bytes` equals the ASCII `text`, ignoring ASCII case. -/
def equalsAsciiIgnoreCaseRange (bytes : ByteArray) (start stop : Nat) (text : String) : Bool :=
  if stop < start || stop - start != text.utf8ByteSize then
    false
  else
    let target := text.toUTF8
    Id.run do
      for i in [:stop - start] do
        let n := (bytes.get! (start + i)).toNat
        let lower := if 65 ≤ n && n ≤ 90 then n + 32 else n
        if lower != (target.get! i).toNat then
          return false
      return true

end Http.H2.Codec.Bytes

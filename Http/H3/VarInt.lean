/-
  QUIC variable-length integers (RFC 9000 §16).

  A variable-length integer carries its own width in the two most significant bits of its
  first octet: `00` selects one octet, `01` two, `10` four and `11` eight. The remaining bits
  hold the value in network byte order, so the largest representable value is 2^62 - 1.

  `encode` writes the shortest form a value in range admits, so every value has one canonical
  wire spelling. `decode` accepts each width the first octet announces, checks the input length
  before reading an octet, and returns the offset just past the integer so a caller can read a
  sequence without a second framing layer. A failure is typed: an incomplete integer names the
  octets it needed and the octets it had, and a value above 2^62 - 1 has no encoding at all.
-/
namespace Http.H3

namespace VarInt

/-- The largest value a variable-length integer represents: 2^62 - 1. -/
def maxValue : Nat := 4611686018427387903

/-- Why a variable-length integer could not be encoded or decoded. -/
inductive Error where
  /-- The input ended before the width the first octet announced had arrived. -/
  | incomplete (needed available : Nat)
  /-- The value is above 2^62 - 1 and has no encoding. -/
  | outOfRange (value : Nat)
  /-- Octets followed a complete integer where exactly one integer was required. -/
  | trailingBytes (consumed size : Nat)
  deriving Repr, BEq, DecidableEq

namespace Error

/-- A one-line description of the failure. -/
def describe : Error → String
  | .incomplete needed available =>
    s!"variable-length integer needs {needed} octets but only {available} are available"
  | .outOfRange value =>
    s!"value {value} exceeds the maximum variable-length integer 2^62 - 1"
  | .trailingBytes consumed size =>
    s!"variable-length integer consumed {consumed} of {size} octets"

end Error

/-- The number of octets the canonical encoding of `value` uses. A value above `maxValue`
answers 8, the widest form, and `encode` refuses that value. -/
def encodedSize (value : Nat) : Nat :=
  if value < 64 then 1
  else if value < 16384 then 2
  else if value < 1073741824 then 4
  else 8

/-- Encode `value` in its shortest variable-length form. A value above 2^62 - 1 is refused
rather than truncated. -/
def encode (value : Nat) : Except Error ByteArray :=
  if value > maxValue then
    .error (.outOfRange value)
  else if value < 64 then
    .ok (ByteArray.mk #[value.toUInt8])
  else if value < 16384 then
    .ok (ByteArray.mk #[
      (0x40 ||| (value >>> 8)).toUInt8,
      (value &&& 0xFF).toUInt8
    ])
  else if value < 1073741824 then
    .ok (ByteArray.mk #[
      (0x80 ||| (value >>> 24)).toUInt8,
      ((value >>> 16) &&& 0xFF).toUInt8,
      ((value >>> 8) &&& 0xFF).toUInt8,
      (value &&& 0xFF).toUInt8
    ])
  else
    .ok (ByteArray.mk #[
      (0xC0 ||| (value >>> 56)).toUInt8,
      ((value >>> 48) &&& 0xFF).toUInt8,
      ((value >>> 40) &&& 0xFF).toUInt8,
      ((value >>> 32) &&& 0xFF).toUInt8,
      ((value >>> 24) &&& 0xFF).toUInt8,
      ((value >>> 16) &&& 0xFF).toUInt8,
      ((value >>> 8) &&& 0xFF).toUInt8,
      (value &&& 0xFF).toUInt8
    ])

/-- Append the canonical encoding of `value` to `out`. -/
def encodeAppend (out : ByteArray) (value : Nat) : Except Error ByteArray := do
  let bytes ← encode value
  return out ++ bytes

/-- Decode one variable-length integer at `offset`, returning the value and the offset just
past its last octet. The declared width is checked against the available octets before any
payload octet is read, so a truncated integer reports the width its first octet announced. -/
def decode (bytes : ByteArray) (offset : Nat := 0) : Except Error (Nat × Nat) :=
  if offset >= bytes.size then
    .error (.incomplete 1 0)
  else
    let first := (bytes.get! offset).toNat
    let width :=
      match first >>> 6 with
      | 0 => 1
      | 1 => 2
      | 2 => 4
      | _ => 8
    let available := bytes.size - offset
    if available < width then
      .error (.incomplete width available)
    else
      let value := Id.run do
        let mut acc := first &&& 0x3F
        for i in [1:width] do
          acc := (acc <<< 8) ||| (bytes.get! (offset + i)).toNat
        return acc
      .ok (value, offset + width)

/-- Decode a byte array that must hold exactly one variable-length integer with no trailing
octet. -/
def decodeExact (bytes : ByteArray) : Except Error Nat := do
  let (value, next) ← decode bytes 0
  if next != bytes.size then
    throw (.trailingBytes next bytes.size)
  return value

instance : ToString Error := ⟨Error.describe⟩

end VarInt

end Http.H3

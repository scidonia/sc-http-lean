/-
  QPACK wire primitives: prefixed integers, string literals and bounded Huffman coding
  (RFC 9204 §4.1, RFC 7541 §5.1 and §5.2 and Appendix B).

  The Huffman table is RFC 7541 Appendix B, which QPACK reuses unchanged. `Huffman.decode` and
  `Huffman.encode` wrap the pure table and byte-slice implementation in
  `Http.H2.Codec.Hpack.Huffman`; no second table is defined here. Decoding takes an explicit
  output bound and refuses EOS, invalid padding, invalid code and an output above the bound.

  `Prefix` encodes and decodes the prefixed integers RFC 9204 uses for field lines, instructions
  and the field-section prefix. A value is bounded by 2^62 - 1, the largest value an integer in
  this format represents. `Prefix.Error.incomplete` is kept distinct from overflow so an
  incremental encoder-stream decoder can buffer a truncated instruction instead of refusing it.

  `StringLiteral` encodes and decodes an RFC 9204 string literal: an H bit above an N-bit length
  prefix, followed by raw or Huffman-coded octets. The caller supplies the marker bits, the H
  bit mask, the length prefix width and the maximum decoded output size, so the same primitive
  serves value strings, encoder-stream names and field-line literal names.
-/
import Http.H2.Codec.Bytes.Slice
import Http.H2.Codec.Hpack.Huffman
import Http.H3.VarInt
import Http.H3.Error

namespace Http.H3

namespace Qpack

namespace Huffman

/-- Why a Huffman-coded string is not readable. -/
inductive Error where
  /-- The coded string contained the EOS symbol. -/
  | eos
  /-- The trailing padding was not the all-ones EOS prefix. -/
  | invalidPadding
  /-- A bit sequence named no symbol. -/
  | invalidCode
  /-- Decoding would produce more octets than the caller's bound allows. -/
  | outputLimitExceeded
  deriving Repr, BEq, DecidableEq

namespace Error

/-- The HTTP/3 error code a bare Huffman failure maps to: QPACK field-section decoding. An
encoder-stream caller remaps it to `QPACK_ENCODER_STREAM_ERROR` when it decodes an
encoder-stream instruction. -/
def h3Code : Error → Http.H3.Error.Code
  | _ => .qpackDecompressionFailed

/-- A one-line description of the failure. -/
def describe : Error → String
  | .eos => "Huffman string contained the EOS symbol"
  | .invalidPadding => "Huffman string carried invalid trailing padding"
  | .invalidCode => "Huffman string contained a code with no symbol"
  | .outputLimitExceeded => "Huffman string exceeds the caller's output bound"

end Error

instance : ToString Error := ⟨Error.describe⟩

private def fromHpack : Http.H2.Codec.Hpack.Huffman.Error → Error
  | .eos => .eos
  | .invalidPadding => .invalidPadding
  | .invalidCode => .invalidCode
  | .outputLimitExceeded => .outputLimitExceeded

/-- Decode a Huffman-coded byte slice, refusing to produce more than `maxOutputSize` octets. -/
def decodeSlice (input : Http.H2.Codec.Bytes.Slice) (maxOutputSize : Nat) :
    Except Error ByteArray :=
  match Http.H2.Codec.Hpack.Huffman.decode input maxOutputSize with
  | .ok decoded => .ok decoded
  | .error error => .error (fromHpack error)

/-- Decode a Huffman-coded byte array, refusing to produce more than `maxOutputSize` octets. -/
def decode (input : ByteArray) (maxOutputSize : Nat) : Except Error ByteArray :=
  decodeSlice (Http.H2.Codec.Bytes.Slice.ofByteArray input) maxOutputSize

/-- Encode octets with RFC 7541 Huffman coding, EOS-padded with one-bits. -/
def encode (input : ByteArray) : ByteArray :=
  Http.H2.Codec.Hpack.Huffman.encode (Http.H2.Codec.Bytes.Slice.ofByteArray input)

end Huffman

namespace Prefix

/-- The largest value a prefixed integer represents: 2^62 - 1. -/
def maxValue : Nat := VarInt.maxValue

/-- Why a prefixed integer could not be decoded or encoded. -/
inductive Error where
  /-- The input ended before the integer did. -/
  | incomplete
  /-- The value exceeds 2^62 - 1 or its continuation run is too long. -/
  | overflow
  /-- The prefix width is outside 1 through 8 bits. -/
  | invalidPrefix (bits : Nat)
  deriving Repr, BEq, DecidableEq

namespace Error

/-- A one-line description of the failure. -/
def describe : Error → String
  | .incomplete => "prefixed integer is truncated"
  | .overflow => "prefixed integer exceeds its maximum value"
  | .invalidPrefix bits => s!"invalid integer prefix width {bits}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- Decode a prefixed integer whose first octet is at `offset` and whose low `prefixBits`
bits hold the prefix. Returns the value and the offset just past the integer. Incomplete input
is reported as `.incomplete` rather than as a malformed integer. -/
def decode (bytes : ByteArray) (offset : Nat := 0) (prefixBits : Nat) :
    Except Error (Nat × Nat) := do
  if prefixBits == 0 || prefixBits > 8 then
    throw (.invalidPrefix prefixBits)
  if offset >= bytes.size then
    throw .incomplete
  let first := (bytes.get! offset).toNat
  let mask := (1 <<< prefixBits) - 1
  let value0 := first &&& mask
  if value0 < mask then
    return (value0, offset + 1)
  let rec go (fuel value shift pos : Nat) : Except Error (Nat × Nat) :=
    match fuel with
    | 0 => .error .overflow
    | fuel + 1 =>
      if pos >= bytes.size then
        .error .incomplete
      else
        let b := (bytes.get! pos).toNat
        let add := (b &&& 0x7F) <<< shift
        if add > maxValue - value then
          .error .overflow
        else
          let value := value + add
          if (b &&& 0x80) != 0 then
            go fuel value (shift + 7) (pos + 1)
          else
            .ok (value, pos + 1)
  go 10 value0 0 (offset + 1)

private def pushContinuation (fuel : Nat) (out : ByteArray) (v : Nat) :
    Except Error ByteArray :=
  match fuel with
  | 0 => .error .overflow
  | fuel + 1 =>
    if v < 128 then
      .ok (out.push v.toUInt8)
    else
      let out := out.push (((v &&& 0x7F) + 128).toUInt8)
      pushContinuation fuel out (v / 128)

/-- Append a prefixed integer with `value` to `out`. `prefixByte` carries any marker bits in
the octet above the prefix, with the low `prefixBits` bits clear; the prefix is written into
those bits. -/
def encodeAppend (out : ByteArray) (prefixByte : UInt8) (prefixBits : Nat) (value : Nat) :
    Except Error ByteArray := do
  if prefixBits == 0 || prefixBits > 8 then
    throw (.invalidPrefix prefixBits)
  if value > maxValue then
    throw .overflow
  let mask := (1 <<< prefixBits) - 1
  if value < mask then
    return out.push (prefixByte ||| value.toUInt8)
  let out := out.push (prefixByte ||| mask.toUInt8)
  pushContinuation 10 out (value - mask)

/-- Encode a prefixed integer as its own byte array. -/
def encode (prefixByte : UInt8) (prefixBits : Nat) (value : Nat) :
    Except Error ByteArray :=
  encodeAppend ByteArray.empty prefixByte prefixBits value

end Prefix

namespace StringLiteral

/-- Why a QPACK string literal could not be decoded or encoded. -/
inductive Error where
  /-- The input ended before the string's prefix or octets arrived. -/
  | incomplete
  /-- The length prefix integer failed. -/
  | prefix (error : Prefix.Error)
  /-- The decoded string would exceed the caller's output bound. -/
  | outputLimitExceeded (limit : Nat)
  /-- The Huffman-coded string failed to decode. -/
  | huffman (error : Huffman.Error)
  deriving Repr, BEq, DecidableEq

namespace Error

/-- A one-line description of the failure. -/
def describe : Error → String
  | .incomplete => "string literal is truncated"
  | .prefix error => s!"string length prefix error: {Prefix.Error.describe error}"
  | .outputLimitExceeded limit =>
    s!"string literal exceeds the output bound of {limit} octets"
  | .huffman error => s!"Huffman string error: {Huffman.Error.describe error}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- Decode one string literal whose first octet is at `offset`. `huffmanMask` selects the H bit
in that octet and `prefixBits` is the width of the length prefix below it. Returns the decoded
octets and the offset just past the string. A string whose declared octets have not all arrived
is `.incomplete` before the output bound is applied, so an incremental caller buffers it. -/
def decode (bytes : ByteArray) (offset : Nat := 0) (huffmanMask : UInt8)
    (prefixBits : Nat) (maxOutputSize : Nat) : Except Error (ByteArray × Nat) := do
  if offset >= bytes.size then
    throw .incomplete
  let first := bytes.get! offset
  let huffman := (first &&& huffmanMask) != 0
  let (length, dataStart) ←
    match Prefix.decode bytes offset prefixBits with
    | .ok result => pure result
    | .error .incomplete => throw .incomplete
    | .error error => throw (.prefix error)
  if bytes.size < dataStart + length then
    throw .incomplete
  if length > maxOutputSize then
    throw (.outputLimitExceeded maxOutputSize)
  let data := bytes.extract dataStart (dataStart + length)
  if huffman then
    match Huffman.decode data maxOutputSize with
    | .ok decoded => pure (decoded, dataStart + length)
    | .error .outputLimitExceeded => throw (.outputLimitExceeded maxOutputSize)
    | .error error => throw (.huffman error)
  else
    pure (data, dataStart + length)

/-- Append one string literal to `out`. `marker` carries the form bits in the octet above the H
bit and length prefix, with the H bit and prefix bits clear; `huffmanMask` selects the H bit;
`prefixBits` is the length prefix width. The encoded string is either raw or Huffman-coded by
`huffman`. -/
def encodeAppend (out : ByteArray) (marker : UInt8) (huffmanMask : UInt8)
    (prefixBits : Nat) (data : ByteArray) (huffman : Bool := false) :
    Except Error ByteArray := do
  let payload := if huffman then Huffman.encode data else data
  let first := marker ||| (if huffman then huffmanMask else 0)
  let out ←
    match Prefix.encodeAppend out first prefixBits payload.size with
    | .ok result => pure result
    | .error error => throw (.prefix error)
  return out ++ payload

/-- Encode a string literal as its own byte array. -/
def encode (marker : UInt8) (huffmanMask : UInt8) (prefixBits : Nat)
    (data : ByteArray) (huffman : Bool := false) : Except Error ByteArray :=
  encodeAppend ByteArray.empty marker huffmanMask prefixBits data huffman

end StringLiteral

end Qpack

end Http.H3

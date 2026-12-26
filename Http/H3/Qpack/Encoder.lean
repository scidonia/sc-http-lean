/-
  The pure QPACK field-section encoder and decoder-stream instruction decoder (RFC 9204
  §4.4 and §4.5).

  `Encoder.encodeFieldSection` writes field sections without dynamic-table references or
  inserts. It emits Required Insert Count 0 and a zero Delta Base, then encodes each field as
  one of three representations:

  * an Indexed Field Line with `T = 1` when the static table has an exact name/value match,
    using the lowest matching wire index;
  * a Literal Field Line With Name Reference for the static table with the lowest matching
    wire index when the name is in the static table but the value is not;
  * a Literal Field Line With Literal Name for any other field.

  Literal names and values are written raw, without Huffman coding, so the output is
  deterministic for a given field list and no dynamic table state is required.

  `Encoder.decodeDecoderInstruction` decodes one Section Acknowledgment, Stream Cancellation or
  Insert Count Increment sent on the decoder stream. A truncated instruction or an integer
  overflow is `QPACK_DECODER_STREAM_ERROR`, and an Insert Count Increment of zero is refused
  because RFC 9204 §4.4.3 requires a positive increment. `decodeDecoderInstructions` decodes a
  whole byte array of instructions.

  The encoder-stream instruction encoders (`encodeSetCapacity`, `encodeInsertWithNameReference`,
  `encodeInsertWithoutNameReference`, `encodeDuplicate` and the generic
  `encodeEncoderInstruction`) write RFC 9204 §4.3 instruction octets for a caller that drives a
  dynamic table; the static/literal field-section encoder itself emits none of them.
-/
import Http.H3.Field
import Http.H3.Error
import Http.H3.Qpack.Static
import Http.H3.Qpack.Huffman
import Http.H3.Qpack.Table
import Http.H3.Qpack.Decoder

namespace Http.H3

namespace Qpack

namespace Encoder

/-- Why an encoder operation was refused. Decoder-stream refusals map to
`QPACK_DECODER_STREAM_ERROR`, an encoder-stream instruction encoding failure to
`QPACK_ENCODER_STREAM_ERROR`, and a field section too large for its length prefix to
`H3_EXCESSIVE_LOAD`. -/
inductive Error where
  /-- A decoder-stream instruction is truncated or malformed. -/
  | decoderStreamMalformed (detail : String)
  /-- A decoder-stream instruction's integer exceeds 2^62 - 1. -/
  | decoderStreamOverflow (detail : String)
  /-- An Insert Count Increment instruction carried increment zero. -/
  | decoderStreamZeroIncrement
  /-- An encoder-stream instruction could not be encoded. -/
  | encoderStreamInstruction (detail : String)
  /-- A field section length or index exceeds the prefixed integer range. -/
  | fieldSectionOverflow (detail : String)
  deriving Repr, BEq

namespace Error

/-- The HTTP/3 error code the failure maps to. -/
def h3Code : Error → Http.H3.Error.Code
  | .decoderStreamMalformed _ => .qpackDecoderStreamError
  | .decoderStreamOverflow _ => .qpackDecoderStreamError
  | .decoderStreamZeroIncrement => .qpackDecoderStreamError
  | .encoderStreamInstruction _ => .qpackEncoderStreamError
  | .fieldSectionOverflow _ => .h3ExcessiveLoad

/-- A one-line description of the failure. -/
def describe : Error → String
  | .decoderStreamMalformed detail => s!"malformed decoder stream instruction: {detail}"
  | .decoderStreamOverflow detail => s!"decoder stream integer overflow: {detail}"
  | .decoderStreamZeroIncrement =>
    "insert count increment must be greater than zero"
  | .encoderStreamInstruction detail => s!"encoder stream instruction error: {detail}"
  | .fieldSectionOverflow detail => s!"field section encoding error: {detail}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- The decoder-stream instruction vocabulary, shared with `Decoder` so the decoder's encoder
and the encoder's decoder speak one type. -/
abbrev DecoderInstruction := Decoder.DecoderInstruction

/-- The encoder-stream instruction vocabulary, shared with `Decoder` for the encoder-stream
instruction helpers. -/
abbrev EncoderInstruction := Decoder.EncoderInstruction

/-! ## Field-section encoding (static table and literals only) -/

private def prefixError (detail : String) (error : Prefix.Error) : Error :=
  .fieldSectionOverflow s!"{detail}: {Prefix.Error.describe error}"

private def stringError (detail : String) (error : StringLiteral.Error) : Error :=
  .fieldSectionOverflow s!"{detail}: {StringLiteral.Error.describe error}"

private def encodeLiteralValue (out : ByteArray) (value : ByteArray) :
    Except Error ByteArray :=
  match StringLiteral.encodeAppend out 0x00 0x80 7 value false with
  | .ok next => .ok next
  | .error error => .error (stringError "value literal" error)

private def encodeFieldLine (out : ByteArray) (field : Field) : Except Error ByteArray := do
  match Static.findExact? field.name field.value with
  | some index =>
    match Prefix.encodeAppend out 0xC0 6 index with
    | .ok next => pure next
    | .error error => throw (prefixError "indexed field line" error)
  | none =>
    match Static.findName? field.name with
    | some nameIndex =>
      let out ←
        match Prefix.encodeAppend out 0x50 4 nameIndex with
        | .ok next => pure next
        | .error error => throw (prefixError "literal field line name reference" error)
      encodeLiteralValue out field.value
    | none =>
      let out ←
        match StringLiteral.encodeAppend out 0x20 0x08 3 field.name false with
        | .ok next => pure next
        | .error error => throw (stringError "literal field line name" error)
      encodeLiteralValue out field.value

/-- Encode a field section with Required Insert Count 0 and Delta Base 0. An exact static match
uses an indexed static field line, a static name match uses a literal field line with a
static name reference at the lowest matching wire index, and any other field uses a literal
field line with a literal name. No dynamic reference or insert is emitted. -/
def encodeFieldSection (fields : Array Field) : Except Error ByteArray := do
  let mut out := ByteArray.mk #[0x00, 0x00]
  for field in fields do
    let next ← encodeFieldLine out field
    out := next
  return out

/-! ## Decoder-stream instruction decoding -/

private def mapDecoderPrefixError : Prefix.Error → Error
  | .incomplete => .decoderStreamMalformed "truncated decoder stream instruction"
  | .overflow => .decoderStreamOverflow "decoder stream integer exceeds 2^62 - 1"
  | .invalidPrefix bits => .decoderStreamMalformed s!"invalid integer prefix width {bits}"

/-- Decode one decoder-stream instruction at `offset`, returning it and the offset just past
it. `1 StreamID(7+)` is a Section Acknowledgment, `01 StreamID(6+)` a Stream Cancellation and
`00 Increment(6+)` an Insert Count Increment; a zero increment, truncation or integer overflow
is `QPACK_DECODER_STREAM_ERROR`. -/
def decodeDecoderInstruction (bytes : ByteArray) (offset : Nat := 0) :
    Except Error (DecoderInstruction × Nat) := do
  if offset >= bytes.size then
    throw (.decoderStreamMalformed "truncated decoder stream instruction")
  let first := bytes.get! offset
  if (first &&& 0x80) != 0 then
    match Prefix.decode bytes offset 7 with
    | .ok (streamId, next) => pure (.sectionAcknowledgment streamId, next)
    | .error error => throw (mapDecoderPrefixError error)
  else if (first &&& 0xC0) == 0x40 then
    match Prefix.decode bytes offset 6 with
    | .ok (streamId, next) => pure (.streamCancellation streamId, next)
    | .error error => throw (mapDecoderPrefixError error)
  else
    match Prefix.decode bytes offset 6 with
    | .ok (increment, next) =>
      if increment == 0 then
        throw .decoderStreamZeroIncrement
      else
        pure (.insertCountIncrement increment, next)
    | .error error => throw (mapDecoderPrefixError error)

private def decodeDecoderLoop (fuel : Nat) (bytes : ByteArray) (offset : Nat)
    (acc : Array DecoderInstruction) : Except Error (Array DecoderInstruction) := do
  if offset >= bytes.size then
    return acc
  match fuel with
  | 0 => throw (.decoderStreamMalformed "decoder stream did not terminate")
  | fuel + 1 =>
    let (instruction, next) ← decodeDecoderInstruction bytes offset
    decodeDecoderLoop fuel bytes next (acc.push instruction)

/-- Decode every decoder-stream instruction in `bytes` starting at `offset`. A truncated
trailing instruction, overflow or zero increment is `QPACK_DECODER_STREAM_ERROR`. -/
def decodeDecoderInstructions (bytes : ByteArray) (offset : Nat := 0) :
    Except Error (Array DecoderInstruction) :=
  decodeDecoderLoop (bytes.size + 1) bytes offset #[]

/-! ## Encoder-stream instruction encoding helpers -/

private def mapEncoderPrefixError (detail : String) (error : Prefix.Error) : Error :=
  .encoderStreamInstruction s!"{detail}: {Prefix.Error.describe error}"

/-- Encode a Set Dynamic Table Capacity instruction (`001 Capacity(5+)`), refusing a capacity
above the 2^30 - 1 protocol bound. -/
def encodeSetCapacity (capacity : Nat) : Except Error ByteArray := do
  if capacity > Table.maxCapacityLimit then
    throw (.encoderStreamInstruction
      s!"dynamic table capacity {capacity} exceeds the 2^30 - 1 bound")
  match Prefix.encode 0x20 5 capacity with
  | .ok bytes => pure bytes
  | .error error => throw (mapEncoderPrefixError "set capacity" error)

/-- Encode an Insert With Name Reference instruction (`1 T NameIndex(6+)` followed by a value
string). `isStatic` sets T for a static table reference; a dynamic index is relative. -/
def encodeInsertWithNameReference (isStatic : Bool) (nameIndex : Nat)
    (value : ByteArray) (huffman : Bool := false) : Except Error ByteArray := do
  let marker : UInt8 := if isStatic then 0xC0 else 0x80
  let out ←
    match Prefix.encode marker 6 nameIndex with
    | .ok bytes => pure bytes
    | .error error => throw (mapEncoderPrefixError "insert with name reference" error)
  match StringLiteral.encodeAppend out 0x00 0x80 7 value huffman with
  | .ok bytes => pure bytes
  | .error error =>
    throw (.encoderStreamInstruction s!"insert value string: {StringLiteral.Error.describe error}")

/-- Encode an Insert Without Name Reference instruction (`01 H NameLen(5+) Name ValueLen(7+)
Value`). -/
def encodeInsertWithoutNameReference (name value : ByteArray) (huffman : Bool := false) :
    Except Error ByteArray := do
  let out ←
    match StringLiteral.encodeAppend ByteArray.empty 0x40 0x20 5 name huffman with
    | .ok bytes => pure bytes
    | .error error =>
      throw (.encoderStreamInstruction s!"insert name string: {StringLiteral.Error.describe error}")
  match StringLiteral.encodeAppend out 0x00 0x80 7 value huffman with
  | .ok bytes => pure bytes
  | .error error =>
    throw (.encoderStreamInstruction s!"insert value string: {StringLiteral.Error.describe error}")

/-- Encode a Duplicate instruction (`000 Index(5+)`). -/
def encodeDuplicate (relativeIndex : Nat) : Except Error ByteArray :=
  match Prefix.encode 0x00 5 relativeIndex with
  | .ok bytes => .ok bytes
  | .error error => .error (mapEncoderPrefixError "duplicate" error)

/-- Encode one encoder-stream instruction using raw string coding. -/
def encodeEncoderInstruction (instruction : EncoderInstruction) : Except Error ByteArray :=
  match instruction with
  | .setCapacity capacity => encodeSetCapacity capacity
  | .insertWithNameReference isStatic nameIndex value =>
    encodeInsertWithNameReference isStatic nameIndex value
  | .insertWithoutNameReference name value =>
    encodeInsertWithoutNameReference name value
  | .duplicate relativeIndex => encodeDuplicate relativeIndex

end Encoder

end Qpack

end Http.H3

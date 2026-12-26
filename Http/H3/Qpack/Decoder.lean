/-
  The pure QPACK field-section and encoder-stream decoder (RFC 9204 §4.3, §4.4 and §4.5).

  `Decoder.State` owns the connection's QPACK decoding state: the dynamic table with the
  decoder's maximum capacity and current capacity, the maximum number of blocked streams, an
  optional field-section size bound, blocked field sections keyed by stream identifier, the
  buffered partial encoder-stream octets, the decoded stream's known request streams, the
  queue of outgoing decoder-stream instructions and the insert count already acknowledged to
  the encoder.

  Encoder-stream instructions are decoded incrementally. `feedEncoderStream` appends a byte
  chunk to any partial instruction, applies every complete instruction, keeps a truncated
  instruction in `pendingEncoderBytes` without error, reports newly processed inserts with a
  nonzero Insert Count Increment, and resolves blocked field sections whose Required Insert
  Count has been reached in arrival order, emitting a Section Acknowledgment for each. A
  malformed instruction, a capacity above the negotiated maximum, an invalid dynamic-table
  index, or a Huffman failure is a typed `QPACK_ENCODER_STREAM_ERROR`.

  `decodeFieldSection` decodes the Required Insert Count and signed Delta Base prefix and the
  field lines of a field section for one stream. A static indexed reference resolves through
  the static table; a dynamic reference resolves through Base, with the referenced absolute
  index required to be below the Required Insert Count and still retained. When the Required
  Insert Count exceeds the current Insert Count the field section is stored as blocked, using
  one of the configured blocked-stream slots; when it would exceed `maxBlockedStreams`, the
  refusal is `QPACK_DECOMPRESSION_FAILED`. A field section whose decoded size exceeds the
  configured `maxFieldSectionSize` is `fieldSectionTooLarge`, mapped to `H3_EXCESSIVE_LOAD`.

  `decodeEncoderInstruction` decodes one complete encoder-stream instruction from a byte
  array; `decodeFieldSection`, `feedEncoderStream` and `cancelStream` return the next state so
  a connection drives the decoder without hidden mutation. The outgoing decoder-stream queue
  is read through `pendingDecoderInstructions`, `takeDecoderInstructions`,
  `pendingDecoderStream` or `takeDecoderStream`. `encodeDecoderInstruction` and the three
  per-instruction encoders write the Section Acknowledgment, Stream Cancellation and Insert
  Count Increment instructions; a zero Insert Count Increment is refused.
-/
import Http.H3.Field
import Http.H3.Error
import Http.H3.Qpack.Static
import Http.H3.Qpack.Huffman
import Http.H3.Qpack.Table

namespace Http.H3

namespace Qpack

namespace Decoder

/-- Why a QPACK decoding operation was refused. Encoder-stream refusals map to
`QPACK_ENCODER_STREAM_ERROR`, field-section refusals to `QPACK_DECOMPRESSION_FAILED`,
decoder-stream instruction encoding refusals to `QPACK_DECODER_STREAM_ERROR`, and an
over-limit field section to `H3_EXCESSIVE_LOAD`. -/
inductive Error where
  /-- An encoder-stream instruction is malformed or invalid in its context. -/
  | encoderStream (detail : String)
  /-- A dynamic table capacity instruction exceeds the negotiated maximum or the 2^30 - 1
  bound. -/
  | encoderStreamCapacity (capacity maximum : Nat)
  /-- An encoder-stream instruction names no static or dynamic table entry. -/
  | encoderStreamIndex (index : Nat)
  /-- An encoder-stream insert names an entry larger than the current table capacity. -/
  | encoderStreamEntryTooLarge (size capacity : Nat)
  /-- An encoder-stream string failed Huffman decoding. -/
  | encoderStreamHuffman (error : Huffman.Error)
  /-- An encoder-stream string decoded beyond its output bound. -/
  | encoderStreamOutputLimit (limit : Nat)
  /-- A field section is malformed or references an entry that is absent or evicted. -/
  | decompression (detail : String)
  /-- A field-line reference names an unavailable entry or is out of range. -/
  | decompressionIndex (index : Nat)
  /-- The Encoded Insert Count does not decode to a valid Required Insert Count. -/
  | decompressionInsertCount (encoded : Nat)
  /-- The signed Delta Base does not resolve to a Base. -/
  | decompressionBase (required deltaBase : Nat)
  /-- A field-section string failed Huffman decoding. -/
  | decompressionHuffman (error : Huffman.Error)
  /-- A field-section string decoded beyond its output bound. -/
  | decompressionOutputLimit (limit : Nat)
  /-- Blocking another stream would exceed the configured maximum blocked streams. -/
  | blockedStreamsExceeded (blocked limit : Nat)
  /-- The decoded field section exceeds the configured maximum field-section size. -/
  | fieldSectionTooLarge (size limit : Nat)
  /-- A decoder-stream instruction could not be encoded, such as a zero increment. -/
  | invalidDecoderInstruction (detail : String)
  deriving Repr, BEq

namespace Error

/-- The HTTP/3 error code the failure maps to. -/
def h3Code : Error → Http.H3.Error.Code
  | .encoderStream _ => .qpackEncoderStreamError
  | .encoderStreamCapacity _ _ => .qpackEncoderStreamError
  | .encoderStreamIndex _ => .qpackEncoderStreamError
  | .encoderStreamEntryTooLarge _ _ => .qpackEncoderStreamError
  | .encoderStreamHuffman _ => .qpackEncoderStreamError
  | .encoderStreamOutputLimit _ => .qpackEncoderStreamError
  | .decompression _ => .qpackDecompressionFailed
  | .decompressionIndex _ => .qpackDecompressionFailed
  | .decompressionInsertCount _ => .qpackDecompressionFailed
  | .decompressionBase _ _ => .qpackDecompressionFailed
  | .decompressionHuffman _ => .qpackDecompressionFailed
  | .decompressionOutputLimit _ => .qpackDecompressionFailed
  | .blockedStreamsExceeded _ _ => .qpackDecompressionFailed
  | .fieldSectionTooLarge _ _ => .h3ExcessiveLoad
  | .invalidDecoderInstruction _ => .qpackDecoderStreamError

/-- A one-line description of the failure. -/
def describe : Error → String
  | .encoderStream detail => s!"malformed encoder stream instruction: {detail}"
  | .encoderStreamCapacity capacity maximum =>
    s!"dynamic table capacity {capacity} exceeds the maximum {maximum}"
  | .encoderStreamIndex index =>
    s!"encoder stream names no static or dynamic table entry at index {index}"
  | .encoderStreamEntryTooLarge size capacity =>
    s!"encoder stream insert of {size} octets exceeds the table capacity {capacity}"
  | .encoderStreamHuffman error => s!"encoder stream Huffman error: {Huffman.Error.describe error}"
  | .encoderStreamOutputLimit limit =>
    s!"encoder stream string exceeds the output bound of {limit} octets"
  | .decompression detail => s!"field section decoding failed: {detail}"
  | .decompressionIndex index =>
    s!"field section names no available table entry at index {index}"
  | .decompressionInsertCount encoded =>
    s!"encoded insert count {encoded} does not decode to a valid required insert count"
  | .decompressionBase required deltaBase =>
    s!"delta base {deltaBase} with required insert count {required} does not resolve a base"
  | .decompressionHuffman error => s!"field section Huffman error: {Huffman.Error.describe error}"
  | .decompressionOutputLimit limit =>
    s!"field section string exceeds the output bound of {limit} octets"
  | .blockedStreamsExceeded blocked limit =>
    s!"blocked stream limit {limit} reached with {blocked} streams blocked"
  | .fieldSectionTooLarge size limit =>
    s!"field section of {size} octets exceeds the maximum {limit}"
  | .invalidDecoderInstruction detail => s!"invalid decoder stream instruction: {detail}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- A decoded-stream-side instruction: what the decoder sends on the decoder stream. -/
inductive DecoderInstruction where
  /-- Section Acknowledgment (RFC 9204 §4.4.1): the field section on `streamId` was decoded. -/
  | sectionAcknowledgment (streamId : Nat)
  /-- Stream Cancellation (RFC 9204 §4.4.2): the field section on `streamId` was abandoned. -/
  | streamCancellation (streamId : Nat)
  /-- Insert Count Increment (RFC 9204 §4.4.3): `increment` newly processed inserts. -/
  | insertCountIncrement (increment : Nat)
  deriving Repr, BEq, DecidableEq

/-- An encoder-stream instruction: what the peer encoder sends on the encoder stream. -/
inductive EncoderInstruction where
  /-- Set Dynamic Table Capacity (RFC 9204 §4.3.1). -/
  | setCapacity (capacity : Nat)
  /-- Insert With Name Reference (RFC 9204 §4.3.2): `isStatic` selects the static table, and a
  dynamic name index is relative to the current table. -/
  | insertWithNameReference (isStatic : Bool) (nameIndex : Nat) (value : ByteArray)
  /-- Insert Without Name Reference (RFC 9204 §4.3.3). -/
  | insertWithoutNameReference (name : ByteArray) (value : ByteArray)
  /-- Duplicate (RFC 9204 §4.3.4): copies the entry at a relative dynamic-table index. -/
  | duplicate (relativeIndex : Nat)
  deriving BEq

private def bytesText (bytes : ByteArray) : String := reprStr bytes.toList

instance : Repr EncoderInstruction where
  reprPrec instruction _ :=
    reprStr (match instruction with
      | .setCapacity capacity => s!"setCapacity {capacity}"
      | .insertWithNameReference isStatic nameIndex value =>
        s!"insertWithNameReference {isStatic} {nameIndex} {bytesText value}"
      | .insertWithoutNameReference name value =>
        s!"insertWithoutNameReference {bytesText name} {bytesText value}"
      | .duplicate relativeIndex => s!"duplicate {relativeIndex}")

/-- A blocked field section: the stream it belongs to, its Required Insert Count, its resolved
Base, the complete field-section octets and the offset where the field lines begin. -/
structure BlockedSection where
  /-- The request stream identifier. -/
  streamId : Nat
  /-- The section's Required Insert Count. -/
  requiredInsertCount : Nat
  /-- The section's resolved Base. -/
  base : Nat
  /-- The complete field-section octets as received. -/
  bytes : ByteArray
  /-- The offset of the first field line after the two prefix integers. -/
  bodyStart : Nat
  deriving BEq

instance : Repr BlockedSection where
  reprPrec blocked _ :=
    reprStr s!"BlockedSection(stream={blocked.streamId}, required={blocked.requiredInsertCount}, base={blocked.base}, bodyStart={blocked.bodyStart}, bytes={bytesText blocked.bytes})"

/-- A field section decoded when a blocked stream's Required Insert Count was reached. -/
structure ResolvedSection where
  /-- The request stream identifier. -/
  streamId : Nat
  /-- The decoded fields. -/
  fields : Array Field
  deriving Repr, BEq

/-- The QPACK decoder connection state. -/
structure State where
  /-- The dynamic table. Its `maxCapacity` equals `maxTableCapacity`. -/
  table : Table.DynamicTable := Table.empty 0
  /-- The local SETTINGS_QPACK_MAX_TABLE_CAPACITY. -/
  maxTableCapacity : Nat := 0
  /-- The local SETTINGS_QPACK_BLOCKED_STREAMS limit. -/
  maxBlockedStreams : Nat := 0
  /-- The optional SETTINGS_MAX_FIELD_SECTION_SIZE bound, in RFC 9114 §4.2.2 size units. -/
  maxFieldSectionSize : Option Nat := none
  /-- Blocked field sections in arrival order. -/
  blocked : Array BlockedSection := #[]
  /-- Streams that have presented a field section and not been cancelled. -/
  knownStreams : Array Nat := #[]
  /-- Buffered octets of an incomplete encoder-stream instruction. -/
  pendingEncoderBytes : ByteArray := ByteArray.empty
  /-- Decoder-stream instructions waiting to be written to the peer. -/
  outgoing : Array DecoderInstruction := #[]
  /-- The highest insert count already acknowledged to the encoder. -/
  reportedInsertCount : Nat := 0
  deriving BEq

instance : Repr State where
  reprPrec state _ :=
    reprStr s!"Decoder.State(maxTableCapacity={state.maxTableCapacity}, maxBlockedStreams={state.maxBlockedStreams}, maxFieldSectionSize={reprStr state.maxFieldSectionSize}, table.entries={state.table.entries.size}, table.size={state.table.size}, table.capacity={state.table.capacity}, table.insertCount={state.table.insertCount}, blocked={state.blocked.size}, knownStreams={reprStr state.knownStreams}, pendingEncoderBytes={bytesText state.pendingEncoderBytes}, outgoing={reprStr state.outgoing}, reportedInsertCount={state.reportedInsertCount})"

/-- The result of decoding one field section. When `blocked` is true the section was stored and
`fields` is empty; otherwise `fields` holds the decoded fields in wire order. -/
structure FieldSectionResult where
  /-- The decoder state after the operation. -/
  state : State
  /-- The decoded fields, or empty when blocked. -/
  fields : Array Field := #[]
  /-- Whether the field section was stored as blocked. -/
  blocked : Bool := false
  /-- The Required Insert Count named by the section prefix. -/
  requiredInsertCount : Nat := 0
  deriving Repr, BEq

/-- The result of feeding encoder-stream octets: the next state, plus any blocked field
sections resolved by the newly applied inserts, in resolution order. -/
structure FeedResult where
  /-- The decoder state after the operation. -/
  state : State
  /-- Blocked field sections resolved by this chunk, in resolution order. -/
  resolved : Array ResolvedSection := #[]
  deriving Repr, BEq

/-- A fresh decoder state with the given validated SETTINGS values and current capacity 0. -/
def new (maxTableCapacity : Nat := 0) (maxBlockedStreams : Nat := 0)
    (maxFieldSectionSize : Option Nat := none) : State :=
  { table := Table.empty maxTableCapacity
    maxTableCapacity := maxTableCapacity
    maxBlockedStreams := maxBlockedStreams
    maxFieldSectionSize := maxFieldSectionSize }

/-! ## Encoder-stream instruction decoding -/

private def mapPrefixError (detail : String) : Prefix.Error → Error
  | .incomplete => .encoderStream s!"{detail}: truncated prefixed integer"
  | .overflow => .encoderStream s!"{detail}: prefixed integer overflow"
  | .invalidPrefix bits => .encoderStream s!"{detail}: invalid prefix width {bits}"

private def decodeEncoderStringOptional (bytes : ByteArray) (offset : Nat)
    (huffmanMask : UInt8) (prefixBits : Nat) (cap : Nat) :
    Except Error (Option (ByteArray × Nat)) :=
  match StringLiteral.decode bytes offset huffmanMask prefixBits cap with
  | .ok result => .ok (some result)
  | .error .incomplete => .ok none
  | .error (.prefix .incomplete) => .ok none
  | .error (.prefix error) => .error (mapPrefixError "encoder stream string" error)
  | .error (.outputLimitExceeded limit) => .error (.encoderStreamOutputLimit limit)
  | .error (.huffman error) => .error (.encoderStreamHuffman error)

private def decodeEncoderInstructionAt (bytes : ByteArray) (offset : Nat) :
    Except Error (Option (EncoderInstruction × Nat)) := do
  if offset >= bytes.size then
    return none
  let first := bytes.get! offset
  let availableCap := (bytes.size - offset) * 8 / 5 + 1
  if (first &&& 0xE0) == 0x20 then
    match Prefix.decode bytes offset 5 with
    | .ok (capacity, next) => return some (.setCapacity capacity, next)
    | .error .incomplete => return none
    | .error error => throw (mapPrefixError "capacity instruction" error)
  else if (first &&& 0x80) != 0 then
    let isStatic := (first &&& 0x40) != 0
    let nameIndex? ←
      match Prefix.decode bytes offset 6 with
      | .ok result => pure (some result)
      | .error .incomplete => pure none
      | .error error => throw (mapPrefixError "insert with name reference" error)
    match nameIndex? with
    | none => return none
    | some (nameIndex, afterIndex) =>
      let value? ←
        decodeEncoderStringOptional bytes afterIndex 0x80 7
          ((bytes.size - afterIndex) * 8 / 5 + 1)
      match value? with
      | none => return none
      | some (value, next) =>
        return some (.insertWithNameReference isStatic nameIndex value, next)
  else if (first &&& 0xC0) == 0x40 then
    let name? ← decodeEncoderStringOptional bytes offset 0x20 5 availableCap
    match name? with
    | none => return none
    | some (name, afterName) =>
      let value? ←
        decodeEncoderStringOptional bytes afterName 0x80 7
          ((bytes.size - afterName) * 8 / 5 + 1)
      match value? with
      | none => return none
      | some (value, next) =>
        return some (.insertWithoutNameReference name value, next)
  else
    match Prefix.decode bytes offset 5 with
    | .ok (relativeIndex, next) => return some (.duplicate relativeIndex, next)
    | .error .incomplete => return none
    | .error error => throw (mapPrefixError "duplicate instruction" error)

/-- Decode one complete encoder-stream instruction at `offset`, returning the instruction and
the offset just past it. A truncated instruction is refused as `QPACK_ENCODER_STREAM_ERROR`;
`feedEncoderStream` buffers truncated instructions instead. This parses the instruction only
and does not apply it to a table. -/
def decodeEncoderInstruction (bytes : ByteArray) (offset : Nat := 0) :
    Except Error (EncoderInstruction × Nat) := do
  let result? ← decodeEncoderInstructionAt bytes offset
  match result? with
  | some result => pure result
  | none => throw (.encoderStream "truncated encoder stream instruction")

private def decodeEncoderInstructionsLoop (fuel : Nat) (bytes : ByteArray) (offset : Nat)
    (acc : Array EncoderInstruction) : Except Error (Array EncoderInstruction) := do
  if offset >= bytes.size then
    return acc
  match fuel with
  | 0 => throw (.encoderStream "encoder stream did not terminate")
  | fuel + 1 =>
    let result? ← decodeEncoderInstructionAt bytes offset
    match result? with
    | none => throw (.encoderStream "truncated encoder stream instruction")
    | some (instruction, next) =>
      decodeEncoderInstructionsLoop fuel bytes next (acc.push instruction)

/-- Decode every complete encoder-stream instruction in `bytes` starting at `offset`. A
truncated trailing instruction is refused as `QPACK_ENCODER_STREAM_ERROR`. -/
def decodeEncoderInstructions (bytes : ByteArray) (offset : Nat := 0) :
    Except Error (Array EncoderInstruction) :=
  decodeEncoderInstructionsLoop (bytes.size + 1) bytes offset #[]

private def insertEntry (state : State) (name value : ByteArray) : Except Error State := do
  match Table.insert state.table name value with
  | .ok table => pure { state with table := table }
  | .error (.entryTooLarge size capacity) =>
    throw (.encoderStreamEntryTooLarge size capacity)
  | .error error => throw (.encoderStream (Table.Error.describe error))

private def applyInstruction (state : State) (instruction : EncoderInstruction) :
    Except Error State := do
  match instruction with
  | .setCapacity capacity =>
    match Table.setCapacity state.table capacity with
    | .ok table => pure { state with table := table }
    | .error (.capacityAboveLimit requested) =>
      throw (.encoderStreamCapacity requested Table.maxCapacityLimit)
    | .error (.capacityExceedsMaximum requested maximum) =>
      throw (.encoderStreamCapacity requested maximum)
    | .error error => throw (.encoderStream (Table.Error.describe error))
  | .insertWithNameReference isStatic nameIndex value =>
    let name ←
      if isStatic then
        match Static.lookup? nameIndex with
        | some entry => pure entry.name
        | none => throw (.encoderStreamIndex nameIndex)
      else
        match Table.lookupRelative? state.table nameIndex with
        | some field => pure field.name
        | none => throw (.encoderStreamIndex nameIndex)
    insertEntry state name value
  | .insertWithoutNameReference name value =>
    insertEntry state name value
  | .duplicate relativeIndex =>
    match Table.duplicate state.table relativeIndex with
    | .ok table => pure { state with table := table }
    | .error (.indexOutOfRange _) => throw (.encoderStreamIndex relativeIndex)
    | .error (.entryTooLarge size capacity) =>
      throw (.encoderStreamEntryTooLarge size capacity)
    | .error error => throw (.encoderStream (Table.Error.describe error))

private def runEncoderInstructions (fuel : Nat) (buffer : ByteArray) (offset : Nat)
    (state : State) : Except Error (State × Nat) := do
  if offset >= buffer.size then
    return (state, offset)
  match fuel with
  | 0 => throw (.encoderStream "encoder stream did not terminate")
  | fuel + 1 =>
    let result? ← decodeEncoderInstructionAt buffer offset
    match result? with
    | none => return (state, offset)
    | some (instruction, next) =>
      let state ← applyInstruction state instruction
      runEncoderInstructions fuel buffer next state

/-! ## Field-section decoding -/

private def decodeFieldPrefix (bytes : ByteArray) (offset : Nat) (prefixBits : Nat) :
    Except Error (Nat × Nat) :=
  match Prefix.decode bytes offset prefixBits with
  | .ok result => .ok result
  | .error .incomplete => .error (.decompression "truncated field section integer")
  | .error error => .error (.decompression (Prefix.Error.describe error))

private def decodeFieldString (bytes : ByteArray) (offset : Nat) (huffmanMask : UInt8)
    (prefixBits : Nat) : Except Error (ByteArray × Nat) :=
  let cap := bytes.size * 8 / 5 + 1
  match StringLiteral.decode bytes offset huffmanMask prefixBits cap with
  | .ok result => .ok result
  | .error .incomplete => .error (.decompression "truncated field line string")
  | .error (.prefix .incomplete) => .error (.decompression "truncated field line string")
  | .error (.prefix error) =>
    .error (.decompression (StringLiteral.Error.describe (.prefix error)))
  | .error (.outputLimitExceeded limit) => .error (.decompressionOutputLimit limit)
  | .error (.huffman error) => .error (.decompressionHuffman error)

private def resolveStatic (index : Nat) : Except Error Field :=
  match Static.lookup? index with
  | some entry => .ok ⟨entry.name, entry.value⟩
  | none => .error (.decompressionIndex index)

private def resolveRelative (table : Table.DynamicTable) (base required relative : Nat) :
    Except Error Field :=
  if relative >= base then
    .error (.decompressionIndex relative)
  else
    let absIndex := base - relative - 1
    if absIndex >= required then
      .error (.decompressionIndex relative)
    else
      match Table.lookupAbsolute? table absIndex with
      | some field => .ok field
      | none => .error (.decompressionIndex relative)

private def resolvePostBase (table : Table.DynamicTable) (base required postIndex : Nat) :
    Except Error Field :=
  let absIndex := base + postIndex
  if absIndex >= required then
    .error (.decompressionIndex postIndex)
  else
    match Table.lookupAbsolute? table absIndex with
    | some field => .ok field
    | none => .error (.decompressionIndex postIndex)

private def decodeBodyLoop (table : Table.DynamicTable) (base required : Nat)
    (bytes : ByteArray) (fuel offset : Nat) (fields : Array Field) :
    Except Error (Array Field) := do
  if offset >= bytes.size then
    return fields
  match fuel with
  | 0 => throw (.decompression "field section did not terminate")
  | fuel + 1 =>
    let first := bytes.get! offset
    let parsed ←
      if (first &&& 0x80) != 0 then do
        -- Indexed Field Line: 1 T Index(6+), T=1 static, T=0 dynamic.
        let isStatic := (first &&& 0x40) != 0
        let (index, next) ← decodeFieldPrefix bytes offset 6
        let field ←
          if isStatic then resolveStatic index
          else resolveRelative table base required index
        pure (field, next)
      else if (first &&& 0xF0) == 0x10 then do
        -- Indexed Field Line With Post-Base Index: 0001 Index(4+).
        let (index, next) ← decodeFieldPrefix bytes offset 4
        let field ← resolvePostBase table base required index
        pure (field, next)
      else if (first &&& 0xC0) == 0x40 then do
        -- Literal Field Line With Name Reference: 01 N T NameIndex(4+), T=1 static.
        let isStatic := (first &&& 0x10) != 0
        let (nameIndex, afterName) ← decodeFieldPrefix bytes offset 4
        let name ←
          if isStatic then
            match Static.lookup? nameIndex with
            | some entry => pure entry.name
            | none => throw (.decompressionIndex nameIndex)
          else do
            let field ← resolveRelative table base required nameIndex
            pure field.name
        let (value, next) ← decodeFieldString bytes afterName 0x80 7
        pure (⟨name, value⟩, next)
      else if (first &&& 0xE0) == 0x20 then do
        -- Literal Field Line With Literal Name: 001 N H NameLen(3+) Name ValueLen(7+) Value.
        let (name, afterName) ← decodeFieldString bytes offset 0x08 3
        let (value, next) ← decodeFieldString bytes afterName 0x80 7
        pure (⟨name, value⟩, next)
      else do
        -- Literal Field Line With Post-Base Name Reference: 0000 N NameIndex(3+).
        let (nameIndex, afterName) ← decodeFieldPrefix bytes offset 3
        let nameField ← resolvePostBase table base required nameIndex
        let (value, next) ← decodeFieldString bytes afterName 0x80 7
        pure (⟨nameField.name, value⟩, next)
    let (field, next) := parsed
    decodeBodyLoop table base required bytes fuel next (fields.push field)

private def decodeBody (table : Table.DynamicTable) (base required : Nat)
    (bytes : ByteArray) (start : Nat) (limit : Option Nat) :
    Except Error (Array Field) := do
  let fields ← decodeBodyLoop table base required bytes (bytes.size - start + 1) start #[]
  match limit with
  | some maximum =>
    let size := Field.fieldSectionSize fields
    if size > maximum then
      throw (.fieldSectionTooLarge size maximum)
    else
      pure fields
  | none => pure fields

private def resolveBlocked (state : State) : Except Error (State × Array ResolvedSection) := do
  let mut state := state
  let mut resolved : Array ResolvedSection := #[]
  let mut remaining : Array BlockedSection := #[]
  for blockedSection in state.blocked do
    if blockedSection.requiredInsertCount <= state.table.insertCount then
      let fields ← decodeBody state.table blockedSection.base blockedSection.requiredInsertCount
        blockedSection.bytes blockedSection.bodyStart state.maxFieldSectionSize
      let outgoing := state.outgoing.push (.sectionAcknowledgment blockedSection.streamId)
      let reported := max state.reportedInsertCount blockedSection.requiredInsertCount
      state := { state with outgoing := outgoing, reportedInsertCount := reported }
      resolved := resolved.push ⟨blockedSection.streamId, fields⟩
    else
      remaining := remaining.push blockedSection
  return ({ state with blocked := remaining }, resolved)

/-- Feed a chunk of encoder-stream octets to the decoder. Any pending partial instruction is
completed by the chunk; every complete instruction is applied; a remaining truncated
instruction is kept in `pendingEncoderBytes` without error; a nonzero Insert Count Increment
acknowledges newly processed inserts; and blocked field sections whose Required Insert Count
has been reached are resolved in arrival order, each emitting a Section Acknowledgment. A
malformed instruction, a capacity above the maximum, an invalid index or a Huffman failure is
`QPACK_ENCODER_STREAM_ERROR`. -/
def feedEncoderStream (state : State) (chunk : ByteArray) : Except Error FeedResult := do
  let buffer := state.pendingEncoderBytes ++ chunk
  let state := { state with pendingEncoderBytes := ByteArray.empty }
  let (state, offset) ← runEncoderInstructions (buffer.size + 1) buffer 0 state
  let pending :=
    if offset >= buffer.size then ByteArray.empty else buffer.extract offset buffer.size
  let state := { state with pendingEncoderBytes := pending }
  let delta := state.table.insertCount - state.reportedInsertCount
  let state :=
    if delta > 0 then
      { state with
        outgoing := state.outgoing.push (.insertCountIncrement delta)
        reportedInsertCount := state.table.insertCount }
    else
      state
  let (state, resolved) ← resolveBlocked state
  return { state := state, resolved := resolved }

/-- Decode one complete field section for `streamId`. The Required Insert Count and signed
Delta Base prefix are resolved against the current table; field lines resolve static and
dynamic references (relative and post-base) and validate that the referenced absolute index is
below the Required Insert Count and still retained. A section whose Required Insert Count
exceeds the current Insert Count is stored as blocked within the configured blocked-stream
limit and returns an empty field list with `blocked = true`. A decoded section with a nonzero
Required Insert Count emits a Section Acknowledgment in the state's outgoing queue and
advances the acknowledged insert count. A section larger than `maxFieldSectionSize` is
`fieldSectionTooLarge`. -/
def decodeFieldSection (state : State) (streamId : Nat) (bytes : ByteArray) :
    Except Error FieldSectionResult := do
  let (encodedRequired, afterRequired) ← decodeFieldPrefix bytes 0 8
  if afterRequired >= bytes.size then
    throw (.decompression "truncated field section prefix")
  let firstDelta := bytes.get! afterRequired
  let negativeSign := (firstDelta &&& 0x80) != 0
  let (deltaBase, bodyStart) ← decodeFieldPrefix bytes afterRequired 7
  let required ←
    match Table.decodeRequiredInsertCount state.maxTableCapacity state.table.insertCount encodedRequired with
    | .ok required => pure required
    | .error _ => throw (.decompressionInsertCount encodedRequired)
  let base ←
    match Table.baseOf required negativeSign deltaBase with
    | .ok base => pure base
    | .error _ => throw (.decompressionBase required deltaBase)
  if required > state.table.insertCount then
    if state.blocked.any (fun blockedSection => blockedSection.streamId == streamId) then
      throw (.decompression "stream already has a blocked field section")
    if state.blocked.size >= state.maxBlockedStreams then
      throw (.blockedStreamsExceeded state.blocked.size state.maxBlockedStreams)
    let blockedSection : BlockedSection :=
      { streamId := streamId
        requiredInsertCount := required
        base := base
        bytes := bytes
        bodyStart := bodyStart }
    let knownStreams :=
      if state.knownStreams.contains streamId then state.knownStreams
      else state.knownStreams.push streamId
    let state := { state with blocked := state.blocked.push blockedSection, knownStreams := knownStreams }
    return { state := state, fields := #[], blocked := true, requiredInsertCount := required }
  else
    let fields ← decodeBody state.table base required bytes bodyStart state.maxFieldSectionSize
    let state :=
      if required == 0 then
        state
      else
        { state with
          outgoing := state.outgoing.push (.sectionAcknowledgment streamId)
          reportedInsertCount := max state.reportedInsertCount required }
    let knownStreams :=
      if state.knownStreams.contains streamId then state.knownStreams
      else state.knownStreams.push streamId
    return { state := { state with knownStreams := knownStreams }
             fields := fields
             blocked := false
             requiredInsertCount := required }

/-- Cancel decoding for `streamId`. Any blocked section for that stream is dropped, and if the
stream is known to the decoder — blocked or previously presented — a Stream Cancellation
instruction is queued on the decoder stream. An unknown stream leaves the state unchanged. -/
def cancelStream (state : State) (streamId : Nat) : Except Error State := do
  if streamId > Prefix.maxValue then
    throw (.invalidDecoderInstruction "stream identifier exceeds 2^62 - 1")
  let known := state.knownStreams.contains streamId
    || state.blocked.any (fun blockedSection => blockedSection.streamId == streamId)
  let blocked := state.blocked.filter (fun blockedSection => blockedSection.streamId != streamId)
  let knownStreams := state.knownStreams.filter (fun knownId => knownId != streamId)
  let state := { state with blocked := blocked, knownStreams := knownStreams }
  if known then
    return { state with outgoing := state.outgoing.push (.streamCancellation streamId) }
  else
    return state

/-! ## Decoder-stream instruction encoding and outgoing access -/

private def encodePrefixMapped (prefixByte : UInt8) (prefixBits : Nat) (value : Nat)
    (detail : String) : Except Error ByteArray :=
  match Prefix.encode prefixByte prefixBits value with
  | .ok bytes => .ok bytes
  | .error error =>
    .error (.invalidDecoderInstruction s!"{detail}: {Prefix.Error.describe error}")

/-- Encode a Section Acknowledgment for `streamId` (`1 StreamID(7+)`). -/
def encodeSectionAcknowledgment (streamId : Nat) : Except Error ByteArray :=
  encodePrefixMapped 0x80 7 streamId "section acknowledgment"

/-- Encode a Stream Cancellation for `streamId` (`01 StreamID(6+)`). -/
def encodeStreamCancellation (streamId : Nat) : Except Error ByteArray :=
  encodePrefixMapped 0x40 6 streamId "stream cancellation"

/-- Encode an Insert Count Increment (`00 Increment(6+)`). A zero increment is refused,
because RFC 9204 §4.4.3 requires the increment to be greater than zero. -/
def encodeInsertCountIncrement (increment : Nat) : Except Error ByteArray :=
  if increment == 0 then
    .error (.invalidDecoderInstruction "insert count increment must be greater than zero")
  else
    encodePrefixMapped 0x00 6 increment "insert count increment"

/-- Encode one decoder-stream instruction. -/
def encodeDecoderInstruction (instruction : DecoderInstruction) : Except Error ByteArray :=
  match instruction with
  | .sectionAcknowledgment streamId => encodeSectionAcknowledgment streamId
  | .streamCancellation streamId => encodeStreamCancellation streamId
  | .insertCountIncrement increment => encodeInsertCountIncrement increment

/-- The decoder-stream instructions queued in `state`, without clearing them. -/
def pendingDecoderInstructions (state : State) : Array DecoderInstruction := state.outgoing

/-- Take the queued decoder-stream instructions and clear the queue. -/
def takeDecoderInstructions (state : State) : Array DecoderInstruction × State :=
  (state.outgoing, { state with outgoing := #[] })

/-- Encode the queued decoder-stream instructions as wire octets without clearing the queue. -/
def pendingDecoderStream (state : State) : Except Error ByteArray := do
  let mut bytes := ByteArray.empty
  for instruction in state.outgoing do
    let encoded ← encodeDecoderInstruction instruction
    bytes := bytes ++ encoded
  return bytes

/-- Encode and take the queued decoder-stream instructions, returning the wire octets and the
state with the queue cleared. -/
def takeDecoderStream (state : State) : Except Error (ByteArray × State) := do
  let bytes ← pendingDecoderStream state
  return (bytes, { state with outgoing := #[] })

end Decoder

end Qpack

end Http.H3

/-
  The QPACK dynamic table and its index and count arithmetic (RFC 9204 §3.2.2, §3.2.3 and
  §4.5.1.1).

  The table stores entries newest first, so relative index 0 is the most recently inserted
  entry. An entry's size is its name octet count, value octet count and 32 (RFC 9204 §3.2.2);
  a field section charges the same 32 per field. `insertCount` is the number of inserts the
  table has processed: it starts at 0 and increases by one for every successful insert and
  duplicate. An entry larger than the current capacity is refused with `entryTooLarge`
  (RFC 9204 §3.2.2), leaving the table and its insert count unchanged. Absolute indices are
  zero-based and never decrease when entries are evicted; a lookup of an evicted absolute
  index finds nothing.

  Capacity is bounded by 2^30 - 1. Setting a capacity above that limit is refused with
  `capacityAboveLimit`; setting one above the negotiated maximum is refused with
  `capacityExceedsMaximum`; lowering capacity evicts oldest entries until the stored size fits
  and preserves `insertCount`.

  The required-insert-count arithmetic encodes a Required Insert Count modulo `FullRange` and
  decodes it against the current Insert Count using RFC 9204 §4.5.1.1's wrap calculation, with
  `MaxEntries = floor(MaxTableCapacity / 32)` and `FullRange = 2 * MaxEntries`. `baseOf`
  resolves the signed Delta Base into a Base.
-/
import Http.H3.Field
import Http.H3.Error
import Http.H3.VarInt

namespace Http.H3

namespace Qpack

namespace Table

/-- The largest dynamic table capacity RFC 9204 admits: 2^30 - 1. -/
def maxCapacityLimit : Nat := 0x3fffffff

/-- The size an entry contributes to the dynamic table: its name and value octet counts plus
32 (RFC 9204 §3.2.2). -/
def entrySize (field : Field) : Nat :=
  field.name.size + field.value.size + 32

/-- Why a dynamic-table operation was refused. -/
inductive Error where
  /-- The requested capacity exceeds the 2^30 - 1 protocol bound. -/
  | capacityAboveLimit (capacity : Nat)
  /-- The requested capacity exceeds the table's negotiated maximum. -/
  | capacityExceedsMaximum (capacity maximum : Nat)
  /-- A relative or absolute index names no retained entry. -/
  | indexOutOfRange (index : Nat)
  /-- An insert names an entry larger than the current dynamic table capacity. -/
  | entryTooLarge (size capacity : Nat)
  /-- An encoded or required insert count is not valid for the current table state. -/
  | invalidInsertCount (detail : String)
  /-- A signed Delta Base does not resolve to a Base. -/
  | invalidDeltaBase (required deltaBase : Nat)
  deriving Repr, BEq

namespace Error

/-- The HTTP/3 error code the failure maps to when it is used by a decoder: capacity errors are
encoder-stream errors, and index, count and Base errors are field-section decompression
failures. An encoder-stream caller remaps an index error to
`QPACK_ENCODER_STREAM_ERROR` where its context is the encoder stream. -/
def h3Code : Error → Http.H3.Error.Code
  | .capacityAboveLimit _ => .qpackEncoderStreamError
  | .capacityExceedsMaximum _ _ => .qpackEncoderStreamError
  | .indexOutOfRange _ => .qpackDecompressionFailed
  | .entryTooLarge _ _ => .qpackEncoderStreamError
  | .invalidInsertCount _ => .qpackDecompressionFailed
  | .invalidDeltaBase _ _ => .qpackDecompressionFailed

/-- A one-line description of the failure. -/
def describe : Error → String
  | .capacityAboveLimit capacity =>
    s!"dynamic table capacity {capacity} exceeds the 2^30 - 1 bound"
  | .capacityExceedsMaximum capacity maximum =>
    s!"dynamic table capacity {capacity} exceeds the maximum {maximum}"
  | .indexOutOfRange index => s!"dynamic table index {index} names no retained entry"
  | .entryTooLarge size capacity =>
    s!"dynamic table entry of {size} octets exceeds the table capacity {capacity}"
  | .invalidInsertCount detail => s!"invalid insert count: {detail}"
  | .invalidDeltaBase required deltaBase =>
    s!"delta base {deltaBase} does not resolve a base from required insert count {required}"

end Error

instance : ToString Error := ⟨Error.describe⟩

/-- The dynamic table (RFC 9204 §3.2.2). Entries are newest first; `insertCount` is the number
of inserts processed and never decreases; `capacity` is the current capacity set by an encoder
instruction and `maxCapacity` is the negotiated maximum. -/
structure DynamicTable where
  /-- Retained entries, newest first. -/
  entries : Array Field := #[]
  /-- The summed entry size of the retained entries. -/
  size : Nat := 0
  /-- The current dynamic table capacity. -/
  capacity : Nat := 0
  /-- The negotiated maximum capacity from SETTINGS_QPACK_MAX_TABLE_CAPACITY. -/
  maxCapacity : Nat := 0
  /-- The number of inserts processed; the next absolute index to assign. -/
  insertCount : Nat := 0
  deriving Repr, BEq

/-- An empty table with the given negotiated maximum capacity and current capacity 0. -/
def empty (maxCapacity : Nat := 0) : DynamicTable :=
  { entries := #[], size := 0, capacity := 0, maxCapacity := maxCapacity, insertCount := 0 }

/-- Evict oldest entries until the stored size is at most `target`. -/
private def evictToSize (table : DynamicTable) (target : Nat) : DynamicTable := Id.run do
  let mut entries := table.entries
  let mut size := table.size
  while size > target && entries.size > 0 do
    let last := entries.back!
    size := size - entrySize last
    entries := entries.pop
  return { table with entries := entries, size := size }

/-- Set the current dynamic table capacity. A capacity above 2^30 - 1 or above the negotiated
maximum is refused; otherwise oldest entries are evicted until the stored size fits, and
`insertCount` is preserved. -/
def setCapacity (table : DynamicTable) (capacity : Nat) : Except Error DynamicTable := do
  if capacity > maxCapacityLimit then
    throw (.capacityAboveLimit capacity)
  if capacity > table.maxCapacity then
    throw (.capacityExceedsMaximum capacity table.maxCapacity)
  let table := { table with capacity := capacity }
  return evictToSize table capacity

/-- Insert one entry of the given name and value. An entry larger than the current capacity
is refused with `entryTooLarge` and leaves the table unchanged. Otherwise oldest entries are
evicted until the stored size is at most `capacity - entrySize`, the new entry is added newest
first, and the insert count increases by one. -/
def insert (table : DynamicTable) (name value : ByteArray) : Except Error DynamicTable := do
  let field : Field := ⟨name, value⟩
  let size := entrySize field
  if size > table.capacity then
    throw (.entryTooLarge size table.capacity)
  let target := table.capacity - size
  let table := evictToSize table target
  let result :=
    { table with
      entries := #[field] ++ table.entries
      size := table.size + size
      insertCount := table.insertCount + 1 }
  return result

/-- Insert one field into the dynamic table. -/
def insertField (table : DynamicTable) (field : Field) : Except Error DynamicTable :=
  insert table field.name field.value

/-- Duplicate the entry at `relativeIndex` (0 is the newest entry) as a new newest entry. An
out-of-range index, including any index into an empty table, is refused. -/
def duplicate (table : DynamicTable) (relativeIndex : Nat) : Except Error DynamicTable := do
  if relativeIndex >= table.entries.size then
    throw (.indexOutOfRange relativeIndex)
  let entry := table.entries[relativeIndex]!
  let next ← insert table entry.name entry.value
  return next

/-- The entry at `relativeIndex` (0 is the newest retained entry), or `none`. -/
def lookupRelative? (table : DynamicTable) (relativeIndex : Nat) : Option Field :=
  if relativeIndex < table.entries.size then some table.entries[relativeIndex]! else none

/-- The entry at zero-based absolute index `absIndex`, or `none` when it was never inserted or
has been evicted. -/
def lookupAbsolute? (table : DynamicTable) (absIndex : Nat) : Option Field :=
  if absIndex >= table.insertCount then
    none
  else
    lookupRelative? table (table.insertCount - 1 - absIndex)

/-- Resolve a relative index against `base`: absolute index is `base - relative - 1`, requiring
`relative < base`. -/
def lookupRelativeFromBase? (table : DynamicTable) (base relative : Nat) : Option Field :=
  if base == 0 || relative >= base then
    none
  else
    lookupAbsolute? table (base - relative - 1)

/-- Resolve a post-base index against `base`: absolute index is `base + postIndex`. -/
def lookupPostBase? (table : DynamicTable) (base postIndex : Nat) : Option Field :=
  lookupAbsolute? table (base + postIndex)

/-- The number of entries the maximum table capacity can hold: `floor(maxCapacity / 32)`. -/
def maxEntries (maxCapacity : Nat) : Nat :=
  maxCapacity / 32

/-- The RFC 9204 §4.5.1.1 full range: twice the maximum number of entries. -/
def fullRange (maxCapacity : Nat) : Nat :=
  2 * maxEntries maxCapacity

/-- Encode a Required Insert Count: 0 stays 0, and a nonzero count wraps to the 1-based residue
`(required % FullRange) + 1`. A nonzero count with a zero FullRange has no encoding. -/
def encodeRequiredInsertCount (maxCapacity required : Nat) : Except Error Nat := do
  if required == 0 then
    return 0
  if required > VarInt.maxValue then
    throw (.invalidInsertCount "required insert count exceeds 2^62 - 1")
  let maxEntries := maxEntries maxCapacity
  if maxEntries == 0 then
    throw (.invalidInsertCount "maximum table capacity admits no dynamic table entries")
  let fullRange := 2 * maxEntries
  return (required % fullRange) + 1

/-- Decode an encoded insert count against the current Insert Count (RFC 9204 §4.5.1.1).
Encoded 0 names Required Insert Count 0; otherwise the unwrapped count must fall within the
current Insert Count plus MaxEntries and must be nonzero. -/
def decodeRequiredInsertCount (maxCapacity insertCount encoded : Nat) :
    Except Error Nat := do
  if encoded == 0 then
    return 0
  if encoded > VarInt.maxValue then
    throw (.invalidInsertCount "encoded insert count exceeds 2^62 - 1")
  let maxEntries := maxEntries maxCapacity
  if maxEntries == 0 then
    throw (.invalidInsertCount "maximum table capacity admits no dynamic table entries")
  let fullRange := 2 * maxEntries
  if encoded > fullRange then
    throw (.invalidInsertCount "encoded insert count exceeds the full range")
  let maxValue := insertCount + maxEntries
  let maxWrapped := (maxValue / fullRange) * fullRange
  let required := maxWrapped + encoded - 1
  if required > maxValue && required <= fullRange then
    throw (.invalidInsertCount "encoded insert count wraps below zero")
  let required := if required > maxValue then required - fullRange else required
  if required == 0 then
    throw (.invalidInsertCount "encoded insert count names required insert count zero")
  return required

/-- Resolve the signed Delta Base of a field-section prefix into a Base: a positive sign gives
`required + deltaBase`, and a negative sign gives `required - deltaBase - 1`. A negative sign
that would underflow, or a positive result above 2^62 - 1, is refused. -/
def baseOf (required : Nat) (negativeSign : Bool) (deltaBase : Nat) :
    Except Error Nat :=
  if !negativeSign then
    let base := required + deltaBase
    if base > VarInt.maxValue then
      .error (.invalidDeltaBase required deltaBase)
    else
      .ok base
  else if required == 0 || deltaBase >= required then
    .error (.invalidDeltaBase required deltaBase)
  else
    .ok (required - deltaBase - 1)

end Table

end Qpack

end Http.H3

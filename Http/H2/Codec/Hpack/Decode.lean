/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Hpack/Decode.lean`, blob
1f125c1c00a0fe52177d341f028eefc132d29db1). Changes: the namespace is nested under
`Http.H2.Codec`; the `Bytes.BE` and `Bytes.Pool` imports are removed; the string-based
refusals are replaced by the typed `HpackError`; integer decoding is bounded both by the
RFC 7541 §5.1 maximum of 2^31 - 1 and by ten continuation octets; and the string and
header-block decoders require the caller's output and header-list limits. `DynamicTable.get?`
also gains a guard refusing absolute index zero, which upstream did not have: valid absolute
HPACK indices begin at 1, and without the guard the Nat subtraction that locates a dynamic
entry maps index 0 to the newest dynamic entry rather than to nothing. Integer prefix
masks and continuation arithmetic use fixed `UInt8`/`UInt64` masks and shifts rather than
runtime `Nat` shift, division and modulus.
-/
import Http.H2.Codec.Bytes.Slice
import Http.H2.Codec.Hpack.StaticTable
import Http.H2.Codec.Hpack.Huffman

namespace Http.H2.Codec.Hpack

/-- One header field, as a name and a value of raw octets. -/
structure HeaderField where
  name : ByteArray
  value : ByteArray
  deriving Inhabited, BEq

/-- The dynamic table (RFC 7541 §2.3.2). Entries are newest first, so absolute index 62 is
`entries[0]` and the octet size counts each entry's name and value plus 32. -/
structure DynamicTable where
  entries : Array HeaderField
  size : Nat
  maxSize : Nat
  deriving Inhabited, BEq

namespace DynamicTable

def empty (maxSize : Nat := 4096) : DynamicTable :=
  ⟨#[], 0, maxSize⟩

def entrySize (h : HeaderField) : Nat :=
  h.name.size + h.value.size + 32

def evict (t : DynamicTable) : DynamicTable :=
  Id.run do
    let mut entries := t.entries
    let mut size := t.size
    while size > t.maxSize && entries.size > 0 do
      let last := entries.back!
      size := size - entrySize last
      entries := entries.pop
    return ⟨entries, size, t.maxSize⟩

def insert (t : DynamicTable) (h : HeaderField) : DynamicTable :=
  let es := entrySize h
  if es > t.maxSize then
    ⟨#[], 0, t.maxSize⟩
  else
    let t := { t with entries := #[h] ++ t.entries, size := t.size + es }
    evict t

/-- The newest entry's position among the dynamic entries, if the exact field is present. -/
def findExact? (t : DynamicTable) (h : HeaderField) : Option Nat :=
  t.entries.findIdx? (fun e => e.name == h.name && e.value == h.value)

/-- Absolute index: 1 through the static table's size, then the dynamic entries. Index 0
names nothing, because absolute HPACK indices start at 1. -/
def get? (t : DynamicTable) (idx : Nat) : Option HeaderField :=
  if idx == 0 then none
  else
    match staticGet? idx with
    | some e => some ⟨e.name, e.value⟩
    | none =>
      let dynIdx := idx - staticTable.size - 1
      if dynIdx < t.entries.size then some t.entries[dynIdx]!
      else none

end DynamicTable

/-- Why a header block is not readable as HPACK. -/
inductive HpackError where
  /-- The block ended in the middle of a header representation. -/
  | truncatedHeader
  /-- An integer's continuation octets ended before the integer did. -/
  | truncatedInteger
  /-- An integer exceeded RFC 7541 §5.1's 2^31 - 1 bound, or its continuation run exceeded
  ten octets. -/
  | integerOverflow
  /-- A primitive was called with a prefix outside 1 through 8 bits. -/
  | invalidIntegerPrefix (prefixBits : Nat)
  /-- A string's declared length runs past the block. -/
  | truncatedString
  /-- A decoded string exceeded the caller's output bound. -/
  | outputLimitExceeded
  /-- A header list exceeded the caller's octet limit. -/
  | headerListTooLarge
  /-- An index names no entry in the static or the dynamic table, or an indexed field used
  index 0. -/
  | invalidIndex (index : Nat)
  /-- A dynamic table size update followed a header field. -/
  | tableSizeUpdateAfterField
  /-- A dynamic table size update exceeded the negotiated maximum. -/
  | tableSizeUpdateTooLarge (size limit : Nat)
  /-- A Huffman string contained the EOS symbol. -/
  | huffmanEos
  /-- A Huffman string's trailing padding was not the EOS prefix. -/
  | invalidHuffmanPadding
  /-- A Huffman string contained a code with no symbol. -/
  | invalidHuffmanCode
  /-- The octet that starts a representation is not one of the five forms. -/
  | invalidRepresentation (octet : UInt8)
  deriving Repr, BEq, DecidableEq

/-- The largest integer RFC 7541 §5.1 defines. -/
def maxInteger : Nat := 0x7fffffff

/-- Decode an integer with an `n`-bit prefix (RFC 7541 §5.1), at `off` in `s`. -/
def decodeInteger (s : Bytes.Slice) (off n : Nat) : Except HpackError (Nat × Nat) := do
  if n == 0 || n > 8 then throw (.invalidIntegerPrefix n)
  let b ← match s.get? off with
    | some x => pure x
    | none => throw HpackError.truncatedInteger
  let mask : UInt8 :=
    match n with
    | 1 => 0x01
    | 2 => 0x03
    | 3 => 0x07
    | 4 => 0x0f
    | 5 => 0x1f
    | 6 => 0x3f
    | 7 => 0x7f
    | _ => 0xff
  let mut value : UInt64 := (b &&& mask).toUInt64
  let mut pos := off + 1
  if value < mask.toUInt64 then return (value.toNat, pos)
  let bound : UInt64 := maxInteger.toUInt64
  for k in [:10] do
    let nb ← match s.get? pos with
      | some x => pure x
      | none => throw HpackError.truncatedInteger
    pos := pos + 1
    let chunk : UInt64 := (nb &&& 127).toUInt64
    if k < 5 then
      let shifted := match k with
        | 0 => chunk
        | 1 => chunk <<< 7
        | 2 => chunk <<< 14
        | 3 => chunk <<< 21
        | _ => chunk <<< 28
      value := value + shifted
      if value > bound then throw HpackError.integerOverflow
    else if chunk != 0 then
      throw HpackError.integerOverflow
    if (nb &&& 128) == 0 then return (value.toNat, pos)
  throw HpackError.integerOverflow

/-- Encode an integer with an `n`-bit prefix (RFC 7541 §5.1) onto `acc`, setting the prefix
bits of `firstByte` above the prefix to the caller's representation marker.

The caller must satisfy three preconditions: `1 ≤ n ≤ 8`; `value ≤ 0x7fffffff`; and the
low `n` bits of `firstByte` must be clear, because they are overwritten by the integer.
Every internal call meets them by construction: the prefix width is 4, 6, or 7; the markers
`0x00`, `0x10`, `0x40`, and `0x80` carry no low prefix bits; and the values are encoded
string sizes and table indices bounded by `encodeHeaderList`'s documented preconditions.
No runtime guard is applied here. -/
def encodeInteger (acc : ByteArray) (firstByte : UInt8) (n : Nat) (value : Nat) : ByteArray :=
  Id.run do
    let mask : UInt8 :=
      match n with
      | 0 => 0
      | 1 => 0x01
      | 2 => 0x03
      | 3 => 0x07
      | 4 => 0x0f
      | 5 => 0x1f
      | 6 => 0x3f
      | 7 => 0x7f
      | _ => 0xff
    let v0 : UInt64 := value.toUInt64
    let m : UInt64 := mask.toUInt64
    if v0 < m then
      return acc.push (firstByte ||| v0.toUInt8)
    let mut out := acc.push (firstByte ||| mask)
    let mut v : UInt64 := v0 - m
    while v ≥ 128 do
      out := out.push ((v &&& 127) + 128).toUInt8
      v := v >>> 7
    return out.push v.toUInt8

/-- Decode a string literal (RFC 7541 §5.2), Huffman-coded or raw, refusing output above
`maxOutputSize` octets. The caller supplies the bound; there is no default. A raw literal
whose declared length exceeds the bound is refused before the slice is materialized, and a
Huffman literal's bound refusal is reported as the same `outputLimitExceeded` error. -/
def decodeString (s : Bytes.Slice) (off : Nat) (maxOutputSize : Nat) :
    Except HpackError (ByteArray × Nat) := do
  let b ← match s.get? off with
    | some x => pure x
    | none => throw HpackError.truncatedString
  let huffman := (b &&& 128) != 0
  let (len, pos) ← decodeInteger s off 7
  if !huffman && len > maxOutputSize then throw HpackError.outputLimitExceeded
  if pos + len > s.size then throw HpackError.truncatedString
  let raw := s.sub pos len
  let bytes ←
    if huffman then
      match Huffman.decode raw maxOutputSize with
      | .ok bytes => pure bytes
      | .error .eos => throw HpackError.huffmanEos
      | .error .outputLimitExceeded => throw HpackError.outputLimitExceeded
      | .error .invalidPadding => throw HpackError.invalidHuffmanPadding
      | .error .invalidCode => throw HpackError.invalidHuffmanCode
    else
      pure raw.toByteArray
  return (bytes, pos + len)

/-- Decode a string literal inside a header block, reporting a string-output refusal as the
aggregate header-list refusal. -/
private def readStringLimited (block : Bytes.Slice) (pos maxOut : Nat) :
    Except HpackError (ByteArray × Nat) :=
  match decodeString block pos maxOut with
  | .ok r => pure r
  | .error .outputLimitExceeded => throw HpackError.headerListTooLarge
  | .error e => throw e

/-- Decode one complete header block (RFC 7541 §3), returning the field list and the
dynamic table it leaves behind. A size update is accepted only before the first field and
only up to `maxTableSize`, the negotiated `SETTINGS_HEADER_TABLE_SIZE`.

The decoded fields must fit `maxHeaderListSize`, the caller's effective local header-list
limit in octets; the caller supplies it, and there is no default. The accounting is RFC
9113's: the decoded name octets plus the decoded value octets plus 32 octets of overhead
per field. Before a field's strings are decoded the 32 octets alone must fit the remaining
budget, so an empty name and value still count; each string is then capped at what remains,
and a complete field is checked before it is inserted into the dynamic table or returned. -/
def decodeHeaders (block : Bytes.Slice) (maxHeaderListSize : Nat)
    (table : DynamicTable := .empty) (maxTableSize : Nat := 4096) :
    Except HpackError (Array HeaderField × DynamicTable) := do
  let mut pos : Nat := 0
  let mut headers : Array HeaderField := #[]
  let mut table := table
  let mut seenField := false
  let mut total : Nat := 0
  while pos < block.size do
    let b ← match block.get? pos with
      | some x => pure x
      | none => throw HpackError.truncatedHeader
    if (b &&& 0xe0) == 0x20 then
      -- Dynamic table size update (RFC 7541 §6.3), first field representations only.
      if seenField then throw HpackError.tableSizeUpdateAfterField
      let (size, pos') ← decodeInteger block pos 5
      if size > maxTableSize then throw (.tableSizeUpdateTooLarge size maxTableSize)
      table := DynamicTable.evict { table with maxSize := size }
      pos := pos'
    else if (b &&& 0x80) != 0 then
      seenField := true
      let (idx, pos') ← decodeInteger block pos 7
      pos := pos'
      if idx == 0 then throw (.invalidIndex 0)
      let h ← match table.get? idx with
        | some h => pure h
        | none => throw (.invalidIndex idx)
      if total + h.name.size + h.value.size + 32 > maxHeaderListSize then
        throw HpackError.headerListTooLarge
      total := total + h.name.size + h.value.size + 32
      headers := headers.push h
    else if (b &&& 0xc0) == 0x40 then
      seenField := true
      if total + 32 > maxHeaderListSize then throw HpackError.headerListTooLarge
      let nameBudget := maxHeaderListSize - total - 32
      let (nameIdx, pos1) ← decodeInteger block pos 6
      pos := pos1
      let (name, pos2) ←
        if nameIdx == 0 then readStringLimited block pos nameBudget
        else match table.get? nameIdx with
          | some h => pure (h.name, pos)
          | none => throw (.invalidIndex nameIdx)
      if name.size > nameBudget then throw HpackError.headerListTooLarge
      let valueBudget := nameBudget - name.size
      let (value, pos3) ← readStringLimited block pos2 valueBudget
      pos := pos3
      total := total + name.size + value.size + 32
      if total > maxHeaderListSize then throw HpackError.headerListTooLarge
      let field : HeaderField := ⟨name, value⟩
      table := table.insert field
      headers := headers.push field
    else if (b &&& 0xf0) == 0x00 then
      seenField := true
      if total + 32 > maxHeaderListSize then throw HpackError.headerListTooLarge
      let nameBudget := maxHeaderListSize - total - 32
      let (nameIdx, pos1) ← decodeInteger block pos 4
      pos := pos1
      let (name, pos2) ←
        if nameIdx == 0 then readStringLimited block pos nameBudget
        else match table.get? nameIdx with
          | some h => pure (h.name, pos)
          | none => throw (.invalidIndex nameIdx)
      if name.size > nameBudget then throw HpackError.headerListTooLarge
      let valueBudget := nameBudget - name.size
      let (value, pos3) ← readStringLimited block pos2 valueBudget
      pos := pos3
      total := total + name.size + value.size + 32
      if total > maxHeaderListSize then throw HpackError.headerListTooLarge
      headers := headers.push ⟨name, value⟩
    else if (b &&& 0xf0) == 0x10 then
      seenField := true
      if total + 32 > maxHeaderListSize then throw HpackError.headerListTooLarge
      let nameBudget := maxHeaderListSize - total - 32
      let (nameIdx, pos1) ← decodeInteger block pos 4
      pos := pos1
      let (name, pos2) ←
        if nameIdx == 0 then readStringLimited block pos nameBudget
        else match table.get? nameIdx with
          | some h => pure (h.name, pos)
          | none => throw (.invalidIndex nameIdx)
      if name.size > nameBudget then throw HpackError.headerListTooLarge
      let valueBudget := nameBudget - name.size
      let (value, pos3) ← readStringLimited block pos2 valueBudget
      pos := pos3
      total := total + name.size + value.size + 32
      if total > maxHeaderListSize then throw HpackError.headerListTooLarge
      headers := headers.push ⟨name, value⟩
    else
      throw (.invalidRepresentation b)
  return (headers, table)

end Http.H2.Codec.Hpack

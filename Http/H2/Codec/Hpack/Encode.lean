/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Hpack/Encode.lean`, blob
9e3b92547a6ef6a89dde9520783a29762b8f2d4b). Changes: the namespace is nested under
`Http.H2.Codec`; `Bytes.Pool` is imported directly here because this module uses
`pushBytes`; the three literal representations are selected by `IndexingMode`, replacing
upstream's `encodeHeaders` (whose never-indexed new-name form `encodeHeaderList` now
expresses) and the unused `encodeHeadersIndexed`; `encodeHeadersDynamic` remains the
incremental encoder; and a `.neverIndexed` field always uses its literal form so it is
never matched from or added to either table.
-/
import Http.H2.Codec.Bytes.Slice
import Http.H2.Codec.Bytes.Pool
import Http.H2.Codec.Hpack.StaticTable
import Http.H2.Codec.Hpack.Decode
import Http.H2.Codec.Hpack.Huffman

namespace Http.H2.Codec.Hpack

/-- How a literal header field is represented (RFC 7541 §6.2). A field whose exact name and
value are already in the static or the dynamic table uses an indexed representation, except
that `.neverIndexed` always uses its literal form, so that field is never matched from or
added to the dynamic table. -/
inductive IndexingMode where
  /-- `01xxxxxx`: the field is added to the dynamic table. -/
  | incremental
  /-- `0000xxxx`: the field is not added to the dynamic table. -/
  | withoutIndexing
  /-- `0001xxxx`: the field is not added and an intermediary must not index it. -/
  | neverIndexed
  deriving Repr, BEq, DecidableEq

private def modePrefix : IndexingMode → UInt8 × Nat
  | .incremental => (0x40, 6)
  | .withoutIndexing => (0x00, 4)
  | .neverIndexed => (0x10, 4)

private def encodeStringLiteral (acc : ByteArray) (data : ByteArray) (huffman : Bool) :
    ByteArray :=
  if huffman then
    let coded := Huffman.encode (Bytes.Slice.ofByteArray data)
    let acc := encodeInteger acc 0x80 7 coded.size
    Bytes.Pool.pushBytes acc coded
  else
    let acc := encodeInteger acc 0x00 7 data.size
    Bytes.Pool.pushBytes acc data

/-- Encode a header list with the selected literal representation and string coding,
updating the dynamic table exactly as the representation requires. A `.neverIndexed` field
always uses the never-indexed literal form, even when its exact name and value are already
in the static or the dynamic table, and it never changes the table.

The caller is responsible for the integer-representation bounds `encodeInteger` documents:
each name and value's actual encoded string size — the raw octets without Huffman coding,
the Huffman-coded octets with it — must be at most `0x7fffffff`, and every static or dynamic
index used must be at most `0x7fffffff`. Because incremental indexing can add one entry per
header, `staticTable.size + table.entries.size + headers.size ≤ 0x7fffffff` is a sufficient
bound on the indices. -/
def encodeHeaderList (headers : Array HeaderField) (table : DynamicTable := .empty)
    (mode : IndexingMode := .incremental) (huffman : Bool := false) :
    ByteArray × DynamicTable :=
  Id.run do
    let mut out := ByteArray.empty
    let mut table := table
    for h in headers do
      let exactIdx : Option Nat :=
        match findStaticExact h.name h.value with
        | some idx => some idx
        | none =>
          match table.findExact? h with
          | some dynIdx => some (staticTable.size + 1 + dynIdx)
          | none => none
      match (if mode == .neverIndexed then none else exactIdx) with
      | some idx =>
        out := encodeInteger out 0x80 7 idx
      | none =>
        let (marker, markerBits) := modePrefix mode
        match findStaticName h.name with
        | some nameIdx =>
          out := encodeInteger out marker markerBits nameIdx
          out := encodeStringLiteral out h.value huffman
        | none =>
          out := encodeInteger out marker markerBits 0
          out := encodeStringLiteral out h.name huffman
          out := encodeStringLiteral out h.value huffman
        if mode == .incremental then
          table := table.insert h
    return (out, table)

/-- Encode with incremental indexing into the dynamic table, the representation a connection
reuses across header blocks. -/
def encodeHeadersDynamic (headers : Array HeaderField) (table : DynamicTable)
    (huffman : Bool := false) : ByteArray × DynamicTable :=
  encodeHeaderList headers table .incremental huffman

end Http.H2.Codec.Hpack

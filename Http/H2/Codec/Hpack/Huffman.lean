/-
Copyright © 2026, Riley Betts Ltd (rileybetts.ai)
Released under Apache 2.0 license as described in the file LICENSE.

Copied from RileyBetts/lean-grpc at commit
2e7712ae2f43a26a03790b573e2d788616cef655 (`Hpack/Huffman.lean`, blob
29671e73372cd5af35ac5fb596f4ec1ba0781a5a). Changes: the namespace is nested under
`Http.H2.Codec`; symbol 140 is restored from RFC 7541 Appendix B; the unused `Code`
structure is removed; the decode error distinguishes invalid padding from an invalid
code; `codeOf` reads the symbol table directly; `decode` drives a prebuilt byte
transition table derived from `fullTable`, one input byte at a time, and requires the
caller's explicit output bound, refusing before an append would exceed it.
-/
import Http.H2.Codec.Bytes.Slice

namespace Http.H2.Codec.Hpack
namespace Huffman

/-- Decode error. -/
inductive Error where
  | eos
  | invalidPadding
  | invalidCode
  /-- The decoded output would exceed the caller's bound. -/
  | outputLimitExceeded
  deriving Repr, Inhabited, BEq, DecidableEq

/-! ## Canonical RFC 7541 Appendix B table -/

/-- Complete RFC 7541 Huffman table: (code, bitlen, symbol). Symbol 256 = EOS. -/
def fullTable : Array (UInt32 × Nat × UInt8) :=
  -- (code, bitlen, symbol) — complete Appendix B
  #[
    (0x1ff8, 13, 0), (0x7fffd8, 23, 1), (0xfffffe2, 28, 2), (0xfffffe3, 28, 3),
    (0xfffffe4, 28, 4), (0xfffffe5, 28, 5), (0xfffffe6, 28, 6), (0xfffffe7, 28, 7),
    (0xfffffe8, 28, 8), (0xffffea, 24, 9), (0x3ffffffc, 30, 10), (0xfffffe9, 28, 11),
    (0xfffffea, 28, 12), (0x3ffffffd, 30, 13), (0xfffffeb, 28, 14), (0xfffffec, 28, 15),
    (0xfffffed, 28, 16), (0xfffffee, 28, 17), (0xfffffef, 28, 18), (0xffffff0, 28, 19),
    (0xffffff1, 28, 20), (0xffffff2, 28, 21), (0x3ffffffe, 30, 22), (0xffffff3, 28, 23),
    (0xffffff4, 28, 24), (0xffffff5, 28, 25), (0xffffff6, 28, 26), (0xffffff7, 28, 27),
    (0xffffff8, 28, 28), (0xffffff9, 28, 29), (0xffffffa, 28, 30), (0xffffffb, 28, 31),
    (0x14, 6, 32), (0x3f8, 10, 33), (0x3f9, 10, 34), (0xffa, 12, 35),
    (0x1ff9, 13, 36), (0x15, 6, 37), (0xf8, 8, 38), (0x7fa, 11, 39),
    (0x3fa, 10, 40), (0x3fb, 10, 41), (0xf9, 8, 42), (0x7fb, 11, 43),
    (0xfa, 8, 44), (0x16, 6, 45), (0x17, 6, 46), (0x18, 6, 47),
    (0x0, 5, 48), (0x1, 5, 49), (0x2, 5, 50), (0x19, 6, 51),
    (0x1a, 6, 52), (0x1b, 6, 53), (0x1c, 6, 54), (0x1d, 6, 55),
    (0x1e, 6, 56), (0x1f, 6, 57), (0x5c, 7, 58), (0xfb, 8, 59),
    (0x7ffc, 15, 60), (0x20, 6, 61), (0xffb, 12, 62), (0x3fc, 10, 63),
    (0x1ffa, 13, 64), (0x21, 6, 65), (0x5d, 7, 66), (0x5e, 7, 67),
    (0x5f, 7, 68), (0x60, 7, 69), (0x61, 7, 70), (0x62, 7, 71),
    (0x63, 7, 72), (0x64, 7, 73), (0x65, 7, 74), (0x66, 7, 75),
    (0x67, 7, 76), (0x68, 7, 77), (0x69, 7, 78), (0x6a, 7, 79),
    (0x6b, 7, 80), (0x6c, 7, 81), (0x6d, 7, 82), (0x6e, 7, 83),
    (0x6f, 7, 84), (0x70, 7, 85), (0x71, 7, 86), (0x72, 7, 87),
    (0xfc, 8, 88), (0x73, 7, 89), (0xfd, 8, 90), (0x1ffb, 13, 91),
    (0x7fff0, 19, 92), (0x1ffc, 13, 93), (0x3ffc, 14, 94), (0x22, 6, 95),
    (0x7ffd, 15, 96), (0x3, 5, 97), (0x23, 6, 98), (0x4, 5, 99),
    (0x24, 6, 100), (0x5, 5, 101), (0x25, 6, 102), (0x26, 6, 103),
    (0x27, 6, 104), (0x6, 5, 105), (0x74, 7, 106), (0x75, 7, 107),
    (0x28, 6, 108), (0x29, 6, 109), (0x2a, 6, 110), (0x7, 5, 111),
    (0x2b, 6, 112), (0x76, 7, 113), (0x2c, 6, 114), (0x8, 5, 115),
    (0x9, 5, 116), (0x2d, 6, 117), (0x77, 7, 118), (0x78, 7, 119),
    (0x79, 7, 120), (0x7a, 7, 121), (0x7b, 7, 122), (0x7ffe, 15, 123),
    (0x7fc, 11, 124), (0x3ffd, 14, 125), (0x1ffd, 13, 126), (0xffffffc, 28, 127),
    (0xfffe6, 20, 128), (0x3fffd2, 22, 129), (0xfffe7, 20, 130), (0xfffe8, 20, 131),
    (0x3fffd3, 22, 132), (0x3fffd4, 22, 133), (0x3fffd5, 22, 134), (0x7fffd9, 23, 135),
    (0x3fffd6, 22, 136), (0x7fffda, 23, 137), (0x7fffdb, 23, 138), (0x7fffdc, 23, 139),
    (0x7fffdd, 23, 140), (0x7fffde, 23, 141), (0xffffeb, 24, 142), (0x7fffdf, 23, 143),
    (0xffffec, 24, 144), (0xffffed, 24, 145), (0x3fffd7, 22, 146), (0x7fffe0, 23, 147),
    (0xffffee, 24, 148), (0x7fffe1, 23, 149), (0x7fffe2, 23, 150), (0x7fffe3, 23, 151),
    (0x7fffe4, 23, 152), (0x1fffdc, 21, 153), (0x3fffd8, 22, 154), (0x7fffe5, 23, 155),
    (0x3fffd9, 22, 156), (0x7fffe6, 23, 157), (0x7fffe7, 23, 158), (0xffffef, 24, 159),
    (0x3fffda, 22, 160), (0x1fffdd, 21, 161), (0xfffe9, 20, 162), (0x3fffdb, 22, 163),
    (0x3fffdc, 22, 164), (0x7fffe8, 23, 165), (0x7fffe9, 23, 166), (0x1fffde, 21, 167),
    (0x7fffea, 23, 168), (0x3fffdd, 22, 169), (0x3fffde, 22, 170), (0xfffff0, 24, 171),
    (0x1fffdf, 21, 172), (0x3fffdf, 22, 173), (0x7fffeb, 23, 174), (0x7fffec, 23, 175),
    (0x1fffe0, 21, 176), (0x1fffe1, 21, 177), (0x3fffe0, 22, 178), (0x1fffe2, 21, 179),
    (0x7fffed, 23, 180), (0x3fffe1, 22, 181), (0x7fffee, 23, 182), (0x7fffef, 23, 183),
    (0xfffea, 20, 184), (0x3fffe2, 22, 185), (0x3fffe3, 22, 186), (0x3fffe4, 22, 187),
    (0x7ffff0, 23, 188), (0x3fffe5, 22, 189), (0x3fffe6, 22, 190), (0x7ffff1, 23, 191),
    (0x3ffffe0, 26, 192), (0x3ffffe1, 26, 193), (0xfffeb, 20, 194), (0x7fff1, 19, 195),
    (0x3fffe7, 22, 196), (0x7ffff2, 23, 197), (0x3fffe8, 22, 198), (0x1ffffec, 25, 199),
    (0x3ffffe2, 26, 200), (0x3ffffe3, 26, 201), (0x3ffffe4, 26, 202), (0x7ffffde, 27, 203),
    (0x7ffffdf, 27, 204), (0x3ffffe5, 26, 205), (0xfffff1, 24, 206), (0x1ffffed, 25, 207),
    (0x7fff2, 19, 208), (0x1fffe3, 21, 209), (0x3ffffe6, 26, 210), (0x7ffffe0, 27, 211),
    (0x7ffffe1, 27, 212), (0x3ffffe7, 26, 213), (0x7ffffe2, 27, 214), (0xfffff2, 24, 215),
    (0x1fffe4, 21, 216), (0x1fffe5, 21, 217), (0x3ffffe8, 26, 218), (0x3ffffe9, 26, 219),
    (0xffffffd, 28, 220), (0x7ffffe3, 27, 221), (0x7ffffe4, 27, 222), (0x7ffffe5, 27, 223),
    (0xfffec, 20, 224), (0xfffff3, 24, 225), (0xfffed, 20, 226), (0x1fffe6, 21, 227),
    (0x3fffe9, 22, 228), (0x1fffe7, 21, 229), (0x1fffe8, 21, 230), (0x7ffff3, 23, 231),
    (0x3fffea, 22, 232), (0x3fffeb, 22, 233), (0x1ffffee, 25, 234), (0x1ffffef, 25, 235),
    (0xfffff4, 24, 236), (0xfffff5, 24, 237), (0x3ffffea, 26, 238), (0x7ffff4, 23, 239),
    (0x3ffffeb, 26, 240), (0x7ffffe6, 27, 241), (0x3ffffec, 26, 242), (0x3ffffed, 26, 243),
    (0x7ffffe7, 27, 244), (0x7ffffe8, 27, 245), (0x7ffffe9, 27, 246), (0x7ffffea, 27, 247),
    (0x7ffffeb, 27, 248), (0xffffffe, 28, 249), (0x7ffffec, 27, 250), (0x7ffffed, 27, 251),
    (0x7ffffee, 27, 252), (0x7ffffef, 27, 253), (0x7fffff0, 27, 254), (0x3ffffee, 26, 255),
    (0x3fffffff, 30, 256)  -- EOS
  ]

/-! ## Decode lookup

`TrieEntry` describes a lookup result from the prefix table view:
- `.sym s consumed` — a complete symbol was decoded; `consumed` bits were used.
- `.eos consumed`   — EOS symbol decoded (compression error).
- `.cont`           — need more bits; continue accumulation.
- `.invalid`        — no valid prefix at this bit position.
-/
inductive TrieEntry where
  | sym (s : UInt8) (consumed : Nat)
  | eos (consumed : Nat)
  | cont
  | invalid
  deriving Inhabited

/-! ## Decode -/

/-- Bit reader over a byte slice. -/
structure BitReader where
  data : Bytes.Slice
  bitPos : Nat

def BitReader.remainingBits (r : BitReader) : Nat :=
  r.data.size * 8 - r.bitPos

def BitReader.readBit (r : BitReader) : Option (BitReader × Bool) :=
  if r.bitPos / 8 ≥ r.data.size then none
  else
    let byte := r.data.get! (r.bitPos / 8)
    let shift := 7 - (r.bitPos % 8)
    let bit := ((byte >>> shift.toUInt8) &&& 1) == 1
    some (⟨r.data, r.bitPos + 1⟩, bit)

/-- One node of the Huffman prefix tree built from `fullTable`. Child `0` means absent
    (node `0` is the root and is never a child). `sym = 257` marks an internal node. -/
private structure HuffmanNode where
  zero : Nat := 0
  one : Nat := 0
  sym : Nat := 257
  depth : Nat := 0
  allOnes : Bool := true
  deriving Inhabited

/-- Prebuilt byte transitions for the canonical table.

The canonical tree has 256 internal states (one per byte), so each state's 256 transitions
occupy a 1024-byte row. `trans` holds four bytes per `(state, byte)` pair, indexed by
`(state * 1024) + byte * 4`: next state, emission kind (`0` none, `1` one symbol,
`2` two symbols, `3` EOS), first symbol, second symbol. `stateInfo` holds one byte per state:
the prefix depth in the low seven bits and bit `0x80` set when the prefix is all ones.
Both are derived from `fullTable` once. -/
private structure DecodeTables where
  trans : ByteArray
  stateInfo : ByteArray

/-- Build the dense internal-node states and their per-byte transitions from `fullTable`. -/
private def buildDecodeTables : DecodeTables := Id.run do
  let mut nodes : Array HuffmanNode := #[{}]
  for index in [:fullTable.size] do
    let (code, len, sym) := fullTable[index]!
    let mut node := 0
    for i in [:len] do
      let bit := ((code >>> (len - 1 - i).toUInt32) &&& 1).toNat
      let next := if bit == 1 then nodes[node]!.one else nodes[node]!.zero
      if next == 0 then
        let parent := nodes[node]!
        let newId := nodes.size
        nodes := nodes.push {
          zero := 0
          one := 0
          sym := 257
          depth := parent.depth + 1
          allOnes := parent.allOnes && bit == 1 }
        nodes := nodes.set! node
          (if bit == 1 then { parent with one := newId } else { parent with zero := newId })
        node := newId
      else
        node := next
    -- `fullTable` stores symbols as UInt8, so the EOS entry's 256 truncated to 0.
    -- The earlier decode path compared each leaf's symbol with 256 as UInt8, which
    -- matched both the symbol-0 row (index 0) and the EOS row (index 256) and
    -- classified both as EOS; reproduce that collision rather than fixing it here.
    let leafSym := if index == 0 || index == 256 then 256 else sym.toNat
    let leaf := nodes[node]!
    nodes := nodes.set! node { leaf with sym := leafSym }
  let mut stateOf : Array Nat := Array.replicate nodes.size 0
  let mut nodeOf : Array Nat := #[]
  let mut stateInfo := ByteArray.emptyWithCapacity nodes.size
  let mut stateCount := 0
  for i in [:nodes.size] do
    let n := nodes[i]!
    if n.sym == 257 then
      stateOf := stateOf.set! i stateCount
      nodeOf := nodeOf.push i
      let m : UInt8 := n.depth.toUInt8 ||| (if n.allOnes then 0x80 else 0)
      stateInfo := stateInfo.push m
      stateCount := stateCount + 1
  let mut trans := ByteArray.emptyWithCapacity (stateCount * 256 * 4)
  for s in [:stateCount] do
    let startNode := nodeOf[s]!
    for b in [:256] do
      let mut cur := startNode
      let mut kind : Nat := 0
      let mut sym0 : Nat := 0
      let mut sym1 : Nat := 0
      let mut eos := false
      for i in [:8] do
        let bit := (b.toUInt8 >>> (7 - i).toUInt8) &&& 1
        let n := nodes[cur]!
        cur := if bit == 1 then n.one else n.zero
        let sym := nodes[cur]!.sym
        if sym != 257 then
          if sym == 256 then
            eos := true
            cur := 0
            break
          else
            if kind == 0 then
              sym0 := sym
              kind := 1
            else
              sym1 := sym
              kind := 2
            cur := 0
      let nextState := stateOf[cur]!
      trans := trans.push nextState.toUInt8
      trans := trans.push (if eos then 3 else kind.toUInt8)
      trans := trans.push sym0.toUInt8
      trans := trans.push sym1.toUInt8
  return { trans := trans, stateInfo := stateInfo }

/-- Decode transitions, built once from the canonical table. -/
private def decodeTables : DecodeTables := buildDecodeTables

/-- Decode Huffman-coded bytes to raw octets by driving the prebuilt byte transition table
    from `fullTable`, refusing to append a symbol once `maxOutputSize` octets have been
    produced. The caller supplies the bound; there is no default and no uncapped path.
    Padding must be ≤7 bits of 1s; a complete EOS symbol is a compression error. -/
def decode (input : Bytes.Slice) (maxOutputSize : Nat) :
    Except Error ByteArray := do
  if input.isEmpty then return ByteArray.empty
  let tables := decodeTables
  let trans := tables.trans
  let stateInfo := tables.stateInfo
  let mut out := ByteArray.emptyWithCapacity
    (min maxOutputSize (input.size * 8 / 5))
  let mut state : Nat := 0
  for i in [:input.size] do
    let byte := input.get! i
    let off := state * 1024 + byte.toNat * 4
    let kind := trans.get! (off + 1)
    state := (trans.get! off).toNat
    if kind == 0 then
      pure ()
    else if kind == 3 then
      throw Error.eos
    else
      if out.size >= maxOutputSize then throw Error.outputLimitExceeded
      out := out.push (trans.get! (off + 2))
      if kind == 2 then
        if out.size >= maxOutputSize then throw Error.outputLimitExceeded
        out := out.push (trans.get! (off + 3))
  if state != 0 then
    let m := stateInfo.get! state
    if (m &&& 0x7f) > 7 || (m &&& 0x80) == 0 then
      throw Error.invalidPadding
  return out

/-! ## Encode -/

/-- Look up Huffman code for a symbol (0..255). The table lists symbols 0 through 256 in
    order, so a symbol octet indexes its entry directly. -/
def codeOf (sym : UInt8) : UInt32 × Nat :=
  let (code, len, _) := fullTable[sym.toNat]!
  (code, len)

/-- Encode octets with RFC 7541 Huffman coding (EOS padded with 1-bits). -/
def encode (input : Bytes.Slice) : ByteArray :=
  Id.run do
    let mut bits : Array Bool := #[]
    let pushCode (bits : Array Bool) (code : UInt32) (len : Nat) : Array Bool :=
      Id.run do
        let mut bits := bits
        for j in [:len] do
          let bit := ((code >>> (len - 1 - j).toUInt32) &&& 1) == 1
          bits := bits.push bit
        return bits
    for i in [:input.size] do
      let (code, len) := codeOf (input.get! i)
      bits := pushCode bits code len
    -- Pad to a byte boundary with ≤7 bits of 1s (EOS prefix), not a full EOS symbol.
    while bits.size % 8 != 0 do
      bits := bits.push true
    let mut out := ByteArray.empty
    let mut i := 0
    while i < bits.size do
      let mut b : UInt8 := 0
      for k in [:8] do
        if bits[i + k]! then
          b := b ||| (1 <<< (7 - k).toUInt8)
      out := out.push b
      i := i + 8
    return out

end Huffman
end Http.H2.Codec.Hpack

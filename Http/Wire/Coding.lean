/-
  Response content-coding decode.

  `decodeContentEncoding` is an opt-in, one-shot operation over a complete response body: the
  caller supplies the response fields it already parsed and the body bytes it has already read,
  and receives the plain bytes or a typed refusal. It is not part of the exchange or stream path:
  `Http.Wire.Decoder` still emits body bytes in their framing and transfer coding exactly as they
  arrived, and an exchange or a streamed response therefore retains its raw framing. A caller
  that wants the content coding removed calls this function after the body has ended.

  Only one content coding is supported: `gzip`. The `Content-Encoding` field lists the codings in
  the order they were applied, so a field naming anything else — or naming several codings — is
  refused with `CodingError.unsupportedCoding` rather than returned still encoded. An unsupported
  coding is never decoded approximately and never passed through as if it were plain.

  The gzip decoder validates each member's framing, optional header fields, DEFLATE blocks
  (stored, fixed Huffman, and dynamic Huffman), header CRC when present, trailer CRC32, and
  trailer ISIZE. RFC 1952 gzip data is a sequence of consecutive members, so every member in the
  body is decoded, each with its own dictionary history. Malformed or truncated input is
  `CodingError.malformedGzip`. The decoded output is bounded by
  `CodingLimits.maxDecodedBodyBytes` across the whole body while it is produced, so a member or a
  sequence of members that expands past the caller's bound is refused with
  `CodingError.decodedBodyTooLarge` instead of being materialized.

  `acceptEncodingValue`, `acceptEncodingHeader?`, and `withAcceptEncoding?` are the opt-in
  caller policy. They do not alter request rendering, choose a coding, or make the client
  negotiate; a caller that renders the field itself accepts gzip.
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Body

namespace Http.Wire

open Http

/-- The bounds a caller sets for one content-coding decode. -/
structure CodingLimits where
  /-- The most plain body bytes the decoder may produce. The bound is enforced while the body is
  decoded, not only after it has been materialized. -/
  maxDecodedBodyBytes : Nat
deriving Repr, BEq, DecidableEq

/-- Why a response body could not be reduced to its plain bytes. -/
inductive CodingError where
  /-- The `Content-Encoding` names a coding this package does not decode, or names a coding
  chain this package does not accept. The listed codings are the field's tokens in the order
  they appeared, lowercased and trimmed. -/
  | unsupportedCoding (codings : Array String)
  /-- The body is not a well-formed gzip body of consecutive members for the announced coding. -/
  | malformedGzip (detail : String)
  /-- Decoding would produce more than `CodingLimits.maxDecodedBodyBytes` plain bytes. -/
  | decodedBodyTooLarge (limit : Nat)
deriving Repr, BEq, DecidableEq

private def malformed (detail : String) : CodingError :=
  .malformedGzip detail

/-! ## A little-endian bit reader -/

/-- The DEFLATE bit stream, positioned at a byte and a bit within it. Bits are consumed from the
least-significant bit of each byte first, as RFC 1951 requires. -/
private structure Bits where
  data : ByteArray
  bytePos : Nat
  bitPos : Nat

namespace Bits

/-- Read one bit. -/
private def readBit (bits : Bits) : Except CodingError (Nat × Bits) :=
  if bits.bytePos >= bits.data.size then
    .error (malformed "the DEFLATE stream ended inside a block")
  else
    let byte := bits.data.get! bits.bytePos
    let bit := (byte.toNat >>> bits.bitPos) &&& 1
    let nextBit := bits.bitPos + 1
    if nextBit == 8 then
      .ok (bit, { bits with bytePos := bits.bytePos + 1, bitPos := 0 })
    else
      .ok (bit, { bits with bitPos := nextBit })

/-- Read `count` bits, least-significant bit first, as a natural number. -/
private def readBits (bits : Bits) (count : Nat) : Except CodingError (Nat × Bits) :=
  let rec go (i acc : Nat) (bits : Bits) : Except CodingError (Nat × Bits) :=
    if i >= count then
      .ok (acc, bits)
    else
      match bits.readBit with
      | .error e => .error e
      | .ok (bit, next) => go (i + 1) (acc ||| (bit <<< i)) next
  go 0 0 bits

/-- Advance to the next byte boundary. A stored block, and the gzip trailer after the final
DEFLATE block, begin there. -/
private def align (bits : Bits) : Bits :=
  if bits.bitPos == 0 then bits else { bits with bytePos := bits.bytePos + 1, bitPos := 0 }

/-- Read one byte from an aligned position. -/
private def readAlignedByte (bits : Bits) : Except CodingError (Nat × Bits) :=
  if bits.bitPos != 0 then
    .error (malformed "a stored block does not start on a byte boundary")
  else if bits.bytePos >= bits.data.size then
    .error (malformed "the DEFLATE stream ended inside a stored block header")
  else
    let byte := bits.data.get! bits.bytePos
    .ok (byte.toNat, { bits with bytePos := bits.bytePos + 1 })

/-- The byte position where a byte-aligned field starts after the current position. -/
private def alignedPosition (bits : Bits) : Nat :=
  if bits.bitPos == 0 then bits.bytePos else bits.bytePos + 1

end Bits

/-! ## Huffman decoding -/

/-- A canonical Huffman table over a DEFLATE alphabet. `counts[len]` is the number of codes of
length `len`, and `symbols` lists the symbols ordered by code length and then by symbol value. -/
private structure Huffman where
  counts : Array Nat
  symbols : Array Nat
  maxBits : Nat
  /-- Whether the code lengths use the whole code space. A code-length alphabet must be
  complete; a literal/length or distance alphabet in a valid stream may leave unused codes. -/
  complete : Bool
deriving Repr

namespace Huffman

/-- Build a canonical table from per-symbol code lengths. A length of zero means the symbol is
unused. A length above 15, or a set of lengths that assigns more codes than the code space holds,
is malformed. -/
private def ofLengths (lengths : Array Nat) : Except CodingError Huffman := Id.run do
  let mut maxBits := 0
  for length in lengths do
    if length > 15 then
      return .error (malformed "a DEFLATE code length exceeds 15 bits")
    if length > maxBits then
      maxBits := length
  let mut counts : Array Nat := Array.replicate 16 0
  for length in lengths do
    counts := counts.set! length (counts.getD length 0 + 1)
  let mut left : Int := 1
  for length in [1:16] do
    left := left * 2 - Int.ofNat (counts.getD length 0)
    if left < 0 then
      return .error (malformed "a DEFLATE Huffman tree is over-subscribed")
  let mut symbols : Array Nat := #[]
  for length in [1:maxBits + 1] do
    for symbol in [0:lengths.size] do
      if lengths.getD symbol 0 == length then
        symbols := symbols.push symbol
  return .ok { counts, symbols, maxBits, complete := left == 0 }

/-- Decode one symbol. The bit stream supplies the code most-significant bit first, while the
stream itself yields least-significant bits first, so each new bit is shifted below the bits
already read. -/
private def decode (table : Huffman) (bits : Bits) : Except CodingError (Nat × Bits) := Id.run do
  let mut length := 1
  let mut code := 0
  let mut first := 0
  let mut index := 0
  let mut bits := bits
  while length <= table.maxBits do
    match bits.readBit with
    | .error e => return .error e
    | .ok (bit, next) =>
      bits := next
      code := (code <<< 1) ||| bit
      let count := table.counts.getD length 0
      if code >= first && code - first < count then
        return .ok (table.symbols.getD (index + (code - first)) 0, bits)
      else
        first := (first + count) <<< 1
        index := index + count
        length := length + 1
  return .error (malformed "a DEFLATE bit pattern matches no Huffman code")

end Huffman

/-- The fixed literal/length code lengths from RFC 1951 §3.2.6. -/
private def fixedLiteralLengths : Array Nat := Id.run do
  let mut lengths : Array Nat := Array.replicate 288 0
  for symbol in [0:288] do
    let length :=
      if symbol <= 143 then 8
      else if symbol <= 255 then 9
      else if symbol <= 279 then 7
      else 8
    lengths := lengths.set! symbol length
  return lengths

/-- The fixed distance code lengths from RFC 1951 §3.2.6. -/
private def fixedDistanceLengths : Array Nat := Array.replicate 32 5

/-- The order in which the dynamic block's code-length alphabet is transmitted. -/
private def codeLengthOrder : Array Nat :=
  #[16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15]

/-- The base lengths for literal/length symbols 257 through 285 (RFC 1951 §3.2.5). -/
private def lengthBase : Array Nat :=
  #[3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31,
    35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258]

/-- The extra-bit counts for literal/length symbols 257 through 285. -/
private def lengthExtra : Array Nat :=
  #[0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2,
    3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0]

/-- The base distances for distance symbols 0 through 29 (RFC 1951 §3.2.5). -/
private def distanceBase : Array Nat :=
  #[1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129,
    193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097,
    6145, 8193, 12289, 16385, 24577]

/-- The extra-bit counts for distance symbols 0 through 29. -/
private def distanceExtra : Array Nat :=
  #[0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6,
    6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13]

/-! ## DEFLATE blocks -/

/-- Replace `count` entries starting at `start` with `value`. -/
private def fillLengths (lengths : Array Nat) (start count value : Nat) : Array Nat :=
  let rec go (i : Nat) (lengths : Array Nat) : Array Nat :=
    if i >= count then lengths
    else go (i + 1) (lengths.set! (start + i) value)
  go 0 lengths

/-- Read the code-length alphabet for a dynamic block. -/
private def readCodeLengthAlphabet (bits : Bits) (count : Nat) :
    Except CodingError (Array Nat × Bits) :=
  let rec go (i : Nat) (lengths : Array Nat) (bits : Bits) :
      Except CodingError (Array Nat × Bits) :=
    if i >= count then
      .ok (lengths, bits)
    else
      match bits.readBits 3 with
      | .error e => .error e
      | .ok (length, next) =>
        go (i + 1) (lengths.set! (codeLengthOrder.getD i 0) length) next
  go 0 (Array.replicate 19 0) bits

/-- Read the literal/length and distance code lengths from the code-length alphabet. Symbols 16,
17, and 18 repeat the previous length, zero three to ten times, or zero eleven to one hundred
thirty-eight times respectively. -/
private def readDynamicCodeLengths (table : Huffman) (total : Nat) (bits : Bits) :
    Except CodingError (Array Nat × Bits) :=
  let rec go (index : Nat) (lengths : Array Nat) (bits : Bits) :
      Except CodingError (Array Nat × Bits) :=
    if index >= total then
      .ok (lengths, bits)
    else
      match table.decode bits with
      | .error e => .error e
      | .ok (symbol, next) =>
        if symbol <= 15 then
          go (index + 1) (lengths.set! index symbol) next
        else if symbol == 16 then
          if index == 0 then
            .error (malformed "a DEFLATE repeat code has no previous length")
          else
            match next.readBits 2 with
            | .error e => .error e
            | .ok (extra, after) =>
              let count := extra + 3
              if index + count > total then
                .error (malformed "a DEFLATE code-length repeat overruns the tree")
              else
                go (index + count) (fillLengths lengths index count (lengths.getD (index - 1) 0))
                  after
        else if symbol == 17 then
          match next.readBits 3 with
          | .error e => .error e
          | .ok (extra, after) =>
            let count := extra + 3
            if index + count > total then
              .error (malformed "a DEFLATE code-length repeat overruns the tree")
            else
              go (index + count) (fillLengths lengths index count 0) after
        else if symbol == 18 then
          match next.readBits 7 with
          | .error e => .error e
          | .ok (extra, after) =>
            let count := extra + 11
            if index + count > total then
              .error (malformed "a DEFLATE code-length repeat overruns the tree")
            else
              go (index + count) (fillLengths lengths index count 0) after
        else
          .error (malformed "a DEFLATE code-length symbol is outside its alphabet")
  go 0 (Array.replicate total 0) bits

/-- Read the literal/length and distance alphabets of a dynamic block. -/
private def readDynamicTrees (bits : Bits) :
    Except CodingError (Huffman × Huffman × Bits) := do
  let (hlitBits, afterHlit) ← bits.readBits 5
  let (hdistBits, afterHdist) ← afterHlit.readBits 5
  let (hclenBits, afterHclen) ← afterHdist.readBits 4
  let hlit := hlitBits + 257
  let hdist := hdistBits + 1
  let hclen := hclenBits + 4
  -- RFC 1951 §3.2.7 defines `HDIST + 1` as 1–32, so the five-bit field already bounds `hdist`
  -- and a block may declare all 32 distance codes even when only literals occur. Distance symbols
  -- 30 and 31 are reserved and are refused if a block decodes one (see `decodeHuffmanBlock`).
  if hlit > 286 then
    throw (malformed "a dynamic block declares more literal/length codes than RFC 1951 defines")
  let (codeLengthLengths, afterCodeLengths) ← readCodeLengthAlphabet afterHclen hclen
  let codeLengthTable ← Huffman.ofLengths codeLengthLengths
  if !codeLengthTable.complete then
    throw (malformed "the DEFLATE code-length alphabet is incomplete")
  let (lengths, afterLengths) ← readDynamicCodeLengths codeLengthTable (hlit + hdist)
    afterCodeLengths
  let literalTable ← Huffman.ofLengths (lengths.extract 0 hlit)
  let distanceTable ← Huffman.ofLengths (lengths.extract hlit (hlit + hdist))
  pure (literalTable, distanceTable, afterLengths)

/-- Copy `length` bytes from `distance` bytes back in the output. The source can overlap the
bytes being written, so it is re-read as the output grows; this is how a repeated pattern is
spelled in DEFLATE. `historyStart` is the output index where the current gzip member began, so a
back-reference cannot reach a previous member's bytes. -/
private def copyMatch (output : ByteArray) (historyStart distance length limit : Nat) :
    Except CodingError ByteArray := Id.run do
  if distance == 0 || distance > output.size - historyStart then
    return .error (malformed "a DEFLATE back-reference points before the start of the output")
  if output.size + length > limit then
    return .error (.decodedBodyTooLarge limit)
  let mut output := output
  let mut remaining := length
  while remaining > 0 do
    let source := output.size - distance
    output := output.push (output.get! source)
    remaining := remaining - 1
  return .ok output

/-- Decode a Huffman-coded literal/length and distance block. -/
private def decodeHuffmanBlock (literalTable distanceTable : Huffman) (bits : Bits)
    (output : ByteArray) (historyStart : Nat) (limit : Nat) :
    Except CodingError (ByteArray × Bits) := Id.run do
  let mut bits := bits
  let mut output := output
  while true do
    match literalTable.decode bits with
    | .error e => return .error e
    | .ok (symbol, next) =>
      bits := next
      if symbol < 256 then
        if output.size + 1 > limit then
          return .error (.decodedBodyTooLarge limit)
        else
          output := output.push (UInt8.ofNat symbol)
      else if symbol == 256 then
        return .ok (output, bits)
      else if symbol <= 285 then
        let lengthIndex := symbol - 257
        let base := lengthBase.getD lengthIndex 0
        let extra := lengthExtra.getD lengthIndex 0
        match bits.readBits extra with
        | .error e => return .error e
        | .ok (lengthBits, afterLength) =>
          bits := afterLength
          let length := base + lengthBits
          match distanceTable.decode bits with
          | .error e => return .error e
          | .ok (distanceSymbol, afterDistance) =>
            bits := afterDistance
            if distanceSymbol >= 30 then
              return .error (malformed "a distance symbol is outside the DEFLATE alphabet")
            else
              let distance := distanceBase.getD distanceSymbol 0
              let distanceBits := distanceExtra.getD distanceSymbol 0
              match bits.readBits distanceBits with
              | .error e => return .error e
              | .ok (distanceExtraBits, afterDistanceBits) =>
                bits := afterDistanceBits
                match copyMatch output historyStart (distance + distanceExtraBits) length limit with
                | .error e => return .error e
                | .ok copied => output := copied
      else
        return .error (malformed "a literal/length symbol is outside the DEFLATE alphabet")
  return .error (malformed "the DEFLATE block loop stopped without an end-of-block symbol")

/-- Decode a stored (uncompressed) block. -/
private def decodeStoredBlock (bits : Bits) (output : ByteArray) (limit : Nat) :
    Except CodingError (ByteArray × Bits) :=
  let bits := bits.align
  match bits.readAlignedByte with
  | .error e => .error e
  | .ok (lengthLow, b1) =>
    match b1.readAlignedByte with
    | .error e => .error e
    | .ok (lengthHigh, b2) =>
      match b2.readAlignedByte with
      | .error e => .error e
      | .ok (onesLow, b3) =>
        match b3.readAlignedByte with
        | .error e => .error e
        | .ok (onesHigh, b4) =>
          let length := lengthLow ||| (lengthHigh <<< 8)
          let ones := onesLow ||| (onesHigh <<< 8)
          if length ^^^ ones != 0xFFFF then
            .error (malformed "a stored block's one's-complement length does not match its length")
          else if b4.bytePos + length > b4.data.size then
            .error (malformed "a stored block runs past the end of the compressed data")
          else if output.size + length > limit then
            .error (.decodedBodyTooLarge limit)
          else
            Id.run do
              let start := b4.bytePos
              let mut result := output
              for i in [0:length] do
                result := result.push (b4.data.get! (start + i))
              return .ok (result, { b4 with bytePos := start + length })

/-- Decode one DEFLATE block. -/
private def decodeBlock (blockType : Nat) (bits : Bits) (output : ByteArray)
    (historyStart : Nat) (limit : Nat) : Except CodingError (ByteArray × Bits) :=
  match blockType with
  | 0 => decodeStoredBlock bits output limit
  | 1 => do
    let literalTable ← Huffman.ofLengths fixedLiteralLengths
    let distanceTable ← Huffman.ofLengths fixedDistanceLengths
    decodeHuffmanBlock literalTable distanceTable bits output historyStart limit
  | 2 => do
    let (literalTable, distanceTable, afterTrees) ← readDynamicTrees bits
    decodeHuffmanBlock literalTable distanceTable afterTrees output historyStart limit
  | _ => .error (malformed "a DEFLATE block uses the reserved block type")

/-- Inflate a complete DEFLATE stream that starts at `start`, appending to `output`. The returned
position is byte aligned, which is where the gzip trailer begins. -/
private def inflate (data : ByteArray) (start : Nat) (limit : Nat) (output : ByteArray) :
    Except CodingError (ByteArray × Nat) := Id.run do
  let historyStart := output.size
  let mut bits : Bits := { data, bytePos := start, bitPos := 0 }
  let mut output := output
  let mut finished := false
  while !finished do
    match bits.readBits 1 with
    | .error e => return .error e
    | .ok (final, afterFinal) =>
      match afterFinal.readBits 2 with
      | .error e => return .error e
      | .ok (blockType, afterType) =>
        match decodeBlock blockType afterType output historyStart limit with
        | .error e => return .error e
        | .ok (decoded, afterBlock) =>
          output := decoded
          bits := afterBlock
          if final == 1 then
            finished := true
  return .ok (output, bits.alignedPosition)

/-! ## gzip member framing -/

/-- The CRC-32 used by gzip's trailer and optional header check (polynomial 0xEDB88320), over
`bytes[start:stop]`. A range is used so a member's CRC can be checked without copying its slice
out of the accumulated output. -/
private def crc32Range (bytes : ByteArray) (start stop : Nat) : UInt32 := Id.run do
  let mut crc : UInt32 := 0xFFFFFFFF
  for i in [start:stop] do
    crc := crc ^^^ UInt32.ofNat (bytes.get! i).toNat
    for _bit in [0:8] do
      if crc &&& 1 != 0 then
        crc := (crc >>> 1) ^^^ 0xEDB88320
      else
        crc := crc >>> 1
  return crc ^^^ 0xFFFFFFFF

/-- Read one byte, or refuse a header that ends early. -/
private def headerByte (body : ByteArray) (index : Nat) : Except CodingError Nat :=
  if index < body.size then
    .ok (body.get! index).toNat
  else
    .error (malformed "the gzip header is truncated")

/-- Read a little-endian 16-bit field from the header. -/
private def headerU16 (body : ByteArray) (index : Nat) : Except CodingError Nat := do
  let low ← headerByte body index
  let high ← headerByte body (index + 1)
  pure (low ||| (high <<< 8))

/-- Read a little-endian 32-bit field. -/
private def readU32 (body : ByteArray) (index : Nat) : Except CodingError Nat := do
  let b0 ← headerByte body index
  let b1 ← headerByte body (index + 1)
  let b2 ← headerByte body (index + 2)
  let b3 ← headerByte body (index + 3)
  pure (b0 ||| (b1 <<< 8) ||| (b2 <<< 16) ||| (b3 <<< 24))

/-- The offset after a NUL-terminated optional field, or a typed refusal when it is not
terminated. -/
private def skipZeroTerminated (body : ByteArray) (start : Nat) : Except CodingError Nat :=
  let rec go (index : Nat) : Except CodingError Nat :=
    if index >= body.size then
      .error (malformed "a gzip optional field is not terminated")
    else if body.get! index == 0 then
      .ok (index + 1)
    else
      go (index + 1)
  go start

/-- Validate one gzip member header at `memberStart` and return the offset where its DEFLATE
stream starts. The reserved flag bits are refused, each optional field is skipped within the
body, and the optional header CRC is checked over this member's header only. -/
private def parseGzipHeader (body : ByteArray) (memberStart : Nat) :
    Except CodingError Nat := Id.run do
  if body.size < memberStart + 10 then
    return .error (malformed "a gzip member is shorter than its ten-byte header")
  if body.get! memberStart != 0x1F || body.get! (memberStart + 1) != 0x8B then
    return .error (malformed "a gzip member does not start with 0x1f 0x8b")
  if body.get! (memberStart + 2) != 8 then
    return .error (malformed "a gzip member's compression method is not DEFLATE")
  let flags := body.get! (memberStart + 3)
  if flags &&& 0xE0 != 0 then
    return .error (malformed "a gzip member sets a reserved flag bit")
  let mut position := memberStart + 10
  if flags &&& 0x04 != 0 then
    match headerU16 body position with
    | .error e => return .error e
    | .ok extraLength =>
      position := position + 2
      if position + extraLength > body.size then
        return .error (malformed "a gzip extra field runs past the end of the member")
      position := position + extraLength
  if flags &&& 0x08 != 0 then
    match skipZeroTerminated body position with
    | .error e => return .error e
    | .ok next => position := next
  if flags &&& 0x10 != 0 then
    match skipZeroTerminated body position with
    | .error e => return .error e
    | .ok next => position := next
  if flags &&& 0x02 != 0 then
    match headerU16 body position with
    | .error e => return .error e
    | .ok expected =>
      let actual := (crc32Range body memberStart position &&& 0xFFFF).toNat
      if actual != expected then
        return .error (malformed "the gzip header CRC16 does not match the header")
      position := position + 2
  return .ok position

/-- Decode a gzip body as its sequence of consecutive members to plain bytes. Each member's
header, DEFLATE stream, CRC32, and ISIZE are checked; the output accumulates in one byte array and
`limits.maxDecodedBodyBytes` is enforced globally while members are inflated. A member's
back-references are confined to that member's own output. -/
private def decodeGzip (limits : CodingLimits) (body : ByteArray) :
    Except CodingError ByteArray := Id.run do
  if body.isEmpty then
    return .error (malformed "a gzip body has no member")
  let mut position := 0
  let mut output := ByteArray.empty
  while position < body.size do
    match parseGzipHeader body position with
    | .error e => return .error e
    | .ok deflateStart =>
      let memberStart := output.size
      match inflate body deflateStart limits.maxDecodedBodyBytes output with
      | .error e => return .error e
      | .ok (decoded, trailerStart) =>
        output := decoded
        if trailerStart + 8 > body.size then
          return .error (malformed "a gzip member's trailer is truncated")
        match readU32 body trailerStart with
        | .error e => return .error e
        | .ok expectedCrc =>
          match readU32 body (trailerStart + 4) with
          | .error e => return .error e
          | .ok expectedSize =>
            if (crc32Range output memberStart output.size).toNat != expectedCrc then
              return .error (malformed "the gzip trailer CRC32 does not match the decoded bytes")
            if (output.size - memberStart) % 0x100000000 != expectedSize then
              return .error (malformed "the gzip trailer ISIZE does not match the decoded length")
            position := trailerStart + 8
  return .ok output

/-! ## Public entry points -/

/-- The content codings named by the response's `Content-Encoding` field, lowercased and trimmed
in the order they appeared. A field with no tokens yields the empty token, which is refused like
any other unsupported coding rather than read as "no coding". -/
private def contentCodings (headers : Array Header) : Array String :=
  (headerValues headers "content-encoding" |>.toList.flatMap fun value =>
    (value.splitOn ",").map fun coding => coding.trimAscii.toString.toLower).toArray

/-- Decode a complete response body according to its `Content-Encoding` field.

The caller supplies the headers it parsed and the whole body it read. With no `Content-Encoding`
field the body is returned unchanged. A `gzip` body is decoded as its consecutive gzip members,
within `limits.maxDecodedBodyBytes` across the whole body, and each member's gzip framing, CRC32,
and ISIZE are validated. Every other coding and every coding chain is `.unsupportedCoding`;
malformed gzip data is `.malformedGzip`; an output that would exceed the bound is
`.decodedBodyTooLarge`.

This is a one-shot function over a body that has already ended. The exchange and stream paths do
not call it, and they continue to deliver the body in its wire framing and transfer coding. -/
def decodeContentEncoding (limits : CodingLimits) (headers : Array Header) (body : ByteArray) :
    Except CodingError ByteArray :=
  let codings := contentCodings headers
  if codings.isEmpty then
    .ok body
  else if codings.size == 1 && codings.getD 0 "" == "gzip" then
    decodeGzip limits body
  else
    .error (.unsupportedCoding codings)

/-- The coding this package decodes, and the value of its opt-in `Accept-Encoding` field. -/
def acceptEncodingValue : String := "gzip"

/-- The opt-in `Accept-Encoding` field. Constructing this constant field cannot fail for the
value `gzip`; the result stays `Except` so a caller sees the same `HeaderError` path as every
other field construction. -/
def acceptEncodingHeader? : Except HeaderError Header :=
  Header.of? "Accept-Encoding" acceptEncodingValue

/-- Add the opt-in `Accept-Encoding: gzip` field to a request, replacing any existing
`Accept-Encoding` field. This changes only the request value the caller renders; the renderer's
managed fields and the client's negotiation behavior are unchanged. -/
def withAcceptEncoding? (request : Request) : Except HeaderError Request :=
  Request.withHeader? request "Accept-Encoding" acceptEncodingValue

end Http.Wire

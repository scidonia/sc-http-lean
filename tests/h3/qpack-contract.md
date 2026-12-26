### H3Q1

Pure QPACK static table, wire primitives, static/literal field sections and encoder-side
decoder-stream decoding over in-memory `ByteArray` values.

- **Actor:** an HTTP/3 peer and encoder emitting and consuming RFC 9204 static/literal field
  sections, strings, prefixed integers and decoder-stream instructions.

- **Boundary:** the public `Http.H3.Qpack` entries (`Http.H3.Qpack.Static`,
  `Http.H3.Qpack.Huffman`, `Http.H3.Qpack.Prefix`, `Http.H3.Qpack.StringLiteral`,
  `Http.H3.Qpack.Encoder` and `Http.H3.Qpack.Decoder.decodeFieldSection` for non-blocked
  static/literal sections), invoked as pure functions over `ByteArray` values. No socket,
  clock, external process, or public network is involved.

- **Outcome:** all 99 RFC 9204 Appendix A static entries are present in order with exact name
  and value octets; `Static.size` is 99; `lookup?` and `field?` use the zero-based wire index
  (0 `:authority`, 98 `x-frame-options: sameorigin`, 99 none) while `get?` is the one-based
  ordinal convenience (1 `:authority`, 99 the last entry, 0 and 100 none); `findName?` and
  `findExact?` return the lowest matching wire index and none for absent entries; every
  refusal is paired with a valid control.

  `Prefix` encodes and decodes prefixed integers at widths 1 through 8 for the boundaries 0,
  `mask - 1`, `mask`, 1337 and 2^62 - 1 with exact bytes and offsets, refuses incomplete,
  overflow and invalid prefix widths, and carries marker bits above the prefix. `Huffman`
  wraps RFC 7541 coding, decoding `www.example.com` from `f1 e3 c2 e5 f2 3a 6b a0 ab 90 f4 ff` and refusing output above its bound, invalid trailing padding and EOS. `StringLiteral`
  writes and reads raw and Huffman strings with the H bit and 5-, 6-, 7- and 8-bit length
  prefixes, exact continuation bytes, truncation, prefix overflow, output-bound refusal and
  Huffman padding/EOS refusals.

  RFC 9204 Appendix B.1 field section bytes `00 00 51 0b 2f 69 6e 64 65 78 2e 68 74 6d 6c`
  decode to `[(:path, /index.html)]` with `blocked = false`, `requiredInsertCount = 0` and no
  decoder-stream instruction, and `Encoder.encodeFieldSection` reproduces those exact bytes
  with prefix `00 00`. `encodeFieldSection` emits an indexed field line with `T = 1` for an
  exact static match, a static literal-with-name-reference for a static name with a
  non-static value, and a literal-with-literal-name for an absent name, with no dynamic
  reference or encoder-stream insert, and every form round-trips through
  `Decoder.decodeFieldSection` with `Decoder.new`. Static/literal refusals cover an invalid
  static index (`decompressionIndex`, `QPACK_DECOMPRESSION_FAILED`), truncated section prefix
  and field line (`decompression`), invalid encoded insert count and Delta Base, and a field
  section over `maxFieldSectionSize` (`fieldSectionTooLarge`, `H3_EXCESSIVE_LOAD`).

  `Encoder.decodeDecoderInstruction` and `decodeDecoderInstructions` decode Section
  Acknowledgment (`1 StreamID(7+)`), Stream Cancellation (`01 StreamID(6+)`) and Insert Count
  Increment (`00 Increment(6+)`) with exact bytes, offsets and multi-instruction sequences,
  refusing zero increment, truncation and integer overflow as
  `QPACK_DECODER_STREAM_ERROR`. The encoder-stream encode helpers (`encodeSetCapacity`,
  `encodeInsertWithNameReference`, `encodeInsertWithoutNameReference`, `encodeDuplicate`,
  `encodeEncoderInstruction`) emit RFC 9204 §4.3 exact bytes (`encodeSetCapacity 220` is
  `3f bd 01`, insert with static name reference `c0 0f www.example.com`, insert without name
  reference `4a custom-key 0c custom-value`, duplicate `02`) and refuse over-range values
  mapped to `QPACK_ENCODER_STREAM_ERROR`. Every assertion prints `PASS <label>` or
  `FAIL <label>: detail`; the process exits nonzero when any assertion fails.

- **Limits:** pure static/literal codec and encoder-stream encode helpers only; no dynamic
  table state, encoder-stream state machine, blocked field sections or connection sequencing
  are exercised here, and those are covered under `### H3Q2`. Invalid Huffman padding/EOS and
  refusal mappings are exercised at the primitive boundary; no transport or network is used.

- **Base observation:** the intended public boundary is absent at pre-slice-2 revision
  `f57a2eb33e17ee175b85c309c07cd97cf4ff0ffb` under any name. At that revision
  `git ls-tree -r --name-only f57a2eb33e17ee175b85c309c07cd97cf4ff0ffb -- Http/H3` lists only
  `Http/H3/{Error,Field,Frame,Settings,VarInt}.lean` (no `Http/H3/Qpack.lean` and no
  `Http/H3/Qpack/` directory), and
  `git grep -n -E 'Http\.H3\.Qpack|namespace Qpack|Qpack\.Static|Qpack\.Table' f57a2eb33e17ee175b85c309c07cd97cf4ff0ffb -- Http`
  finds nothing. The same inspection shows the slice-1 files `Http/H3.lean`,
  `Http/H3/{VarInt,Error,Settings,Frame,Field}.lean` and
  `tests/h3/{FrameContract.lean,ImportClosureCheck.lean,codec-contract.md}`, and
  `Http/H3.lean` at that revision imports only VarInt/Error/Settings/Frame/Field with no
  QPACK representation, static table, dynamic table, encoder/decoder stream instruction or
  field-section prefix. No reconstructed cut is staged; the contract is checked green
  against the revision that provides the module.

- **Focused command:**

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackContract.lean
  ```

### H3Q2

Pure QPACK dynamic table, encoder stream, blocked field sections and decoder stream over
in-memory `ByteArray` and `Decoder.State` values.

- **Actor:** a server QPACK encoder sending encoder-stream instructions and dynamic field
  sections to a client decoder, and a client decoder emitting decoder-stream instructions;
  plus a table consumer exercising dynamic-table arithmetic.

- **Boundary:** the public `Http.H3.Qpack` entries (`Http.H3.Qpack.Table`,
  `Http.H3.Qpack.Decoder` and the decoder-stream/encoder-stream instruction codecs shared with
  `Http.H3.Qpack.Encoder`), invoked as pure functions over in-memory values. No socket, clock,
  external process, or public network is involved.

- **Outcome:** `Table` computes `entrySize = name.size + value.size + 32`; `empty` has capacity
  0 and insert count 0; `setCapacity` refuses a capacity above 2^30 - 1
  (`capacityAboveLimit`) and above the negotiated maximum (`capacityExceedsMaximum`), both
  `QPACK_ENCODER_STREAM_ERROR`, while lowering capacity evicts oldest entries and preserves
  `insertCount`. `insert` refuses an entry larger than capacity with `entryTooLarge` (mapped
  `QPACK_ENCODER_STREAM_ERROR`), leaving entries, size and `insertCount` unchanged and without
  clear-table success; capacity 0 rejects inserts; an in-capacity insert evicts oldest until
  `size <= capacity - entrySize` and increments `insertCount`. `insertField` agrees with
  `insert`, `duplicate` inserts a newest copy and refuses out-of-range relative indices, and
  relative, absolute, base-relative and post-base lookups follow eviction. `maxEntries` and
  `fullRange` are `floor(maxCapacity / 32)` and twice that; `encodeRequiredInsertCount` and
  `decodeRequiredInsertCount` implement the RFC 9204 §4.5.1.1 wrap arithmetic and refuse
  invalid encodings and a zero FullRange; `baseOf` resolves positive and negative Delta Base
  values and refuses underflow and overflow. Every refusal is paired with a valid control.

  Encoder-stream instructions decode and encode with exact §4.3 bytes: Set Dynamic Table
  Capacity `3f bd 01` = 220, Insert With Name Reference `T = 1` static `c0 0f www.example.com`
  and `T = 0` dynamic `81 0d custom-value2`, Insert Without Name Reference
  `4a custom-key 0c custom-value`, and Duplicate `02`. `feedEncoderStream` applies complete
  instructions, buffers truncated partial instructions across chunks in `pendingEncoderBytes`
  leaving it empty otherwise, emits no Insert Count Increment for pending-only or no-insert
  chunks, and refuses malformed instructions, capacity above the negotiated maximum
  (`encoderStreamCapacity`), invalid static or dynamic index (`encoderStreamIndex`), an entry
  larger than capacity (`encoderStreamEntryTooLarge`) and Huffman failures
  (`encoderStreamHuffman`) as `QPACK_ENCODER_STREAM_ERROR`.

  The RFC 9204 Appendix B.2 through B.5 sequence runs end to end: capacity 220 plus inserts 0
  and 1 give size 106 and Insert Count Increment `02`; stream 4 field section `03 81 10 11`
  decodes `:authority=www.example.com` and `:path=/sample/path` and emits Section
  Acknowledgment `84`; the B.3 speculative insert gives size 160 and increment `01`; the B.4
  duplicate `02` gives size 217 and increment `01`; stream 8 field section `05 00 80 c1 81`
  decodes `:authority=www.example.com`, `:path=/` and `custom-key: custom-value` in wire
  order and emits Section Acknowledgment `88`; cancelling the known stream 8 emits Stream
  Cancellation `48`; the B.5 insert `81 0d custom-value2` evicts entry 0, leaving size 215
  with absolute entries 1 through 4. Blocked field sections are stored with empty fields,
  `blocked = true` and the recorded Required Insert Count; one blocked slot per section;
  later insert chunks resolve them in arrival order with Section Acknowledgment; exceeding
  `maxBlockedStreams` refuses `blockedStreamsExceeded` (`QPACK_DECOMPRESSION_FAILED`); a
  second section for an already-blocked stream is refused; cancelling a blocked stream drops
  it and emits Stream Cancellation, and an unknown stream emits none; blocked resolution
  respects `maxFieldSectionSize` (`fieldSectionTooLarge`, `H3_EXCESSIVE_LOAD`); invalid or
  evicted references (`decompressionIndex`), invalid encoded insert counts
  (`decompressionInsertCount`) and invalid Delta Base values (`decompressionBase`) map to
  `QPACK_DECOMPRESSION_FAILED`.

  Decoder-stream encoding writes exact bytes: Section Acknowledgment (`1 StreamID(7+)`:
  stream 0 `80`, stream 4 `84`, boundary 127/128 `ff 00`/`ff 01`), Stream Cancellation
  (`01 StreamID(6+)`: stream 8 `48`, boundary 63/64 `7f 00`/`7f 01`) and Insert Count
  Increment (`00 Increment(6+)`: 1 `01`, boundary 63/64 `3f 00`/`3f 01`); zero increment and
  over-range stream identifiers are refused as `invalidDecoderInstruction` mapped to
  `QPACK_DECODER_STREAM_ERROR`; `encodeDecoderInstruction` agrees with the per-instruction
  encoders; `pendingDecoderInstructions`, `takeDecoderInstructions`, `pendingDecoderStream`
  and `takeDecoderStream` expose and clear the queue; `Encoder.decodeDecoderInstructions`
  round-trips the emitted bytes; and `Decoder.Error.h3Code` maps every error constructor to
  its HTTP/3 code. Every assertion prints `PASS <label>` or `FAIL <label>: detail`; the
  process exits nonzero when any assertion fails.

- **Limits:** pure in-memory table and decoder state only; no flow control, stream
  sequencing, connection framing, transport or network is used. Huffman output-limit and
  malformed-input coverage is paired with valid controls at the boundary the record names;
  no external system is reached.

- **Base observation:** the intended public boundary is absent at pre-slice-2 revision
  `f57a2eb33e17ee175b85c309c07cd97cf4ff0ffb` under any name. At that revision
  `git ls-tree -r --name-only f57a2eb33e17ee175b85c309c07cd97cf4ff0ffb -- Http/H3` lists only
  `Http/H3/{Error,Field,Frame,Settings,VarInt}.lean` (no `Http/H3/Qpack.lean` and no
  `Http/H3/Qpack/` directory), and
  `git grep -n -E 'Http\.H3\.Qpack|namespace Qpack|Qpack\.Static|Qpack\.Table' f57a2eb33e17ee175b85c309c07cd97cf4ff0ffb -- Http`
  finds nothing. The same inspection shows the slice-1 files `Http/H3.lean`,
  `Http/H3/{VarInt,Error,Settings,Frame,Field}.lean` and
  `tests/h3/{FrameContract.lean,ImportClosureCheck.lean,codec-contract.md}`, and
  `Http/H3.lean` at that revision imports only VarInt/Error/Settings/Frame/Field with no
  QPACK dynamic table, encoder-stream instruction decoder or decoder-stream queue. No
  reconstructed cut is staged; the contract is checked green against the revision that
  provides the module.

- **Focused command:**

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackDynamicContract.lean
  ```

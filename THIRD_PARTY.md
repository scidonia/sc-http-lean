# Third-party software

## lean-grpc (HPACK and byte-slice helpers)

- Project: `lean-grpc`
- Copyright: © 2026, Riley Betts Ltd (rileybetts.ai)
- Upstream: <https://github.com/RileyBetts/lean-grpc>
- Pinned commit: `2e7712ae2f43a26a03790b573e2d788616cef655`
- License: Apache License 2.0 (see `LICENSE`)

The HTTP/2 codec vendors the HPACK implementation and the two byte-slice helpers it needs.
No other upstream module is copied, and `lean-grpc` is not a Lake dependency of this
package. The frame and SETTINGS code under `Http/H2/Codec/Frame.lean` and
`Http/H2/Codec/Settings.lean` is original to this repository.

### Files copied

| Upstream file | Upstream blob | Repository file |
| --- | --- | --- |
| `Hpack.lean` | `4ba86fa333c3b0a5fd9a115433fced551a22f6c3` | `Http/H2/Codec/Hpack.lean` |
| `Hpack/StaticTable.lean` | `8a7e9304cc69656639d20b4ceddae0cd9f696429` | `Http/H2/Codec/Hpack/StaticTable.lean` |
| `Hpack/Huffman.lean` | `29671e73372cd5af35ac5fb596f4ec1ba0781a5a` | `Http/H2/Codec/Hpack/Huffman.lean` |
| `Hpack/Decode.lean` | `1f125c1c00a0fe52177d341f028eefc132d29db1` | `Http/H2/Codec/Hpack/Decode.lean` |
| `Hpack/Encode.lean` | `9e3b92547a6ef6a89dde9520783a29762b8f2d4b` | `Http/H2/Codec/Hpack/Encode.lean` |
| `Bytes/Slice.lean` | `37cd62050a116fa43623435eeaf7859af1d269a9` | `Http/H2/Codec/Bytes/Slice.lean` |
| `Bytes/Pool.lean` | `b8194aa498e79b98a422aea3701c152214979dc3` | `Http/H2/Codec/Bytes/Pool.lean` |

`Bytes.lean` (the aggregate), `Bytes/BE.lean`, and the upstream `H2/`, `Grpc/`, `Proto/`,
`Proofs/`, and test trees are not copied.

### Changes

Every copied file keeps its upstream copyright and Apache 2.0 header. Each header also
records that the file was copied from the pin above and what changed. The changes are:

- **All files**: every declared namespace is nested under `Http.H2.Codec` (and the HPACK
  namespaces under `Http.H2.Codec.Hpack`), and every import names the copied module under
  that tree. This avoids putting the generic `Bytes` and `Hpack` namespaces at the root of
  this library. `Hpack.lean` keeps no declarations of its own, so it has no namespace.
- **`Hpack.lean`**: imports only the four copied HPACK modules; the unused `Bytes.Slice`
  and `Bytes.BE` imports and the unused `Hpack.version` declaration are removed.
- **`Hpack/StaticTable.lean`**: the unused `Bytes.Slice` import is removed. The table data
  and the lookup functions are unchanged.
- **`Hpack/Huffman.lean`**: symbol 140, missing between symbols 139 and 141 in the pinned
  table, is restored as `(0x7fffdd, 23, 140)` from RFC 7541 Appendix B. The unused `Code`
  structure is removed. `codeOf` reads the symbol table by symbol index instead of
  scanning it linearly for an `Option`, so the encoder has no fallback path that returns
  the input unchanged. The decode error distinguishes `invalidPadding` from `invalidCode`
  and derives `Repr` for its messages; it also carries `outputLimitExceeded`, because
  `decode` requires the caller's explicit `maxOutputSize` and refuses before appending a
  symbol that would exceed it. There is no default bound and no uncapped decode.
  The header comment no longer claims a constant-time lookup: the implementation is a
  bounded linear scan of the fixed Appendix B rows.
- **`Hpack/Decode.lean`**: the unused `Bytes.BE` and `Bytes.Pool` imports are removed (the
  only user of `Bytes.Pool.pushBytes` is the encoder). The string-based `Except String`
  refusals are replaced by the typed `HpackError`. Integer decoding is bounded at RFC 7541
  §5.1's maximum of 2^31 - 1 and at ten continuation octets, so an overlong representation
  is refused instead of scanned without a bound; non-minimal encodings within those bounds
  remain accepted because RFC 7541 does not require minimality. `DynamicTable.get?` is
  changed locally: valid absolute HPACK indices begin at 1, and the guard refuses index
  zero, because without it the Nat subtraction that locates a dynamic entry maps index 0 to
  the newest dynamic entry instead of to no entry. `DynamicTable.findExact?` is added for
  the encoder's exact-match lookup. `decodeString` requires the caller's
  explicit `maxOutputSize`: a raw literal whose declared length exceeds it is refused with
  `outputLimitExceeded` before the slice is materialized, and a Huffman bound refusal is
  reported as the same error. `decodeHeaders` requires the caller's explicit
  `maxHeaderListSize` and enforces RFC 9113's aggregate accounting — decoded name octets
  plus value octets plus 32 octets per field — by checking the 32-octet overhead before
  any subtraction or string decoding, capping each string at the remaining budget, and
  checking the complete field before dynamic-table insertion or output; a string bound
  refusal inside a block is reported as `headerListTooLarge`. `encodeInteger` keeps its
  pure API and now documents its caller preconditions (a 1-through-8-bit prefix, a value at
  most 2^31 - 1, and clear low `firstByte` prefix bits) and the internal calls that meet
  them by construction; no runtime guard is added. Apart from the `get?` guard and the
  added `findExact?`, the dynamic-table logic is unchanged; the string and header-block
  logic is retained apart from the caller-supplied bounds described above.
- **`Hpack/Encode.lean`**: `Bytes.Pool` is imported explicitly because this file uses
  `pushBytes`, which the pinned file reached through its decoder import; `Bytes.Slice`
  remains imported. The two single-representation encoders
  (`encodeHeaders`, which wrote never-indexed new names, and `encodeHeadersIndexed`, which
  the copied code did not use) are replaced by `IndexingMode` and `encodeHeaderList`, which
  selects the incremental (`01`), without-indexing (`0000`), or never-indexed (`0001`)
  literal form. A `.neverIndexed` field always uses the never-indexed literal form, even
  when its exact name and value are already in the static or the dynamic table, and it
  leaves the table unchanged, so an intermediary cannot index it. `encodeHeaderList` also
  documents the string-size and index bounds its caller must satisfy for the unguarded
  integer encoder.
  `encodeHeadersDynamic` remains the incremental, optionally Huffman-coded encoder.
- **`Bytes/Slice.lean`**: the unused `empty`, `appendTo`, `beq`/`BEq Slice`, `toAsciiString`,
  and `ofAscii` declarations are removed. The view type and the bounds-checked read,
  sub-slice, and materialization functions the codec uses are unchanged.
- **`Bytes/Pool.lean`**: the recycle pool and its `empty`, `acquire`, and `release`
  declarations are removed because only `pushBytes` is used. `pushBytes` is unchanged.

No copied file imports `Std.Async` at the pinned commit, so no `Std.Async` import was
stripped. Upstream's `H2/Connection.lean` and `H2/Transport.lean` do import it, and those
modules are outside the copied set.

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
  and its order are unchanged; the exact and name lookups test common static entries
  directly before a full table scan, preserving the lowest matching 1-based index.
- **`Hpack/Huffman.lean`**: symbol 140, missing between symbols 139 and 141 in the pinned
  table, is restored as `(0x7fffdd, 23, 140)` from RFC 7541 Appendix B. The unused `Code`
  structure is removed. `codeOf` reads the symbol table by symbol index instead of
  scanning it linearly for an `Option`, so the encoder has no fallback path that returns
  the input unchanged. The decode error distinguishes `invalidPadding` from `invalidCode`
  and derives `Repr` for its messages; it also carries `outputLimitExceeded`, because
  `decode` requires the caller's explicit `maxOutputSize` and refuses before appending a
  symbol that would exceed it. There is no default bound and no uncapped decode.
  The header comment describes a byte-oriented decode driven by a prebuilt byte
  transition table derived from `fullTable`, processing one input byte at a time.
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
  declarations are removed because only `pushBytes` is used. `pushBytes` copies into
  `acc` with `ByteArray.copySlice`, allocating only when capacity must grow, with the
  same append result.

No copied file imports `Std.Async` at the pinned commit, so no `Std.Async` import was
stripped. Upstream's `H2/Connection.lean` and `H2/Transport.lean` do import it, and those
modules are outside the copied set.

## leanin (HTTP/1.1 compatibility driver)

- Project: `leanin`
- Copyright: © 2026, Scidonia Limited
- Upstream: <https://github.com/scidonia/leanin>
- Adapted from tag: `v0.10.1`, annotated tag object `e3a1837f6f9935dd16f1a1fe0b1e46c2a0f64969`,
  resolving to commit `ec6b1f40544c9cc85df16b66decbe06ea97eab35`
- License: Apache License 2.0 (see `LICENSE`)

The `HttpServerLeanin` compatibility driver adapts the HTTP/1.1 handling of the `LeanIn.Http` tree
that LeanIn `v0.11.0` removes, so the adapted sources above stay at `v0.10.1` while the dependency
itself is pinned at `v0.37.0` (`2e26b6a4ba14334a3b6ccef70828019dda986a52`); `bench`,
`tests/suite` and `tests/proxy` declare LeanIn directly at that pin. The local code is an adaptation, not a byte-for-byte
copy: its declarations are re-expressed over this package's own runtime and connection types, and
the upstream connection machine, middleware, contract, and stock-host modules are not carried.
`leanin` is a Lake dependency for its concurrency runtime, TCP carrier, and Unix-domain socket
surface (`LeanIn.Net.Unix`); no local module imports or uses `LeanIn.Http`.

### Adapted files

| Upstream file at `v0.10.1` | Upstream blob | Repository file |
| --- | --- | --- |
| `LeanIn/Http/Core.lean` | `3f9930715bad460ef9406da8eb90542e14ed259f` | `packages/http-server-leanin/HttpServerLeanin/H1.lean` |
| `LeanIn/Http/Server.lean` | `f9a87c3c2feaafc1c124e3d18b9f93c32fa30f0d` | `packages/http-server-leanin/HttpServerLeanin/H1.lean` |
| `LeanIn/Http/StdHandler.lean` | `4aa03948f8778f7801acc9c4498a027359f12da2` | `packages/http-server-leanin/HttpServerLeanin/StdHandler.lean` |
| `LeanIn/Http/Compat.lean` | `a56f1776742c52e4b51c2c4cb77795e5c704d008` | `packages/http-server-leanin/HttpServerLeanin/Compat.lean` |

Those four blobs are byte-identical at the `v0.9.2` tag, commit
`10f532be87525381cd681fff1012ebaab7b8757b`, which the source comments named before the pins moved
to `v0.10.1`. `LeanIn/Http/H1.lean` (`dbf38a4818bd254ac39ab0e2950a9cae98d3f4a0`) is an
eleven-line re-export, not implementation source, and `LeanIn/Http.lean`, `Contract.lean`, and
`Stock.lean` are not copied. `packages/http-server-leanin/HttpServerLeanin/Server.lean` is
original to this repository: it imports and uses `Http.H1` and `Http.Server` from the local `Http`
package, and no part of it is adapted from `LeanIn/Http/Server.lean`.

### Changes

The upstream HTTP files carry no per-file copyright or license header, so each adapted repository
file states the upstream project, release, license, and blob it came from, and points here.

- **`H1.lean` from `Core.lean`**: the request-head parser, the slice helpers, and the framing
  rules are carried over; the upstream `Http.H1.Machine` and its `feed` step are replaced by this
  package's own connection loop over `LeanIn.Runtime.Net` carriers.
- **`H1.lean` from `Server.lean`**: the body-reader and response-writer types are carried over,
  with `bodyReaderFor` and `responseWriter` as their local constructors (upstream `vmBodyReader`
  and `responseWriterCore`); the streaming handler is `StreamHandler` (upstream `VmStreamHandler`)
  and the driver loop is `exchange` (upstream `serveExchange`). `BodyState`, `recvSomeWith`, and
  `respond` are carried over.
- **`StdHandler.lean`**: the `Std.Http` request and response conversions, the generated `Date`, and
  the streaming handler are adapted to this package's driver and body types.
- **`Compat.lean`**: the buffered stock-handler and body conversion is adapted to the package's
  `VM` driver and H1 route.

## leanin-quic (client-side HTTP/3 QUIC driver)

- Project: `leanin-quic`
- Copyright: 2026, Scidonia Limited (see the upstream `NOTICE`)
- Upstream: <https://github.com/scidonia/leanin-quic>
- Pinned commit: `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (release tag `v0.2.0`,
  annotated tag object `b136c2018a5ff37a22aacbefd343013cda65ed35`, package subdirectory
  `packages/quic-driver`)
- License: Apache License 2.0 (see the upstream `LICENSE` and `NOTICE`)

`packages/transport-quic` consumes the upstream `packages/quic-driver` package from this commit;
no leanin-quic source is copied into this repository. The upstream driver's inherited pins are:

- `leanin`: `v0.34.1`, commit `8fd028ee28d00368e40c2fcfad1c31258f4ef099`
  (<https://github.com/scidonia/leanin>), Apache License 2.0; `packages/transport-quic` declares
  a direct top-level `leanin` requirement at `v0.37.0` (`2e26b6a4ba14334a3b6ccef70828019dda986a52`)
  so the inherited `leanin-core` path entry resolves inside the materialized checkout without
  editing upstream.
- `sc-tls-lean` (`sc_tls`): `v0.9.0`, commit `d6496a88f9a08288b9fb418a40144095175deb86`
  (<https://github.com/scidonia/sc-tls-lean>), Apache License 2.0.
- `sc-crypto-ffi` from `sc-crypto-lean`: `v0.2.0`, commit
  `8541e02454cc9202f4bc681607d2ef726efc6662` (<https://github.com/scidonia/sc-crypto-lean>,
  subdirectory `packages/sc-crypto-ffi`), Apache License 2.0.

The four fixture bundles under `packages/transport-quic/tests/fixtures/` are tracked offline
provisioning inputs for `packages/transport-quic/tests/contract-package.sh`; they are copies of
the upstream bundles and are not built or linked as source:

- `leanin-quic-1dedd4dd56bb7dcdd9072ad612bf157817d77ae8.bundle`
- `leanin-v0.37.0.bundle`
- `sc-tls-lean-v0.9.0.bundle`
- `sc-crypto-lean-v0.2.0.bundle`

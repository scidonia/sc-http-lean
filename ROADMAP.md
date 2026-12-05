# Native HTTP/2: codec, one-stream h2c exchange, TLS h2

Issue: [#19](https://github.com/scidonia/sc-http-lean/issues/19).

## What this is

A first HTTP/2 delivery: a pure codec (frames, SETTINGS, HPACK), a one-stream h2c exchange,
and TLS h2 on the `std` carrier. This is the spike's recommended first shippable; true
multiplexing, flow control, session/pool integration and the LeanIn parity are a later DAG.

## Decisions

- **Vendored HPACK, written HTTP/2 core.** `RileyBetts/lean-grpc` at `2e7712a` (Apache-2.0) supplies
  `Hpack`; the copy keeps its headers, is recorded in `NOTICE`/`THIRD_PARTY` with the pin and the
  changes, and the unused `Std.Async` import is stripped so the library closure stays clean. The
  frame/stream core and the flow-controlled writer are ours, matching our seams.
- **Parallel module, not the engine.** `Http.H2` is a new pure module; `Http.Engine` stays
  HTTP/1.1. Do not feed frames through the engine.
- **ALPN is already possible.** Pinned `sc_tls` negotiates `h2`; the adapter also refuses it. H3
  turns the refusal into routing to the h2 pump for one stream.
- **No multiplexing claim in this DAG.** One stream per connection; the pool/session seam and
  flow control arrive in the next DAG.

## Items

| Id | Title | Size | Profile | Workflow |
| --- | --- | --- | --- | --- |
| H1 | Pure HTTP/2 codec and vendored HPACK | L | Standard | build-first |
| H2 | One-stream h2c exchange and loopback peer | L | Standard | build-first |
| H3 | TLS h2 on the std carrier, one stream | M | Standard | build-first |

## Sequencing

H2 consumes H1's codec; H3 consumes H2's exchange and edits the shared suite case file and h2
fixtures, so H3 lands after H2. The case registry and fixtures are the shared surfaces.

```json
{
  "version": 2,
  "collector": "dag/http2",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "H2CODEC",
      "name": "pure HTTP/2 frame, SETTINGS and HPACK codec",
      "owner": "H1",
      "surface": ["Http/H2/Codec/"]
    },
    {
      "id": "H2EXCHANGE",
      "name": "one-stream HTTP/2 connection exchange",
      "owner": "H2",
      "surface": ["Http/H2/Connection.lean", "Http/H2.lean"]
    }
  ],
  "items": [
    {
      "id": "H1",
      "title": "Pure HTTP/2 codec and vendored HPACK",
      "outcome": "The library carries a pure HTTP/2 codec: frame encode/decode with SETTINGS, a complete HPACK (static and dynamic tables, Huffman, integer/string primitives) and the RFC 7541 vectors pass, with no LeanIn and no Std.Async in the library closure and the vendored source attributed.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/H2/Codec/",
        "Http/H2/Codec.lean",
        "tests/h2/",
        "NOTICE",
        "THIRD_PARTY.md"
      ],
      "overlap": "exclusive",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "RFC 7541 C.1–C.6 vectors, including Huffman and dynamic-table eviction, pass in a repository check",
        "frame encode/decode cases cover the 9-byte header, flags, padding, oversized frames and invalid stream ids",
        "the library's import closure contains neither LeanIn nor Std.Async",
        "NOTICE and THIRD_PARTY state the pinned upstream commit, the files copied and the changes made"
      ],
      "commit": "h2: add the pure frame and HPACK codec"
    },
    {
      "id": "H2",
      "title": "One-stream h2c exchange and loopback peer",
      "outcome": "A one-stream HTTP/2 exchange over a plaintext connection sends preface and SETTINGS, requests a GET with HEADERS and END_STREAM, parses the response HEADERS/DATA/trailers, and reports typed failures; a loopback h2c peer and suite cases prove it.",
      "dependsOn": ["H1"],
      "consumes": ["H2CODEC"],
      "ownedPaths": [
        "Http/H2.lean",
        "Http/H2/Connection.lean",
        "Http/H2/Stream.lean",
        "Http/H2/Exchange.lean",
        "fixtures/h2/",
        "tests/suite/H2Cases.lean",
        "tests/suite/SuiteReport.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "the suite case registry and the h2 fixtures are shared with H3",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a loopback h2c peer accepts the preface and SETTINGS and serves a fixed response; the case asserts status, headers and body",
        "a malformed frame, an unexpected SETTINGS and a stream reset each report a typed refusal, each paired with a valid control",
        "the library closure rule still holds and the existing suite is unchanged"
      ],
      "commit": "h2: add the one-stream h2c exchange"
    },
    {
      "id": "H3",
      "title": "TLS h2 on the std carrier, one stream",
      "outcome": "The std carrier offers `h2` through ALPN, routes a negotiated h2 connection to the one-stream HTTP/2 exchange, and completes a one-stream HTTPS GET against a loopback TLS h2 peer while every existing route keeps its behaviour.",
      "dependsOn": ["H2"],
      "consumes": ["H2EXCHANGE"],
      "ownedPaths": [
        "packages/transport-std/",
        "fixtures/h2/",
        "tests/suite/H2Cases.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "the h2 fixtures and suite case file are shared with H2",
      "order": 3,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a loopback TLS peer selects h2 and serves a fixed response; the case asserts the negotiated protocol and the response",
        "a peer that selects an unsupported protocol still reports the typed refusal, with a valid h2 control in the same run",
        "the std package checks and the existing suite rows are unchanged"
      ],
      "commit": "transport-std: carry a single-stream h2 exchange over TLS"
    }
  ]
}
```

# HTTP/3 client documentation and benchmark shape contract (H3D1, H3D2, H3B1)

Scenario headings are the shape-contract register; the shell assertions live in
`bench/contracts/h3-client-shape.sh`. Behavior contracts for the pure codec, connection
engine, and standalone client live under `tests/h3/` and `packages/transport-quic/tests/`;
this register covers documented facts, honest limits, benchmark rows, and absence of
premature route advertisement only.

### H3D1 - documented Http.H3 core, TransportQuic adapter, pins, commands, and limits

- **Actor:** a reader of `README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`, and
  `docs/THIRD_PARTY.md`, and a developer locating the HTTP/3 checks.
- **Boundary:** the bytes of those four documents and the new H3 benchmark and contract
  files. No source is compiled, no benchmark is run, and no measured value is asserted.
- **Outcome:** the documents state the pure `Http.H3` core (RFC 9114 framing and settings,
  QPACK encoding/decoding with dynamic inserts, request/response validation, and the pure
  connection engine) and the standalone `packages/transport-quic` client surface
  `TransportQuic` (not an `Http.Client` integration and not a server route). They record the
  leanin-quic pin `c0e1c747cc8051aea057573b5f2c1610e278fc1a` and the inherited pins
  `leanin` `v0.30.0` at `6d07ef3f43296b257f7798846d05a051069c976c`, `sc_tls` `v0.8.0` at
  `766d720d0cc55416b634772b192f807265c2e6c2`, and `sc-crypto-ffi` `v0.2.0` at
  `8541e02454cc9202f4bc681607d2ef726efc6662`, plus the four offline fixture bundle names.
  They name the pure-core check files (`tests/h3/FrameContract.lean`,
  `tests/h3/QpackContract.lean`, `tests/h3/QpackDynamicContract.lean`,
  `tests/h3/ConnectionContract.lean`, `tests/h3/ImportClosureCheck.lean`), the package
  contract `packages/transport-quic/tests/contract-package.sh`, the client check runner
  `packages/transport-quic/tests/check.sh` and executable `transport-quic-check`, and the
  shape command `bench/contracts/h3-client-shape.sh`. They state the honest limits: no
  independent HTTP/3 peer is available in the dev shell; the QPACK encoder is
  static-table/literal-only and emits no dynamic inserts; no `Http.Client` integration is
  provided; an ALPN mismatch hangs upstream and is refused by local configuration
  validation. `Http.Protocol` keeps its typed `.http3` refusal and no document advertises
  an `Http.Client` HTTP/3 route, a server-side HTTP/3 route, an independent-peer claim, or
  changed protocol negotiation. The new documents and H3 sources contain no local
  session/path identifiers and no escape artifacts. The shape script proves its literal,
  regex, heading, and absence detectors with same-run affirmative and negative controls
  before inspecting these files.

### H3D2 - documented client protocol policy and source absence for hidden H3 paths

- **Actor:** a reader of `README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`,
  `packages/transport-leanin/README.md`, `packages/transport-std/README.md`, and
  `packages/transport-quic/README.md`, and a developer running the shape check.
- **Boundary:** the bytes of those six documents, `bench/contracts/h3-client-contract.md`,
  the source bytes of `Http/Protocol.lean`, `Http/Client/`, `Http/Session/`,
  `packages/transport-leanin/TransportLeanin/`, `packages/transport-std/TransportStd/`,
  and `bench/contracts/h3-client-shape.sh`. No source is compiled and no runtime behavior
  is asserted directly; the shape script proves its presence and source-absence detectors
  with same-run controls.
- **Outcome:** the documents state that default `.negotiate` excludes HTTP/3 and, where
  HTTP/2 over TLS is carried, offers `["h2", "http/1.1"]` (HTTP/2 with HTTP/1.1 fallback in
  one ALPN handshake), while a route or capability set carrying only HTTP/1.1 offers
  `["http/1.1"]` and cleartext keeps the existing choice; HTTP/3 is explicit opt-in only
  and automatic negotiation never offers or selects it; the typed `.reserved .http3`
  refusal is preserved; `TransportStd` scopes the adaptive offer to the one-shot
  `TransportStd.Negotiation.open`/`TransportStd.exchange` route over `https` where HTTP/2
  over TLS is carried, while `TransportStd.Client` has HTTP/1.1-only capabilities and
  plans HTTP/1.1 with ALPN `["http/1.1"]` (cleartext no ALPN) and refuses explicit
  `.http2`/`.http3` typed, and `openExchange`/`connect`/reused carriers accept only
  `http/1.1` or no ALPN and refuse `h2` as `Error.alpnMismatch`; opening no Alt-Svc
  discovery, UDP, or QUIC probe or connection while HTTP/3 is disabled; `TransportQuic`
  is the only explicit HTTP/3 client route, separate from the TCP/TLS HTTP/1.1 and HTTP/2
  `TransportLeanin`/`TransportStd` routes and carried over UDP/QUIC with ALPN `h3` as the
  default (`TlsConfig.alpnProtocols` defaults to `#["h3"]`); and there is no silent
  HTTP/3 to HTTP/2 fallback or HTTP/2 to HTTP/3 upgrade. They name the pure policy helpers
  `Http.Protocol.Preference.isAutomatic`, `Http.Protocol.Preference.requestsHttp3`,
  `Http.Protocol.automaticAlpn`, and `Http.Client.DestinationConfig.requestsHttp3` where
  documented. The shape script strips Lean block comments (including nested doc comments)
  and line comments from the client policy sources and proves the resulting code contains
  no Alt-Svc, QUIC/`QuicDriver`/`TransportQuic`, UDP/`Net.Udp`, or `"h3"` token, with
  same-run affirmative, negative, clean, and comment-stripper code-preservation controls.
  Existing H3D1 and H3B1 facts and guards stay green.

### H3B1 - pure H3 codec benchmark rows with construction, limits, and cadence

- **Actor:** a developer running the pure H3 codec benchmarks and reading their recorded
  rows in `docs/PERFORMANCE.md`.
- **Boundary:** `bench/H3FrameDecode.lean`, `bench/H3QpackDecode.lean`,
  `bench/H3QpackEncode.lean`, the `bench-h3-frame-decode`, `bench-h3-qpack-decode`, and
  `bench-h3-qpack-encode` Lake target declarations in `bench/lakefile.lean`, the
  `docs/PERFORMANCE.md` H3 benchmark section and reproduction commands, and the shape
  script. The executables use only the root `http` package and the shared `Bench` harness;
  no socket, file, clock other than the harness timer, or adapter dependency is used.
- **Outcome:** the three native executables drive fixed in-memory workloads with the
  iteration index selecting the input so a closed computation is not cached: frame
  `decodeHeader` and `decode` over four representative DATA/HEADERS/SETTINGS/GOAWAY frames
  in rotation; QPACK `decodeFieldSection` over four fixed static/literal blocks and
  `decodeDynamicInsert` over four fixed encoder-stream dynamic-insert workloads with a
  fresh deterministic decoder state per call; and QPACK `encodeFieldSection` over four
  fixed header lists with the static-table/literal-only encoder. The row section records
  the executables and arms, `ns/op` unit, `10000 calls per pass` and two separately timed
  passes, fixed in-memory workloads with rotation and fresh decoder state, pure-codec limits
  (no end-to-end client or server throughput and no independent HTTP/3 peer), and the
  re-measurement cadence when H3/QPACK codec code changes or a new H3 client version lands,
  not on unrelated pin moves. `docs/PERFORMANCE.md` carries the exact `lake exe` reproduction
  commands and the shape command. The shape contract asserts these facts and the presence
  of the bench sources and targets without asserting any measured value.

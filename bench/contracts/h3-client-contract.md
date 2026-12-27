# HTTP/3 client documentation and benchmark shape contract (H3D1, H3B1, H3D2, H3B4)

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
  leanin-quic pin `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (tag `v0.2.0`) and the
  inherited pins `leanin` `v0.34.1` at
  `8fd028ee28d00368e40c2fcfad1c31258f4ef099` (overridden by the package's direct top-level
  `leanin` `v0.35.0` at `919801f4aae2acb81992d727fce05d5dc84fe33e`), `sc_tls` `v0.9.0` at
  `d6496a88f9a08288b9fb418a40144095175deb86`, and `sc-crypto-ffi` `v0.2.0` at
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

### H3D2 — documented end-to-end HTTP/3 client benchmark rows, shape contract, and honest limits

- **Actor:** a reader of `README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`,
  `docs/THIRD_PARTY.md`, and `packages/transport-quic/README.md`, and a developer running
  the end-to-end HTTP/3 client benchmark and its shape commands.
- **Boundary:** the document bytes, `bench/contracts/h3-client-shape.sh`,
  `bench/contracts/performance-doc-shape.sh`, and `bench/contracts/agents-inventory.sh` exit
  status and output, the benchmark sources under `packages/transport-quic/bench/`, the
  `transport-quic-bench` and `TransportQuicBenchSupport` declarations in
  `packages/transport-quic/lakefile.lean`, `bench/scripts/run-h3-client-bench.sh`, and the
  contract registers. The document shape scripts run no benchmark and assert no measured
  value; the separate `bench/contracts/h3-client-bench-shape.sh` contract drives the tiny
  bounded loopback run over the executable and runner process boundary.
- **Outcome:** `docs/PERFORMANCE.md` records the provisional
  `## Recorded workstation development-loop HTTP/3 end-to-end client benchmark (leanin-quic c0e1c747, provisional)` section after the pure-codec HTTP/3 section and before
  `## Historical benchmark naming`, with the host/kernel/CPU/Lean/pin construction, git
  head, runtime-generated loopback CA + `DNS:localhost` server leaf + client mTLS
  credentials, loopback-only benchmark-owned peer (not an independent HTTP/3
  implementation), QPACK static-table/literal-only encoder, one owner lane, separate client
  and peer processes, workload parameters, command line, sha256 provenance of the runner
  script and benchmark sources, raw outputs under untracked `bench/results/`, one recorded
  row per measured `(round, scenario, arm)` with the `h3bench`/`h3bench-peer` schema tokens
  and row-local unit and construction cells for latency, throughput, wall time, CPU, peak
  RSS, handshake, and counts, the honest non-apples-to-apples H1/H2 comparison citing
  `## Recorded HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)`, the limits (no
  independent HTTP/3 peer, `leanin-quic#22` quadratic stream receive with the 16 MiB arm
  supported but not recorded and paused 4 MiB roughly 80 s, peer write pacing/retry and
  indexed datagram handling, the sc-http-lean `#254` adapter congestion-refusal fix, no
  thresholds asserted, workstation loopback diagnostics and not reference-instance figures),
  and the re-measurement cadence for adapter, `Http.H3`, `leanin-quic` pin, peer, driver, or
  runner changes. The provisional section carries an explicit pending-final note while the
  pin is `c0e1c747...`, and a final section labelled `final` with `pin_status=final` rows
  appears only after the pin bump. `AGENTS.md` and `README.md` point to the recorded
  section, limits, benchmark command, and shape commands; `packages/transport-quic/README.md`
  adds the benchmark section, command, shape command, H3S5 check group, and congestion-fix
  note. The shape scripts prove their presence detectors and absence guards (no premature
  `Http.Client` HTTP/3 or server-route or independent-peer claim, no `.http3` protocol
  change, no threshold assertion, no public-network benchmark claim, no local session or
  path identifiers, no escape artifacts) with same-run positive and negative controls before
  inspecting the repository files.

### H3B4 — pure-codec H3 benchmark preservation

- **Actor:** a developer relying on the existing pure-codec HTTP/3 benchmark rows and their
  shape contracts.
- **Boundary:** `bench/H3FrameDecode.lean`, `bench/H3QpackDecode.lean`,
  `bench/H3QpackEncode.lean`, the `bench-h3-frame-decode`, `bench-h3-qpack-decode`, and
  `bench-h3-qpack-encode` target declarations in `bench/lakefile.lean`,
  `bench/contracts/microbench-structure.sh`, and the pure-codec assertions in
  `bench/contracts/h3-client-shape.sh`. The end-to-end benchmark adds separate sources
  under `packages/transport-quic/bench/` and does not modify the pure-codec rows, sources,
  or targets.
- **Outcome:** the three pure-codec H3 sources, targets, documented rows, and shape
  assertions remain unchanged and green alongside the end-to-end benchmark; the
  documentation and shape additions assert the pure-codec executables and targets are
  preserved and assert no pure-codec or end-to-end measured value.

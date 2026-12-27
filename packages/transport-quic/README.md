# transport-quic

A standalone client-side HTTP/3 adapter over leanin-quic's `QuicDriver` and the pure `Http.H3`
core in the root `http` package. The package exposes `TransportQuic` for callers that already run
on a LeanIn carrier and own a QUIC endpoint through `QuicDriver`. This is the only explicit
opt-in HTTP/3 client route: a caller selects it by configuring the standalone adapter over
UDP/QUIC with ALPN `h3` (`TlsConfig.alpnProtocols` defaults to `#["h3"]`), and an ALPN offer that
omits `h3` is refused locally as `Error.alpnRefused`. The default `.negotiate` preference
excludes HTTP/3 and never probes it: where HTTP/2 over TLS is carried it offers `["h2", "http/1.1"]`
(HTTP/2 with HTTP/1.1 fallback in one ALPN handshake), a route or capability set carrying only
HTTP/1.1 offers `["http/1.1"]`, and it opens no Alt-Svc discovery or UDP/QUIC probe or connection
while HTTP/3 is disabled. There is no silent fallback from HTTP/3 to HTTP/2 or upgrade from
HTTP/2 to HTTP/3. `TransportLeanin.Client`/`Standalone`/`OriginPool` and `TransportStd` are the
TCP/TLS HTTP/1.1 and HTTP/2 routes; until unified integration this adapter is the separate
UDP/QUIC HTTP/3 client. It does not integrate with
`Http.Client` or `Http.Protocol`; `Http.Protocol.decide .http3` keeps its typed `.http3` refusal,
and no server-side HTTP/3 route is shipped. There is no independent HTTP/3 peer in the dev shell;
loopback contracts use the check-owned H3 peer in this package.

## Pure core

The protocol codec, QPACK state, and client connection state live in the root `http` package under
`Http.H3`, with no socket, clock, driver, or LeanIn dependency:

- `Http.H3.VarInt`, `Settings`, `Frame`, `Error`, and `Field` implement RFC 9000 variable-length
  integers, RFC 9114 frame and SETTINGS parsing/encoding, error codes, field validation, and
  request/response pseudo-header rules.
- `Http.H3.Qpack` owns the RFC 9204 99-entry static table, prefixed integers/strings and Huffman
  wrapper, dynamic table, required-insert-count arithmetic, incremental encoder-stream decoding
  with blocked field sections, decoder-stream instruction encoding, and a static-table/literal
  field-section encoder. The encoder emits no dynamic inserts; the decoder handles dynamic inserts
  and blocked streams.
- `Http.H3.Request` and `Http.H3.Connection` hold request validation, response events, and the
  deterministic client engine (`State`, `Event`, `Action`, `step`, `failAll`).

## Adapter surface

`TransportQuic` wraps one owner-lane `QuicDriver` client session using `SessionOptions.liveHook`.
All protocol state is owner-lane bound; operations from another lane return typed
`Error.wrongLane`.

- `Client.start` / `Client.connect` validate the configuration, open the QUIC/TLS 1.3 connection
  with ALPN `h3`, wait for establishment, and start the client control and QPACK unidirectional
  streams. The route is explicit opt-in: `TlsConfig.alpnProtocols` defaults to `#["h3"]`, and an
  ALPN offer that omits `h3` is refused locally as `Error.alpnRefused` before driving a peer.
- `Client.openRequest` / `Client.openHttpRequest` open a client bidirectional request stream and
  return a `RequestHandle`. Whole bodies, streaming request bodies, incremental response events
  (`head`, `data`, `trailers`, `completed`), trailers, response head/body ordering, cancellation,
  explicit `Quic.Time` deadlines, peer reset/STOP_SENDING mapping, GOAWAY last-stream scoping,
  graceful close/drain, idle timeout, and connection close are exposed through `RequestHandle` and
  `Client` operations.
- `RequestHandle.sendBody` / `finishBody` drive incremental uploads within
  `Limits.sendBufferBytes`. Response buffering is bounded per request by
  `Limits.maxBufferedResponseBytes`; a paused consumer withholds further reads so QUIC flow
  control blocks the peer while other requests proceed.
- `Client.close` / `Client.drain` perform idempotent graceful closure with `H3_NO_ERROR`;
  `Client.shutdown` stops the driver loop and endpoint; `Client.observation` reads a lane-safe
  snapshot of adapter and driver state.
- `Http.Request.bodySource` is refused as `Error.unsupportedRequest`; use whole bodies or
  `RequestHandle.sendBody`.

## Dependency pins and offline provisioning

The package requires the pure `http` package from `../..` and leanin-quic's `quic-driver` package
from its repository at commit `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (release tag `v0.2.0`,
`packages/quic-driver`). Its inherited dependency pins are leanin `v0.34.1` at
`8fd028ee28d00368e40c2fcfad1c31258f4ef099`, sc-tls-lean `v0.9.0` at
`d6496a88f9a08288b9fb418a40144095175deb86`, and sc-crypto-ffi `v0.2.0` at
`8541e02454cc9202f4bc681607d2ef726efc6662`. The package also declares a direct top-level leanin
requirement at `v0.34.2` (`10af664b9d93b25d63bb23b7f5d16472c01a5964`) so the upstream driver
manifest's inherited `leanin-core` path entry resolves inside the materialized leanin checkout
without editing leanin-quic.

Four fixture bundles under `tests/fixtures/` provide offline provisioning for a fresh copy:
`leanin-quic-1dedd4dd56bb7dcdd9072ad612bf157817d77ae8.bundle`, `leanin-v0.34.2.bundle`,
`sc-tls-lean-v0.9.0.bundle`, and `sc-crypto-lean-v0.2.0.bundle`. No upstream source is copied into
this repository.

## Checks

Run build and checks from the repository root through the flake:

```bash
nix develop "path:$PWD" -c bash packages/transport-quic/tests/contract-package.sh
nix develop "path:$PWD" -c bash packages/transport-quic/tests/check.sh
nix develop "path:$PWD" -c bash -c \
  'cd packages/transport-quic && lake exe transport-quic-check --group H3T1'
```

- `tests/contract-package.sh` (`H3PKG1`) provisions a fresh offline copy from the fixture bundles,
  verifies the manifest pins and Lakefile requires, builds the package and check executable, and
  runs the group checks.
- `tests/check.sh` generates fresh CA, server, client, and untrusted-CA credentials, then runs the
  loopback groups: `H3T1` (ALPN, failure-free mTLS connect, typed configuration/TLS/ALPN/cert
  refusals), `H3R1` (single request/response, bodies, trailers, event order), `H3S1` (concurrent
  responses and dynamic QPACK blocked response), `H3S2` (cancel, deadline, peer reset/STOP_SENDING),
  `H3S3` (bounded paused response and constrained upload), `H3S4` (GOAWAY, close/drain, idle
  timeout, connection close), and `H3S5` (congestion-refusal retry on an unpaced incremental
  upload with typed oversized-chunk and peer `STOP_SENDING` fatal-refusal controls; the
  adapter's sc-http-lean `#254` write-refusal retry fix).
- Pure core contracts live in the root package under `tests/h3/`: `FrameContract.lean` (`H3F1`),
  `QpackContract.lean` (`H3Q1`), `QpackDynamicContract.lean` (`H3Q2`), `ConnectionContract.lean`
  (`H3N1`/`H3N2`), and `ImportClosureCheck.lean` (`H3P1`).

## Benchmark

The package builds the native `transport-quic-bench` executable and `TransportQuicBenchSupport`
library from `packages/transport-quic/bench/`; the repository-root runner
`bench/scripts/run-h3-client-bench.sh` builds offline from the tracked fixture bundles and drives
the benchmark:

```bash
nix develop "path:$PWD" -c bash bench/scripts/run-h3-client-bench.sh --help
nix develop "path:$PWD" -c bash bench/scripts/run-h3-client-bench.sh \
  --requests 10 --rounds 1 --warmup 0 --large-mib 1,4 --idle-ms 10 \
  --out bench/results/h3-client-bench
nix develop "path:$PWD" -c bash bench/contracts/h3-client-bench-shape.sh
```

The runner generates a fresh loopback CA, a `DNS:localhost` server leaf, and a client identity
(mTLS) with `openssl` in a temporary directory outside the repository, starts a separate
benchmark-owned loopback HTTP/3 peer process (`--role peer`, bound to `127.0.0.1:0`), and drives
the client over one owner lane with the QPACK encoder static-table/literal-only. Scenarios cover
`handshake`, `small-request`, `concurrent` arms `c1`/`c4`/`c16`/`c32`, `large-body` arms in MiB,
`paused-backpressure`, `upload-flow-control`, `cancel-deadline-reset` arms
`cancel`/`deadline`/`reset`, and `reuse-idle`, emitting `h3bench-meta`, `h3bench`, and
`h3bench-peer` rows; raw outputs stay under untracked `bench/results/`. The recorded provisional
rows (leanin-quic `c0e1c747`, kept as historical/provisional after the pin bump) and honest
limits live in `docs/PERFORMANCE.md` under **Recorded workstation development-loop HTTP/3
end-to-end client benchmark (leanin-quic c0e1c747, provisional)**, and the final rows at
leanin-quic `1dedd4dd` (`v0.2.0`) are recorded under **Recorded workstation development-loop
HTTP/3 end-to-end client benchmark (leanin-quic 1dedd4dd, final)**; measured values are
recorded and never asserted. The shape contracts are `bench/contracts/h3-client-shape.sh` and
`bench/contracts/h3-client-bench-shape.sh`.

The benchmark is a workstation loopback diagnostic, not a reference-instance baseline: the
peer is benchmark-owned and loopback-only, not an independent HTTP/3 implementation; the QPACK
encoder is static-table/literal-only; upstream `leanin-quic#22` has a quadratic stream receive
path (the 16 MiB arm is supported but not recorded, and paused 4 MiB takes roughly 80 s); the
peer paces writes, retries congestion/flow-control refusals with bounded indexed datagram
handling (`maxDatagramSize := 40000`, 32760/32768-octet chunks); and the adapter treats
`.engine .invalidState` write refusal as retryable congestion (sc-http-lean `#254`) so the
unpaced upload completes. No thresholds are asserted.

## Limits

- No independent HTTP/3 peer interop is claimed; the dev shell has no nghttp3/ngtcp2/curl HTTP/3
  peer, and the loopback peer is check-owned.
- The QPACK encoder is static-table/literal-only and emits no dynamic inserts; the decoder handles
  dynamic inserts and blocked streams.
- Upstream `QuicDriver` leaves a client whose offered ALPN does not match the peer handshaking
  without a typed refusal until shutdown (DRV8). The adapter refuses an ALPN offer that omits `h3`
  locally as `Error.alpnRefused` and does not drive a mismatched peer to a hang.
- There is no abrupt transport-loss injection in the loopback checks; mid-stream close is exercised
  with a peer application `CONNECTION_CLOSE` and maps to typed `Error.connectionClosed`.
- A peer's `STOP_SENDING` is not independently observable alongside `RESET_STREAM` through the
  public `StreamHandle` surface; the contracts pin the peer-observed reset code `0x10c` and the
  client's typed `Error.stopSending` on a peer `STOP_SENDING`.
- A local request submitted after GOAWAY is refused as `Error.requestRefused`; GOAWAY accounting is
  tested on already-open handles.
- 0-RTT, session resumption, server push, extended CONNECT, WebTransport/DATAGRAM, connection
  migration, h3-29, Retry generation, server-side HTTP/3, and `Http.Client`/`Http.Protocol`
  integration are out of scope. Until unified integration, this adapter is the only explicit
  opt-in HTTP/3 client route over UDP/QUIC with ALPN `h3`, while `TransportLeanin.Client`/
  `Standalone`/`OriginPool` and `TransportStd` remain the TCP/TLS HTTP/1.1 and HTTP/2 routes; the
  default `.negotiate` preference never offers, selects, or probes HTTP/3, opens no Alt-Svc
  discovery or UDP/QUIC probe or connection while HTTP/3 is disabled, and no silent fallback from
  HTTP/3 to HTTP/2 or upgrade from HTTP/2 to HTTP/3 exists.

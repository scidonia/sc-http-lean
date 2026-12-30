# Repository test decisions

## Toolchain

- Run every command that needs the toolchain through the flake, never an activated shell:
  `nix develop "path:$PWD" -c lake build` and
  `nix develop "path:$PWD" -c bash <check command>`. The shell provides the official Lean
  release that `lean-toolchain` names (4.35.0), a C compiler, and OpenSSL's headers and
  libraries. Where the flake cannot be built, run the same commands with the toolchain
  `lean-toolchain` names and say which of the two ran.
- `nix develop "path:$PWD" -c lake build` builds the `Http` library, which is the default
  target. The library is the root module `Http` plus every module under `Http/` that the
  `globs` in `lakefile.lean` picks up; everything under `tests/` is outside that target. An
  executable is built on demand, by name, and its module is compiled only then.
- `lake build` is compilation evidence: the package loads and its Lean modules elaborate. It is
  not evidence that a request, a response, a codec, or a peer exchange behaves as claimed, and it
  exercises no network call.
- `nix flake check` checks the flake's outputs and the treefmt formatting on a clean tree. It
  builds no library and proves no behavior.

The library's Lean sources are ordinary, non-module files: no file in this repository carries a
`module` header, and every file that imports the library must be ordinary too. A `module` file
that imports `Http.WebSocket.Handshake` is refused with the compiler's exact message:

```text
cannot import non-`module` Http.WebSocket.Handshake from `module`
```

The root `Http` is refused the same way. An ordinary facade does not bridge the boundary: a
`module` file also refuses the existing `TransportStd` facade with the same message:

```text
cannot import non-`module` TransportStd from `module`
```

A facade written as a `module` file cannot import the library it wraps either. Every check under
`tests/` stays an ordinary file. The refusal is observable from the repository root with
`printf 'module\nimport Http.WebSocket.Handshake\n' | nix develop "path:$PWD" -c lake env lean --stdin`,
which exits nonzero with that message, while the same pipeline without the `module` line exits
zero.

## Behavior

The canonical route-matrix glossary, route names, axes, count conventions, old-to-new mapping,
compatibility and deprecation policy, LeanIn upstream mapping, and **Historical benchmark naming**
annotation policy live in the [Route-matrix glossary](packages/http-server-leanin/README.md#route-matrix-glossary).

- Client-route behavior is proved by executed checks against loopback peers that the check starts. Pure values, codecs, engine states and policy decisions are exercised through their public entry points. A build, an import, or a type check cannot stand in for that evidence, and no check depends on a language model or a public network service.

- A check file lives in this repository under `tests/<area>/`, and the command that runs it is
  recorded in this file with the area it covers. A check drives a public entry point, names the
  actor and the boundary, and asserts its own outcome; it exits nonzero on a mismatch.

- The conformance suite is its own Lake package under `tests/suite/`; the single suite command is

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'
  ```

  One invocation runs the pure engine and policy cases, the trace-pair oracle case, and the
  `std` and `leanin` public routes. Every case prints exactly one `PASS`, `FAIL`, or `GAP` line;
  a `GAP` names a behavior the public surface cannot observe and is never a pass; the process
  exits nonzero when any assertion fails. The suite invocation itself is not wrapped in a timeout;
  each stalled-peer deadline case
  is run as a guarded child under `timeout --kill-after=1s 10s`, so a hang in one of those cases
  fails that case rather than outliving it.

- The suite compiles `fixtures/suite/peer.c` into a temporary directory outside the repository
  with `cc -O2 -std=c11 -Wall -Wextra -pthread`. The peer binds only `127.0.0.1` on an ephemeral
  port, prints `PORT <n>`, and serves the tracked static files under `fixtures/suite/responses/`
  on one detached thread per connection. Its `/stall` target reads the request and sends no
  response. The suite reaps the peer and removes the temporary directory. No certificate is
  generated and no public network is used.

- The tracked response files cover fixed-length, chunked with a trailer, close-delimited, 204,
  304, HEAD, a malformed response (duplicate `Content-Length`), and a raw 302 with `Location`.
  These bytes drive the pure engine and each public route. A malformed response and a preflight
  request refusal are each paired with a valid control in the same case.

- Every case is deterministic except exactly one real-clock suite case: `std-deadline` uses one
  loopback stalling peer, a 1-second deadline, a 10-second outer ceiling, and the exact typed
  deadline failure. It runs as a child of the suite under `timeout --kill-after=1s 10s`; the
  suite process itself is not wrapped. No other case uses
  `IO.sleep`, waits on wall time, or asserts elapsed time. The LeanIn deadline is driven by the
  injected `LeanIn.Runtime.HarnessClock` and reads no wall clock.

- The suite covers the session's retry and redirect through an in-memory transport seam: a
  redirect chain, cross-origin credential stripping, the hop cap, idempotence, the trace order,
  and the refusals. The pooled transport is driven end to end in `PoolCases` — reuse keyed by
  canonical origin with the implicit session owner in the existing configuration literals, a
  peer that closes, a request that asks to close, idle expiry, sweep, and exception safety — with
  accepts counted at the peer. It also checks a raw 302 response and the pure retry, redirect,
  and reuse decisions as separate surfaces. Adapter-driven redirect and retry through a session
  are still not covered, and the suite does not claim them. The unified `Http.Session` stream
  policy, owner-bound pool handle/connection lifecycle, and H2 adapter alignment are pinned
  outside the suite by `packages/transport-leanin/check/ClientStreamPolicyContract.lean`, and the
  client streaming vocabulary/early-head and loopback SSE surfaces by
  `tests/client/StreamContract.lean` and `packages/transport-leanin/check/ClientStreamingContract.lean`,
  described under Checks. The LeanIn pooled route is built through the public
  `TransportLeanin.sharedPooledPool` entry, and `POOL5-leanin` drives two loopless independent
  callers while the loop owner drives worker 0 until both complete, so that row is a `PASS`
  rather than a `GAP`.

- The session-only entrypoint is `tests/suite/SessionCheck.lean` as the `http-session-check`
  executable:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build http-session-check && lake exe http-session-check'
  ```

- The `POOL5-leanin` row contract is `tests/suite/Pool5Contract.lean` as the
  `http-pool5-contract` executable; it runs the built `http-suite` and asserts that the published
  `POOL5-leanin` row is `PASS` with exit 0:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build http-suite http-pool5-contract && lake exe http-pool5-contract'
  ```

- The HTTP/2-only entrypoint is `tests/suite/H2Check.lean` as the `http-h2-check`
  executable; it runs the HTTP/2 cases: the one-shot exchange and the multiplexer loopback
  rows, plus the verified TLS route cases:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build http-h2-check && lake exe http-h2-check'
  ```

  The multiplexer rows include interleaved responses, zero-window uploads, GOAWAY delivered while
  both handles are active, and RST_STREAM while the sibling response still completes. Before any
  case row, the entrypoint compiles `fixtures/h2/h2-nghttp2-peer.c` into a temporary directory
  with the flags `pkg-config --cflags --libs libnghttp2` reports; the development shell exposes
  `pkgs.nghttp2`. That independent peer serves two client-initiated streams on one connection
  through libnghttp2, and each handle must report its own bound response. Both peer binaries bind
  only `127.0.0.1`, their build directories are removed after the run, and no public network is
  used.

- Interleaved shared-window uploads over the HTTP/2 multiplexer. The check compiles the tracked
  `fixtures/h2/h2-peer.c` peer into a temporary directory for its `mux-interleaved-upload` mode,
  binds only `127.0.0.1` on an ephemeral port, and uses no public network. Two gated `BodySource`s
  of 70,000 and 4,096 octets are submitted on separate streams; both public handles must return
  status 200 with body `ok`, which the peer sends only after validating each DATA frame's stream,
  body bytes, connection and stream credit, frame size, and END_STREAM position. The check then
  kills and reaps the peer instead of waiting on its exit:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h2/InterleavedUploadCheck.lean
  ```

- SETTINGS send-window overflow over the HTTP/2 multiplexer. The check drives the public
  `Http.H2.Multiplexer` over a deterministic in-memory carrier whose first read carries the
  peer's `SETTINGS` with `INITIAL_WINDOW_SIZE=0`; it submits two bodyless requests, then hands the
  reader a valid stream-1 `WINDOW_UPDATE` with the 31-bit maximum increment, a valid `SETTINGS`
  frame changing `INITIAL_WINDOW_SIZE` from 0 to 1, and EOF. Both active handles must report the
  typed connection-level `StreamError.protocol (.flowControl _)`; success, a stream reset, and
  the transport-closed outcome all fail. The check uses no socket, peer binary, or public network:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h2/InitialWindowOverflowContract.lean
  ```

- Non-retaining streaming over the HTTP/2 multiplexer. `tests/h2/NonRetainingCoreContract.lean`
  drives the public `Http.H2.Multiplexer` state-machine boundary only (no socket, driver, peer or
  private state) through four rows: `nonretain-core-no-accumulation` (non-retaining submission
  stores no response body while every DATA payload is observed with wire credit and trailers
  retire an empty body), `nonretain-core-credit-gating` (connection credit restored per DATA,
  stream credit withheld until `.ackResponseData` with exact increments, empty/padding-only DATA
  restoring immediately, and ack for a retired stream writing no frame),
  `nonretain-core-retaining-control` (default `.submit` unchanged) and
  `nonretain-core-scoping-control` (reset and GOAWAY scoping). Its command is:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h2/NonRetainingCoreContract.lean
  ```

- The HTTP/2 protocol core is pure: `Http/H2.lean` and every module under `Http/H2/` hold only
  pure state, events, actions and step functions, and the facade `Http.H2` imports no driver
  module. `Http/H2Driver.lean` holds the effectful side: the caller-supplied `Carrier`, the frame
  read/write helpers, the one-shot `Http.H2.exchange` loop over the pure `Http.H2.Stream.step`,
  and the multiplexer's reading, serialized writing, task topology and per-stream completion
  cells. `import Http.H2` stays effect-free.

- HTTP/2 client receive-window pure contracts. Three ordinary non-`module` checks under
  `tests/h2/` drive the public pure boundary through in-memory values and carriers with no socket,
  peer, driver, clock, filesystem or public network:
  `tests/h2/ReceiveWindowConfigContract.lean` (`rw-config-defaults`, `rw-config-scaling`,
  `rw-config-validation`, `rw-config-peer-settings` covering `ReceiveWindowSettings` defaults,
  advertised `SETTINGS_INITIAL_WINDOW_SIZE` and stream-0 `WINDOW_UPDATE`, configured stream and
  connection receive-window enforcement, inclusive/refused ranges with diagnostic details, and
  unchanged peer SETTINGS send-window adjustment and 31-bit overflow refusal);
  `tests/h2/CreditBatchContract.lean` (`credit-batch-default-immediate`,
  `credit-batch-retaining-threshold`, `credit-batch-nonretaining-withhold`,
  `credit-batch-empty-padding-retire` covering threshold-0 base order, retaining batching,
  non-retaining withholding until acknowledgement, ack-overflow stream-scoped reset, immediate
  empty/padding-only restore and retire/cancel/reset pending-credit discard); and
  `tests/h2/MultiplexerReceiveWindowContract.lean` (`mux-rw-invalid-refused`,
  `mux-rw-preface-and-order`, `mux-rw-default-new` driving `Http.H2.Multiplexer.newWithConfig` and
  `new` over a scripted in-memory `Carrier`). Each prints one `PASS <id>` line per row and exits
  nonzero on any FAIL:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h2/ReceiveWindowConfigContract.lean
  nix develop "path:$PWD" -c lake env lean --run tests/h2/CreditBatchContract.lean
  nix develop "path:$PWD" -c lake env lean --run tests/h2/MultiplexerReceiveWindowContract.lean
  ```

- The HTTP/3 pure core is `Http/H3.lean` with `Http/H3/{VarInt,Error,Settings,Frame,Field,Qpack,Request,Connection}.lean`
  and the pure QPACK modules under `Http/H3/Qpack/`. It holds RFC 9114 variable-length integers,
  error codes, SETTINGS, frames and field/message validation; RFC 9204 QPACK's static table,
  bounded Huffman wrapper, dynamic table, static-table/literal-only field-section encoder, and
  decoder with encoder-stream dynamic inserts, blocked streams and decoder-stream instructions;
  request/response values; and the deterministic client connection engine (`State`, `Event`,
  `Action`, `step`, `failAll`). The module family imports no `LeanIn`, `Std.Async`, `IO`
  surface, `QuicDriver` or `Quic` module, and `import Http.H3` stays effect-free. There is no
  `Http.Client` integration and no `Http.Protocol` integration: `Http.Protocol.decide .http3`
  keeps its typed `.http3` refusal. `TransportQuic` is the standalone explicit opt-in HTTP/3
  client over UDP/QUIC with ALPN `h3`; the default `.negotiate` preference never offers, selects,
  or probes HTTP/3, opens no Alt-Svc discovery or UDP/QUIC probe or connection while HTTP/3 is
  disabled, and performs no silent fallback from HTTP/3 to HTTP/2 or upgrade from HTTP/2 to
  HTTP/3. Until unified integration, `TransportLeanin.Client`/`Standalone`/`OriginPool` and
  `TransportStd` are the TCP/TLS HTTP/1.1 and HTTP/2 routes.

  The standalone adapter `packages/transport-quic` exposes `TransportQuic` (`Client`,
  `RequestHandle`, `TlsConfig`, `Limits`, `ClientConfig`, `RequestOptions`, `ResponseHead`,
  `ResponseEvent`, `Observation`, typed `Error`) over leanin-quic's `QuicDriver` at
  `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8`; it is not part of `Http.Client` and no
  server-side HTTP/3 route is shipped. It is the only explicit opt-in HTTP/3 client route: a caller
  selects it by configuring the standalone adapter over UDP/QUIC with ALPN `h3`
  (`TlsConfig.alpnProtocols` defaults to `#["h3"]`), and an ALPN offer that omits `h3` is refused
  locally as `Error.alpnRefused`. The default `.negotiate` preference never selects or probes
  HTTP/3 or opens a UDP/QUIC connection while HTTP/3 is disabled, and there is no silent fallback
  from HTTP/3 to HTTP/2 or upgrade from HTTP/2 to HTTP/3. It drives the pure engine from the connection owner lane,
  owns ALPN `h3`, typed TLS/certificate/ALPN refusals, client control and QPACK unidirectional
  streams, concurrent bidirectional request streams, incremental request/response bodies,
  bounded buffering/backpressure, per-request cancel/deadline with reset/STOP_SENDING,
  GOAWAY/close/idle mapping, and an owner-lane `wrongLane` refusal. No independent HTTP/3 peer
  is available in the dev shell; the QPACK encoder is static-table/literal-only and emits no
  dynamic inserts; `Request.ofHttp` refuses `Http.Request.bodySource` with
  `Error.unsupportedRequest` (whole bodies or explicit `RequestHandle.sendBody` are supported);
  0-RTT, session resumption, server push, extended CONNECT, WebTransport/DATAGRAM, connection
  migration, h3-29 and Retry generation are out of scope. An ALPN mismatch hangs upstream under
  `QuicDriver`'s DRV8 handshake behavior; the adapter refuses an offer that omits `h3` locally as
  `Error.alpnRefused` and does not drive a mismatched peer to a hang.

- The pure client core is `Http/Client.lean` with `Http/Client/Config.lean`,
  `Http/Client/Request.lean`, `Http/Client/HeaderPolicy.lean`, `Http/Client/Profile.lean` and
  `Http/Client/Signer.lean`.
  `Http.Client.Origin` is canonical by construction through its private constructor and
  `Origin.ofUrl?`, which lowercases scheme and host, uses the effective port, ignores path and
  query, and refuses non-`http`/`https` schemes and empty hosts. Destination configuration holds
  protocol preference, connection-level TLS/mTLS/verification settings (`Http.Client.TlsConfig`
  carries `verification`, optional `clientIdentity`, optional `serverName : Option String := none`
  and `postHandshakeAuth`), retry, redirect and body limits, and derives its plan through
  `Http.Protocol.decide`. The pure policy helpers
  `Http.Protocol.Preference.isAutomatic`, `Http.Protocol.Preference.requestsHttp3`,
  `Http.Protocol.automaticAlpn`, and `Http.Client.DestinationConfig.requestsHttp3` classify the
  preference and the single automatic ALPN offer without adding a stored configuration field;
  default `.negotiate` excludes HTTP/3 and, where HTTP/2 over TLS is carried, offers
  `["h2", "http/1.1"]` (HTTP/2 with HTTP/1.1 fallback in one ALPN handshake), while a route or
  capability set carrying only HTTP/1.1 offers `["http/1.1"]`; it opens no Alt-Svc discovery or
  UDP/QUIC probe or connection while HTTP/3 is disabled, while explicit `.http3` keeps the typed
  `.reserved .http3` refusal and no silent fallback or upgrade exists. `RequestBuilder` keeps whole-body
  bytes and a body source mutually exclusive by construction and `fromRequest` refuses a
  conflicting `Request` with the `Request.bodyConflict?` detail. `HeaderPolicy.merge` lets request
  fields override defaults ASCII-case-insensitively in deterministic lowercased-name order, and
  `headersForHop` strips credential fields (`Authorization`, `Cookie`, `Proxy-Authorization`)
  from the merged set on cross-origin hops through `Http.Policy.Redirect.sameOrigin` while
  retaining non-credential defaults. `Profile.prepareHop` layers defaults, auth and overrides,
  applies cross-origin stripping before a destination-bound pure `Signer`, and refuses an
  unresolved or foreign-origin destination without calling `sign`. `Http.Client.Signer` defines
  `DigestOrigin`, `BodyDigest`, `StreamingDigest`, `SignerBody`, `BodyRequirement`,
  `SignerContext`, `SignerRequest`, `SignerDestination`, `SignerFailure` with `describe`, and
  `RequestSigner` (destination binding, body requirement, `allowRetry`, `precomputedDigest?` and
  `streamingDigest?` hooks, and pure `checkDestination`/`bodyView`/`applyBody`/`apply`), plus
  `prepareBaseRequest` and `signHop`; no signing or hash algorithm is implemented, and the pure
  `apply` never opens a source (it uses `precomputedDigest?` or `.streaming none`; the session
  performs the streaming fold). The client core imports no `LeanIn`, `Std.Async`, or runtime
  module; its pure contracts are
  `tests/client/ClientCoreContract.lean`, `tests/client/SignerContract.lean` and
  `tests/client/StreamContract.lean` under Checks and open no socket, read no clock, and start
  no peer.

- Client TLS server-name override. `Http.Client.TlsConfig.serverName : Option String := none`
  is the connection-level TLS identity override, exposed on the adapters as
  `TransportLeanin.Config.tlsServerName : Option String := none` and
  `TransportStd.Config.tlsServerName : Option String := none`, each with
  `Config.tlsVerificationHost (config) (urlHost) := config.tlsServerName.getD urlHost`;
  `WebSocketLeanin.Config` and `WebSocketStd.Config` carry the override through their embedded
  `transport` configuration with no separate WebSocket field. When `some name`, TLS SNI and
  peer-certificate verification use that name while the URL authority still names the connection
  address, resolver input, canonical origin, redirect/credential policy, and HTTP/WebSocket `Host`
  header; `none` verifies the URL host as before. The override is never DNS-resolved, and
  `resolver` resolves only the URL authority, so the resolver/hosts workaround that mapped a
  certificate DNS name to loopback is superseded. `Http.Client.TlsConfig.validServerName` accepts
  a non-empty ASCII DNS hostname of dot-separated labels of 1 to 63 letters, digits, or hyphens,
  each starting and ending with a letter or digit, at most 253 bytes total, with no leading or
  trailing dot or empty label; IPv4 dotted-decimal matches, while an IPv6 literal, whitespace or
  control/NUL characters, non-ASCII text, `_`, `:`, `/`, an edge hyphen, an empty string, and
  overlong labels or names are invalid. Every `https`/`wss` route validates a configured override
  before any resolver lookup or socket and reuses the existing typed setup refusal: direct
  `TransportLeanin` `Error.tlsFailed (Tls.Error.setup)`, client facade
  `.transport (.tlsFailed .setup)`, `TransportStd.Error.tls .setup`, and `WebSocketStd.connect`
  phase `.setup` with cause `.transport (.tls .setup)`; a wrong override, or no override against
  a certificate that does not name the URL host, fails at the handshake as `hostnameMismatch`, an
  untrusted or unreadable CA as `untrustedCa`/`caFile`, and
  mTLS client identity and mandatory verification are unaffected. `ConnectionConfig.tls` and
  `PoolKey.tls` carry `serverName` with the rest of `TlsConfig`, so configurations differing only
  in `serverName` never share a connection or pool entry while `resolver` remains excluded from
  `PoolKey`. `sc_tls` is unchanged at `v0.9.0`.

- `Http.Session` request signing is configured by defaulted `Config.profile`,
  `Config.signer : Option Http.Client.RequestSigner` and `Config.now : IO Nat := pure 0`; `now`
  is sampled once per signing call only when a profile signer or `RequestSigner` runs.
  `prepareBaseRequest` merges profile resolved defaults once into the route's initial base
  request (`HeaderError` maps to `SignerFailure.header`), and the unsigned hop base is never
  mutated by signing: each attempt and each redirect hop signs from it after
  `Http.Policy.Redirect.decide` resolves the destination and derives the next hop's base with
  credentials stripped on cross-origin hops, carrying the profile defaults forward, so signer
  headers never accumulate or cross into the next hop. `SignerContext` carries the one-based
  attempt number within the hop, the zero-based followed-redirect count and the sampled
  timestamp. The profile's pure `Signer` runs first, then `RequestSigner`: destination binding
  resolves `Origin.ofUrl?`,
  refuses `.unresolvedDestination` for an unresolved URL and `.wrongDestination` for a foreign
  origin unless the destination is `.any`, before any digest callback, source open or
  `RequestSigner.sign` call; `.wholeBytes` refuses every streaming body before any source open,
  a digest-supplied view yields `.precomputed`, and a source body with
  no precomputed digest folds a fresh cursor through `streamingDigest?` (`.piece` updates left
  to right, `.end` finishes, zero pieces finish from `initial`, cursor error or thrown open/read
  maps to `.sourceReadFailed`, origin `.streaming`), otherwise `.streaming none` is refused
  under `.wholeOrDigest`; returned headers merge with `HeaderPolicy.merge`. Signer failure
  reaches `run`, `runWithBodyLimit` and `runWithBodySource` as `Failure.signer` or
  `SourceSendFailure.signer` before the attempt writes any request byte (the bounded route wraps
  `BoundedFailure.error (Failure.signer _)`), while stream routes (`openStream`, `openStreamWith`,
  `openDuplex`, `openSubscription`) report `StreamPolicyFailure.stream (.adapterFailure (SignerFailure.describe _))`, or `StreamFailure.adapterFailure` for legacy `openStream`, with
  the stable `signer: ...` detail. Replay after a transport loss, retryable status or unprocessed
  stream failure is gated on top of the existing retry policy by `signerAllowsReplay`: no signer
  keeps the existing rules, a `RequestSigner` requires `allowRetry` (default `false`), and a
  profile-only signer permits no replay; each replay re-signs from the unsigned hop base.
  `TraceEvent.attempt` and `.redirect` carry the signed request. A profile with no signer still
  merges its resolved defaults and auth into the request base once for the route; with no
  profile and no signer configured, request bytes, headers and replay behavior are unchanged.

- The standalone adapter client is `TransportStd.Client`, imported directly rather than through
  the package root facade. One opaque `Client` (exposed through `private structure Impl`,
  `private structure ClientSpec` and `private opaque clientSpec`, so no public constructor,
  field, eliminator or recursor reaches its configuration, carrier or state) owns at most one
  lazy, serialized, reusable HTTP/1.1 connection to its canonical destination origin, with no
  per-worker map, owner-lane capability, `OriginPool`, streaming route or source-body route;
  `Client.newPerWorker` always returns `Error.perWorkerUnsupported` without opening a socket.
  `Client.new` decides the pure `plan` first under `{ http1 := true }` capabilities
  (`.negotiate` over `https` plans HTTP/1.1 with ALPN `["http/1.1"]`, cleartext without ALPN,
  and explicit `.http2`/`.http3` return `.protocolRefused` before any socket), derives the
  adapter config from `destination.tls` (including `tlsServerName := destination.tls.serverName`)
  and the plan ALPN, and allocates empty state with no connection opened and no clock read.
  `Client.run` preflights the request origin
  (`unresolvedDestination`, `foreignOrigin`) before any connection or write; an invalid `https`
  `destination.tls.serverName` returns `.transport (.transport (.tls .setup))` before any resolver
  lookup or socket, a valid override drives TLS SNI and verification while the URL authority
  remains the resolution/connect address and `Host` header, and a wrong override, or no override
  against a certificate that does not name the URL host, returns `hostnameMismatch`. It then drives
  `Http.Session.Session.runWithBodyLimit` with `destination.maxBodyBytes` (no fallback to the
  unbounded route; a missing carrier bounded capability maps to `.cannotEnforceBodyBound`), the
  destination retry policy and redirect limits, and the configured profile, signer and `now`.
  Same-origin redirects follow within `redirectLimits` with per-attempt/hop signing from the
  unsigned hop base; a cross-origin hop is refused typed before any foreign connection or write,
  as `Error.foreignOrigin` from the origin guard or `Failure.signer (.wrongDestination _)` from a
  bound profile signer. The retry classifier marks `.transport` resolve, connect, send and
  receive failures and `.transport (.protocolFailed (.wire .headIncomplete))` retryable and every
  other error permanent; replay still requires an idempotent request and, for a `RequestSigner`,
  its `allowRetry` (a profile-only signer permits no replay). A non-reusable response or a failed
  exchange closes and drops the connection through the carrier, preserving the exchange outcome
  on a clean close and reporting the typed teardown error on a non-clean close; `Client.close` is
  idempotent, returns a non-clean close as `some`, and later runs return `.closed` before any
  connection or write. In `TransportStd.Pool`, a failed pooled exchange closes its active
  `Exchange` through `Exchange.close` before the error returns, preserving the original typed
  failure (including `bodyTooLarge`) on a clean close and surfacing the typed cleanup error on a
  non-clean close.

- The LeanIn client facade is `TransportLeanin.Client`, imported directly as `import TransportLeanin.Client` because the package root `TransportLeanin` does not re-export it. The
  facade exposes `Error` (typed classes `protocolRefused`, `unresolvedDestination`,
  `wrongDestination`, `unboundContext`, `wrongWorker`, `wrongExecutor`, `busy`, `closing`,
  `closed`, `drainDeadline`, `connectionLost`, `goAwayUnprocessed`,
  `h2ResponseFrameBudgetExceeded`, `streamProtocol (error : Http.H2.ProtocolError)`, `transport`
  and `signer`, with one-line `Error.toString`/`ToString Error`), the configuration vocabulary
  (`ConnectionConfig`, `PoolKey`, `ConnectionConfig.poolKey`, `Config`, `Standalone.Config`),
  opaque `Client`, opaque `OriginPool`, opaque `Standalone` and the owner-bound `StreamHandle`;
  no `Subclient` declaration exists. `.streamProtocol error` preserves the whole typed
  `Http.H2.ProtocolError` and renders `HTTP/2 protocol refusal: {reprStr error}` in one line;
  `.protocol (.tooManyFrames limit)` keeps the existing `h2ResponseFrameBudgetExceeded limit`
  mapping, the other constructors and representations are unchanged, and the protocol mapping is
  applied consistently on the stream, exchange and connection-error paths. The retry classifier
  marks `.streamProtocol _` retryable, preserving the prior flattened `receiveFailed` behavior,
  while non-idempotent replay remains governed by request idempotence/replayability and signer
  `allowRetry`. `Error.unprocessedFor? (streamId : UInt32) : Error → Bool` is pure and matches
  `Http.Session.h2Unprocessed?`: true for typed `.streamProtocol (.reset 0x7)` (REFUSED_STREAM)
  and for GOAWAY above `streamId` (including `.goAwayUnprocessed lastStreamId`), and false for
  other resets, GOAWAY at or below `streamId`, and non-protocol errors. The owner-checked
  `StreamHandle.unprocessed? (handle) (error)` returns
  `LeanIn.Task.Async (Except (StreamPolicyFailure Error) Bool)` bound to the handle's current
  stream id, returning `false` when no stream identifier is allocated, and `StreamHandle`
  remains opaque. `ConnectionConfig` defaults to `.negotiate` protocol, empty
  `TlsConfig` (whose `serverName : Option String := none` is the optional TLS SNI/verification
  identity override) and `Limits`, `recvChunkSize := 65536`, `connectTimeout := 10000 ms` and the
  default resolver; `ConnectionConfig.poolKey` combines canonical origin with protocol, TLS
  (including `tls.serverName`), limits, `recvChunkSize` and `connectTimeoutMs` while excluding
  path, query, headers and the function-valued resolver, so configs differing only in resolver
  share an entry and use the opening owner's resolver, while configs differing only in
  `tls.serverName` never share a connection or pool entry. `Backend.create` validates an `https`
  `tls.serverName` before constructing any backend, refusing an invalid value as
  `.transport (.tlsFailed .setup)` before any socket or resolver lookup; `Backend.exchangeConfigFor`
  and H2 setup carry the override, including adopted/replacement H2 connections, while the URL
  authority remains the connect/resolver/Host authority; a wrong override, or no override against
  a certificate that does not name the URL host, is `hostnameMismatch`. `Config` defaults to
  `maxConnections := 1`, `pendingLimit := 64`,
  `drainDeadlineMs := 5000`, `maxBodyBytes := Http.Wire.defaultMaxBodyBytes`, empty retry and
  redirect limits, no profile or signer, `now := pure 0` and `pool := none`. `Client.new` is
  `IO (Except Error Client)`, validates only a configured pool's executor and open state, and
  opens no socket. `Client.run` and `Client.openStream` observe
  `Async.currentOwnerLane?` before any state access, map an absent lane to `unboundContext` and a
  foreign executor to `wrongExecutor` (stream calls map them to `.refusal .unboundContext` and
  `.refusal .wrongWorker`), route to per-worker state keyed by `(worker, PoolKey)` created lazily
  single-flight, and apply the shared profile defaults/overrides, per-attempt/hop signer, retry
  and redirect policy and body bound; per-worker HTTP/2 uses strictly one connection per
  destination with `SETTINGS_MAX_CONCURRENT_STREAMS` admission and a bounded FIFO pending queue,
  while HTTP/1.1 uses a bounded `maxConnections` pool with lazy growth, bounded FIFO queue and
  typed `busy` overflow before write. On HTTP/2 a peer GOAWAY reports streams above
  `lastStreamId` as typed `goAwayUnprocessed` (also classified unprocessed by
  `Error.unprocessedFor?` and `StreamHandle.unprocessed?`), drains streams at or below it without
  overlapping a replacement connection, and honours `drainDeadlineMs`; transport loss fails active work with
  typed `connectionLost` without silent replay; an over-budget retaining HTTP/2 response
  (exceeding `Http.H2.Multiplexer.maxFramesPerStreamResponse = 1024`) fails every active stream
  on that connection with the typed `h2ResponseFrameBudgetExceeded 1024` connection-level
  protocol refusal, classified permanent with no replay, and a later request opens a replacement
  connection; the HTTP/2 connection actor keeps one outstanding
  spawned read arm per connection lane, and ordinary opens, pulls, request-body chunk/end/fail
  offers and close wake the lane without cancelling a live native read, so a completion the
  carrier has already accepted is delivered as response HEADERS/DATA rather than discarded under
  concurrent `.duplex`/`.subscription` traffic, with the read arm's stop cancelled only at
  terminal teardown while read deadlines, per-stream cancel/deadline signals, flow control,
  owner-lane access and typed failures keep their existing behavior; retry and replay follow the
  request's idempotence/replayability and signer `allowRetry`, and a started request-body source is not
  replayed or followed across a replay-preserving redirect while a body-dropping redirect is
  followed without reopening the source. `Client.close` is `Client → IO (Option Error)`, callable
  from an unpinned task and forbidden on one of the client executor's worker lanes (such a call
  returns `some (.busy ...)` without changing state); it marks closing first so new and queued
  calls report `closing`/`closed`, drains active work across owner workers up to `drainDeadlineMs`,
  closes connections, releases pooled references and closes entries whose last reference drops,
  and returns the first typed close failure or `none` idempotently; on an already-stopped executor
  it marks the client closed and returns `none`. The additive async shared-Executor placement
  helpers are `Client.runOn`, `Client.openStreamOn`, `Client.closeAsync`,
  `Standalone.newOn`, `Standalone.runOn`, `Standalone.openStreamOn`, `Standalone.closeOn` and
  the owner-binding `StreamHandle.streamIdOn?`/`nextOn?`/`awaitOn`/`completeOn`/`cancelOn`/
  `deadlineOn`. Each places the existing operation on the target worker (for `StreamHandle.*On`,
  the handle's own owner binding) through public `Runtime.Spawn.spawnOn` and awaits it with
  `Task.Async.await`, with no blocking bridge and no `Runtime.runOn` on the async path. Placement
  refusals map by kind onto existing `Error` classes: `.invalidWorker` to `.busy` with the
  placement detail, `.foreignWorker` to `.wrongExecutor`, and `.stoppedLane` to `.closed`, wrapped
  as `.error (.transport mapped)` for `run`, `.error mapped` for `new`/`close`,
  `.error (.stream (.transport mapped))` for `openStream` and `StreamHandle.*On`, and the first
  close failure `some mapped` for `Client.closeAsync`. `Client.runOn`/`openStreamOn` target that worker's per-worker
  `(worker, PoolKey)` state; `Standalone.runOn`/`openStreamOn`/`closeOn` on another worker return
  typed `wrongWorker` (or `.refusal .wrongWorker`) and `newOn` binds the chosen worker;
  `StreamHandle.*On` work from any lane or executor while direct handle operations from another
  worker, foreign executor or unbound context keep typed `.refusal .wrongWorker`/
  `.unboundContext`, and handles never migrate. `Client.close` remains the `IO` unpinned
  coordinator entry refusing client worker lanes with `.busy`; `Client.closeAsync : Client → LeanIn.Task.Async (Option Error)` is callable from any task/lane, marks closing first
  so new/queued work reports `closing`/`closed`, closes per-worker backends on their owner workers
  concurrently, releases pooled references, returns the first typed close failure or `none`
  idempotently, and marks an already-stopping executor closed and returns `none`;
  `Standalone.close` remains owner-only `Task.Async` and `closeOn` places it. Use `.negotiate`
  per endpoint (`https` offers `["h2", "http/1.1"]` in one verified TLS handshake and caches per
  `(worker, origin, PoolKey)`): `h2` selects one multiplexed HTTP/2 connection per
  `(worker, origin)` with `SETTINGS_MAX_CONCURRENT_STREAMS` admission and bounded FIFO,
  `http/1.1`/no ALPN selects the bounded H1 pool with `maxConnections` lazy growth and
  `pendingLimit` typed `busy`, and explicit `.http2` against an HTTP/1.1-only endpoint is refused
  typed at the handshake with no fallback; `.negotiate` never offers `h3` and no H3 or policy
  change exists. There is no cross-worker stream migration, no blocking IO bridge and no
  `Runtime.runOn` on the async path; existing `Pool`/`Exchange`/`H2` and
  `Http.Client`/`Http.Protocol` surfaces are unchanged. New `Client`/`Standalone` operations on a
  stopping executor report typed `closed`; parked active actor work is bounded by the pinned actor
  and `PinnedEntry` settlement rather than an independent cancellation race. `OriginPool` is
  opaque and opt-in through `Config.pool`: `OriginPool.new` creates an empty pool with no socket
  or entry, entries are keyed by `(worker, PoolKey)` and refcounted per referencing client, and
  `OriginPool.close` refuses new retains and uses typed `closed`, closes entries as references
  drop and is idempotent; `Standalone` never touches a pool. `Standalone` is opaque and bound to
  its constructing owner worker: `Standalone.new` plans the protocol before any socket
  (cleartext `.negotiate`/`.http2` select one h2c prior-knowledge connection actor; explicit
  `.http1` selects the bounded HTTP/1.1 TLS pool with ALPN `["http/1.1"]`; `https` `.negotiate`
  performs one verified TLS handshake on first use offering ALPN `["h2", "http/1.1"]` and
  selects one HTTP/2 connection actor for `h2` or the bounded HTTP/1.1 TLS pool seeded with that
  connection for `http/1.1` or no ALPN, later pool connections offering `["http/1.1"]` only;
  explicit `.http2` on `https` selects one verified TLS HTTP/2 connection actor offering ALPN
  `["h2"]`; `.http3` and unsupported schemes return `protocolRefused`), keeps its selection per instance
  with no global cache or registry, and binds two standalones of one origin to independent
  connections;
  `Standalone.run`/`openStream` share the client result types and policy and refuse a foreign
  worker/executor or absent lane typed before adapter work, with HTTP/1.1 openStream serving
  await-only and streaming streams and refusing `.duplex`/`.subscription` as
  `.refusal (.unsupportedKind kind)` before pool work while HTTP/2 serves await-only, duplex,
  subscription and streaming; `Standalone.close` is
  owner-only, drains active work up to the deadline, closes connections and settles its pinned
  actor, and is idempotent. `StreamKind.streaming` exposes the final response head before body
  DATA through `StreamEvent.head`, non-empty body pieces as `.data`, optional non-empty trailing
  fields as `.trailers`, and normal completion as `.end`, with terminal `Response.trailers`
  populated from trailing fields; HTTP/1.1 writes the request head and whole body or
  `bodySource` before reading the response head (write-first limit, with interleaved duplex
  request-body streaming HTTP/2-only), releases a reusable carrier on completion, and closes on
  read failure/cancel/deadline, while HTTP/2 publishes the early head from
  `Http.H2.Multiplexer.stepObserved` through `H2Connection.nextEvent`; pooled `Client`
  (`Config.pool`) and the generic `Http.Session.Pool` carrier-stream path serve the same event
  order. `StreamHandle` is opaque and owner-bound: `streamId?`, `next?`,
  `await`, `complete`, `cancel`, `deadline` and `unprocessed?` each observe the current owner
  lane before touching the adapter (`.refusal .unboundContext` for an absent lane,
  `.refusal .wrongWorker` for another worker or executor), never migrate, and deliver pieces
  and results on the opening owner lane; `unprocessed?` reports whether a typed
  `Error` proves the handle's current stream unprocessed, returning `false` when no stream
  identifier is allocated;
  `next?` pulls `.piece` data/trailers for `.duplex`, `.message` for `.subscription`, and
  `.head`/`.data`/`.trailers`/`.end` for `.streaming`; `await` drains the body under
  `options.maxBodyBytes` or the destination/client default and returns the terminal `Response`
  with its `trailers`. `Http.Session.StreamOptions` gains the additive defaulted
  `retainBody : Bool := true` and `coalesceChunkSize : Option Nat := none` fields while keeping
  every existing field, default and derivation, so existing literals and default behavior stay
  source-compatible; both are `TransportLeanin.Client` facade options and `Http.Session`'s own
  streaming driver ignores them.
  With the default `true`, every existing HTTP/1.1 `.streaming` retaining event/await and
  `.duplex`/`.subscription` behavior is unchanged. With `retainBody := false`, HTTP/1.1 and
  HTTP/2 `.streaming` are non-retaining: `next?` delivers `.head`, non-empty `.data` pieces in
  wire order, non-empty `.trailers` and `.end` (empty data pieces and empty trailer arrays
  omitted) without retaining or appending the body in the H2 core or facade; `await` at any
  point drains any unread remainder without retaining, counts already-delivered octets
  cumulatively against `maxBodyBytes`, and returns the terminal `Response` with metadata and
  trailers and `body := ByteArray.empty`; repeated `await` returns the same cached terminal
  `Response`. Normal completion returns a reusable HTTP/1.1 carrier to its pool and leaves the
  HTTP/2 connection reusable, while cancel and deadline deliver typed `.stream (.cancelled)` /
  `.stream (.deadline)`, a read failure delivers the existing typed transport failure, and an
  over-bound `next?` or `await` returns typed `.refusal (.bodyTooLarge limit)`: HTTP/1.1 closes
  the carrier (close-on-abandon), while HTTP/2 resets only that stream with `RST_STREAM` CANCEL
  and keeps the connection reusable; terminal outcomes stay sticky. HTTP/2 non-retaining stream
  receive credit is withheld per stream until consumption, so unconsumed data on one stream is
  bounded by that stream's receive window (65,535 octets by default, or the connection's
  configured `h2ReceiveWindow.initialStreamWindowSize`) while connection credit is restored by
  the connection flush rule so siblings proceed; non-retaining DATA frames are exempt from the
  1024-frame response budget while header blocks keep it. With the default `retainBody := true`,
  HTTP/2 `.streaming` enforces cumulative response DATA application payload octets incrementally
  at arrival against `options.maxBodyBytes` or the destination/client limit (padding excluded;
  the exact bound is allowed): crossing records sticky `.refusal (.bodyTooLarge limit)` on
  `next?`/`await`, drops queued events so refusal precedes them, resets only that stream with
  one `RST_STREAM` CANCEL, feeds the crossing frame through the retired-stream path for
  connection credit without retaining its payload or spending active-stream frame budget, and
  keeps the connection and siblings usable. Below-bound assembled body, metadata, trailers and
  `await` are unchanged; padding and empty DATA, coalescing (application payload counted once
  at arrival and pop-time merge), the 1,024-frame response budget for responses within their
  body bound, non-retaining, reset/GOAWAY/cancel/deadline, TLS H2/h2c and H1 behavior are
  unchanged. Non-`.streaming` HTTP/2 kinds (`.awaitOnly`, buffered, `.duplex`,
  `.subscription`) retain their existing post-await/policy bound behavior; all H1 behavior is
  unchanged; non-`.streaming` kinds with `retainBody := false` refuse typed
  `.refusal (.unsupportedKind …)` before opening a stream or sending request bytes (0 accepts
  and 0 request bytes). The adapter does not force-interrupt an `IO` `BodyReader.next` parked
  inside a caller's `Request.bodySource`: `StreamHandle.cancel` and `StreamHandle.deadline`
  stop late request-body offers from the adapter's `BodyGate`, and once the stream terminates
  any piece the caller's source returns later is discarded without a wire DATA frame, while the
  caller's own stop or queue close must unblock a parked `BodyReader.next` and the unblocked
  read's result is then discarded; do not rely on cancel or deadline to wake a blocked
  `BodyReader.next`, and no automatic wake is claimed. On HTTPS HTTP/2 `.streaming`,
  `transport-leanin-https-h2-streaming-contract` pins this behavior with a gated
  `Request.bodySource` and `retainBody := false`: early response `.head`/`.data` before request
  END_STREAM under flow-control credit, connection and per-stream `WINDOW_UPDATE` timing with
  sibling and connection reuse, headers-only responses, cancel/deadline scoping with a parked
  caller-owned reader, and an interleaved TLS burst with a TLS 1.3 KeyUpdate probe; no
  `.wantRead`-during-write failure reproduced on either schedule, though the client read arm may
  process the KeyUpdate before the next write, so no production fix is claimed.
  `coalesceChunkSize := some n` (`n > 0`)
  on `TransportLeanin.Client` HTTP/2 `.streaming` merges already-queued consecutive same-stream
  non-empty `.data` events at pop time into one `.data` event of at most `n` application-payload
  octets; `none` and `some 0` keep per-piece delivery, and HTTP/1.1, non-`.streaming` kinds and
  generic `Http.Session` transports ignore the option. A lone first piece larger than `n` is
  delivered unchanged, a lone or partial queued batch flushes immediately without waiting for
  network data, any non-`.data` event stops the merge, and exact byte order and totals, the
  `.head`/`.data`/`.trailers`/`.end` ordering and empty-piece omission are preserved. A merged
  non-retaining event carries the summed wire credit (padding included) of its source events, so
  one acknowledgement on consumption restores the exact summed stream receive credit;
  application-payload octets count once cumulatively against `maxBodyBytes`, and a crossing event
  records sticky `.refusal (.bodyTooLarge limit)` and resets only that stream with `RST_STREAM`
  CANCEL. Coalescing adds no persistent buffer, task or wire frame; unconsumed non-retaining data
  stays bounded by the 65,535-octet default stream receive window (at most 49,152 octets with
  16 KiB frames, or by a configured larger `h2ReceiveWindow.initialStreamWindowSize`), while
  retaining mode's immediate default-threshold credit can reach a 4x16 KiB/64 KiB target, and no
  64 KiB inbound DATA frame exists under the advertised 16,384-octet frame limit. Default
  retaining HTTP/2 `.streaming` behavior below the bound, non-retaining HTTP/2 `.streaming`
  behavior, and HTTP/1.1 behavior are unchanged; verified TLS HTTP/2 carries the option on the
  same `H2Connection` handle path as cleartext h2c.
  HTTP/2 client receive-window scaling and credit batching are opt-in through
  `Http.H2.ReceiveWindowSettings` (`ConnectionConfig.h2ReceiveWindow` and
  `Standalone.Config.h2ReceiveWindow`, default `{}`): `initialStreamWindowSize` accepted
  `1..2147483647` (default 65535), `connectionReceiveWindow` accepted `65535..2147483647`
  (default 65535; flow control cannot shrink below the protocol initial connection window) and
  `windowUpdateThreshold` accepted `0..2147483647` (default 0, immediate return). Any H2-capable
  plan (explicit `.http2`, cleartext h2c `.negotiate`, https adaptive `.negotiate`) validates the
  settings before any socket, handshake or actor start and refuses invalid values typed
  `Error.invalidH2ReceiveWindow detail`; explicit `.http1` ignores them, and `h2ReceiveWindow` is
  part of `PoolKey`. Defaults are byte-identical to the prior wire behavior (SETTINGS only
  `ENABLE_PUSH: 0`, no stream-0 `WINDOW_UPDATE`, threshold-0 immediate per-frame/ack credit). A
  non-default stream window appends `SETTINGS_INITIAL_WINDOW_SIZE`; a larger connection window
  sends one stream-0 `WINDOW_UPDATE` with increment `connectionReceiveWindow - 65535` after
  SETTINGS and before reading the server SETTINGS. Credit flushes on
  `pending > 0 && (threshold == 0 || pending >= threshold || remainingWindow <= threshold)` in
  stream-then-connection order; retaining DATA returns both windows' wire credit, non-retaining
  stream credit is withheld until `.ackResponseData` (connection credit restored independently),
  empty or padding-only DATA restores stream credit immediately, withheld stream credit is
  discarded with the stream on retire/cancel/deadline/RST_STREAM/GOAWAY, and an acknowledgement
  overflow retires only that stream with `RST_STREAM` FLOW_CONTROL_ERROR. Pure helpers are
  `ReceiveWindowSettings`, `defaultReceiveWindowSettings`, `validate`, `clientSettingsFor`,
  `initialConnectionWindowUpdate?` and `Multiplexer.initialStateWith`; `Multiplexer.newWithConfig`
  validates before any carrier read/write while `Multiplexer.new` and the one-shot
  `Http.H2.exchange` stay unchanged, and peer SETTINGS send-window changes, `.negotiate` ALPN
  policy and H3 opt-in behavior are unchanged. For tv-fuse on release `v0.34.0`, use `.negotiate`
  per endpoint (Cosmos H2 ALPN, Blob no ALPN/HTTP/1.1 fallback), shared Executor workers 1/2/4/8
  (baseline 4), Blob H1 pool `maxConnections` ladder 1/2/4/8 (baseline 4 workers x 4 = 16
  connections, `pendingLimit 64`), non-retaining `.streaming` with bounded consumption and
  `coalesceChunkSize := some 65536` only for H2 piece coalescing; recommended `h2ReceiveWindow`
  profiles to measure (not claimed defaults, default remains 65535/65535/0) are
  `{ initialStreamWindowSize := 262144, connectionReceiveWindow := 1048576, windowUpdateThreshold := 65536 }`
  and `{ initialStreamWindowSize := 1048576, connectionReceiveWindow := 8388608, windowUpdateThreshold := 262144 }`;
  larger windows raise the per-stream/aggregate memory bound and retained bodies remain bounded
  by the response frame budget and `maxBodyBytes`. The
  existing `TransportLeanin.Pool` (`pooledCarrier`/`pooledPool`/`sharedPooledPool`), `H2` exports
  and root `Http` import closure remain unchanged, and root `Http` still imports neither `LeanIn`
  nor `Std.Async`. Honest limitations of the HTTP/2 and HTTP/1.1 facade behavior are recorded
  with the verification suites: HTTP/2 retaining and non-retaining `.streaming` enforce the
  cumulative `maxBodyBytes` bound incrementally per DATA application payload (retaining at
  arrival with sticky refusal and stream-scoped CANCEL, non-retaining on `next?`/`await` drain),
  while non-`.streaming` HTTP/2 kinds (`.awaitOnly`, buffered, `.duplex`, `.subscription`)
  retain their existing post-await/policy bound behavior; after the first GOAWAY a repeated GOAWAY with a lower
  `lastStreamId` is ignored while draining; HTTP/1.1 cancel/deadline terminal await returns a
  synthetic head response (`ok status 200 body ""`) rather than a typed terminal failure; HTTP/2
  `ConnectionConfig` `limits` is part of `PoolKey` but not applied by the HTTP/2 connection, and
  `recvChunkSize` is part of `PoolKey` and applied only as the TLS plaintext read bound on the
  verified TLS HTTP/2 route (zero refused before connecting as typed
  `invalidRecvChunkSize`) and not by the cleartext h2c connection; and no
  HTTP/2 idle TTL, eviction, or background reconnect exists by design.

- Fixed-authority Unix-domain client carrier. `TransportLeanin.Unix` (imported by the
  `TransportLeanin` root module) adds `FixedAuthority`, a structure with a private constructor and
  public canonical read-only `host : String` and `port : Nat := 80`; `FixedAuthority.of? (host)
  (port := 80)` rejects empty, bracketed, whitespace, control, embedded-port and invalid-IPv6 hosts
  and ports outside `1..65535`, lowercases an accepted host, validates colon-bearing hosts through
  `Http.Url.parse?` and stores IPv6 unbracketed; `FixedAuthority.hostHeader` renders
  `Http.Url.authorityHost host` plus `:{port}` only when `port != 80`. `Unix.carrier` adapts an
  owner-lane `Runtime.PinnedConn` from `LeanIn.Net.Unix.connectPinned` to the
  `TransportLeanin.Transport` record (65536-byte `recvWith?`, send eliding empty bytes, owner-lane
  close through `Pinned.start`), and public `Unix.sessionTransport` exposes an
  `Http.Session.Transport` with only `send` and `sendBounded?` (the bounded route wraps errors as
  `Http.Session.BoundedFailure.error`; every other capability field stays absent). Validation runs
  before any connect or write: the request scheme (lowercased) must be `http` (else
  `.unsupportedScheme`), the port must be `1..65535` (else `.invalidUrl`), the URL's effective port and lowercased host must
  equal the fixed authority (else `.invalidUrl`), and exactly one `Host` header must equal
  `authority.hostHeader` exactly (absent, duplicate or mismatched → `.invalidHost`); the transport
  never injects, replaces, trims or canonicalizes `Host`, and the caller's `Request` stays untouched
  (the exchange maps a fixed-authority view preserving the caller's path, query, method, headers
  and body). The owner-thread precondition requires the calling OS thread to be the supplied carrier
  loop's exact owner, that it own a registered carrier loop, and a non-stopping executor before
  enqueue/connect/write, refusing with no queued work. Each `send`/`sendBounded?` opens one fresh
  pinned carrier, carries one closing whole-response HTTP/1.1 exchange through public
  `TransportLeanin.exchangeOverTransport` (which closes the supplied byte carrier exactly once on
  every path; close failures join the primary failure as `.cleanupFailed`), keeps same-authority
  redirects, retry and credential stripping, and refuses cross-authority redirects before any
  connect or write. The additive public `Error` constructors are `unsupportedScheme`, `invalidUrl`
  and `invalidHost`, with `toString` prefixes `unsupported scheme: ...`, `invalid URL: ...` and
  `invalid host: ...`. First-slice limits: `send` and `sendBounded?` only — no `openStream?`,
  `openStreamPolicy?`, `sendSource?`, pooling or `Client`/`Standalone` facade changes; filesystem
  path only (no abstract namespace); no TLS (the scheme is always `http`), HTTP/2 or WebSocket over
  Unix; Linux-only contract `transport-leanin-unix-carrier-contract` (non-default target, not part
  of the default build or gate, rows UNIX1–UNIX10).

- Verified TLS HTTP/2 and adaptive HTTPS `.negotiate` on the pooled/multiplexed
  `TransportLeanin.Client` routes (`Client`, `Standalone`, `OriginPool`): explicit `.http2`
  establishes one `sc_tls` session per worker/destination (or shared pool entry) with the
  configured `caFile`, optional paired client identity, optional `tlsServerName`/`serverName`
  override or URL-host verification identity, and ALPN offer `["h2"]`, multiplexes
  concurrent streams and reuses that connection, and preserves flow control,
  reset/GOAWAY/failure scoping, cancel/deadline signals and typed connection loss; a raw
  transport end without `close_notify` is connection loss, never a clean HTTP/2 end. A `run`
  call on explicit `.http2` refuses an unoffered ALPN selection at the handshake as
  `Failure.transport (.transport (.tlsFailed .handshake))`, an absent selection as
  `Failure.transport (.transport (.unsupportedAlpn "none"))`, a defensive selection other than
  `h2` as `Failure.transport (.transport (.unsupportedAlpn protocol))`, an untrusted CA or
  hostname mismatch as `Failure.transport (.transport (.tlsFailed .untrustedCa))` or
  `Failure.transport (.transport (.tlsFailed .hostnameMismatch))`, an invalid `https` override as
  `.transport (.tlsFailed .setup)` before any socket or resolver lookup, and a zero `recvChunkSize`
  on `Standalone` construction as `.error (.transport .invalidRecvChunkSize)` and on first use for
  the lazy `Client`; there is no silent HTTP/1.1 fallback or second connection attempt. HTTPS
  `.negotiate` performs one verified TLS handshake offering ALPN `["h2", "http/1.1"]` (never
  `h3`) on the first request (no probe connection or second handshake): `h2` selects one HTTP/2 connection
  actor adopting that already-handshaked connection, and `http/1.1` or no ALPN seeds the bounded
  HTTP/1.1 TLS pool with that connection (later pool connections offer ALPN `["http/1.1"]`
  only). The selection is cached per `(worker, origin, PoolKey)` with single-flight first
  negotiation; every worker negotiates independently, `OriginPool` shares the entry and decision
  by key without merging workers, and a failed first negotiation is not cached, so a later
  request retries one fresh handshake. After selection there is no protocol fallback: an H2
  replacement offers ALPN `["h2"]` only, H2 failures stay typed connection loss/GOAWAY
  drain/reset/frame-budget refusal, and an unoffered adaptive selection fails the handshake as
  `Failure.transport (.transport (.tlsFailed .handshake))` (a defensive other selection maps to
  `unsupportedAlpn protocol`). Explicit `.http1` uses the bounded HTTP/1.1 TLS pool with ALPN
  `["http/1.1"]`; a zero `recvChunkSize` on the adaptive or `.http1` TLS route is typed
  `invalidRecvChunkSize` before connecting on first use. Adaptive H1 serves await-only and
  `.streaming` (retaining and non-retaining) and refuses `.duplex`/`.subscription` typed
  `.unsupportedKind` before pool work; H2 serves all four kinds. Cleartext `.negotiate`/`.http2`
  keep h2c prior knowledge and H1 routes are unchanged; the one-shot
  `TransportLeanin.openStream`/`openExchange` route stays HTTP/1.1 TLS only; `H2.Carrier`,
  `H2.Pool` and `H2.Outbound` stay cleartext h2c; `TransportStd` and `WebSocketStd` implement the
  same `tlsServerName` override parity with `.tls .setup` validation before any resolver lookup or
  socket (WebSocketStd phase `.setup` with cause `.transport (.tls .setup)`) and Upgrade `Host`
  from the URL authority; verified TLS
  HTTP/2 serves the same non-retaining `.streaming` mode and semantics over ALPN `h2` with no
  silent fallback, covered by the extended TLS contract (`tls-h2-non-retaining-streaming`) and
  the HTTP/2 benchmark's cleartext h2c rows (TLS benchmark rows not measured); adaptive
  `.negotiate` benchmark rows are recorded in `docs/PERFORMANCE.md` as loopback workstation
  diagnostics with their stated limits; and `postHandshakeAuth` remains unmapped in
  `TransportLeanin.Config`. `Negotiation.capabilities` reports `h2OverTls := true`, `plan` on
  `https` selects `http2`/`tls` with ALPN `["h2"]` for explicit `.http2` and with ALPN
  `["h2", "http/1.1"]` plus `fallback := some .http1` for `.negotiate`, `planHttp1` still
  refuses explicit `.http2` on `https`, and `prepare` follows `plan`. The policy offer never
  contains `h3`: adaptive `.negotiate` opens no Alt-Svc discovery or UDP/QUIC probe or connection
  while HTTP/3 is disabled, explicit `.http3` returns the typed `.reserved .http3` refusal before
  any socket, pool, or carrier work, and there is no silent fallback from HTTP/3 to HTTP/2 or
  upgrade from HTTP/2 to HTTP/3. `TransportLeanin.Client`/`Standalone`/`OriginPool` and
  `TransportStd` are the TCP/TLS HTTP/1.1 and HTTP/2 routes; `TransportQuic` is the standalone
  explicit opt-in HTTP/3 client over UDP/QUIC with ALPN `h3` until unified integration.

- The `http-contract` executable declared in the root `lakefile.lean` (root module `Main`,
  `srcDir := "tests/suite"`) is not the suite entry point: the root package does not depend on
  the adapter packages, so that target cannot link them. The suite is the `http-suite` executable
  declared in `tests/suite/lakefile.lean`.

- The library target's import closure contains no `LeanIn` and no `Std.Async`. An adapter that
  carries an exchange over a runtime imports that runtime from its own package, outside this
  library. `Http.Protocol.lean` imports only `Http.Value`, so the protocol decision stays inside
  that closure.

- The kernel-checked invariants that the wire and engine work adds depend only on the axioms
  `Classical.choice`, `Quot.sound`, and `propext`. No axiom outside that set is admitted without
  a stated reason, and the check for those invariants rejects every other axiom, including
  `sorryAx`.

- The caller supplies the executor, its own handler context, the carrier count, and the address to
  `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedBuffered`, `serveH1CarrierGroupPinnedDispatch`, `serveH2CarrierGroupPinnedStreaming` and
  `serveH2CarrierGroupPinnedStreamingInline`, and their streaming-response-sink siblings `serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingInlineSink` and `serveH2SinglePinnedStreamingSink`. The separate Unix-domain H1 streaming-sink sibling `serveH1SinglePinnedStreamingSinkUnix` takes instead a `ByteArray` filesystem socket path and a Unix-specific `announce : ByteArray → ListenerRoute → IO Unit` callback (no IP address or port is queried or fabricated). LeanIn's group binds the listener,
  starts one dedicated worker per carrier, and delivers every accepted connection as a
  `PinnedConn`. Pinned H1 routes read each connection through `PinnedConn.recvWithPinned` under the
  route's clock and per-call controls, while the HTTP/2 routes read through
  `PinnedConn.recvWith?` from their compiled connection reader child: `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedBuffered`,
  `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedDispatchWithReport` and `serveH1CarrierGroupPinnedDispatch` take an optional trailing
  `(readControls : ReadControls := {})`, `serveH2CarrierGroupPinnedStreaming` takes
  `H2Options.readControls : ReadControls := {}`, and `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming`
  take `H2InlineOptions.readControls : ReadControls := {}`, each carrying an
  optional clock (`clock?`), stop arm (`stop?`) and relative read bound (`readDeadline?`). The default empty
  controls preserve the existing read behavior: the route's own live clock, no per-call deadline
  and no stop arm. On the server routes they govern the request-head read (`readHeadPinned`), the
  live request-body pull (`PinnedBodyCursor.next`) and `UpgradeChannel.recv`, including
  `serveH1SinglePinnedStreaming`'s head and live request-body reads; on
  `serveH1CarrierGroupPinnedBuffered` they govern the request-head read and buffered body reads;
  `UpgradeChannel.recvWith?` takes caller-supplied per-call `LeanIn.Runtime.PinnedRecvControls` on
  the channel's route clock and returns the typed receive outcome unchanged. On `serveH2CarrierGroupPinnedStreaming`,
  `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` they govern the connection reader:
  under `.mailbox` the compiled connection reader child reads through `PinnedConn.recvWith?`, while under `.inline`
  the Pinned-native owner-lane loop reads through `PinnedConn.recvWithPinned` when caller controls are supplied and
  through `PinnedConn.recvOnDeliverRoute` for the default no-controls read (`serveH2SinglePinnedStreaming` is fixed `.inline`).
  Connection teardown stays on that owner lane: the routes issue no foreign close or cancel and no
  per-write abort, and each Pinned connection closes on its own owner when its body or handover
  returns. On `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingUpgrade`, LeanIn stops accepting after the first handler error and
  makes no promise whether already-accepted sibling bodies complete or are cancelled relative to
  route return; after the group result the route shuts its blocking pool down with
  `shutdownAndWait`, which waits for every worker and is unbounded if a job never returns.
  `serveH1CarrierGroupPinnedDispatch` is the exception with a route-owned teardown episode: one ticket per
  dispatched request covers handler execution through the response write or no-response close
  decision, and teardown is claimed first-wins by `DispatchOptions.stop?` (fired with
  `Task.Cancel.cancel`), an actual inline handler failure, or natural group return. It stops
  accepting handlers, closes the route handler drain under `DispatchOptions.teardown` (`.settle`
  lossless default, `.abort`, or `.cancelAfter` on the caller's `Clock` with no live clock read),
  shuts a `.mailbox` selection's mailbox down, shuts and waits for the blocking pool, and observes
  the group's connection drain. `serveH1CarrierGroupPinnedDispatch` keeps its pair result;
  `serveH1CarrierGroupPinnedDispatchWithReport` returns the `DispatchReport` with the terminal `CloseOutcome`
  (`closed`, `handlerFailed`, `timedOut`, `aborted`, or `stepFailed`), one `StepRecord` per step
  in fixed order (`stopAccepting`, `drainHandlers`, `closeMailboxes`, `closeBlockingPool`,
  `waitConnections`) with `clean`/`failed`/`notNeeded`, the group and handler `Drain.Report`
  values, first-wins `HandlerCounts`, `refusedConnections`, and `mailbox?`. `options.stop?` stops
  route admission and handlers, not LeanIn's listener: post-stop connections are closed at the
  route boundary with zero request or response bytes and counted in `refusedConnections`,
  post-stop requests on an existing connection are refused with zero response bytes and counted in
  `handlerOutcomes.refused`, and the listener ends only on `count?` exhaustion, a first handler
  error, or executor stop, so an unbounded stop-token run keeps serving refused connections until
  executor stop. Inline handlers that ignore cancellation keep their ticket unsettled and close
  waiting; with the default `readControls`, idle keep-alive connections parked in a request read
  are not interrupted (a supplied `readControls.stop?` or `readControls.readDeadline?` applies to
  those reads); and a blocking-pool response-body producer that never returns keeps its response
  write, ticket and pool wait open.
  `serveH1SinglePinnedBuffered` is called directly on the `withCarrierLoop`
  owning thread; it binds its own listener on that loop, announces the bound address, stops
  accepting when `count?` is reached or an accept failure stops it, and returns with its
  serving result. It runs on LeanIn's single-owner direct route (`Runtime.serveSingleOwner`), whose
  documented inline-body precondition is that the body's initial call runs inline on the accept
  loop owner-thread step (no per-body `Runtime.Spawn.spawnCallerLaneOn` launch), that a body
  never invoking `completion` stays unsettled like a parked `serveH1SinglePinnedBuffered` body, and that a raw
  `IO.Error` thrown before the terminal becomes the body's `.error` terminal while one thrown
  after the terminal is rethrown unchanged. This route's body schedules the compiled connection
  machine on worker 0's pinned lane through public `Runtime.Spawn.spawnCallerLane` and returns
  after scheduling, satisfying that precondition; its wrapper forwards the machine terminal to
  the route `CompletionOf` (`completion.done`/`completion.fail`), maps a raw throw before the
  terminal to `completion.fail`, and rethrows one after the terminal. A qualifying connection
  accepted on the loop owner thread is a
  direct view whose raw receive/send leaves take the owner-only direct slot table, and other
  shapes fall back to the general path. A per-connection body failure is contained: the
  connection closes and its error is passed to the required `onBodyFailure` callback; the route
  keeps accepting if it returns normally, and a callback error becomes the route's error. LeanIn's
  bare single-owner route stops accepting on the first body failure. `StdHandler` and `Compat`
  pass the caller-bound listener to
  `Runtime.serveUntilStopped`; the package starts no loop or executor, and the pinned routes'
  group (including `serveH1CarrierGroupQueuedBuffered` and `serveH1CarrierGroupPinnedBuffered`) and `serveH1SinglePinnedBuffered` bind the
  callers' addresses. `serveH1SingleQueuedBuffered` binds its own listener on the caller-owned loop,
  and `serveH1SinglePinnedStreaming` binds its own listener on the caller-owned loop through
  `Runtime.servePinned`.

- `serveH1CarrierGroupQueuedBuffered` serves buffered HTTP/1 on LeanIn's carrier-group route with queued
  connection placement: the caller supplies the executor, its own generic handler context, `p`
  carriers, the address, a `BufferedHandler Context` (the buffered handler alias whose name refers
  to the handler type, not a placement), `RequestLimits`, `count?`/`forceHandoff`/`announce`,
  the required `onBodyFailure` callback, and an optional `onAccepted?` observer. Topology is
  `carrier-group` with `p` workers = `p` carriers = `p` acceptors, one acceptor per
  carrier/worker sharing one group-bound listener/port; placement is `queued` with rehome: for
  `p > 1`, each accepted fresh connection is rehomed through public `Conn.rehome` to a target
  carrier's loop chosen round-robin from the other carriers and its buffered body and handler run
  inline on that target carrier's owner lane with per-connection delivery installed
  (`Conn.setDelivery`, direct view when qualified and general fallback otherwise); `p = 1` stays
  on its own carrier's owner lane without rehome; on the v0.30.0 pinned group-listener path
  `Io.directViewPlan` returns `none` and direct-slot counts record `hits=0 fallbacks=0`. Handler
  contract is `buffered` (complete request body before dispatch, response body drained before the
  head declares its size); protocol is `h1`. A per-connection failure is contained to that
  connection and reported once to `onBodyFailure` while the route keeps serving and its result
  stays `.ok ()`; a callback error, or a startup, accept, or close failure, surfaces in the route
  result. When `onAccepted?` is `some observe`, the accepting carrier reads public
  `Conn.acceptedLoopId?` once before any rehome and passes that accepting-loop value to `observe`
  on the target body lane; `none` performs no observation call. `p = 1` is one worker = one
  carrier = one acceptor, the same route's single-carrier instance. Existing
  `serveH1SinglePinnedBuffered` remains single/pinned/buffered/h1: one caller-owned loop with 1
  acceptor and 1 worker, the acceptor being worker 0 on that loop, preserved unchanged. The
  contract `http-server-leanin-h1-shared-group-contract` records 242 PASS assertions across rows
  R1–R6 and G1, with G1 `queued-carrier-rehome-placement` pinning target-lane placement (handler
  TID equals target-lane observer TID and differs from the accepting-loop ID).

- `serveH1CarrierGroupPinnedBuffered` serves buffered HTTP/1 on LeanIn's pinned carrier-group route. The
  caller supplies the executor, its own generic handler context, `p` carriers, the address, a
  `BufferedHandler Context` (the buffered handler alias), `RequestLimits`, `count?`/`forceHandoff`/
  `announce`, the required `onBodyFailure` callback, optional `onAccepted?` observer and optional
  trailing `(readControls : ReadControls := {})`. On the five axes it is
  carrier-group/pinned/buffered/h1: topology is `carrier-group` with `p` workers = `p` carriers =
  `p` acceptors, one acceptor per carrier/worker sharing one group-bound listener/port (`p = 1` is
  its single-acceptor instance); placement is `pinned` on LeanIn's pinned group route
  `Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`), where each accepted connection's body,
  request parsing, buffered request-body read, handler computation, buffered response
  preparation/drain and response write stay on the accepting carrier's owner lane, with no queued
  placement, no shared inject, no cross-carrier migration and no route-owned blocking pool;
  handler contract is `buffered` (complete request body before dispatch, response body drained
  before the head declares its size); protocol is `h1`. The connection loop runs directly in
  `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine): it reads through
  `PinnedConn.recvWithPinned` under the resolved `ReadControls` and per-call controls, writes
  response chunks through `PinnedConn.sendOnDeliverRoute` or one coalesced
  `PinnedConn.sendAllOnDeliverRoute` batch, keeps per-connection state in one unpublished
  `OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping, and binds its handler owner context once
  per connection so the handler's `EAsync` steps on that owner lane; unlike
  `serveH1SinglePinnedBuffered` it has no raw `Conn`/direct-view slot table. Buffered semantics match `serveH1SinglePinnedBuffered`: refusals (`431` head/trailer, `400`
  malformed/duplicate framing, `413` fixed body over cap, `501` unsupported final coding) close
  before the handler runs, keep-alive reuse, at most one final response, informational `101`
  refused before any response byte, no handover, and `204`/`205`/`HEAD`/no-body handling. A
  pending or connection-scoped failure (handler throw, response preparation failure, malformed
  body, transport failure) is contained to its connection: it closes with zero bytes when before
  a response, the exact `IO.Error` is reported once to the required `onBodyFailure`, and the route
  keeps serving with result `.ok ()`; a callback error propagates as the route's exact error, and
  startup, accept or close failures surface in the route result. A synchronous or scheduled raw
  throw after handler outcome settlement follows `serveH1SinglePinnedBuffered`'s fail-exchange arbitration: it is
  not dropped or contained and becomes the route's exact `.error` without calling
  `onBodyFailure`. Because there is no route-owned blocking pool, buffered response-source drain
  and preparation run on the accepting owner lane, so a blocking response-body producer occupies
  its accepting carrier. When `onAccepted?` is `some observe`, each accepted connection calls
  public `PinnedConn.acceptedLoopId?` once on its owner lane and passes the result to `observe`;
  `none` performs no observation call and changes no serving semantics. `count?` bounds group
  accepts, `forceHandoff` selects LeanIn's single-acceptor fallback, `announce` reports the bound
  address and listener route once, and `readControls` governs the head and buffered body reads
  with an empty default using the route's own live clock, no per-read deadline and no stop arm.
  The contract `http-server-leanin-h1-pinned-buffered-group-contract` pins its behavior in 178
  PASS assertions across rows R1–R7 with no measured values asserted.

- `serveH1SingleQueuedBuffered` serves buffered HTTP/1 on the single-topology queued route. The
  caller supplies its `CarrierLoop`, an `Executor cap` with at least `n` workers, its own generic
  handler context, `n`, the address, a `BufferedHandler Context` handler, optional `RequestLimits`,
  `count?`, `announce` and `onAccepted?`, the required `onBodyFailure : IO.Error → IO Unit`
  callback, and calls the route on the loop's owning thread inside `Runtime.withCarrierLoop`. On
  the five axes it is single/queued/buffered/h1: topology is `single` with one dedicated acceptor
  on the caller-owned loop, placement is `queued`, handler contract is `buffered` (complete
  request body before dispatch, response body drained before the head declares its size), protocol
  is `h1`, and the count is `n` queued pool workers. The acceptor is dedicated rather than one of
  the `n` pool workers because the caller-owned loop owner must keep driving the loop; running
  handler callbacks on the acceptor thread or parking the loop would stall it. The route binds
  its listener on the caller-owned loop with `Listener.bind`, announces once, runs one accept loop
  on a route-owned single-worker acceptor executor through `Runtime.runOn`, starts `n` pool
  carriers at worker indices `0..n-1` on the caller's executor through
  `Runtime.startCarriersFrom`, assigns each accepted fresh connection round-robin to a pool
  worker `w` in `0..n-1`, rehomes it to that worker's carrier loop before any I/O through
  `Conn.rehome`, and places its body task on that target worker's owner lane through
  `Spawn.spawnOn`; the task publishes the target's home-lane delivery route on the connection,
  installs a direct view when one qualifies, and drives the existing buffered connection machine
  inline; body completion and refusal deliveries target the acceptor executor's worker-0 lane
  through its installed home wake, falling back to its live owner-poll session. Request and
  response semantics reuse `serveH1SinglePinnedBuffered`'s `serveSharedConnectionMachine`/
  `handleConnectionBuffered` machine: refusals (`431` head/trailer, `400` malformed/duplicate
  framing, `413` fixed body over cap, `501` unsupported final coding) close before the handler
  runs, keep-alive reuse, at most one final response, informational `101` refused before any
  response byte as a contained connection error reported once to `onBodyFailure` with the exact
  user error `the response status 101 is informational; this route writes one final response` and
  zero response bytes, no handover, and `204`/`205`/`HEAD`/no-body handling. A per-connection
  failure (handler throw, response preparation failure, malformed body, transport failure) is
  contained to that connection: it closes with zero bytes when before a response, the exact
  `IO.Error` is reported once to the required `onBodyFailure`, and the route keeps serving with
  result `.ok ()`; a failure raised by `onBodyFailure` becomes the route's exact error and stops
  accepting, and startup, accept or close failures surface in the route result. When `onAccepted?`
  is `some observe`, the accepting carrier calls public `Conn.acceptedLoopId?` once on the
  acceptor thread before any rehome and invokes `observe` with that cached value once on its pool
  body worker; `none` performs no observation call and changes no serving semantics. `count?`
  bounds admits, `announce` reports the bound address and listener route once, and `n = 0`, `n`
  greater than the executor's worker count, an absent carrier loop, or a loop owned by another
  thread are rejected with named `IO.userError`s before bind, announce or carrier start. The
  route stops and joins its pool carriers, stops the acceptor executor, drains every admitted
  body, closes its listener once, and returns the stopped `Carriers cap` capability with the
  serving outcome. No `ServerContext` or client pool is exposed: the handler uses the caller's
  generic `Context` and may run on any pool worker, so a blocking handler occupies one pool
  worker rather than the acceptor (`n = 1` is one dedicated acceptor plus one pool worker;
  `n >= 2` distributes accepted connection bodies across the pool workers). Post-terminal raw
  throws are not separately claimed beyond the existing machine behavior. The contract
  `http-server-leanin-h1-single-queued-contract` pins its behavior in 215 PASS assertions across
  rows R1–R7 with no measured values asserted.

- `serveH1SinglePinnedStreaming` serves streaming HTTP/1 on the single-topology pinned route. The
  caller supplies its `CarrierLoop`, an `Executor cap`, its own generic handler context, the
  address, a `PinnedStreamingHandler Context` handler, optional `RequestLimits`, `count?`, `announce` and
  `onAccepted?`, the required `onBodyFailure : IO.Error → IO Unit` callback and optional trailing
  `(readControls : ReadControls := {})`, and calls the route on the loop's owning thread
  inside `Runtime.withCarrierLoop`; it returns
  `IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`. On the five axes it is
  single/pinned/streaming/h1: topology is `single` with one acceptor on the caller-owned loop and
  worker `0` on that same loop and thread (`n = 1`), placement is `pinned`, handler contract is
  `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest` and incremental
  `PinnedBodyReader` cursor plus an optional streamed response body source, and protocol is `h1`.
  The route adopts LeanIn's public `Runtime.servePinned`: the caller loop and executor are checked
  before any bind, the listener is bound and announced on that loop, each accepted connection
  launches non-blockingly as a `PinnedConn` body on worker `0`'s owner lane, and the runtime owns
  typed pre-start refusals (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`), stop-safe drain
  and listener close-once. No carrier group, carriers, queued placement (`Runtime.spawnShared`,
  `Runtime.startCarriersFrom` and `serveGroupCarriers` are not used), `ServerContext` or caller
  client pool is created or exposed; the route starts no loop and stops no executor. Connection,
  request, body, handler, framing and send work stay on the owner lane: request reads use
  `PinnedConn.recvWithPinned` and writes use
  `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`. A bodyless request takes
  the lazy `.empty afterHead` cursor whose next observation is `.end` without allocating a body
  cursor or owner-lane bookkeeping, an exact attested eager fixed response sends its head and body
  in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without opening a
  reader or using the blocking pool, and a generic, mismatched, unknown-length, chunked or
  close-delimited response source runs its `openReader` and `next` pulls on the route-owned width-4 blocking pool. Request
  limits and refusals (`431` head/field count, `400` malformed/duplicate framing, `413` fixed body
  over cap before dispatch, `501` unsupported final coding, and streaming chunked body/trailer
  caps), keep-alive reuse and response policy are `serveH1CarrierGroupPinnedStreaming`'s. A connection-scoped failure is
  contained to its connection: it writes no response byte before commitment, closes the connection
  through `PinnedConn.serve`'s close-on-exit lifetime, reports the exact `IO.Error` once to the
  required `onBodyFailure` on the owner lane, and the route keeps serving with result `.ok ()`; a
  throw from `onBodyFailure` stops accepting and returns `.error (.failed callbackError)`, and a
  throw from `onAccepted?` returns `.error (.failed observeError)`. When an executor stop closes
  an awaited operation in flight, that closed-settlement error is contained and reported once to
  `onBodyFailure`, and the route still returns `.ok ()` after draining when no other error was
  recorded. Blocking-pool shutdown runs once after `Runtime.servePinned` returns or throws and its
  failure is never swallowed; with a successful shutdown the runtime's result returns unchanged.
  `count?` bounds accepts, `announce` reports the bound address and listener route once,
  `onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on
  its owner lane (`none` makes no observation call), and `readControls` governs the head and live
  body reads with an empty default using the route's own live clock, no per-read deadline and no
  stop arm. The contract `http-server-leanin-h1-single-pinned-streaming-contract` pins its
  behavior in 346 PASS assertions across rows R1–R8 with no measured values asserted; R8 covers the streaming-response-sink route owner-lane affinity, typed refusals, containment and stop-drain.

- H1/H2 streaming-response-sink sibling routes. The package has fourteen canonical serving routes plus six streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points (23 named serving entry points), plus two additive unified H1/h2c streaming-sink routes (25 named serving entry points in total): `serveUnifiedCarrierGroupPinnedStreamingSink` and `serveTlsUnifiedCarrierGroupPinnedStreamingSink`; the unified routes are non-canonical and add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts, select h2c by preface sniff or TLS ALPN per connection, pass telemetry through both branches, and offer no HTTP/3 or legacy `Upgrade: h2c`; the six streaming-response-sink sibling entry points are
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink`, `HttpServerLeanin.serveH1SinglePinnedStreamingSink`,
  `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink`, `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink`,
  `HttpServerLeanin.serveH2SinglePinnedStreamingSink` and the separate Unix-domain H1 sibling `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix`; they reuse the five corresponding route-matrix cells (the five IP entries map to the canonical cells and the Unix sibling reuses the single/pinned/streaming/h1 cell over a filesystem Unix socket path) and add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts. They carry the runtime-neutral `Http.Server.StreamingResponseHead` and `Http.Server.ResponseSinkStatus`, opaque `HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`) over `PinnedResponsePlan`, `ResponsePlan`, `PinnedResponsePlanHandler`, `PinnedStreamingRequest`, `PinnedBodyRead` and `PinnedStreamingBodyReader`, and opaque `HttpServerLeanin.H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status` EAsync operations) over `H2ResponsePlan`, `H2ResponsePlanResult` and `H2ResponsePlanHandler`. Streaming plans commit/flush a response head before their producer, provide backpressured ready/write pieces, end/trailers and waitClosed/cancel observation, run H1 on the owner lane with chunked request trailers exposed through `PinnedStreamingRequest.body.next`, and run H2 off-owner through capacity-1 `StreamJob` paths on both dispatch selections with no blocking-pool worker pinned per idle or gated stream; `.finite` plans keep eager/attested/finite fast paths and existing route contracts unchanged. The contract `http-server-leanin-proxy-streaming-sink-contract` pins 1316 PASS assertions across rows PS1–PS10 with no measured values asserted, covering head-flush/no-lookahead/pieces/trailers/cancel/finite parity, N=20 concurrency/no-pool, and bounded backpressure/credit/reset. The test-only consumer fixture `tests/proxy/ProxyStreamingFixtureCheck.lean` and the matched four-cell fixture benchmark under `bench/proxy` with `bench/contracts/proxy-streaming-shape.sh` compose the public streaming-sink and streaming-client primitives directly in application-shaped fixture code; they cover H1 request streaming/limits and the H2 bodyful deterministic finite 502 refusal with a bodyless control, report H2 request-body streaming/duplex as unsupported over the public primitives, ship no library proxy route, policy, or configuration, and the shape contract covers fixture/bench output only with measured values never asserted. The current opt-in H2 bodyful composition adds `serveH2CarrierGroupPinnedStreamingSink`'s trailing `(ownerLaneHandler : Bool := false)` parameter and `H2BodyReader.toBodySource : H2BodyReader → IO Http.BodySource`: `ownerLaneHandler := true` runs a bodyful `.mailbox` handler as a plain `Task.Async` receiver through `connection.spawnWorker` with the firing worker's owner-lane identity while keeping the mailbox channel, cursor, bounded capacity, pending queue, credit reporting and reset/GOAWAY drain unchanged (default `false` keeps the existing compiled receiver behavior); `toBodySource` allocates a fresh single-use source claim in `IO`, exposes a `length := none` off-owner pullable `Http.BodySource` with trailers mapped to `.end` and reset/GOAWAY/error preserved as `.error`, and composes with upstream `Standalone.openStream` kind `.streaming` for incremental request-body forwarding with response head/status/headers pass-through (`.duplex` remains raw piece-level only). The fixture's PX9 rows cover H2-to-H1 and H2-to-H2 live bodyful forwarding, `.streaming` head pass-through with a concurrent open request body, bodyless and default-gap controls, and downstream reset-mid-body scoping, using a dedicated test-only upstream-client executor worker-0 owner lane separate from the single-worker server route executor; PX7 remains the default-dispatch gap/bodyless control.

- Unix-domain H1 streaming-sink sibling and connection admission.
  `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` takes a `path : ByteArray` and serves H1
  response plans over a filesystem Unix-domain socket on the caller-owned carrier loop through
  `LeanIn.Net.Unix.servePinnedListener` with one acceptor (no second accept loop); it shares
  `serveH1SinglePinnedStreamingSink`'s accepted-connection driver, parser, `RequestLimits`,
  keep-alive, `autoContinue`, streaming sink, lifecycle, cancellation and width-4 blocking pool,
  matches its `count?`/stop drain, and matches its pre-start `.nonOwner`/`.unregisteredThread`/
  `.stoppedLane` refusals (binding nothing). `announce` receives the exact bound `ByteArray` path
  and `ListenerRoute`; the path is unlinked/rebindable on cleanup, no IP address or port is
  queried or fabricated, and `ServerTelemetry` carries no address or port fields. At each accepted
  connection's body entry on the owner lane, before any head read, context factory or
  `onAccepted?`, it reads peer credentials once (`credentialReader?` when supplied, otherwise the
  real kernel snapshot) and builds `HttpServerLeanin.Admission.ConnectionFacts` (`path : ByteArray`,
  `peerCredentials : LeanIn.Net.Unix.PeerCredentials`);
  `HttpServerLeanin.Admission.peerCredentialsError` maps `.unsupported` to
  `IO.userError "Unix peer credentials are unsupported on this host"` and `.unavailable cause` to
  `IO.userError s!"Unix peer credentials are unavailable: {cause}"`. Optional trailing
  `connectionContext? : Option (ConnectionFacts → Context → IO Context)` derives an immutable
  per-connection context in `IO` from the static `handlerContext` once per connection (`none` keeps
  the static context unchanged), and the required `onConnectionFailure : IO.Error → IO Unit`
  receives the exact credential or factory error once. A typed credential error or a factory throw
  fails closed: zero response bytes, no head or request parse, no factory, no `onAccepted?`, no
  handler, no `onBodyFailure` and no request or limit lifecycle, with the connection body returning
  normally so siblings keep serving; a throw from `onConnectionFailure` fails the connection body
  and surfaces as the route's `.error (.failed callbackError)` after drain. The route is Linux-only,
  serves a filesystem path only (no abstract namespace), and offers no TLS, HTTP/2 or WebSocket over
  Unix. Its Linux-only contract `http-server-leanin-unix-streaming-sink-contract` is a non-default
  Lake target, not part of the default build or gate, covering rows R1–R11 with 324 assertions
  across rows R1–R11 (real AF_UNIX clients, no wall-clock/elapsed assertion, optional injected
  `credentialReader?` for fail-closed rows).

- Streaming-response-sink failure containment. On the two IP H1 sink routes, per-connection failures
  are contained: a malformed request head is answered with a fixed bounded HTTP/1.1 `400` response
  (no reflected bytes, no body, `Connection: close`) and closes only that connection, truncated,
  timed-out or closed head reads and pre-head handler/plan failures write zero response bytes,
  and post-head streaming producer failures leave the committed head and already-written pieces
  without a terminal chunk while siblings and the accept group keep serving and the route result
  stays `.ok ()`. The single sink route reports each contained error once on the owner lane to its
  required `onBodyFailure`; the group sink route takes only an additive trailing optional
  `onBodyFailure : IO.Error → IO Unit := fun _ => pure ()` invoked once on the owner lane with the
  exact error for each contained per-connection failure (an answered malformed-head `400` is a
  request refusal and invokes neither callback; the default no-op is documented silent
  containment; a callback throw remains group-fatal); listener, bind, startup, accept and
  executor-stop failures remain group-fatal and surface as the route's error. The three H2
  streaming-sink routes were assessed against the same containment matrix and need no source
  change: pre-head handler/plan failures are stream-local `RST_STREAM` plus `onFailure`, post-head
  response-source failures are connection-level `GOAWAY`/`failAll` reported through `onFailure`,
  malformed/read/EOF/stop failures are handled inside the connection runtime, and
  listener/accept/executor failures remain group-fatal. The contracts
  `http-server-leanin-h1-sink-head-containment-contract` (80 PASS assertions across rows HC1–HC4),
  `http-server-leanin-h1-sink-producer-containment-contract` (76 PASS assertions across rows
  PC1–PC4) and `http-server-leanin-h1-sink-failure-notification-contract` (115 PASS assertions
  across rows NF1–NF7) pin these behaviors, and the revised
  `http-server-leanin-proxy-streaming-sink-contract` keeps 1316 PASS assertions across rows
  PS1–PS10 with its PS1/PS2/PS4 group-route pre-head refusal rows asserting contained per-connection
  refusal and route `.ok ()`.

- H1 streaming-sink `Expect: 100-continue` policy. Both IP H1 streaming-response-sink sibling routes
  take an additive trailing optional `autoContinue : Bool := true` (on the group route after the
  trailing `onBodyFailure`; on the single route after `readControls`, with the required
  `onBodyFailure` position unchanged). With the default `true`, a bodyful request whose `Expect`
  field lists the `100-continue` token (comma-split, trimmed, ASCII case-insensitive, the
  `HttpServerLeanin.H1.expectsContinue` rule) receives exactly
  `HttpServerLeanin.H1.continueBytes` on the connection before the handler runs or its body cursor
  is built. With `autoContinue := false`, such a request is answered before any body read, cursor
  allocation or handler invocation with the final `417` refusal (`Content-Length: 0`, one
  `Connection: close`, empty reason phrase), the connection closes, and `onBodyFailure` is not
  invoked (an answered request refusal). Admission runs first and unchanged: framing/malformed
  `400`, unsupported final coding `501`, head/field bounds `431` and fixed body over
  `RequestLimits.maxBodyBytes` `413` are written and closed with no `100`, and an over-limit fixed
  body keeps its existing `413`. A bodyless request (including `Content-Length: 0`), an unknown
  `Expect` token or no `Expect` leaves the route's behavior unchanged with no `100` and no `417`;
  no interim is written after a final response head, and HTTP/2 routes never write an HTTP/1.1
  interim. Before this option the two routes sent no interim for `Expect: 100-continue` and had no
  `417` path: the `417` refusal is the explicit `autoContinue := false` behavior rather than a
  preserved refusal. The contract `http-server-leanin-h1-sink-expect-continue-contract` pins these
  rows EC1–EC10 in 397 PASS assertions with no measured values asserted. The Unix-domain H1 sibling
  shares the same `autoContinue` default (`true`) and `417` refusal through the shared driver.

- Server-side TLS routes. `HttpServerLeanin.Tls` (re-exported by `HttpServerLeanin`) adds the
  public server-side TLS vocabulary and routes: `ServerTlsConfig` (`serverCertFile`,
  `serverKeyFile`, `caFile : Option String := none`, `requireClientCert : Bool := false`,
  `alpn : Array String := #[]`, `alpnPolicy : Tls.Server.AlpnPolicy := .require`,
  `handshakeDeadline? : Option Std.Time.Millisecond.Offset := none`), opaque `ServerTlsContext`
  (`new`, `free` idempotent, `alpn`, `alpnPolicy`, `handshakeDeadline?`, `isReleased`, `config`),
  `ServerTlsFailure` (`.handshake`, `.handshakeDeadline`, `.handshakeCancelled`,
  `.unsupportedAlpn`, `.read`, `.write`, `.transport`, deriving `BEq`/`Repr`) and the four routes
  `serveTlsH1CarrierGroupPinnedStreaming`, `serveTlsH2CarrierGroupPinnedStreaming`,
  `serveTlsH1CarrierGroupPinnedStreamingUpgrade` and `serveTlsCarrierGroupPinned`, each requiring
  `onTlsFailure : ServerTlsFailure → IO Unit`; `HttpServerLeanin.Unified` (also re-exported by
  `HttpServerLeanin`) adds the unified TLS streaming-sink route
  `serveTlsUnifiedCarrierGroupPinnedStreamingSink`, which requires the same `onTlsFailure`. One
  validated shared `Tls.Server.Context` is created
  before bind and each accepted connection constructs its own `Tls.Server.Session` on its owner
  lane; TLS 1.3 only with a TLS 1.2-only peer refused as `.refused .protocolVersion (some 70)`.
  Pre-bind released-context and incompatible-ALPN refusals return `.refused .setup none` with zero
  bind. ALPN is server-preference: the H1 TLS route accepts `["http/1.1"]` or empty under
  `.allowNone`, the H2 TLS route requires exactly `["h2"]` under `.require`, the unified
  listener accepts a non-empty subset of `["h2","http/1.1"]`, dispatching selected `h2` to the
  inline H2 core and selected `http/1.1` (or none under `.allowNone`) to upgrade-capable H1 while
  other selections report `.unsupportedAlpn`, and the unified streaming-sink listener accepts the
  same non-empty subset, dispatching `h2` to the fixed inline H2 streaming-sink core, `http/1.1`
  (or none under `.allowNone`) to the H1 streaming-sink core, and any other selection to
  `.unsupportedAlpn`. H2 over TLS uses fixed `.inline` owner-lane
  dispatch; `.mailbox` is not offered over TLS. Handshake deadlines and caller cancellation report
  `.handshakeDeadline`/`.handshakeCancelled`; optional fail-closed client-certificate verification
  through `caFile`/`requireClientCert` maps missing/untrusted/expired/invalid certificates to typed
  handshake refusals. Every handshake/ALPN/client-cert/read/write/transport failure is
  connection-local, reported once through `onTlsFailure`, and leaves siblings and the listener
  serving; accept/listener/executor-stop failures remain the route's outer error. Normal
  completion sends the TLS write-half shutdown and drains `close_notify`; a peer `close_notify` is
  clean end, transport end without it reports `ServerTlsFailure.read (.refused .truncated _)`, and
  writes after shutdown stay typed. A WSS handover carries the TLS session through
  `UpgradeChannel` with no raw TCP access after handover. These five routes are additive,
  non-canonical wrappers over the existing H1/H2/upgrade and streaming-sink route cells: they add no canonical
  route-table rows, benchmark arms, or changes to the 20/26/17 arm counts, and all existing
  cleartext h1c/h2c/WebSocket routes and external TLS termination remain supported and unchanged.

- Unified H1/h2c streaming-sink routes. `HttpServerLeanin.serveUnifiedCarrierGroupPinnedStreamingSink`
  and `HttpServerLeanin.serveTlsUnifiedCarrierGroupPinnedStreamingSink` are additive non-canonical
  routes that let one listener serve H1 `PinnedResponsePlanHandler` and H2
  `H2ResponsePlanHandler` streaming-sink plans on separate connections. They add no canonical
  route-table rows, benchmark arms, or changes to the 20/26/17 arm counts, no HTTP/3, and no
  legacy HTTP/1.1 `Upgrade: h2c`; the existing separate H1 and H2 sink routes are unchanged.

  ```lean
  def serveUnifiedCarrierGroupPinnedStreamingSink {cap : Nat} {H1Context H2Context : Type}
      (executor : LeanIn.Runtime.Executor cap)
      (h1Context : H1Context) (h2Context : H2Context)
      (p : Nat) (address : Std.Net.SocketAddress)
      (h1Handler : PinnedResponsePlanHandler H1Context)
      (h2Handler : H2ResponsePlanHandler H2Context)
      (onFailure : H2Failure → IO Unit)
      (options : H2Options := {})
      (requestLimits : RequestLimits := {})
      (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
      (count? : Option Nat := none) (forceHandoff : Bool := false)
      (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
        fun _ _ => pure ())
      (onAccepted? : Option (Option Nat → IO Unit) := none)
      (readControls : ReadControls := {})
      (autoContinue : Bool := true)
      (telemetry? : Option ServerTelemetry := none) :
      IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)

  def serveTlsUnifiedCarrierGroupPinnedStreamingSink {cap : Nat}
      {H1Context H2Context : Type}
      (executor : LeanIn.Runtime.Executor cap)
      (h1Context : H1Context) (h2Context : H2Context)
      (p : Nat) (address : Std.Net.SocketAddress)
      (tlsContext : ServerTlsContext)
      (onTlsFailure : ServerTlsFailure → IO Unit)
      (h1Handler : PinnedResponsePlanHandler H1Context)
      (h2Handler : H2ResponsePlanHandler H2Context)
      (onFailure : H2Failure → IO Unit)
      (options : H2InlineOptions := {})
      (requestLimits : RequestLimits := {})
      (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
      (count? : Option Nat := none) (forceHandoff : Bool := false)
      (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
        fun _ _ => pure ())
      (readControls : ReadControls := {})
      (autoContinue : Bool := true)
      (telemetry? : Option ServerTelemetry := none) :
      IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))
  ```

  The cleartext route runs one group listener (`executor`, `p`, `address`, `count?`,
  `forceHandoff`, `announce`), observes `onAccepted?` once per accepted connection before
  protocol selection, and sniffs a buffered prefix byte-by-byte against the exact 24-octet HTTP/2
  client preface `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n`: proper prefixes wait for more bytes, a match
  dispatches the H2 `H2ResponsePlanHandler` with the complete buffered prefix preserved, and a
  mismatch dispatches the H1 `PinnedResponsePlanHandler` with all buffered bytes as its pending
  request head. An empty EOF closes cleanly; unknown or garbage prefixes take the H1 malformed-head
  policy (`400`, connection closed); partial/truncated prefixes, read timeouts/stops and read
  errors are contained connection-locally, reported once through `onBodyFailure`, and accept
  continues. H1 failures route to `onBodyFailure` and H2 failures route to `onFailure`. H1 carries
  `H1Context`/`PinnedResponsePlanHandler`, `RequestLimits`, `autoContinue` (default `true`),
  `onBodyFailure` and trailing `ServerTelemetry`; H2 carries `H2Context`/`H2ResponsePlanHandler`,
  `options : H2Options` (including `dispatch`, `readControls`, `serverTelemetry` and legacy
  `telemetry`/`routeTemplate`/`streamLocal`) and `onFailure`. Route `readControls` applies to sniff
  and H1 reads; `options.readControls` applies to the H2 connection reader.

  The TLS route takes one `ServerTlsContext` and `onTlsFailure : ServerTlsFailure → IO Unit` and
  performs `serveTlsCarrierGroupPinned`'s pre-bind checks (a released context or empty/incompatible
  ALPN returns `.error (.refused .setup none)` with zero bind; compatible ALPN is a non-empty subset
  of `["h2", "http/1.1"]`). By handshake ALPN, `h2` runs the fixed inline H2 streaming-sink core
  with `H2InlineOptions` (`serverSettings`, `readControls`, `inlineResponsePrefetch`,
  `telemetry`/`routeTemplate`/`streamLocal`, `serverTelemetry`; dispatch is fixed `.inline`),
  `http/1.1` or absent ALPN under `.allowNone` runs the H1 streaming-sink core, and any other
  selection reports `ServerTlsFailure.unsupportedAlpn` through `onTlsFailure`. Handshake, ALPN,
  read, write and transport failures are connection-local, reported once through `onTlsFailure`,
  free the session and leave accept serving siblings; normal completion sends TLS write-half
  shutdown/`close_notify` and drains the peer `close_notify`. Both routes carry H1 `ServerTelemetry`
  and H2 `serverTelemetry`/legacy options unchanged, with `RequestLimits`, `autoContinue` (default
  `true`) and `onBodyFailure` for H1 and `options.readControls` for H2 reads; per-connection
  failures are contained while group startup/listener failures remain the route's error.

- WebSocket server component. `HttpServerLeanin.WebSocket` (re-exported by `HttpServerLeanin`) is a
  public reusable WebSocket server component over the H1.1
  `serveH1CarrierGroupPinnedStreamingUpgrade` handover, reusing the shared pure `Http.WebSocket`
  handshake, frame, message/reassembly and send-queue codecs and adding the pure
  `Http.WebSocket.ServerSession` module (no `IO`, `LeanIn`, or `Std.Async` imports).
  `WebSocketConfig` carries `subprotocols` (server preference order), `requireSubprotocol`,
  `bounds` (reassembled message byte and fragment-count bounds), `maxPendingBytes` (1048576),
  `readChunkBytes` (65536), `readControls` (the caller stop arm and relative read deadline for
  `UpgradeChannel.recvWith?` on the channel's route clock, with no route-accessor merge and an
  unchanged `Server.lean`), `clock?` (`none` by default; arms parked-send and close-wait deadline
  timers only when supplied together with `readControls.deadline`), `sendQueue`
  (`maxQueuedMessages` 256, `maxQueuedBytes` 1048576, `maxBatchMessages` 32, `maxBatchBytes`
  1048576, `coalesce` true) and `closeReplyOnPeerClose` (true). `webSocketHandshake` wraps RFC 6455
  `validateServerRequest` with server preference order and optional required subprotocol,
  returning `WebSocketHandshake` (`acceptValue`, `selectedProtocol`) or typed
  `WebSocketHandshakeRefusal` (`.malformed ServerHandshakeError`/`.subprotocolRequired`);
  `webSocketHandshakeResponse` builds the ordered HTTP/1.1 101 head (`Upgrade: websocket`,
  `Connection: Upgrade`, `Sec-WebSocket-Accept`, optional `Sec-WebSocket-Protocol`) as a typed
  error or response, and `webSocketRefusalResponse` builds a deterministic bodyless 400 (no
  fields) or 426 (`Upgrade: websocket`) response. Events are `WebSocketEvent`
  (`.text`/`.binary`/`.ping`/`.pong`/`.close`), failures `WebSocketFailure`/`WebSocketSendFailure`,
  and terminal outcomes `WebSocketOutcome`
  (`.closed`/`.peerClosed`/`.protocolError`/`.limitExceeded`/`.cancelled`/`.deadlineExpired`/
  `.transportFailure`/`.handlerFailure`). Masked client frames are required, unmasked frames,
  reserved bits/opcodes, non-canonical lengths, invalid controls, invalid joined-text UTF-8 and
  invalid close codes/reasons/lengths are refused (close codes 1002/1007/1009/1011 beside normal
  and going-away closes), a peer ping is auto-answered with an identical pong before its event, a
  peer close is echoed once (subject to `closeReplyOnPeerClose`), a local close is committed once,
  accepted writes drain in FIFO order through one serialized writer under bounded queue
  admission, and no application frame is written after close. `WebSocketConnection` is opaque
  (no public constructor, field or eliminator) with `next?`, `sendText`, `sendBinary`, `sendPing`,
  `sendPong`, `close`, `outcome?` and `isClosed?`; `serveWebSocketConnection` is the core returning
  one outcome after cancelling and draining only that connection's reader and writer tasks, so
  only that connection ends and the route keeps serving. `webSocketHandover`,
  `webSocketUpgrade` (`.handover` 101 or `.response` refusal with `onOutcome`/`onRefusal`) and
  `webSocketHandler` are route helpers for `serveH1CarrierGroupPinnedStreamingUpgrade` and
  mixed-path handlers. Existing `serveUpgrade`/upgrade route, WebSocket client, SSE and H2
  behavior is unchanged; the component and its helpers are not a canonical route-matrix row and
  change no route table, count or alias.

- H1 route fast-path behavior. On the pinned H1 streaming, upgrade, dispatch inline/mailbox and
  buffered routes, a response body source is eligible for the eager fixed path only when
  `BodySource.eagerBytes?` returns bytes whose size equals the source's declared `length` and the
  response is fixed-length with a body; the route serves those bytes without calling `openReader`
  or `next`, with the pinned routes sending the encoded head and body in one coalesced
  `PinnedConn.sendAllOnDeliverRoute` batch on the connection's owner lane and the buffered routes
  returning the exact bytes through the shared buffered preparation while keeping
  declared-length validation, drain-before-head and refusal behavior. Generic, mismatched,
  unknown-length and gated sources keep head-first sending and blocking-pool streaming; HEAD and
  no-body responses send the head alone and never open the source. A bodyless request uses the
  private lazy request cursor whose next observation is `.end` with no
  `PinnedBodyCursor` allocation or drain/flag leaves, while a bodyful request keeps the live
  cursor and all body-cap, trailer, overflow and rest-byte behavior. Dispatch inline bookkeeping
  uses fused owner-lane leaves and `OwnerLaneCell` state, while the dispatch mailbox selection
  remains the merged base implementation (request state and route counters under their base
  locks, `PinnedConn.awaitLeaf` result delivery, base mailbox job code and drain loops) deferred
  on `#298`/`#302`/`#316`; it preserves admission, cancellation, teardown, report and FIFO
  semantics and is not claimed lock-free or faster. The public loopback contract
  `http-server-leanin-h1-route-fastpath-contract` pins 1135 assertions including R6 finite streaming-response-sink route parity for fast/generic parity, bodyless/bodyful
  cursor parity, fallback and error controls, and upgrade handover bytes; existing route,
  dispatch, mailbox and HTTP/2 mailbox contracts remain the preservation checks.

- H1P owner-lane adoption on LeanIn `v0.30.0`. The pinned streaming, upgrade ordinary-response,
  pinned buffered group and dispatch inline routes satisfy the approved revision-11 acceptance
  criterion: the owner-lane eager/ready fast path is lock-free (no per-request route/runtime
  mutex, condvar, global registry, stop-table lock or wake-all) for attested eager/fixed
  response sources, already-buffered or parse-pending bodyless requests, and ready owner-lane
  send/receive, with bounded targeted handoff only for gated or off-owner sources. Pinned
  streaming reads via `PinnedConn.recvWithPinned` and sends via
  `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`; the pinned buffered group
  uses a direct owner-lane `Pinned` loop with the owner context bound once per connection; the
  dispatch inline selection fuses owner-lane bookkeeping; the dispatch mailbox selection remains
  the merged base implementation deferred on `#298`/`#302`/`#316`, not claimed lock-free or
  faster. Sequential empty-buffer keep-alive fallback remains documented residual `#319`:
  `std::mutex`/`lean_io_basemutex` lock `5.000/req` group streaming and `8.015/req` single
  streaming (`5.000/req` dispatch inline), `Leaf.watchCancel` observer lock `8.000/req`
  wrapper-inclusive, `pinnedTaken` `2/req`, and dispatch inline `Task.Cancel.new` allocating
  `2.000/req` `Std.Mutex` cells downstream, with one stop-table registration/commit
  (`3.000/req`). Disclosed adverse rows: pipelined group streaming Ir `+6.3%` and alloc
  `+11.5%`, pipelined single streaming Ir `+6.4%` and alloc `+11.6%`, and dispatch inline
  pipelined throughput `-22.9%`; sequential paired throughput ratios are `1.042x` group
  streaming, `1.043x` single streaming, `1.366x` dispatch inline, `1.230x` dispatch mailbox
  (deferred baseline) and `1.962x` pinned buffered, with callgrind sequential Ir
  `-26.9%`/`-27.5%`/`-49.1%`. The pinned
  P2 `ResponseSink`/`StreamJob`/`PinnedResponsePlan` routes are preserved. The public contract
  `http-server-leanin-h1-fastpath-adoption-contract` records 412 assertions (`412 PASS / 0 FAIL`)
  with base `c8f963d` red on its own `pinnedTaken` assertions (final steady deltas `16/16` bound
  `16` for single/group streaming, `16/16` pinned buffered and `16/16` dispatch inline;
  `pinnedBroadcasts` delta `0`); paired parameters are h2load `-n 2000 -c 4`, 3 rounds, warmup
  500, workers=1, and the pipelined external Node client `N=10000`. Evidence, units and limits
  are recorded in `docs/PERFORMANCE.md` under **Recorded H1P owner-lane adoption (LeanIn v0.30.0)**.

- H1Q queued placement and rehome on LeanIn `v0.30.0`. `serveH1CarrierGroupQueuedBuffered` rehomes
  fresh connections through `Conn.rehome` to a chosen target carrier's owner lane round-robin for
  `p > 1` (buffered body and handler inline there with `Conn.setDelivery`; `p = 1` stays on its own
  carrier) with `Io.directViewPlan` returning `none` and direct-slot counts `hits=0 fallbacks=0`
  on the pinned group-listener path; `serveH1SingleQueuedBuffered` assigns accepted connections
  round-robin, rehomes them to the target carrier loop through `Conn.rehome`, and places the body
  through `Spawn.spawnOn`. The H1 shared-group contract records 242 PASS assertions across rows
  R1–R6 and G1 (G1 `queued-carrier-rehome-placement` pins target-lane placement against base
  `14e6109` red `241 PASS / 1 FAIL` and final `242 PASS / 0 FAIL`); the H1 single-queued contract
  records 215 PASS assertions across rows R1–R7. The rows are recorded in `docs/PERFORMANCE.md`
  under **Recorded H1Q queued placement and rehome (LeanIn v0.30.0)**.

- v0.27.0 streaming proxy primitives and WebSocket/client surface. The P2 streaming-response-sink
  routes (`ResponseSink`, `H2ResponseSink`, `PinnedResponsePlan`, `H2ResponsePlan`, capacity-1
  `StreamJob`), P3 client streaming surface, and P4 test-only fixture/benchmark are recorded under
  **Recorded v0.27.0 streaming proxy primitives and fixture (LeanIn v0.30.0)**; the fixture and
  bench ship no library proxy route, policy, or configuration; the H2 downstream request-body
  streaming/duplex composition gap (`#235`) is now covered by the opt-in
  `serveH2CarrierGroupPinnedStreamingSink` `ownerLaneHandler` parameter and
  `H2BodyReader.toBodySource` adapter, while default `.mailbox` dispatch and `.inline` whole-body
  buffering remain unchanged. The W1/W2/W3 WebSocket client surface, eighteen
  standalone contracts, canonical `Http.WebSocket.Session`, and nats-shape fixture/bench (no NATS
  policy or server route) are recorded under **Recorded v0.27.0 WebSocket client surface (LeanIn
  v0.30.0)**. The C1/C2/C3 client work, `ClientRuntimeOverheadEvidence.md` paired rows, and
  remaining LeanIn `#302` asks are recorded under **Recorded v0.27.0 client work (LeanIn
  v0.30.0)**. Current scope rulings and open follow-ups are recorded under **Scope rulings and
  open follow-ups**: mailbox route adoption and speedups remain deferred (`#298` option 2+1 /
  scope ruling, `#302`/`#316`) with existing merged mailbox rows preserved and not claimed
  lock-free or faster; `#319` remains the sequential/non-eager residual; unmatched-thread rows
  are diagnostic-only and matched-thread rows are the only accepted Node/hyper comparison; LeanIn
  `v0.37.0` is the current pin and carries upstream #337 fail-closed Unix peer credentials and
  #338 listener-generic long-lived pinned serve and Unix connection abstraction, on top of
  v0.36.0's #334 `Pinned.local`/`Pinned.withLocal` for
  ambient `Task.Local` in Pinned computations, #327/#328 `Task.Local`/`TraceContext`,
  #329 metered lifecycle counters, #319 bounded owner-wait Stage 0, #332 (IoSource cross-carrier
  wake), #325 `Pinned.spawn` first-step owner-lane placement with the three local spawn-start
  workarounds removed, and the `#315`/`#316` teardown fixes and `#319`/`#298`/`#302` bounded fast
  paths under **Recorded LeanIn v0.37.0 pin adoption and runtime verification**; `#233` adopts #316
  `Submitted` cancel/withdraw/drain in the streaming driver
  while preserving `pinnedClosedMessage` and synchronous `pinnedCallback` bookkeeping, while
  `#234` remains a follow-up item for teardown workaround removal. The
  final v0.27.0 matched-thread reference instance is recorded under **Recorded v0.27.0
  matched-thread reference instance (LeanIn v0.34.0)** in `docs/PERFORMANCE.md` and under
  **Recorded v0.27.0 reference-instance H1 verification (LeanIn v0.34.0)** in
  `bench/scripts/H1-VERIFICATION.md`.

- Pre-existing C9 check timing note: the C9b `(serve)` refusal-end row observes a race-dependent
  `ECONNRESET` on an over-field request head's follow-up on the same socket after a `431 Connection: close` response. It is not on the eager response path and is not masked or
  reclassified: the failure text is the same at base `842846a2` (6 failures in 38 runs) and at
  `d0ae157` (8 failures in 44 runs), with the identical `ECONNRESET` text. Treat that row as a
  known pre-existing timing flake tracked for follow-up by the test maintainer; do not weaken its
  assertion or suppress its output.

- `serveH1CarrierGroupPinnedDispatch` serves through a `DispatchSelection`: `.inline` gives the handler the
  connection's owner lane with fused owner-lane bookkeeping and `serveH1CarrierGroupPinnedStreaming`'s pipeline, refusal, limits, framing, reuse and handler-error
  behavior; `.mailbox` remains the merged base implementation (request state and route counters
  under their base locks, base mailbox job code and drain loops) and buffers the request body on the owner lane, offering the handler
  computation to a `RequestMailbox`'s bounded `Mailbox`, suspending the connection in
  `PinnedConn.awaitLeaf` until the outcome returns, so a full mailbox withholds that connection
  without parking its lane and a failed mailbox handler computation closes only its own connection
  without a response byte, calls the required `onHandlerFailure` callback, and leaves the route
  serving. `DispatchOptions.admission?` bounds the connections currently being served at the
  accept boundary: a connection accepted while the bound is full is closed on its own owner
  without reading a request byte or writing a response byte while the route keeps serving its
  admitted connections, and the bound counts occupancy, released when an admitted connection ends;
  `none` admits every accepted connection. `DispatchRequest.lane?` and `BufferedRequest.lane?`
  carry the serving lane's `PinnedConn.acceptedLoopId?` identity, constant across a keep-alive
  session. `DispatchOptions.teardown` selects the route handler drain policy (`.settle` default,
  `.abort`, or `.cancelAfter` on the caller's clock) and `DispatchOptions.stop?` is an optional
  caller token for route teardown only and is not a connection-read control; the route's trailing
  `readControls` governs its request-head and request-body reads (defaults leave idle keep-alive
  reads uninterrupted). `DispatchRequest.cancel?` and `BufferedRequest.cancel?` carry a
  per-request cooperative token minted per handler dispatch: a running handler observes it with
  `Task.Cancel.isSet` or `Task.Cancel.watch`, the route fires it with `Task.Cancel.cancel`, and a
  running mailbox handler's task is also cancelled with `Task.Task.cancel`. `serveH1CarrierGroupPinnedDispatchWithReport`
  takes the same parameters as `serveH1CarrierGroupPinnedDispatch` and returns the `DispatchReport`; a stopped route
  returns a typed `CloseOutcome`, `HandlerOutcome` classifies each request first-wins as
  `completed`, `handlerFailed`, `cancelledBeforeStart`, `cancelledRunning` or `refused`, and
  `DispatchReport.mailbox?` is `some MailboxCloseReport` (`loopsStopped` and `withheldDrained`)
  for a `.mailbox` selection whose `closeMailboxes` step is clean and `none` for the inline
  selection (step `notNeeded`) or a failed mailbox close (the failed step and outcome carry the
  error). The mailbox pool runs each mailbox on `LeanIn.Runtime.LaneHandoff.Mpsc` with one
  `LeanIn.Runtime.SharedWake` registration per mailbox on executor worker `i % workerCount`: each
  mailbox carries a data ring of the pool's capacity and a control ring of capacity 1, with one
  drain loop per mailbox awaiting owner work and taking one job at a time, and `Mailbox` is
  exposed through an opaque wrapper over a private implementation with no public signature change,
  so no public constructor, field, eliminator or recursor reaches the queues, wake registrations,
  or pool bookkeeping. `Mailbox.new` refuses a zero mailbox count and a zero capacity with the
  named messages; offers rotate from the rotation cursor across the mailboxes and return
  `admitted` when a mailbox takes the job or `withheld` when every mailbox is full, registering
  the job at the back of the withheld FIFO without consuming a mailbox slot; each drain loop runs
  one job to completion and performs a withheld FIFO reoffer from the front until an offer is
  withheld again; per-mailbox and withheld order stay FIFO. The mailbox lifecycle surface is
  additive: `Mailbox.shutdown` refuses later offers with the named `IO.userError`
  `HttpServerLeanin.Dispatch.Mailbox.offer: the mailbox has been shut down`, drains every queued
  and withheld job without dropping any, seals each mailbox queue, waits for every drain loop to
  exit, finishes and destroys the queues, and closes the wake registrations, returning
  `MailboxCloseReport` with the lossless drain/report; concurrent or later shutdown calls return
  the same report. `Mailbox.counts` (`MailboxCounts`) and clock-free `Mailbox.waitFor` observe
  `admitted`, `withheld`, `running` and `completed`; `Mailbox.closeChannels` is the non-waiting
  close for the route's pre-carrier startup-error path, destroying the queues and closing the wake
  registrations without waiting for drain loops. `OfferOutcome` and pre-shutdown `Mailbox.offer`
  behavior are unchanged. The paired measurement kept the `Mpsc` + `SharedWake` shape: the primary
  `h1-carrier-group-pinned-dispatch-mailbox` arm showed no consistent regression (initial `6038.18 to 6087.64 req/s (+0.82%, lower in 2/5 rounds)` and reverted confirmation `6547.75 to 6640.83 req/s (+1.42%, lower in 2/5 rounds)`), while the initial `bench-dispatcher` regression belongs to the outbound
  crossing; `h2-carrier-group-pinned-streaming-4` did not regress in either pair (initial `8825.72 to 9448.67 req/s (+7.06%)` and reverted confirmation `10017.25 to 9961.20 req/s (-0.56%)`). The raw paired
  tables and the decision are in `docs/PERFORMANCE.md` under **Paired workstation run: Dispatch
  mailbox LaneHandoff adoption and outbound mailbox revert (LeanIn v0.22.1)**.

- `TransportLeanin.H2.Outbound` keeps its private `CommandMailbox` on
  `LeanIn.Runtime.LaneHandoff.Mpsc`: a data ring of capacity 64 for commands beside a control
  ring of capacity 1 carrying the outstanding read arm's typed outcome. The session body attaches
  a retained pinned-connection wake registration (`PinnedConn.attachWake`) and hands its strict
  target to the queue (`Mpsc.attachOwner`); `offer` maps `Mpsc.tryOffer`'s
  `.accepted`/`.full`/`.closed` to `.sent`/`.full`/`.closed` with the exact refusal details,
  `takeIntake` drains the control ring and one FIFO command batch and settles its in-flight
  count, and `offerWaiting` runs `Mpsc.offer` on a dedicated body-worker local driver so a body
  worker parks without blocking a carrier. `close` destroys the queue idempotently, refusing
  later offers, waking an armed owner wait, and releasing queued commands. The read arm offers
  its controlled receive's typed outcome into the control ring instead of resolving a per-read
  join cell; the lane waits for owner work through `PinnedConn.awaitLeaf` running
  `Mpsc.awaitOwner` under an unbound context whose push is the connection's foreign-safe owner
  push and which is registered under the connection owner stop. There is no per-drain wake cell
  and no `Runtime.select` read/wake park. The public outbound session surface, command order,
  streamed-body admission and close refusals are unchanged. The earlier `Mpsc` wake-bridge
  attempt at commit `954428d` was measured and reverted at commit
  `599814a6ddb0b9ad2d5a0e7c1682d8b4b66285a5`; the current owner-wake design at commit
  `8d792e64bd8b7317572a7424904734a4f15c26b7` was validated by same-session paired measurement:
  10-round `bench-dispatcher` baseline median 5492.42 to 5613.73 streams/s (+2.21%, arm B higher
  11/20 pass rows), worker0-contention median 597.81 to 703.68 streams/s (+17.71%, arm B higher
  20/20), `h2-carrier-group-pinned-streaming-4` guard 5552.63 to 7116.74 req/s (+28.17%, arm B higher 3/3, no causal
  attribution), and `h1-carrier-group-pinned-dispatch-mailbox` guard 5546.67 to 5673.20 req/s (+2.28%, arm B higher
  3/5, dispatch pool unchanged). Raw paired tables, limits and the re-measure cadence are in
  `docs/PERFORMANCE.md` under **Paired workstation run: outbound CommandMailbox LaneHandoff wake
  path (LeanIn v0.23.0)**. The implementation-agnostic `OutboundMailboxContract` remains green
  on these bytes, and the new `H2OutboundLaneHandoffContract` pins cross-thread open wake while
  the read is parked and owner close wake with a live withheld stream.

- `serveH2CarrierGroupPinnedStreaming` serves h2c HTTP/2 over the same pinned group-carrier entrypoint: the caller supplies
  the executor, its own handler context, the carrier count, the address, an `H2StreamingHandler` and the
  required `onFailure : H2Failure → IO Unit`, with `H2Options.serverSettings`,
  `H2Options.dispatch` (default `.mailbox`), `H2Options.readControls` (default `{}`),
  `H2Options.inlineResponsePrefetch : Bool := false`, `count?`,
  `forceHandoff` and `announce` as the route's controls and no admission bound. Its trailer-aware
  sibling `serveH2CarrierGroupPinnedStreamingTrailers` takes an `H2TrailerStreamingHandler` over
  `H2Response` (`head : Http.Server.Response`, `trailers : Array Http.Header := #[]`); the
  trailer-aware siblings for the inline and caller-owned routes are
  `serveH2CarrierGroupPinnedStreamingInlineTrailers` and `serveH2SinglePinnedStreamingTrailers`.
  One accepted `PinnedConn` owns the protocol on its owner lane: one long-lived compiled machine per
  connection runs the handshake and frame/event loop through the connection route's `route.run`,
  launched once in `serveConnection`. Under `.mailbox`, a compiled reader child spawned on that
  lane awaits `PinnedConn.recvWith?` under the route's clock and read controls and forwards octets
  into the connection's event channel (also the wake path for work completed off the owner lane),
  and the compiled connection machine awaits each coalesced write batch through
  `PinnedConn.sendAsync` (one chunk) or `PinnedConn.sendAllAsync` (several chunks) on the owner
  lane's machine-await, so only the owner writes and every frame keeps its wire order. Under
  `.inline`, a Pinned-native owner-lane connection loop reads directly through
  `PinnedConn.recvOnDeliverRoute` (default no-controls read) or `PinnedConn.recvWithPinned` (caller
  read controls) with the LeanIn v0.30 eager first take and unchanged fallback, and writes each
  coalesced batch through `PinnedConn.send` (one chunk) or `PinnedConn.sendAll` (several chunks)
  from the owner-lane step; the fixed and eager inline paths create no event channel and no reader
  child, and only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc`
  handoff ring and its owner-lane reader child. It answers the 24-octet client
  connection preface and initial SETTINGS with the server's SETTINGS and the SETTINGS
  acknowledgement, reads frames in wire order through the pure `Http.H2.Server` core, and submits
  every frame the core emits through those awaited batches (only the owner writes).
  `H2Options.readControls` shares the `ReadControls` surface and its default empty value
  preserves the existing read behavior.
  `H2Options.dispatch` selects how each request stream's handler computation runs. Under the
  default `.mailbox`, a bodyful request stream's handler work is offered to that stream's own
  bounded mailbox with one receiving computation as an `H2WorkItem` implementing
  `Dispatch.MailboxJob` in `HttpServerLeanin/H2.lean` (leaving `Dispatch.lean` unchanged); the
  owner offers with `trySend` only and never parks on a mailbox, so a stalled worker withholds
  that stream's receive credit instead — no `WINDOW_UPDATE` is written until the handler consumes
  the body bytes, while sibling streams complete. A bodyless request stream (head with
  `END_STREAM`) takes one direct worker task with a constant `.end` body reader and no per-stream
  mailbox channel, work item, pending queue or close drain, spawned at the complete-frame-batch
  flush so a same-batch reset retires it before the handler starts while bodyless handlers stay
  off the owner lane and concurrent across streams. Under `.inline`, no per-stream mailbox
  channel is created, no per-stream worker computation is spawned, and no `H2WorkItem` is offered
  through a channel: the owner buffers the request body on its lane (reporting each buffered
  piece as consumed) and, once the request side is complete — immediately for a bodyless request
  — runs the handler computation on the connection's owner lane, so a later inline stream's
  handler starts only after the previous one returns. After a handler returns a non-fast
  streaming response under `.inline`, its owner-lane response pump opens and pulls the source
  through `BlockingPool.spawnBlockingDirect` continuations returning to the owner lane, so the
  owner keeps processing connection frames and observes a peer `RST_STREAM` or GOAWAY during a
  live response and stops the pump with no further DATA; under `.mailbox` the response body pump
  runs off-owner as a task on the shared executor fed through the connection's event channel. A
  non-attested response body source's `openReader` and every `next` pull run on
  the route's H2 blocking pool at width `serveH2SharedPoolWidth` (16), so more than four
  concurrent long-lived streaming responses progress; H1 routes keep their width-4 pools. Every
  non-head-only trailer-free response on both dispatch selections uses uniform framing: each
  non-empty source piece is emitted immediately as non-final DATA (zero-sized pieces skipped, no
  one-piece lookahead) and completion emits one empty final DATA with `END_STREAM`; prefetch and
  attested responses use the same wire framing while attested keeps zero source opens and one
  action batch. Every route response pump is credit-bounded by
  `Http.H2.Server.maxResponsePendingBytes` (`65536`): it requests pending credit through
  `ServerEvent.responseCreditRequest`, slices each source piece to the granted credit, sends one
  chunk at a time, and awaits a fresh grant on a per-stream capacity-1 credit channel after each
  DATA chunk without pulling while credit is zero; an inline owner-lane pump computes and slices
  directly on the owner lane with no per-stream credit channel; a reset, retirement, GOAWAY or
  connection failure closes the credit channel or stops the owner-lane pump. The pure core exposes
  `State.responsePendingBytes` and `State.responseCredit` and refuses an over-bound
  `.responseChunk` as a typed `.invalidEvent`. The core adds `Event.responseTrailers` and
  `encodeResponseTrailers`, framing trailing headers as a trailing HEADERS/CONTINUATION block
  carrying `END_STREAM` after every buffered body DATA octet drains under flow control; trailers
  validate after the response head and before local close or a final body chunk (pseudo-header
  or connection-specific fields, wrong-order and duplicate blocks are typed `.invalidEvent`
  refusals), a trailer-bearing response skips the attested and prefetch fast paths, a head-only
  response with nonempty trailers is a pre-byte stream-local failure, and reset, GOAWAY or
  connection failure discards pending trailers. An
  eligible strict attested eager response — `BodySource.eagerBytes?` present with declared
  `length` equal to its bytes' size, at most `h2InlineResponseBufferLimit` octets, on a
  non-head-only final response carrying no `Trailer` header field — is delivered from its
  attested bytes regardless of `inlineResponsePrefetch`: on inline routes the owner lane steps
  its head and body as one action batch with no reader open and no blocking-pool hop, and on
  `.mailbox` routes the stream worker hands it to the owner lane as one response batch event
  with no reader open or blocking-pool hop. Inline response delivery for non-attested sources is
  gated by `H2Options.inlineResponsePrefetch : Bool := false`: With the default `false`, every non-attested inline response body source streams through the generic streaming machine: `HEADERS` is written on the owner lane before the source is opened or pulled, an owner-lane response pump pulls the source to its terminal `.end` through `BlockingPool.spawnBlockingDirect` continuations returning to the owner lane and feeds every non-empty piece as non-final DATA plus one empty final DATA with `END_STREAM` under the response pending credit bound, including known-small sources gated at `openReader` or first pull, and the owner observes a peer reset during a live response. With
  `true`, a non-attested response body source with a known exact `source.length` at most `4096`
  and a response carrying no `Trailer` header field (matched ASCII-case-insensitively) is drained
  in one blocking-pool action (open plus the pulls up to the declared length, with no terminal
  `.end` pull for a positive length) and its `HEADERS`/`CONTINUATION` and `DATA` events are
  stepped through the pure core in one action batch so contiguous frames coalesce into one write
  batch where flow control permits; `true` is the caller's attestation that response body sources
  on the route are safe to pre-read (do not block `openReader` or the first `next`). Under peer
  flow-control backpressure, such as a zero or small initial stream send window, an eligible
  opted-in response remains on the bounded fast path: it drains only its declared body of at most
  `4096` octets, buffers that bounded body in the pure core response body, writes `HEADERS`, and
  withholds `DATA` until a peer `WINDOW_UPDATE` supplies send credit, preserving header and body
  order with no loss; core flow control is never bypassed. Source-side gated or backpressured
  sources stay on the streaming machine under the default `inlineResponsePrefetch := false` and
  in ineligible-shape fallback, while `true` remains the caller's attestation that route sources
  are safe to pre-read; no send window is bypassed. Unknown-length/streaming sources, over-limit
  sources, responses carrying a `Trailer` header field, head-only/bodyless responses, and a
  source that overruns its declared length keep the existing streaming delivery machine under
  either option value for non-attested sources; `HEADERS`/`DATA` framing, flow control, failure
  mapping, reset, stop and cancellation behavior are preserved, an overrun first frames the head
  and pieces before its oversized piece in the prefetch batch and then continues the streaming
  pump, and `inlineResponsePrefetch` is ignored under `.mailbox` for non-attested response
  sources, whose generic streaming response machine uses the same credit-bounded uniform framing.
  `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` map
  `H2InlineOptions.inlineResponsePrefetch` into inline delivery; the public route signatures are
  unchanged except for the two additive option fields. The route contract
  `http-server-leanin-h2-inline-fastpath-contract` pins these rows as H2FP1–H2FP23: H2FP1–H2FP7
  cover non-attested opt-in-true fast/fallback parity, entry points, fallback controls, flow
  control, typed failures, reset/stop and bounded buffering; H2FP8–H2FP13 cover attested inline
  wire parity, entry points, fallback gates, flow control, head-only/bodyless and gated-source
  rows; H2FP14–H2FP19 cover attested mailbox wire parity, fallback gates, bodyful requests, flow
  control, head-only/bodyless and reset/failure rows under both mailbox option values; H2FP20
  covers immediate non-final DATA before the next pull and exactly one empty final DATA
  `END_STREAM` under both inline and mailbox routes with a HEAD control; H2FP21–H2FP23 cover the
  v0.30.0 inline owner-lane adoption: H2FP21 pins the synchronous attested fast path and the
  deferred-handler bounded handoff through the named stage fields, H2FP22 pins the gated prefetch
  and default-false generic inline fallbacks including a reset during a gated pull, and H2FP23
  pins the v0.30.0 eager/controlled-read path with a pre-fired read-control stop. Request
  body pieces carry the core's cumulative stream offsets and the body cursor asserts contiguity
  under both selections; under `.mailbox`
  handler computations run as cooperative async work on the executor, while under `.inline` the
  owner lane runs them. A peer `RST_STREAM` drains and closes that stream's mailbox, or retires
  its inline stream with its reset flag set, so no queued work starts and a body cursor reports
  the reset instead of a queued piece. On the five axes `serveH2CarrierGroupPinnedStreaming` is carrier-group/pinned/
  streaming/h2 with `n` workers = `n` carriers = `n` acceptors, one per carrier/worker.
  Optional trailing `onAccepted? : Option (Option Nat → IO Unit) := none` observes accepted
  connections: with `some observe`, each accepted connection calls public
  `PinnedConn.acceptedLoopId?` once on its owner lane and passes the result to `observe` before
  serving; `none` performs no observation call, and observation changes no serving semantics.

- `serveH2CarrierGroupPinnedStreaming`'s failure policy: a handler or response-policy failure before any response byte is
  stream-local — the route writes `RST_STREAM` INTERNAL_ERROR for that stream, writes no response
  bytes for it, retires it with its withheld connection credit returned, and keeps serving its
  other streams. A body-source failure after the response head has started is connection-level,
  not stream-local, and joins a malformed or oversized header block, a flow-control or frame
  refusal, and any other connection-inconsistent event: the route writes a GOAWAY carrying the
  failure's mapped RFC 9113 error code before closing, applies `failAll` so each active stream's
  mailbox is closed and drained (or its inline stream reset and cleared) with its reset flag set,
  closes the event channel, and writes no frame after the GOAWAY. Every failure reaches the required `onFailure` callback:
  `H2Failure.stream streamId detail` for a stream-local failure and for each active stream's
  `failAll` outcome, and one `H2Failure.connection detail` for the connection-level failure. The
  callback fires on every connection end — a transport-closed row plus one row per active stream
  on a normal disconnect — so callers do not treat disconnect noise as faults.

- Inline HTTP/2 connection overhead. Under `.inline` (`serveH2CarrierGroupPinnedStreaming` with `.inline` dispatch,
  `serveH2CarrierGroupPinnedStreamingInline`, and `serveH2SinglePinnedStreaming`), owner-lane synchronous delivery and bookkeeping actions
  (`dispatchHeadIO`, `dispatchBodyIO`, `dispatchTrailersIO`, `publishStreamIO`, inline work
  consumption, and failure bookkeeping) run in step in the compiled connection machine with no
  stop registration, machine crossing or carrier wake. Under `.mailbox` dispatch, a compiled
  reader child spawned on the connection's owner lane awaits `PinnedConn.recvWith?` under the
  route's clock and read controls and forwards octets through the connection's event channel;
  under `.inline`, a Pinned-native owner-lane connection loop reads directly through
  `PinnedConn.recvOnDeliverRoute` (default) or `PinnedConn.recvWithPinned` (caller read controls)
  with the LeanIn v0.30 eager first take and unchanged fallback, and writes through
  `PinnedConn.send`/`sendAll`; inline handlers still run one at a time on the owner lane until
  return, while a non-fast inline streaming response's body pump runs as an owner-lane
  `BlockingPool.spawnBlockingDirect` continuation returning to the owner so the owner observes a
  peer reset during a live response, with no fixed/eager reader child or event channel (only
  off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff ring and
  its reader child).
  The inline request body cursor is lazy: a bodyless `initialEndStream` cursor holds no progress
  ref and reports `.end` directly, while a request with a body owns one cursor-owned progress ref
  whose state is created on first pull; inline consumption advances by a head index without array
  copies, and buffer append/drop avoid copies when the buffer is empty or wholly consumed. The
  diagnostic `H2_STAGE_INSTRUMENT` writes one 23-field `h2-stage` record per sampled request:
  `request`, `connection`, `stream`, `accept`, `read`, `decode`, `stream-open`, `handler-start`,
  `handler-done`, `response-encode`, `write-complete`, `spawns`, `channel`, `outcome-awaits`,
  `locks`, `waits`, `wake-alls`, `owner-stops`, `targeted-wakes`, `ring`, `sync-handlers`,
  `deferred-handlers`. The `spawns` and `channel` fields are structural crossing counts: an
  attested eager or head-only inline request sample reports `spawns=0` and `channel=0`, and a
  non-attested inline streaming response keeps `spawns=0` and `channel=0` through its owner-lane
  pump, with `outcome-awaits`/`ring`/`targeted-wakes` reporting blocking-pool continuations and
  handoff wakes where they occur; `locks`, `waits` and `wake-alls` count H2 route-level
  lock/condition-variable/wake-all operations instrumented by the route (not LeanIn-internal
  runtime work, which is measured externally) and report zero on the eager inline path;
  `owner-stops` counts connection owner-lane stop/handoff registrations made by route deferred
  handoffs, `targeted-wakes` counts owner-lane targeted handoff completions, `ring` counts
  entries placed through the connection's bounded targeted handoff queue and blocking-completion
  handoffs, and `sync-handlers`/`deferred-handlers` count inline handlers completing on their
  first synchronous step or suspending into the bounded owner-lane handoff. A `.mailbox` bodyless
  request sample records `spawns=1` and `channel=1` when its response is an eligible attested
  eager source, `spawns=4` and `channel=5` for a non-attested streaming response, `spawns=0` and
  `channel=0` when reset retires it before its worker starts, `spawns=1` and `channel=0` for a
  reset after handler start or an active-stream `failAll` row, `spawns=1` and `channel=1` for a
  bodyless handler failure, and a bodyful mailbox control records `spawns>=1` and `channel>=1`.
  The non-attested response path still runs response body sources on the route's H2 blocking pool
  at width `serveH2SharedPoolWidth` (16) (one blocking-pool action for an eligible opted-in
  `inlineResponsePrefetch := true` response, per-pull streaming otherwise), while an eligible
  strict attested eager response is delivered from its attested bytes without a reader open or
  blocking-pool hop. The inline path adopts LeanIn v0.30.0's eager owner-lane read
  (`recvOnDeliverRoute` default, `recvWithPinned` with caller controls), `PinnedConn.state` sticky
  snapshot, and direct owner-lane sends; `readEvent` is not used for the default read because its
  fallback delegates to `recvAsync`'s mutex/condvar arbiter, and the inline bounded handoff ring
  remains `LaneHandoff.Mpsc` rather than the single-producer `StreamJob`, while P2 keeps its
  per-stream capacity-1 `StreamJob` sink queue. The approved inline owner-lane acceptance scope is
  the eager/ready fast path: attested eager/fixed response sources, already-buffered or bodyless
  requests, and ready owner-lane send/receive carry no per-request route/runtime mutex, condvar,
  global registry/stop-table lock, or wake-all, with bounded owner-targeted handoff only for
  gated/off-owner work. Sequential empty-buffer receive fallback remains a documented residual
  (#319): stop-registration/commit basemutex ~5/req, global `Leaf.watchCancel` observer locks
  (3/req, 8 wrapper-inclusive), `pinnedTaken` 2/req, and downstream inline `Task.Cancel.new`
  token-mint allocations (2 `Std.Mutex` allocs/req, downstream); H2 non-eager `pthread_mutex` and
  `CarrierLoop.notePoll` costs remain (`pthread_mutex_lock` increment 0.381/req;
  `CarrierLoop.notePoll` increment 0.127/req, floor 3). Adverse rows are disclosed: inline
  allocator calls/req 1138.93→1195.36 and dispatch-inline
  1151.93→1195.05 (with Ir/req 196,155.1→141,093.3 and 198,503.8→141,050.6). Mailbox route
  adoption and speedups remain deferred (#302/#298/#316) and are not claimed lock-free. No strict
  lock-free sequential-empty-buffer, zero-allocation, or speedup claim is made.
  The awaited handler computation, blocking-pool response action and controlled
  `PinnedConn.recvWithPinned` reads remain pinned route awaits with LeanIn `v0.30.0` stop
  registration and carrier wake. Paired workstation measurement at LeanIn
  `v0.26.1` under `MemoryMax=6G`, `MemorySwapMax=0`, and `CPUQuota=400%` (`nproc=4`) recorded
  median `h2-carrier-group-pinned-streaming-inline-n` req/s changes of +40.36% (n=1), +81.52% (n=2), +139.72% (n=4), and
  +89.93% (n=8), with n=8 still CPU-bound near the 4-core cap (4 connections on 4 carriers,
  server CPU near 3.9 cores); callgrind total Ir fell 24.16% (`h2-carrier-group-pinned-streaming-inline`) and 24.30%
  (`h2-carrier-group-pinned-streaming-dispatch-inline`), and inline stage `spawns` fell from 1 to 0. Values are recorded, never
  asserted; raw rows, construction, limits, and cadence are in `docs/PERFORMANCE.md` under
  **Recorded workstation development-loop HTTP/2 inline connection overhead measurement (LeanIn
  v0.26.1)**, and the focused structural contract pins inline `spawns=0`/`channel=0` against the
  mailbox `h2-carrier-group-pinned-streaming` control with no timing or throughput assertion.

- Inline HTTP/2 response fast path. Across `serveH2CarrierGroupPinnedStreaming` with `.inline` dispatch, `serveH2CarrierGroupPinnedStreamingInline`, and
  `serveH2SinglePinnedStreaming`, the additive `H2Options.inlineResponsePrefetch : Bool := false` and
  `H2InlineOptions.inlineResponsePrefetch : Bool := false` options opt non-attested inline response
  delivery into the bounded buffered inline response fast path, and the public
  `HttpServerLeanin.h2InlineResponseBufferLimit` (`4096`) bounds it. An eligible strict attested
  eager response — `BodySource.eagerBytes?` present with declared `length` equal to its bytes'
  size, at most `4096` octets, no `Trailer` header field, on a non-head-only final response — is
  delivered from its attested bytes regardless of `inlineResponsePrefetch`: on inline routes the
  owner lane steps its head and body as one action batch with no reader open and no blocking-pool
  hop, and on `.mailbox` routes the stream worker hands it to the owner lane as one response batch
  event with no reader open or blocking-pool hop. With the default `false`, every non-attested
  inline response body source streams through the generic streaming machine: `HEADERS` is
  written on the owner lane before the source is opened or pulled, an owner-lane pump pulls the
  source to its terminal `.end` through `BlockingPool.spawnBlockingDirect` continuations returning
  to the owner lane and feeds non-final DATA per non-empty piece plus one empty final DATA with
  `END_STREAM` under the response pending credit bound, including known-small sources gated at
  `openReader` or first pull. With `true`, a non-attested
  response body source with a known exact `source.length` at most `4096` and a response carrying
  no `Trailer` header field (matched ASCII-case-insensitively) is drained in one blocking-pool
  action (open plus the pulls up to the declared length, with no terminal `.end` pull for a
  positive length) and its `HEADERS`/`CONTINUATION` and `DATA` events are stepped through the pure
  core in one action batch so contiguous frames coalesce into one write batch where flow control
  permits; `true` is the caller's attestation that response body sources on the route are safe to
  pre-read (do not block `openReader` or the first `next`). Under peer flow-control backpressure,
  such as a zero or small initial stream send window, an eligible response remains on its bounded
  fast path: it handles only its declared body of at most `4096` octets, buffers that bounded body
  in the pure core response body, writes `HEADERS`, and withholds `DATA` until a peer
  `WINDOW_UPDATE` supplies send credit, preserving header and body order with no loss; core flow
  control is never bypassed. Source-side gated or backpressured sources stay on the streaming
  machine under the default `inlineResponsePrefetch := false` and in ineligible-shape fallback,
  while `true` remains the caller's attestation that route sources are safe to pre-read; no send
  window is bypassed. Head-only and bodyless responses send the head with `END_STREAM` and never
  open their source. Unknown-length/streaming sources, over-limit sources, responses carrying a
  `Trailer` header field, and a source that overruns its declared length keep the existing
  streaming delivery machine under either option value for non-attested sources; `HEADERS`/`DATA`
  framing, flow control, failure mapping, reset, stop and cancellation behavior are preserved,
  and `inlineResponsePrefetch` is ignored under `.mailbox` for non-attested response sources,
  whose generic streaming response machine uses the same credit-bounded uniform framing and
  off-owner mailbox pump path. A bodyless `.mailbox` request (head with
  `END_STREAM`) takes one direct worker task with a constant `.end` body reader and no per-stream
  mailbox channel, work item, pending queue or close drain, spawned at the complete-frame-batch
  flush so a same-batch reset retires it before the handler starts while bodyless handlers stay
  concurrent across streams; bodyful `.mailbox` requests keep the per-stream mailbox.
  `serveH2CarrierGroupPinnedStreamingInline` and
  `serveH2SinglePinnedStreaming` map `H2InlineOptions.inlineResponsePrefetch` into inline delivery; the public
  route signatures are unchanged except for the two additive option fields. The route contract
  `http-server-leanin-h2-inline-fastpath-contract` pins these rows as H2FP1–H2FP23: H2FP1–H2FP7
  cover non-attested opt-in-true fast/fallback parity, entry points, fallback controls, flow
  control, typed failures, reset/stop and bounded buffering; H2FP8–H2FP13 cover attested inline
  wire parity, entry points, fallback gates, flow control, head-only/bodyless and gated-source
  rows; H2FP14–H2FP19 cover attested mailbox wire parity, fallback gates, bodyful requests, flow
  control, head-only/bodyless and reset/failure rows under both mailbox option values; H2FP20
  covers immediate non-final DATA before the next pull and exactly one empty final DATA
  `END_STREAM` under both inline and mailbox routes with a HEAD control; H2FP21 pins the
  synchronous attested inline fast path and deferred-handler bounded owner-lane handoff stage
  fields, H2FP22 pins the gated prefetch, default-false generic and reset-during-pull inline
  fallbacks, and H2FP23 pins the v0.30.0 eager/controlled-read inline path and pre-fired
  read-control stop.

- `serveH2CarrierGroupPinnedStreamingInline` serves h2c HTTP/2 as the inline serving shape on the same connection core:
  the caller supplies the executor, its own handler context, the carrier count `p`, the address,
  an `H2StreamingHandler` and the required `onFailure`, with the same `count?`, `forceHandoff` and
  `announce` startup controls as `serveH2CarrierGroupPinnedStreaming` and `H2InlineOptions` carrying the advertised
  `serverSettings`, `readControls` (default `{}`), and `inlineResponsePrefetch : Bool := false`.
  The group accepts on `p` carriers
  and each accepted connection is a `PinnedConn` whose connection body is owned by the accepting
  carrier's loop; dispatch is fixed `.inline` because `H2InlineOptions` has no `dispatch` field,
  so no per-stream mailbox channel, worker computation or channel work item is created, each
  stream's request body is buffered on the connection's owner lane, and the handler computation
  runs on that owner lane with the next inline stream's handler starting only after the previous
  one returns, serializing handler execution per connection. The Pinned-native owner-lane
  connection loop, writer, body cursors, failure policy, non-attested blocking-pool response
  sources, stage instrument and startup controls are `serveH2CarrierGroupPinnedStreaming`'s
  unchanged, with the owner-lane loop reading through `PinnedConn.recvOnDeliverRoute` or
  `PinnedConn.recvWithPinned` and writing through `PinnedConn.send`/`sendAll` directly on the
  owner lane and non-fast streaming response pumps running as owner-lane
  `BlockingPool.spawnBlockingDirect` continuations returning to the owner so the owner observes a
  peer reset during a live response; no fixed/eager inline path creates a reader child or event
  channel, and only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc`
  handoff ring and its reader child; the trailer-aware sibling
  `serveH2CarrierGroupPinnedStreamingInlineTrailers` takes an `H2TrailerStreamingHandler` over
  `H2Response`. An
  eligible strict attested eager response is delivered from its attested bytes on the owner lane
  regardless of `inlineResponsePrefetch`, and `serveH2CarrierGroupPinnedStreamingInline` maps
  `H2InlineOptions.inlineResponsePrefetch` into inline delivery for non-attested sources: with
  the default `false`, every non-attested inline response body source streams through the
  generic streaming machine (`HEADERS` written before opening or pulling, owner-lane pump feeding
  non-final DATA per non-empty piece plus one empty final DATA `END_STREAM` through
  `BlockingPool.spawnBlockingDirect` continuations returning to the owner under the response
  pending credit bound); with `true`, the shared inline response fast path
  applies to `serveH2CarrierGroupPinnedStreamingInline` for an eligible non-attested known-length non-`Trailer` response body at most
  `h2InlineResponseBufferLimit` octets while other responses keep streaming, and `true` is the
  caller's attestation that response body sources on the route are safe to pre-read; the public
  route signatures are unchanged except for the two additive option fields. `serveH2CarrierGroupPinnedStreaming` keeps its
  existing behavior when `onAccepted?` is `none` (its optional trailing observer).
  `serveH2CarrierGroupPinnedStreamingInline` is the route the `h2-carrier-group-pinned-streaming-inline-n` arms drive (`bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n` for `n` in `{1,2,4,8}`): carrier-group/pinned/streaming/h2 with `n`
  workers = `n` carriers = `n` acceptors, one per carrier/worker. Optional trailing
  `onAccepted? : Option (Option Nat → IO Unit) := none` observes accepted connections through
  `PinnedConn.acceptedLoopId?` on each connection's owner lane, with `none` performing no
  observation call.

- Caller-owned HTTP/2 route. `serveH2SinglePinnedStreaming` serves h2c HTTP/2 on the caller's own `CarrierLoop`
  through LeanIn `v0.30.0`'s public `Runtime.servePinned`. The caller supplies the loop, executor,
  its own handler context, the address, an `H2StreamingHandler` and the required `onFailure`, with
  `H2InlineOptions` (`serverSettings`, `readControls`, `inlineResponsePrefetch : Bool := false`;
  fixed `.inline` dispatch), optional `count?` and `announce`, and the route returns
  `IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`
  unchanged. `Runtime.servePinned` performs the caller-owned accept with
  `count?`/announce/close-once rollback and stop-safe drain, launches each accepted
  `PinnedConn → Pinned Unit` body non-blockingly on the accepting worker's owner lane with pinned
  delivery installed, and returns typed `PinnedServeRefusal` (`.nonOwner`, `.unregisteredThread`,
  `.stoppedLane`) and `PinnedServeFailure` (`.refused`, `.failed`). The trailer-aware sibling
  `serveH2SinglePinnedStreamingTrailers` takes an `H2TrailerStreamingHandler` over `H2Response`.
  The connection core is
  `serveH2CarrierGroupPinnedStreaming`'s unchanged with fixed `.inline`; the Pinned-native
  owner-lane connection loop reads through `PinnedConn.recvOnDeliverRoute` or
  `PinnedConn.recvWithPinned` and writes through `PinnedConn.send`/`sendAll`, non-fast inline
  streaming response pumps run as owner-lane `BlockingPool.spawnBlockingDirect` continuations
  returning to the owner so the owner observes a peer reset during a live response, every
  non-head-only trailer-free response uses uniform non-final DATA plus one empty final DATA
  `END_STREAM` framing, and every streaming pump is credit-bounded by
  `Http.H2.Server.maxResponsePendingBytes`; an eligible strict attested eager response is
  delivered from its attested bytes on the owner lane regardless of the option, and it maps
  `H2InlineOptions.inlineResponsePrefetch` into inline delivery for non-attested sources: with
  the default `false`, every non-attested inline response body source streams through the
  generic streaming machine (`HEADERS` written before opening or pulling, owner-lane pump feeding
  non-final DATA per non-empty piece plus one empty final DATA `END_STREAM` under the response
  pending credit bound); with `true`, it shares
  the bounded inline response fast path
  (`h2InlineResponseBufferLimit`, 4096) for eligible non-attested known-length non-`Trailer`
  response bodies while other responses keep streaming, and `true` is the caller's attestation
  that response body sources on the route are safe to pre-read; the public route signature is
  unchanged except for the additive option fields. The route owns a width-`serveH2SharedPoolWidth`
  (16) response-source blocking pool and shuts it down with `shutdownAndWait` after the runtime
  call returns or throws (waiting
  for every worker and unbounded if a response-source job never returns), and it reads the
  diagnostic `H2_STAGE_INSTRUMENT` as `serveH2CarrierGroupPinnedStreaming` does. On executor stop, registered pinned awaits
  close with `LeanIn.Runtime.pinnedClosedMessage`; an admitted parked body keeps the route in
  flight until its terminal, after which the route returns
  `.error (.failed (.userError LeanIn.Runtime.pinnedClosedMessage))` with no response written and
  an empty `onFailure` register. Executor stop is not `.ok ()`, a response or a clean-close
  callback. Stream-local `onFailure` rows are pinned for the unchanged connection core by
  `http-server-leanin-h2-shared-serve-contract` and `http-server-leanin-h2-failure-contract`, and
  the inline HTTP/2 response fast-path rows by `http-server-leanin-h2-inline-fastpath-contract`; the
  caller-owned serve contract pins the connection callback rows and the empty register under
  executor stop, while blocking-pool shutdown and the stage-instrument dump are inherited
  implementation and diagnostic behavior rather than contract-row assertions.
  `serveH2CarrierGroupPinnedStreamingInline` remains the package's group-carrier inline route.
  `Runtime.serveShared` still publishes its delivery route before the body runs (the direct-view
  branch installs it before the handler; the fallback `Conn.serveBody` publishes it in its first
  step), and `Conn.servePinned` still refuses an already-served connection through its one-shot
  `Conn.setDelivery` with the already-served message, so the runtime-prerequisite row of
  `http-server-leanin-h2-shared-serve-contract` remains valid.
  `Runtime.servePinnedJoin` remains public fixed-count batch join only, does not own or close the
  listener, and has no unbounded/stop or per-connection failure containment mode. On the five
  axes `serveH2SinglePinnedStreaming` is single/pinned/streaming/h2: one caller-owned `CarrierLoop` with 1
  acceptor on the caller loop and worker 0. It is not a scaling arm of the focused harness and
  takes no `onAccepted?` parameter.

- The loop, executor, context, and client pool stay inside the `withCarrierLoop` continuation
  that `serveH1SinglePinnedBuffered`, `StdHandler` and `Compat` use; `StdHandler` and `Compat` also take the
  listener the caller binds there. `ServerContext.create` builds the one pool over exactly that
  loop and executor, so a context cannot pair a loop with a pool built for a different one. A
  `serveH1SinglePinnedBuffered` handler makes outbound HTTP calls through `context.pool` on the serving loop,
  because every pool operation is submitted with `Runtime.runOn` against that loop. That nested
  `Runtime.runOn` keeps LeanIn's shared root placement, so no caller-thread affinity is promised
  for the continuation a pool operation resumes on. A `serveH1SinglePinnedBuffered` handler opens no nested
  `Runtime.withCarrierLoop`, and no pool is shared across loops. The pinned `serveH1CarrierGroupPinnedStreaming`,
  `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedBuffered`, `serveH1CarrierGroupPinnedDispatch`, `serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline` and
  `serveH2SinglePinnedStreaming` routes and the caller-owned `serveH1SingleQueuedBuffered` and
  `serveH1SinglePinnedStreaming` routes take the
  caller's own handler context rather than `ServerContext`, so no owner-pinned client pool is
  exposed to a pinned handler.

- HTTP telemetry seam decisions. `Http.Telemetry` is the core observer-agnostic seam: every
  `Observer` callback is inert by default, `Http.Session.Config.telemetry` defaults to `{}`, and the
  session reads no clock, leaving `ClientLifecycle.durationMs` `none`; `RouteTemplate` carries only
  application-supplied template text and no raw request path exists in the seam. Callback order is
  `onClientStart`, preparation hooks, payload increments, attempt/retry/redirect observations and
  the terminal `onClientComplete`; the core `Http.Session` propagates hook exceptions unchanged.
  The LeanIn client hooks are not caught or typed: a throwing hook can stall the carrier run rather
  than return a typed error, so client hooks are expected not to throw (no typed-error return
  guarantee). The LeanIn client
  exposes `Config.telemetry`/`Standalone.Config.telemetry` (not part of `PoolKey` or
  `EndpointConfig`; pre-start refusals emit no callbacks; the protocol hint is the fixed selected
  protocol or the cached adaptive selection, and `none` before an adaptive HTTPS handshake selects
  one). `Http.Session.CallOptions` carries additive per-call `requestId? : Option Nat := none`,
  `parent : Option Http.Telemetry.TraceContext := none` and
  `destinationRole : Option Http.Telemetry.DestinationRole := none`;
  `Http.Session.nextRequestId` allocates a process-wide monotone nonzero token (`none` and
  `some 0` allocate a fresh token, a supplied nonzero token is honored), and the existing
  `runIO`/`runIOWithBodyLimit` bridges stay unchanged beside
  `runIOWithCallOptions`/`runIOWithBodyLimitAndCallOptions`. `TransportLeanin.Client.CallOptions`
  carries per-call `parent` and `destinationRole` as a trailing defaulted argument on
  `Client`/`Standalone` `run`/`runOn`/`openStream`/`openStreamOn`; each call resolves its parent
  inside the request's `Task.Async` entry through `captureParent`/`parentOfLocal` (typed
  `Task.Local.traceContext` preferred over legacy `trace`), with precedence explicit
  `CallOptions.parent`, then ambient local, then `none`; the stable nonzero token, resolved parent
  and `destinationRole` are carried on every client start, hop, attempt, attempt observation and
  terminal lifecycle record, including retry/redirect hops, non-retaining streams and cross-worker
  `*On` handle operations. The H1 server exposes `ServerTelemetry` as a trailing `telemetry?` on
  the H1 routes, `DispatchOptions.telemetry?`, and
  `StdHandler.Config.telemetry?`/`Compat.Config.telemetry?`: `none` is inert with no clock read,
  hook, byte bookkeeping or `withLocal`; active lifecycles key start/completion by per-route
  monotonic `requestId`, complete first-wins, report decoded payload bytes only and `durationMs`
  from the injected `nowMs`, use `routeTemplate` once per parsed head, report parse refusals with
  no method/template, and install `localContext` through
  `Pinned.withLocal`/`Task.Async.withLocal` (the `StdHandler`/`Compat` VM handlers have no
  `Task.Local` channel). The HTTP/2 routes expose `H2Options`/`H2InlineOptions`
  `telemetry`/`routeTemplate`/`streamLocal` plus the additive
  `serverTelemetry : Option H2ServerTelemetry := none` start/complete seam.
  `H2ServerTelemetry` carries inert-by-default `onStart : H2ServerStart → IO Unit`,
  `onComplete : H2ServerComplete → IO Unit` and
  `localContext : H2ServerStart → IO (Option LeanIn.Task.Local)`; `H2ServerStart` carries
  `streamId`, `parseRefusal`, `method?`, `routeTemplate?` and decoded regular `headers` (received
  name/value pairs, no pseudo-headers, raw path or query); `H2ServerComplete` carries `start` and
  `lifecycle`. `routeTemplate` resolves once per parsed head before `onStart`, and neither start
  nor lifecycle carries a raw path. When `serverTelemetry = some config`, it is authoritative over
  legacy `telemetry.onServerComplete` and `streamLocal`, which are never called and produce no
  double callbacks or locals; when `none`, the legacy completion-only seam is unchanged (one
  `onServerComplete` per stream with parsed method, application template, outcome, application
  payload bytes and measured duration, never a raw path). With `some config`, `onStart` runs once
  per new stream before dispatch; `localContext` runs once per non-refusal stream after `onStart`
  and installs its local through `Pinned.withLocal` on inline handler execution and
  `Task.Async.withLocal` on mailbox worker dispatch and off-owner streaming/sink response
  producers; exactly one `onComplete` runs per started stream, first-wins across normal completion,
  reset, GOAWAY, connection failure and teardown. A parse refusal naming a known nonzero stream
  with no registered telemetry entry emits a start with `parseRefusal := true` and empty
  `method?`/`routeTemplate?`/`headers`, skips
  `localContext`, and completes immediately with `.failure .parse`, zero bytes and a present
  duration; connection-level failures with no identifiable stream emit no lifecycle. Hook failures
  propagate: a throwing `onStart` fails the connection path with no entry or completion, a
  post-start `localContext` or handler failure completes once with a failure outcome, and a
  throwing `onComplete` propagates after the completion claim was removed with no second completion.
  `packages/http-otel` is an optional package pinned to `leanin-otel-api` `v0.4.0`
  (`ab218332e098a0f46114dfd5bcd783a08ae2922d`) and LeanIn `v0.37.0`; its H1 adapter does
  recording-only span/metric/log work (no adapter clock or non-recording fallback), status codes
  of 400 and above map to decimal `errorType?` text, raw paths/URLs/headers/adapter details and
  real host/port/path/query suppressed by a role never enter attributes; the client adapter keys
  active entries strictly by nonzero `requestId` (token-0 callers keep the legacy fallback with the
  documented same-method+same-URL same-TID overlap limit), maps `ClientStart.parent` with absent
  root, and maps `destinationRole` to only bounded `serverAddress := some role.text` with no
  scheme, host, port or path/query (default real-destination mapping unchanged when role is
  `none`); the H2 `ServerH2StartAdapter` wires `onStart`/`localContext`/`onComplete` into
  `H2ServerTelemetry` and records spans, active-request gauge, body histograms, span-derived
  duration/logs and parse-refusal start/end pairing with zero work for
  disabled/unsampled/non-recording starts and no adapter clock, while the legacy completion-only
  `ServerH2Adapter` remains metrics/parse-refusal only (no spans, active gauge or generic logs;
  `requestDuration` direct from `lifecycle.durationMs`). The unified cleartext/TLS streaming-sink
  routes pass H1 `ServerTelemetry` and H2 `H2Options`/`H2InlineOptions.serverTelemetry` (with
  legacy options) through unchanged on both branches. The `no-telemetry` executable imports only
  non-`Otel` HTTP modules and its compiler closure contains zero `Otel` modules and constants. See
  `docs/TELEMETRY.md`.

## Checks

Run every command through the flake from the repository root.

- Wire codecs:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/wire/Check.lean
  ```

- HTTP telemetry seam and optional OpenTelemetry adapter checks. The core seam check
  (`tests/telemetry/Check.lean`) drives the public session entries and `Http.Telemetry` values over
  in-memory transports, stream handles and observers (no socket, clock, randomness or external
  service), after building the library, and prints one `PASS`/`FAIL` line per assertion. The
  client telemetry contract (`transport-leanin-client-telemetry-contract`, 18 rows: `CT1`-`CT8`
  plus ten `CP-S1` rows `CP-S1-ambient-typed`, `CP-S1-ambient-legacy-trace`,
  `CP-S1-root-fallback`, `CP-S1-ambient-placement`, `CP-S1-explicit-parent`,
  `CP-S1-token-carry`, `CP-S1-concurrent-streams`, `CP-S1-role-carry`,
  `CP-S1-nonretain-token`, `CP-S1-nonretain-role`) drives the public `TransportLeanin.Client`
  `Standalone`/`Client` configurations against check-owned in-process loopback HTTP/1.1 and h2c
  peers, covering ambient/explicit parenting, stable lifecycle tokens, destination roles and
  non-retaining streams. The server telemetry contract
  (`http-server-leanin-telemetry-contract`, rows `SH1-NORMAL` through `SH1-INERT`) drives public
  pinned HTTP/1 routes with `ServerTelemetry` active and inert over loopback. The HTTP/2 server
  telemetry contract (`http-server-leanin-h2-telemetry-contract`, legacy `H2T1`-`H2T9` plus
  start-seam `H2S1`-`H2S10`) drives public group/inline/single HTTP/2 routes plus the trailer and
  sink route families with check-owned observers, route-template resolvers, stream-local
  factories and a raw loopback h2c peer under an outer timeout, covering authoritative
  `serverTelemetry` precedence, parse refusals and stream-free connection failures, exactly-once
  completion across reset/GOAWAY/teardown, decoded headers without raw paths, local context on
  inline/mailbox/off-owner producers and hook-failure propagation. The unified streaming-sink
  route contract (`http-server-leanin-unified-sink-contract`, rows `U1`-`U12` including `U11-E`)
  drives the public cleartext and TLS unified H1/h2c streaming-sink routes through their options,
  callbacks and wire bytes; it compiles the tracked `check/contracts/server-tls-h2-peer.c` peer
  into a temporary directory, passes `--peer <path>`, prints one `PASS`/`FAIL` line per assertion
  and exits nonzero on failure under an outer timeout. The focused adapter contract
  (`http-otel-focused-contract`, row families `F1`-`F3`, `F5`-`F7` including the `CP-S2` Session
  rows) exercises propagation, route validation, typed v0.4.0 observer mapping, client/Session,
  H1/H2 adapters and composition over in-memory values and recording `Otel` handles. The client
  parenting contract (`http-otel-client-parenting-contract`, 4 rows `CP-S2-*`) covers parent
  mapping, token-keyed injection/completion with token-0 fallback, destination-role redaction and
  unsampled no-work. The HTTP/2 start adapter contract (`http-otel-server-h2-start-contract`,
  `SH2S1`-`SH2S8`, timeout 60s) covers start/complete/local semantics, parse refusals, concurrent
  out-of-order stream pairing and the unchanged completion-only legacy path. The no-telemetry
  closure contract (`http-otel-no-telemetry-closure-contract`, 20 assertions across `N1`) audits
  the compiler closure, package-local source and exact manifest dependency set of the
  `no-telemetry` target with positive/negative detector controls and equivalent-exposure searches.
  The nested loopback integration contract (`http-otel-integration-contract`, `I1`-`I5` including
  `I5.A`-`I5.C`) drives public client/server telemetry configurations, H1 `ServerTelemetry` glue,
  H2 telemetry options, client ambient/explicit parenting and destination-role redaction, and
  application composition over loopback HTTP/1.1 and h2c peers. All commands run from the
  repository root:

  ```bash
  nix develop "path:$PWD" -c lake build
  nix develop "path:$PWD" -c lake env lean --run tests/telemetry/Check.lean
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-client-telemetry-contract &&
    lake exe transport-leanin-client-telemetry-contract'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-telemetry-contract &&
    lake exe http-server-leanin-telemetry-contract'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-h2-telemetry-contract &&
    timeout --kill-after=1s 60s lake exe http-server-leanin-h2-telemetry-contract'
  nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unified-sink-contract && tmp=$(mktemp -d "${TMPDIR:-/tmp}/unified-sink-peer.XXXXXX") && cc -O2 -Wall -Wextra -o "$tmp/server-tls-h2-peer" check/contracts/server-tls-h2-peer.c -lssl -lcrypto && timeout --kill-after=1s 150s lake exe http-server-leanin-unified-sink-contract --peer "$tmp/server-tls-h2-peer"; status=$?; if [ -n "${tmp:-}" ]; then rm -rf "$tmp"; fi; exit $status'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-otel &&
    lake build http-otel-focused-contract &&
    lake exe http-otel-focused-contract'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-otel &&
    lake build http-otel-client-parenting-contract &&
    lake exe http-otel-client-parenting-contract'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-otel &&
    lake build http-otel-server-h2-start-contract &&
    timeout --kill-after=1s 60s lake exe http-otel-server-h2-start-contract'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-otel &&
    lake build no-telemetry &&
    lake build http-otel-no-telemetry-closure-contract &&
    lake exe http-otel-no-telemetry-closure-contract'
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-otel/check/contracts &&
    lake build http-otel-integration-contract &&
    lake exe http-otel-integration-contract'
  ```

- Pure HTTP/3 core contracts (`tests/h3/`). Each check is ordinary non-`module` Lean, drives
  public `Http.H3` entries over in-memory values only (no socket, clock, peer or public
  network), prints one `PASS`/`FAIL` line per assertion, and exits nonzero on a mismatch:

  - `H3F1` frame/settings/varint/field codec: `tests/h3/FrameContract.lean`
  - `H3P1` import closure, declaration purity and reserved `.http3` preference:
    `tests/h3/ImportClosureCheck.lean`
  - `H3Q1` QPACK static/literal codec: `tests/h3/QpackContract.lean`
  - `H3Q2` QPACK dynamic inserts, blocked streams and decoder-stream instructions:
    `tests/h3/QpackDynamicContract.lean`
  - `H3N1`/`H3N2` pure connection engine, cancellation, deadline and GOAWAY:
    `tests/h3/ConnectionContract.lean`

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/FrameContract.lean
  nix develop "path:$PWD" -c lake env lean --run tests/h3/ImportClosureCheck.lean
  nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackContract.lean
  nix develop "path:$PWD" -c lake env lean --run tests/h3/QpackDynamicContract.lean
  nix develop "path:$PWD" -c lake env lean --run tests/h3/ConnectionContract.lean
  ```

- `transport-quic` offline provisioning and loopback client contracts. The standalone package
  `packages/transport-quic` pins `leanin-quic` at
  `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (release tag `v0.2.0`, package subdirectory
  `packages/quic-driver`) and
  declares a direct top-level `leanin` `v0.37.0`
  (`2e26b6a4ba14334a3b6ccef70828019dda986a52`) workaround (overriding the upstream driver's
  inherited `leanin` `v0.34.1` at `8fd028ee28d00368e40c2fcfad1c31258f4ef099`) so the inherited
  `leanin-core` path entry resolves inside the materialized checkout without editing upstream; its
  inherited pins are `sc_tls` `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`) and
  `sc-crypto-ffi`
  `v0.2.0` (`8541e02454cc9202f4bc681607d2ef726efc6662`). `H3PKG1` is the offline provisioning
  contract: a fresh temporary copy excluding `.git` and `.lake` builds offline from the four
  tracked fixture bundles under `packages/transport-quic/tests/fixtures/` using bare
  repositories, `url.file://` git URL rewrites, `GIT_ALLOW_PROTOCOL=file`, and no `lake update`;
  it verifies the honest pins, materialized revisions and unchanged manifest. `H3T1`, `H3R1`
  and `H3S1`-`H3S5` run through the package check executable against a check-owned minimal
  HTTP/3 server peer over `QuicDriver.Server` on loopback UDP with runtime-generated OpenSSL
  credentials (test-only, never exported from `TransportQuic`) and deterministic gates/harness
  clock: loopback ALPN `h3`, CA/mTLS and typed ALPN/certificate/config refusals; basic
  request/response with whole and incremental bodies, trailers and `Http.Request` mapping;
  concurrent streams with server dynamic QPACK inserts and blocked field sections; per-stream
  cancel/deadline/reset/STOP_SENDING; bounded backpressure and constrained upload; GOAWAY,
  close/drain, idle timeout and connection close; and `H3S5` congestion-refusal retry on an
  unpaced incremental upload (sc-http-lean `#254`), where `.engine .invalidState` write refusal
  is retryable without closing the connection while oversized-chunk and peer `STOP_SENDING`
  refusals stay typed. No independent HTTP/3 peer is available in the dev shell; an ALPN
  mismatch hangs upstream under `QuicDriver` DRV8 and the adapter refuses an offer omitting `h3`
  locally. The HTTP/3 end-to-end client benchmark lives in `packages/transport-quic/bench/`
  (native executable `transport-quic-bench` with `TransportQuicBenchSupport`) and runs from the
  repository root through `bench/scripts/run-h3-client-bench.sh` against a benchmark-owned
  loopback peer on `127.0.0.1` with runtime-generated CA/server/client mTLS credentials, one
  owner lane, separate client and peer processes, and QPACK static-table/literal-only. Its
  scenarios (`handshake`, `small-request`, `concurrent` c1/c4/c16/c32, `large-body`,
  `paused-backpressure`, `upload-flow-control`, `cancel-deadline-reset`, `reuse-idle`) and
  honest limits (no independent HTTP/3 peer, upstream `leanin-quic#22` quadratic stream receive
  with the 16 MiB arm supported but not recorded and paused 4 MiB roughly 80 s, peer write
  pacing/retry with bounded indexed datagram handling, `#254` congestion-refusal retry) are
  recorded in `docs/PERFORMANCE.md` under **Recorded workstation development-loop HTTP/3
  end-to-end client benchmark (leanin-quic c0e1c747, provisional)**, and the final rows at
  leanin-quic `1dedd4dd` (`v0.2.0`) are recorded under **Recorded workstation development-loop
  HTTP/3 end-to-end client benchmark (leanin-quic 1dedd4dd, final)**; measured values are
  recorded and never asserted.

  ```bash
  nix develop "path:$PWD" -c bash packages/transport-quic/tests/contract-package.sh
  nix develop "path:$PWD" -c bash packages/transport-quic/tests/check.sh
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-quic && lake exe transport-quic-check --group H3T1'
  nix develop "path:$PWD" -c bash bench/scripts/run-h3-client-bench.sh --help
  ```

- Server request heads and response heads in the shared core (the LeanIn adapter's route checks
  are separate):

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/server/Check.lean
  ```

- Exchange engine:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/engine/Check.lean
  ```

- Retry, redirect, and reuse decisions:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/policy/Check.lean
  ```

- Pure client core (canonical origin and destination configuration, request builder, header
  merge and cross-origin credential stripping, defaults/profile and destination-bound signer).
  The check exercises pure values through the public `Http.Client` entry points, opens no socket,
  reads no clock, starts no peer, and prints one `PASS` line per assertion, exiting nonzero on a
  mismatch:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/client/ClientCoreContract.lean
  ```

- Request signer and session request signing (pure `Http.Client.Signer` surface and `Http.Session`
  per-attempt/per-hop signing over an injected in-memory transport and scripted fixtures). The
  check opens no socket, reads no clock, starts no peer, prints one `PASS` line per assertion,
  and exits nonzero on a mismatch:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/client/SignerContract.lean
  ```

- Pure streaming vocabulary and HTTP/2 early-head observation (`Http.Session.StreamKind.streaming`,
  `StreamEvent.head`/`.data`/`.trailers`/`.end`, defaulted `Response.trailers`, and
  `Http.H2.Multiplexer.Observation.responseHead`/`stepObserved` over in-memory values and HPACK
  frames). The check opens no socket, reads no clock, starts no peer, prints one `PASS` line per
  assertion, and exits nonzero on a mismatch:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/client/StreamContract.lean
  ```

- Streaming proxy consumer fixture (`tests/proxy/ProxyStreamingFixtureCheck.lean`). Builds the
  `tests/proxy` package and drives application-shaped pass-through fixture code over check-owned
  loopback HTTP/1.1 and h2c downstream/upstream cells against scripted origin peers with in-process
  gates and the injected harness clock; it covers delayed-token head/no-lookahead ordering,
  headers/status/trailers, more than four concurrent streams, bounded backpressure and credit,
  cancel/abort, upstream reset/timeout/GOAWAY mapping (the `.h2` reset expectation matches typed
  `TransportLeanin.Client.Error.streamProtocol (.reset 8)`), H1 request streaming/`RequestLimits`, the
  H2 bodyful deterministic finite 502 refusal with a bodyless control (PX7 default-dispatch control),
  connection reuse/drain, and PX9 opt-in live H2 request-body forwarding and `.streaming` head
  pass-through rows with bodyless, default-gap and reset-scoping controls and a dedicated test-only
  upstream-client executor lane, with no wall-clock sleep or elapsed-time assertion. Each assertion
  prints `PASS` or `FAIL` and the
  executable exits nonzero on any failure:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd tests/proxy && lake build proxy-streaming-fixture-check && timeout --kill-after=1s 180s lake exe proxy-streaming-fixture-check'
  ```

- UTC date and time formatting:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/time/Check.lean
  ```

- WebSocket upgrade handshake:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/websocket/HandshakeCheck.lean
  ```

- WebSocket server frame codec:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/websocket/FrameCheck.lean
  ```

- WebSocket server contracts (one command; each file takes the same form):

  ```bash
  for f in ServerFrameDecodeContract ServerFrameEncodeContract ServerCloseInfoContract \
           ServerHandshakeAcceptContract ServerHandshakeKeyLengthContract \
           ServerHandshakeProtocolContract ServerHandshakeRequestValidationContract \
           ServerHandshakeSingletonContract ServerHandshakeStrictKeyContract; do
    nix develop "path:$PWD" -c lake env lean --run "tests/websocket/$f.lean" || exit 1
  done
  ```

- Session driver over the caller's effect:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/session/Check.lean
  ```

- Conformance suite (one invocation, one row per case, nonzero on a failed assertion):

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'
  ```

- Suite trace contracts. Each target builds and runs from `tests/suite` on its own: the pure
  `http-tracepair-contract` checks the pairing oracle, its non-triviality witness and axiom
  cleanliness and starts no peer; `http-racetrace-contract`, `http-sendtrace-contract` and
  `http-pooltrace-contract` start the tracked suite fixture peer; `http-wstrace-contract` uses
  its scripted carrier; `http-spawnshelltrace-contract` pairs Exchange gated send admission and
  head arrival, source refusal, caller-stop before the body with its late stop resolution, and
  caller-stop during an in-flight sending step over the tracked suite fixture peer and a
  check-owned loopback listener; `http-pumptrace-contract` pairs public `serveH2CarrierGroupPinnedStreaming` lookahead-gated
  pull, reset-during-pull, source-failure and head-only response-delivery crossings over
  loopback; and `http-servershell-trace-contract` pairs contained `serveH1SinglePinnedBuffered` failure with
  continued service, a `serveH1SinglePinnedBuffered` callback error as the route error, a cancelled running
  mailbox handler and a contained mailbox handler failure over loopback.
  Each per-seam contract pairs its live crossings with frozen base-execution reference traces;
  `http-h1trace-contract` and `http-h2trace-contract` also bind loopback sockets. The nine
  per-seam contracts (`http-racetrace-contract`, `http-sendtrace-contract`,
  `http-pooltrace-contract`, `http-wstrace-contract`, `http-h1trace-contract`,
  `http-h2trace-contract`, `http-spawnshelltrace-contract`, `http-pumptrace-contract`,
  `http-servershell-trace-contract`) accept `--emit-trace` to print their live traces;
  `http-tracepair-contract` takes no flag.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd tests/suite &&
    for t in http-tracepair-contract http-racetrace-contract http-sendtrace-contract \
             http-pooltrace-contract http-wstrace-contract http-h1trace-contract \
             http-h2trace-contract http-spawnshelltrace-contract http-pumptrace-contract \
             http-servershell-trace-contract; do
      lake build "$t" &&
      lake exe "$t" || exit 1
    done'
  ```

- `http-server-leanin` server routes. The build, the C3–C12 route checks, the C2 pinned-upgrade
  contract, the W2 upgrade contract, the WebSocket server component contract, the SSE/WebSocket
  interleaving contract, the H1
  machine-seam contract, the H1 compatibility fast-path contract, the H1 shared fast-path
  contract, the H1 shared-loop check, the H1 shared-group contract, the H1 pinned-buffered group
  contract, the H1 single-queued contract, the H1 single-pinned streaming contract, the H1
  fast-path adoption contract, the H1 route fast-path contract, the proxy streaming-sink contract,
  the H1 sink head containment, producer containment and failure notification contracts, the HTTP/2
  inline fast-path, shared-serve and caller-owned serve contracts, and the import-closure check
  run from the package directory (the Linux-only `http-server-leanin-unix-streaming-sink-contract`
  is a separate non-default target and is not in this default build and check block);
  each route check binds
  `127.0.0.1` and
  drives the route with a check-owned TCP client, while the import-closure check binds nothing and
  resolves every package library and check module with `Lean.importModules`. No external network,
  peer process, or fixture file is involved. `lake` may fetch the pinned LeanIn and `sc_tls`
  dependencies on first use, so the build is not necessarily offline. The Unix-domain contract
  drives real AF_UNIX clients on a check-owned temporary filesystem socket path instead, with no
  external network or peer process.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build &&
    for n in 3 4 5 6 7 8 9 10 11; do
      lake build "http-server-leanin-c$n-check" &&
      lake exe "http-server-leanin-c$n-check" || exit 1
    done &&
    lake build http-server-leanin-c2-pinned-upgrade-contract &&
    lake exe http-server-leanin-c2-pinned-upgrade-contract &&
    for n in w2-upgrade-contract sse-websocket-interleaving-contract; do
      lake build "http-server-leanin-$n" &&
      lake exe "http-server-leanin-$n" || exit 1
    done &&
    lake build http-server-leanin-h1-compat-fastpath-contract &&
    lake exe http-server-leanin-h1-compat-fastpath-contract &&
    lake build http-server-leanin-h1-shared-fastpath-contract &&
    lake exe http-server-leanin-h1-shared-fastpath-contract &&
    lake build http-server-leanin-h1-shared-loop-contract &&
    lake exe http-server-leanin-h1-shared-loop-contract &&
    lake build http-server-leanin-h1-shared-group-contract &&
    lake exe http-server-leanin-h1-shared-group-contract &&
    lake build http-server-leanin-h1-pinned-buffered-group-contract &&
    lake exe http-server-leanin-h1-pinned-buffered-group-contract &&
    lake build http-server-leanin-h1-single-queued-contract &&
    lake exe http-server-leanin-h1-single-queued-contract &&
    lake build http-server-leanin-h1-single-pinned-streaming-contract &&
    lake exe http-server-leanin-h1-single-pinned-streaming-contract &&
    lake build http-server-leanin-h1-fastpath-adoption-contract &&
    lake exe http-server-leanin-h1-fastpath-adoption-contract &&
    lake build http-server-leanin-h1-route-fastpath-contract &&
    lake exe http-server-leanin-h1-route-fastpath-contract &&
    lake build http-server-leanin-proxy-streaming-sink-contract &&
    lake exe http-server-leanin-proxy-streaming-sink-contract &&
    lake build http-server-leanin-h1-sink-head-containment-contract &&
    lake exe http-server-leanin-h1-sink-head-containment-contract &&
    lake build http-server-leanin-h1-sink-producer-containment-contract &&
    lake exe http-server-leanin-h1-sink-producer-containment-contract &&
    lake build http-server-leanin-h1-sink-failure-notification-contract &&
    lake exe http-server-leanin-h1-sink-failure-notification-contract &&
    lake build http-server-leanin-h1-sink-expect-continue-contract &&
    lake exe http-server-leanin-h1-sink-expect-continue-contract &&
    lake build http-server-leanin-h1-machine-contract &&
    lake exe http-server-leanin-h1-machine-contract &&
    lake build http-server-leanin-h2-inline-fastpath-contract &&
    lake build http-server-leanin-h2-shared-serve-contract &&
    lake build http-server-leanin-h2-caller-owned-serve-contract &&
    lake build http-server-leanin-h2-pinned-raw-op-contract &&
    lake build http-server-leanin-c12-check &&
    lake build http-server-leanin-websocket-server-contract &&
    lake exe http-server-leanin-websocket-server-contract &&
    lake build http-server-leanin-import-closure-check &&
    lake exe http-server-leanin-import-closure-check'
  ```

  `c3` covers the pinned `serveH1CarrierGroupPinnedStreaming` route over the group carriers, `c4` the caller-owned
  `serveH1SinglePinnedBuffered` route over its address, `count?` bound, and `announce` callback on a caller-owned
  loop, `c5` the same-loop handler call through the context's pool, `c6` live request and response bodies, `c7` keep-alive
  and explicit close, `c8` malformed request framing, `c9` the request limits, `c10` the
  `StdHandler` route, `c11` the buffered `Compat` route, and `c12` the event stream. The C2
  pinned-upgrade contract covers the pinned `serveH1CarrierGroupPinnedStreamingUpgrade` handover; the W2 contract covers its
  refusal paths, bare-101 behavior, and the alternate-route exclusion pins naming
  `serveH1CarrierGroupPinnedDispatch`; the WebSocket server component contract covers the pure WS2
  handshake acceptance, refusal mapping and deterministic refusal-response rows, the pure WS12
  `Http.WebSocket.ServerSession` rows, and the WS1/WS3–WS11 loopback component and handler rows on
  `serveH1CarrierGroupPinnedStreamingUpgrade` (its WS2 and WS12 rows bind no listener and its WS1
  and WS3–WS11 rows bind loopback through check-owned clients); and the SSE/WebSocket interleaving
  contract covers the direct-handover rows (WSI1) and the component-backed `/ws/component` row
  (WSI2). The H1 machine-seam contract pins the scheduled `recvTimed` route branches under a
  non-swept harness clock over check-owned loopback sockets and the buffered route's IO-exception
  capture with a scripted throwing response body source. The H1 compatibility fast-path contract
  drives the public `HttpServerLeanin.H1.serveConn` route over check-owned loopback with the live
  swept clock, pinning keep-alive and message/close rules, request-body framing and limits, the
  header field-line bound, automatic and application `Expect: 100-continue`, streamed request and
  response bodies and status/body policy, refusals and handler failure mapping, public
  reader/writer operation errors and writer status, raw response-head interpolation, and repeated
  bodyless keep-alive responses with a body-bearing control. The H1 shared fast-path contract
  drives the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route over check-owned loopback, pinning the
  bodyless request reader with a body-bearing control, exact-length multi-piece and unknown-length
  response bodies, bodyless and `HEAD` responses, `Content-Length` mismatch refusal before any
  response byte, and the connection-reuse policy with `Connection: close`. The H1 shared-loop
  check drives the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route over check-owned loopback, pinning
  multi-request keep-alive reuse across bodyless, fixed-length and chunked requests with an
  explicit `Connection: close` response and follow-up, the head, framing, fixed-body and
  chunked-trailer refusal paths with a same-run valid control, per-connection failure containment
  and a throwing `onBodyFailure` callback, handler entry on the caller's worker-0 lane, the
  informational-status refusal with zero response bytes beside a normal response parsing as exactly
  one complete framed response, and the late raw-failure paths
  (a pending raw item throw contained to its connection with a same-run control, and a synchronous
  or scheduled raw throw after settlement becoming the route's exact error without calling
  `onBodyFailure`). The H1 shared-group contract drives the public
  `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` route over check-owned loopback: with `p = 2` carriers one
  loopback announce and both carriers accept on that single port, buffered keep-alive exchanges
  with refusals, informational refusal and same-run controls, per-connection containment through
  `onBodyFailure` with callback-error propagation, accepted-connection observation through
  `onAccepted?`, and the `p = 1` one-worker = one-carrier = one-acceptor instance; it prints one
  `PASS`/`FAIL` line per assertion (242 PASS across rows R1–R6 and G1, with G1
  `queued-carrier-rehome-placement` pinning target-lane placement and `hits=0 fallbacks=0`
  direct-slot counts) and asserts no measured values.
  The H1 pinned-buffered group contract drives the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` route over check-owned loopback for
  carrier-group/pinned/buffered/h1: with `p = 2` carriers one announce on IPv4 loopback and both
  carriers on distinct threads with worker-loop observations `[0,1]`; buffered keep-alive
  exchanges (bodyless, fixed, chunked-with-trailer, second bodyless and close) bound to scripted
  responses and a same-run 101/200 control; handler entry thread ids constant across sequential
  requests and members of the carrier thread ids with accepted loop id equal to handler entry
  thread id; per-connection containment through `onBodyFailure` with the exact error once and
  zero bytes, callback-error propagation with the handler error registered once, accepted
  observation through `onAccepted?` with a `none` control, the `p = 1` one-worker = one-carrier =
  one-acceptor instance, and late raw-failure arbitration for a pending contained throw and a
  synchronous or scheduled post-settlement route error without `onBodyFailure`; it prints one
  `PASS`/`FAIL` line per assertion (178 PASS across rows R1–R7) and asserts no measured values.
  The H1 single-queued contract drives the public
  `HttpServerLeanin.serveH1SingleQueuedBuffered` route over check-owned loopback for
  single/queued/buffered/h1: with `n = 2` pool workers the announce is once on IPv4 loopback and
  the returned carriers are two distinct pool threads with worker-loop observations `[0,1]`;
  accepted loop ids equal the caller loop owner thread id and never a pool carrier thread id,
  while handler entry thread ids are pool carrier thread ids and never the caller thread id; each
  accepted fresh connection is rehomed to its assigned pool worker's carrier loop before any I/O
  and its body task is placed through `Spawn.spawnOn`; two connections whose handlers enter a
  mutex barrier distribute across two distinct pool worker thread ids while one handler blocks
  synchronously; buffered keep-alive exchanges (bodyless, fixed, chunked-with-trailer, second
  bodyless and close) bound to scripted responses and a same-run 101/200 control; refusal paths
  and `RequestLimits` with a same-run valid control; per-connection containment through
  `onBodyFailure` with the exact error once and zero bytes, callback-error propagation with the
  handler error registered once; the `n = 1` one-acceptor plus one-pool-worker control; `count?`
  admission, `onAccepted?` some-vs-none observation, exact validation user errors for `n = 0` and
  excessive `n`, and idempotent stop/join; it prints one `PASS`/`FAIL` line per assertion (215
  PASS across rows R1–R7) and asserts no measured values.
  The H1 single-pinned streaming contract drives the public
  `HttpServerLeanin.serveH1SinglePinnedStreaming` route over check-owned loopback for
  single/pinned/streaming/h1: a `count? := some 2` route announces IPv4 loopback once, the route
  call thread equals the caller loop owner thread, every accepted connection observes the owner
  thread id through `onAccepted?` and every handler entry runs on that owner lane; an incremental
  request body is observed before the tail is sent; a gated unknown-length response source delivers
  its head and first piece while a second connection completes; keep-alive exchanges, refusal
  paths, `RequestLimits` and an informational `101` refusal bound to a same-run control; per-connection
  containment through `onBodyFailure` with the exact error once and zero bytes, a thrown
  `onBodyFailure` returning `.error (.failed callbackError)`, a thrown `onAccepted?` returning
  `.error (.failed observeError)`; `count?` admission, `onAccepted?` some-vs-none observation, and
  pre-fired `readControls.stop?` and expired `readControls.readDeadline?` failures each beside a
  default-control route; typed `.refused .stoppedLane`, `.nonOwner` and `.unregisteredThread`
  outcomes beside a valid serve control; and stop-drain leaving the route in flight until a gated
  response source releases, containing the closed-settlement error once and returning `.ok ()`;
  it prints one `PASS`/`FAIL` line per assertion (346 PASS across rows R1–R8) and asserts no
  measured values; R8 covers the streaming-response-sink route owner-lane affinity, typed refusals, containment and stop-drain.
  The H1 route fast-path contract drives the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`,
  `HttpServerLeanin.serveH1SinglePinnedStreaming`,
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade`,
  `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` (inline and mailbox), and the buffered
  `HttpServerLeanin.serveH1SinglePinnedBuffered`,
  `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered`,
  `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered`, and
  `HttpServerLeanin.serveH1SingleQueuedBuffered` routes over check-owned loopback: exact attested
  eager fixed responses serve with zero source opens and match same-run generic `onePieceReader`
  controls in raw wire and parsed status, headers and body; bodyless and bodyful request-cursor
  parity, keep-alive and pipelined rest bytes, throwing eager sources, moved-attestation fallback,
  declared-length mismatches, generic error containment and gated fallback controls, and upgrade
  handover continuation bytes are pinned across rows R1–R6 (including R4-e, R5-f, R5-g and R6 finite streaming-response-sink route parity); it
  prints 1135 PASS assertions for the route fast-path contract and one `PASS`/`FAIL` line per assertion, exiting nonzero on failure.
  The `http-server-leanin-proxy-streaming-sink-contract` drives the five IP H1/H2 streaming-response-sink sibling routes over check-owned loopback, covering H1/H2 head-flush/no-lookahead/pieces/trailers/cancel/finite parity, N=20 concurrency/no-pool, and bounded backpressure/credit/reset across both dispatch selections; it prints 1316 PASS assertions across rows PS1–PS10 and asserts no measured values.
  The revised `http-server-leanin-proxy-streaming-sink-contract` keeps 1316 PASS assertions across
  rows PS1–PS10 and now asserts the PS1/PS2/PS4 group-route pre-head refusals are contained per
  connection, leaving the group route at `.ok ()` while preserving the same wire outcomes.
  The H1 sink head-containment contract drives the public
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and
  `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes over check-owned loopback: malformed
  bare-LF and long malformed request lines answered with the fixed 55-octet bounded `400` response
  (no reflected bytes, `Content-Length: 0`, `Connection: close`) beside a same-run valid sibling
  200 with route `.ok ()` and no callback invoked for an answered `400`; a truncated head plus
  write-half close, a HarnessClock head-read timeout and a full close during head read each close
  with zero response bytes, serve a sibling 200, keep both routes at `.ok ()` and report the exact
  error once to the single route's required `onBodyFailure`; it prints 80 PASS across rows HC1–HC4
  and asserts no measured values.
  The H1 sink producer-containment contract drives both IP H1 sink routes over check-owned loopback:
  a pre-head handler throw, an informational `101` plan refusal with no producer run, a post-head
  streaming producer failure that writes one piece then throws (client sees the committed 200
  chunked head plus only one chunk frame and no terminal chunk, with a live sibling completing
  200), and group-fatal `p = 0`/`p = 2` startup controls beside a bundled valid `p = 1` contained
  failure; both routes stay `.ok ()` and the single route reports the exact error once; it prints
  76 PASS across rows PC1–PC4 and asserts no measured values.
  The H1 sink failure-notification contract drives the group sink route's additive trailing
  optional `onBodyFailure : IO.Error → IO Unit := fun _ => pure ()` over rows NF1–NF7: a supplied
  callback receives the exact error once on the owner lane for head, handler and plan failures and
  for a post-head producer failure with a live sibling; an answered malformed `400` invokes no
  callback; the default no-op is silent containment; a throwing callback remains group-fatal with
  the exact callback error and one registered contained error, beside a same-run valid control; it
  prints 115 PASS across rows NF1–NF7 and asserts no measured values.
  The H1 sink expect-continue contract drives both IP H1 sink routes over check-owned loopback with
  the additive trailing `autoContinue : Bool := true` option: a client that sends only a bodyful
  `Expect: 100-continue` head receives the exact `HttpServerLeanin.H1.continueBytes` interim
  before sending its body and then the exact final 200 (EC1); head and body in one write reads
  the exact interim first and the same final response as a no-Expect control (EC2); no-Expect
  controls read zero interim bytes (EC3); `autoContinue := false` answers with the exact 55-octet
  `417` refusal (`Content-Length: 0`, one `Connection: close`, empty reason phrase, zero interim
  bytes, zero handler invocations and zero `onBodyFailure` reports) beside an enabled control
  (EC4); an over-limit fixed body keeps the exact 55-octet `413` refusal with zero interim bytes
  beside an in-limit expecting control (EC5); unknown and bodyless `Expect` get no interim while a
  mixed-case comma list containing `100-continue` gets the interim then the same final 200 (EC6);
  streaming plans emit `continueBytes` followed by the same streaming head, chunk frames, terminal
  chunk and trailers as a no-Expect control (EC7); a contained producer failure keeps the interim,
  committed head and one chunk without a terminal chunk beside sibling 200 and `.ok ()` (EC8);
  keep-alive and `Connection: close` after an Expect exchange are preserved (EC9); and an HTTP/2
  `expect: 100-continue` request receives only final HEADERS/DATA frames with no informational 100
  HEADERS frame (EC10); it prints 397 PASS across rows EC1–EC10 and asserts no measured values.

  The H1 fast-path adoption contract drives the public `Runtime.Pinned.start`/
  `startOn`/`startShared`/`startOnShared` and `PinnedEntry.await`/`awaitShared`/`cancelShared`
  entry with loopback client streaming over a check-owned loopback peer, the public
  `Task.Async.currentOwnerLane?`/`worker?` observations on live carriers, synthetic and compiled
  ownerless contexts, typed refusal/cancel settlements, and the H1 owner-lane adoption rows over
  check-owned loopback: public `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedStreaming`,
  `serveH1CarrierGroupPinnedBuffered`, `serveH1CarrierGroupPinnedDispatch` and
  `serveH1CarrierGroupPinnedDispatchWithReport` steady-state exact-wire parity with bounded
  `pinnedTaken`/zero `pinnedBroadcasts`, eager-receive pipelined and EOF preservation controls,
  sequential empty-buffer fallback parity and typed deadline/stop/close/error controls, and the
  qualifying `HttpServerLeanin.serveH1SinglePinnedBuffered` direct-op counts
  (`Io.CarrierLoop.directOpCounts`) with a same-run non-direct connection control; it records
  412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken`
  assertions, prints one `PASS`/`FAIL` line per assertion and exits nonzero on failure. The import-closure check
  verifies that no package library or check module reaches a `LeanIn.Http` module; it resolves
  every check module with `Lean.importModules`, so it runs after every other check target is
  built, and the block above builds the H1 machine-seam contract, the H1 compatibility fast-path
  contract, the H1 shared fast-path contract, the H1 shared-loop check, the H1 shared-group
  contract, the H1 pinned-buffered group contract, the H1 single-queued contract, the H1
  single-pinned streaming contract, the H1 fast-path adoption contract, the H1 route fast-path
  contract, the proxy streaming-sink contract, the H1 sink head-containment, producer-containment
  and failure-notification contracts, the WebSocket server component contract, the HTTP/2 inline
  fast-path contract's module, the HTTP/2
  shared-serve contract's module, the HTTP/2 caller-owned serve contract's module, the HTTP/2
  pinned raw-op contract's module and `c12`'s check module for it, without running the `c12`
  check. The `c12` event-stream
  check then runs on its own under an outer `timeout`,
  because its own ten-second watchdog releases the gated producer and the guard ends a route that
  stalls outside that watchdog:

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-c12-check &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-c12-check'
  ```

- `http-server-leanin` Unix-domain H1 streaming-sink contract. The Linux-only
  `http-server-leanin-unix-streaming-sink-contract` target is a non-default Lake target and is not
  part of the default build or gate; it is not in the package default build/check block above. It
  drives the public `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` route against real
  AF_UNIX clients on a check-owned temporary filesystem socket path, covering rows R1–R11
  (`fixed-chunked-keepalive-host-parity-announce-telemetry-cleanup`,
  `streaming-sink-owner-lane-backpressure-sibling`, `half-close-finite-and-streaming`,
  `abort-before-first-byte-and-midstream`, `peer-credential-success-and-static-context`,
  `factory-once-before-head-and-accepted`, `fail-closed-credential-error-with-limits-control`,
  `fail-closed-factory-error-and-callback-error`, `request-limit-lifecycle-independence`,
  `stop-drain-and-listener-cleanup`, `prestart-refusals-bind-nothing`), with 324 assertions across
  rows R1–R11 (324 PASS, 0 FAIL), no wall-clock/elapsed assertion, and one optional injected
  `credentialReader?` for the fail-closed rows; no external network or peer process is involved.
  It runs on Linux only under an outer timeout:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unix-streaming-sink-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-unix-streaming-sink-contract'
  ```

- `http-server-leanin` dispatch contracts. The dispatch-surface contracts are a nested Lake
  package under `check/contracts/`; each contract is its own executable built and run from that
  directory, linking the same native libraries as the route checks. No external network, peer
  process, or fixture file is involved. The import-closure check's enumeration skips
  `check/contracts/`, whose modules the outer package's environment does not resolve.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin/check/contracts &&
    lake build http-server-leanin-c1-mailbox-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-c1-mailbox-contract &&
    lake build http-server-leanin-c2-dispatch-inline-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-c2-dispatch-inline-contract &&
    lake build http-server-leanin-c3-mailbox-dispatch-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-c3-mailbox-dispatch-contract &&
    lake build http-server-leanin-c4-admission-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-c4-admission-contract &&
    lake build http-server-leanin-d1-drain-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-d1-drain-contract &&
    lake build http-server-leanin-mailbox-lanehandoff-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-mailbox-lanehandoff-contract &&
    lake build http-server-leanin-server-pinned-recv-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-server-pinned-recv-contract &&
    lake build http-server-leanin-h2-pinned-recv-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-pinned-recv-contract &&
    lake build http-server-leanin-route-matrix-api-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-route-matrix-api-contract &&
    true'
  ```

  The `c1-mailbox-contract` covers the bounded dispatch mailbox: a gated admitted job holds the
  mailbox, a queued offer is admitted while a further offer is withheld without starting its
  job, the gate's release runs the gated, queued and withheld jobs exactly once with the
  withheld job starting only after the release, ten jobs across two mailboxes each run exactly
  once, and `Mailbox.new` refuses a zero capacity and a zero mailbox count, each refusal naming
  the offending value. The `c2-dispatch-inline-contract` covers the dispatched route's inline
  serving path and serving-lane identity: across one keep-alive connection the handler-observed
  `lane?` values are `some` and equal while both responses carry the scripted status and body,
  the same scripted exchange through `serveH1CarrierGroupPinnedStreaming` yields the same client-observed status, body and
  persistence sequence with no `Connection: close` on reuse, the handler pulls the live request
  body cursor to `.end` and the client reads exactly the posted bytes back, and on two carriers
  each of four sequential connections keeps its own constant `lane?` across its two requests,
  with the identities across connections printed rather than pinned. The `c3-mailbox-dispatch-contract` covers the dispatched route's mailbox selection: a gated handler does not occupy the connection's lane, a capacity-1 mailbox withholds queued and further connections until the gate releases and runs them in drain order, two requests share one keep-alive connection with no `Connection: close` and record some and equal `lane?` identities, and a failing handler computation closes only its own connection with no response byte, calls `onHandlerFailure` once, and leaves the route serving. The command runs under an outer timeout because a stalled drain must not hang the check. The `c4-admission-contract` covers the dispatched route's accept-boundary admission bound: under `admission? = some 1` a connection beyond the bound is refused with an empty read-to-end and no handler start while the admitted connection completes, the bound is occupancy rather than cumulative so a further connection is admitted after the first session ends with the refusal in between consuming nothing, and the default `admission? = none` admits two concurrent gated handlers that both
  complete after their gates release. The `d1-drain-contract` covers the dispatched route's public
  teardown report over loopback connections, plus a direct `p = 0` pre-carrier startup-error call:
  stop-token refusal with accepted and settled group connections, fixed step order, lossless
  `.settle` handler and mailbox close, typed `.abort` and `HarnessClock`-driven `.cancelAfter`
  cancellation outcomes, inline failure propagation with cooperative sibling cancellation, mailbox
  failure containment, `DispatchReport.mailbox?` bound to `Mailbox.counts`/`waitFor` observations,
  the pre-carrier startup-error cleanup with post-close offer refusal, and the already-set
  stop-token startup path. Its `.cancelAfter` cases read only the harness clock, and each
  executable runs under an outer timeout.

  The `MailboxLaneHandoffContract` (`mailbox-lanehandoff-contract`) covers the bounded dispatch
  mailbox pool's observable behavior behind the opaque `Mailbox` type: two capacity-1 mailboxes
  with six gated jobs show offer rotation, `admitted` versus `withheld` outcomes, per-mailbox FIFO
  and withheld FIFO re-offer, with every job starting and completing exactly once and each
  withheld job starting only after the running job's completion; `Mailbox.counts` (`MailboxCounts`)
  and `Mailbox.waitFor` observe exact `admitted`, `withheld`, `running` and `completed`
  transitions bound to the oldest withheld job's own start tally; two concurrent
  `Mailbox.shutdown` calls and a later call return equal `MailboxCloseReport` values whose
  `loopsStopped` equals the mailbox count and whose `withheldDrained` equals the observed
  withheld count, every job drains exactly once, a post-shutdown offer throws the exact named
  refusal, and post-shutdown counts are exact, a shutdown lossless drain and report; and with no
  carriers started, the `Mailbox.closeChannels` startup-error close returns normally without
  waiting, leaves counts and the queued job untouched, a later offer throws the exact shutdown
  refusal, and `Mailbox.new` refuses a zero mailbox count and a zero capacity with their exact
  named messages. The check uses no external network, model, live clock, or socket (predicate
  waits only) and runs under an outer timeout.
  The `route-matrix-api-contract` (`http-server-leanin-route-matrix-api-contract`) asserts the
  canonical route and handler/contract names with deprecated legacy aliases exist in the public
  environment with their expected telescopes, with the legacy aliases elaborating to the same
  types and behavior; its descriptors include the updated `H2Options`/`H2InlineOptions` fields and
  the `H2ServerStart`/`H2ServerComplete`/`H2ServerTelemetry` structures, and the two unified
  cleartext/TLS streaming-sink routes are additive with no route-matrix descriptor or row; the
  Unix-domain route and admission surface add public shape descriptors API4.S78 `ConnectionFacts`,
  API4.S79 `peerCredentialsError` and API4.S80 `serveH1SinglePinnedStreamingSinkUnix`, mutation
  controls API4.C11 (ConnectionFacts path binder type) and API4.C12 (removed Unix route
  `connectionContext?` default), and presence rows API5.N1–N3 beside the existing API5.C0
  sink-route detector control. It runs after the pinned-receive contracts and is the last dispatch
  command, recording 294 passed rows including API4.S78–S80, API4.C11–C12 and API5.N1–N3, with the
  existing 286 rows unchanged.

- `http-server-leanin` pinned-receive contracts. The `server-pinned-recv-contract` and
  `h2-pinned-recv-contract` executables in `check/contracts/` cover the additive pinned-route read
  controls; both use loopback-only check-owned clients, scripted handlers and gates, and a wrapped
  non-swept `HarnessClock` for deadline rows, with no external network, peer process, fixture file
  or live clock, and each executable runs under an outer timeout. The `server-pinned-recv-contract`
  covers five rows: `server-head-stop-typed` (a pre-fired route stop makes `serveH1CarrierGroupPinnedStreaming`'s request-head
  read fail with `"the request head read was stopped"` and close with no response byte; a wrapped
  harness clock advanced past the route read deadline expires it with `"the request head read expired"`; default controls serve a complete request parsed to the scripted status and body
  bytes), `server-body-stop-typed` (a route stop makes `request.body.next` return
  `.error "the request body read was stopped"` and a deadline makes it return
  `.error "the request body read expired"`, with each handler response still parsing on the wire),
  `dispatched-head-body-stop-typed` (the inline selection on `serveH1CarrierGroupPinnedDispatchWithReport` observes
  the head stop and deadline and body stop and deadline bounds, `serveH1CarrierGroupPinnedDispatch` forwards the
  trailing controls, and a default-control keep-alive pair parses to scripted status and body
  bytes), `upgrade-channel-recvd-typed` (a `serveH1CarrierGroupPinnedStreamingUpgrade` handover's `UpgradeChannel.recvWith?`
  returns data, clean end of stream `.ok (some none)`, the pre-fired per-call stop `.error .cancelled` and the per-call deadline `.ok none`; `UpgradeChannel.recv` returns data then end of
  stream under default controls and throws the named user error `"UpgradeChannel.recv: the receive was stopped"` when the route-carried stop is fired), and `upgrade-channel-recv-deadline-typed`
  (advancing the wrapped harness clock past the route read deadline makes `UpgradeChannel.recv`
  throw the named user error `"UpgradeChannel.recv: the receive expired"` and the route settles
  with that exact error). The `h2-pinned-recv-contract` covers two rows:
  `h2-reader-stop-typed` (a pre-fired route stop settles the reader immediately with the typed
  connection failure `"the HTTP/2 connection read was stopped"` in the failure register, with no
  stream failures, handler invocation, HEADERS or DATA frame and a `.ok ()` route outcome; default
  controls serve the handshake and one bodyless request with exact parsed 200 status and scripted
  body bytes) and `h2-reader-deadline-typed` (advancing the wrapped harness clock past the 50 ms
  read bound produces the typed connection failure `"the HTTP/2 connection read expired"`, with no
  stream failures, handler invocation or frame and a `.ok ()` route outcome; its default-control
  part is the affirmative control for the register, close and route detectors).

- `http-server-leanin` server TLS contracts. `bash packages/http-server-leanin/check/server-tls-pin-check.sh --root .`
  checks the active lakefile `sc_tls` requires and all 13 active manifests carrying `sc_tls` at
  `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`), with same-run controls and historical
  occurrences ignored. The four contract targets build native executables from the package
  directory; each generates its temporary certificates/CA with `openssl` in a private temporary
  directory outside the repository, and the shell drivers build independent OpenSSL peer processes
  into a temporary directory for H1/H2/upgrade, using loopback `127.0.0.1` only and no public
  network. `http-server-leanin-server-tls-context-contract` covers `ServerTlsContext.new`/`free`
  and accessor validation, bad cert/key/mismatch/CA/policy/unsupported-ALPN refusals, idempotent
  free and pre-bind released-context refusal; `http-server-leanin-server-tls-h1-contract` covers
  H1 over TLS keep-alive and streaming, ALPN/TLS 1.2 refusal, handshake deadline/cancel, optional
  fail-closed client-certificate rows, typed failure isolation and clean `close_notify` versus
  truncation; `http-server-leanin-server-tls-h2-contract` covers H2 over TLS
  preface/SETTINGS, multiplexed streams, flow control, reset, GOAWAY, ALPN/h2 refusal and h2c
  controls; `http-server-leanin-server-tls-upgrade-contract` covers WSS handover with no raw TCP
  access after 101, frame echo/close, unified ALPN mapping/refusal, sibling isolation and cleanup.

  ```bash
  bash packages/http-server-leanin/check/server-tls-pin-check.sh --root .
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-server-tls-context-contract &&
    lake exe http-server-leanin-server-tls-context-contract &&
    lake build http-server-leanin-server-tls-h1-contract &&
    bash check/contracts/server-tls-h1-contract.sh &&
    lake build http-server-leanin-server-tls-h2-contract &&
    bash check/contracts/server-tls-h2-contract.sh &&
    lake build http-server-leanin-server-tls-upgrade-contract &&
    bash check/contracts/server-tls-upgrade-contract.sh'
  ```

- `http-server-leanin` HTTP/2 contracts. The pure server-core contract and the nine route
  contracts run from the package directory as outer-package executables; the pure contract binds
  no listener and links no native library, while each route contract binds a loopback `127.0.0.1`
  listener and drives `serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline` or `serveH2SinglePinnedStreaming` with a check-owned raw HTTP/2
  client built on the public codec. No external
  network, peer process, model, clock, or fixture file is involved; gated cases run under an outer
  `timeout`.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-h2-server-core-contract &&
    lake exe http-server-leanin-h2-server-core-contract &&
    lake build http-server-leanin-h2-preface-contract &&
    lake exe http-server-leanin-h2-preface-contract &&
    lake build http-server-leanin-h2-credit-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-credit-contract &&
    lake build http-server-leanin-h2-reset-drain-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-reset-drain-contract &&
    lake build http-server-leanin-h2-body-order-contract &&
    lake exe http-server-leanin-h2-body-order-contract &&
    lake build http-server-leanin-h2-failure-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-failure-contract &&
    lake build http-server-leanin-h2-dispatch-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-dispatch-contract &&
    lake build http-server-leanin-h2-inline-fastpath-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-inline-fastpath-contract &&
    lake build http-server-leanin-h2-shared-serve-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-shared-serve-contract &&
    lake build http-server-leanin-h2-caller-owned-serve-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-caller-owned-serve-contract &&
    lake build http-server-leanin-h2-pinned-raw-op-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-pinned-raw-op-contract'
  ```

  The `h2-server-core-contract` covers the pure `Http.H2.Server` entry points over values with no
  doubles: the handshake answer and typed preface/SETTINGS refusals, each request-head rule and
  fragmented/trailers outcome, DATA offset contiguity with `WINDOW_UPDATE` withheld until
  `bodyConsumed` releases the exact consumed octets plus padding, connection-level flow-control
  refusal with once-only `failAll` outcomes, response DATA under the peer's send windows with
  `END_STREAM` on the final frame, the `maxResponsePendingBytes` (65536) pending bound and
  `State.responsePendingBytes`/`State.responseCredit` accessors with typed `.invalidEvent`
  refusal above the bound (`responsePendingBoundCase`), and `responseTrailersCase` covering
  trailing HEADERS/CONTINUATION framing, validation refusals beside valid controls, zero-window
  deferral, bodyless head-plus-trailers and reset disposal. The nine route contracts share the check-owned raw-HTTP/2
  loopback client and check-owned handler register, gates and callback register; their only doubles
  are scripted handlers, in-process gates and that register. The `h2-preface-contract` covers the
  preface answer and two requests framed on distinct streams: the server's SETTINGS and SETTINGS
  ACK, exact per-stream request heads, both responses, and a third request on the still-serving
  connection. The `h2-credit-contract` covers receive-credit withholding under a gated stream
  worker: no frame or stream `WINDOW_UPDATE` for the gated stream while the gate holds, a bodyless
  sibling completing through the direct worker (H2K1) while that credit is withheld, and after
  release the stream increments totalling the constructed wire payload including padding with the
  handler receiving the exact application octets. Its response-credit rows over both `.inline`
  and `.mailbox` dispatch cover H2K2 zero-window pending bound and backpressure (zero peer window,
  12x8192-octet counting source, HEADERS only, exactly 8 pulls/65536 octets at the snapshot,
  then stream and connection `WINDOW_UPDATE` release the full 98304-octet body and resume pulls
  to completion), H2K3 reset during the credit wait (stops at 8 pulls, later `WINDOW_UPDATE`
  still pulls nothing, sibling completes), H2K4 read-control stop during the credit wait (typed
  read-stopped stream and connection failure, no later pull or DATA), and H2K5 normal-window
  uniform HEADERS/non-final DATA/empty final DATA control; H2K6 adds streaming-sink zero-window credit-bound write-slice/resume rows and H2K7 streaming-sink reset-during-credit-wait rows on both `.inline` and `.mailbox` dispatch; H2K1 expects stage counts
  `spawns=4` and `channel=5`, and the contract prints 198 PASS assertions across rows H2K1–H2K7. The `h2-reset-drain-contract` covers reset
  stream draining: no queued work starts for a reset bodyful stream, its first post-reset body
  observation is the reset error rather than a queued piece, and no late frame is written for
  it; for a bodyless mailbox stream a reset before the deferred worker start (H2R1) spawns no
  worker and records no handler start, a handler already started observes its constant `.end`
  cursor after reset (H2R2) and post-reset response frames are suppressed, and a sibling
  completes; H2R3/H2R4 cover streaming-sink reset/GOAWAY cancellation, `.closed` operations, no late frames and sibling completion on both dispatch selections, and the contract prints 86 PASS assertions across rows H2R1–H2R4. The `h2-body-order-contract`
  covers offset-contiguous body delivery from fragmented padded and unpadded DATA frames equal to
  the sent octets, a byte-identical one-frame control, the `.trailers` variant, and H2B1 pairing a
  bodyless stream on the direct mailbox worker with a bodyful stream order and uniform non-final
  DATA plus empty final DATA framing; H2B2 covers response-trailers wire parity across the group
  mailbox, group inline and single trailer routes with trailer-free, zero-window deferral and
  bodyless head-plus-trailers rows; H2B3 covers fast-path skip, head-only pre-byte stream-local
  refusal, preserved request `H2BodyRead.trailers`, reset/GOAWAY/read-stop pending discard, and
  an `H2StreamingHandler` route control. The
  `h2-dispatch-contract` covers the public `serveH2CarrierGroupPinnedStreaming` dispatch selection: `.mailbox` and `.inline`
  serve byte-identical responses for the same fixed body, inline handler execution is serialized
  on the connection's owner lane, and a request with a body delivers the full buffered body to an
  inline handler; H2D5–H2D8 cover the bodyless mailbox direct worker's constant `.end` cursor,
  bodyless concurrency, early response beside a bodyful stream, and exact crossing counts (`4`/`5`
  bodyless streaming and `1`/`1` attested eager bodyless against the bodyful control); H2D9
  asserts eight concurrent inline long-lived streaming streams each receive HEADERS plus first
  non-final DATA while their gates hold and complete on their own gate releases, and H2D10
  asserts a peer `RST_STREAM` during a live gated inline response is observed and stops further
  DATA while a sibling completes. The
  `h2-inline-fastpath-contract` covers the shared inline response fast path
  (`h2InlineResponseBufferLimit`, 4096) across `serveH2CarrierGroupPinnedStreamingInline`, `serveH2CarrierGroupPinnedStreaming` (`.inline` and `.mailbox`), and
  `serveH2SinglePinnedStreaming` from the route contract's opt-in-true fast/fallback rows, default-false
  streaming rows, attested inline and mailbox rows, uniform framing rows, and mailbox controls, in twenty-three rows: H2FP1 opt-in-true fast-wire parity (200
  single/multi-piece, 4096 at the bound, zero, early-end and overrun sources match unknown-length
  controls, with eligible positive exact-length sources opening once and stopping at their
  declared length without a terminal `.end` pull); H2FP2 opt-in-true inline entry points share
  the source boundary and wire output while the `serveH2CarrierGroupPinnedStreaming` `.mailbox` control with `inlineResponsePrefetch := true` keeps the streaming machine and drains to `.end`; H2FP3
  opt-in-true fallback controls for 4097-octet, gated unknown-length and case-varied
  `Trailer`-header responses, preserving the header and streaming to `.end`, plus default-false
  streaming rows under `{}` including known-small exact-length 200- and 64-octet sources and
  known-small sources gated at `openReader` or at first pull that deliver `HEADERS` while the gate
  is held then complete with terminal `.end`, each paired with an opt-in-true fast control
  showing no-end parity and an opted-in gated known-small source completing after source-entry
  release; H2FP4 opt-in-true zero-window flow control writes HEADERS only then exact DATA on
  `WINDOW_UPDATE`; H2FP5 opt-in-true typed failures for pre-response/policy failures,
  open/first-pull errors with HEADERS before GOAWAY, pull-then-error lookahead withholding,
  overrun fallback and a paired fast success control; H2FP6 opt-in-true reset/stop preservation
  with a peer reset retiring an incomplete stream and a pre-fired read-control stop preventing
  handler invocation; H2FP7 opt-in-true bounded buffering for over-bound single pieces and gated
  sources falling back and streaming early HEADERS/DATA beside a paired fast control; H2FP8–H2FP13
  cover attested inline wire parity, entry points, fallback gates, flow control, head-only/bodyless
  and gated-source rows; H2FP14–H2FP19 cover attested mailbox wire parity, fallback gates, bodyful
  requests, flow control, head-only/bodyless and reset/failure rows under both mailbox option
  values; H2FP20 immediate-data-no-lookahead asserts a gated non-attested source delivers
  piece 1 as non-final DATA while the gate holds under both inline and mailbox routes, then
  remaining non-final pieces and exactly one empty final DATA `END_STREAM` with zero-sized pieces
  skipped, beside a HEAD control writing HEADERS with `END_STREAM` and opening the source zero
  times; H2FP21 inline-owner-lane-fastpath asserts a synchronous attested inline fast path and a
  deferred handoff through the named stage fields; H2FP22 inline-owner-lane-gated-fallback
  covers the paired synchronous attested, gated prefetch, default-false generic and
  reset-during-gated-pull inline fallbacks; and H2FP23 inline-v030-eager-fastpath-fallback covers
  the v0.30.0 eager/controlled-read inline path and pre-fired read-control stop. The
  `h2-failure-contract` covers the route's typed failure policy: a pre-response
  handler failure writes `RST_STREAM(INTERNAL_ERROR)` and no response bytes with one stream-scoped
  callback while
  siblings and a third request keep serving; a flow-control-violating DATA frame and an oversized
  header block each write a GOAWAY carrying the mapped RFC 9113 error code before closing with one
  connection-scoped callback and one stream-scoped row per active stream's `failAll` outcome; and
  under a full mailbox a gated handler receives every body piece at contiguous offsets and the
  trailers block while a sibling completes; H2F4–H2F6 keep the bodyless mailbox typed handler
  failure, connection-refusal `failAll` and peer-close callback rows on the direct worker with no
  mailbox drain crossings. The `h2-shared-serve-contract` covers the public
  `serveH2CarrierGroupPinnedStreamingInline` route: with `p = 2` carriers both carriers and workers start and each accepted
  connection is served on its accepting carrier's owner lane; the server SETTINGS frame carries
  the configured `H2InlineOptions.serverSettings`, both connections return the constructed fixed
  200-byte response, and two streams on one connection serialize their inline handlers in
  owner-lane order with constant handler entry TIDs within each connection; a pre-response handler
  failure writes only `RST_STREAM(INTERNAL_ERROR)` for its stream, reports one stream-scoped
  failure, and leaves a follow-up stream on the same connection served; a pre-fired
  `readControls.stop?` prevents handler invocation and reports the typed read-stopped connection
  failure with a default-control part on the same register serving the fixed response; and its
  runtime-prerequisite row observes the public `Runtime.serveShared` body calling
  `Conn.servePinned` on an already-served connection refused with the exact typed already-served
  message and an empty peer wire, beside an ordinary caller-lane `Listener.accept` and
  `Conn.servePinned` control that records its accepting loop and writes the fixed reply. The
  `h2-caller-owned-serve-contract` covers the public `serveH2SinglePinnedStreaming` route on a caller-owned
  `CarrierLoop` with four rows: `caller-owned-route` serves the fixed 200-byte response with
  configured SETTINGS, an `.exclusive` announce route, stream-1 response HEADERS/DATA frames and
  one clean-close connection callback; `refusal-control` pairs `.refused .stoppedLane`,
  `.nonOwner` and `.unregisteredThread` probes (no announce, no handler invocation) with a
  same-run valid serve returning `.ok ()` and invoking the handler once; `stop-drain` asserts
  executor stop during a parked accepted body leaves the route in flight until the gate releases,
  returns `.error (.failed (.userError LeanIn.Runtime.pinnedClosedMessage))`, writes no response
  and leaves the failure register empty; `owner-lane` asserts a parked first connection does not
  block a second connection's exchange and both inline handler entries carry the route-call
  worker-0 owner-lane TID in started-then-completed order. Its stream-local failure callback rows,
  blocking-pool shutdown and stage-instrument dump are covered by source inspection and the
  existing shared-serve/failure contracts rather than this check. The
  `h2-pinned-raw-op-contract` covers the public `PinnedConn` awaited raw operations and the
  caller-owned `Runtime.servePinned` route with check-owned loopback TCP clients, one-shot
  gates, a wrapped non-swept `HarnessClock` for its deadline row and a `PinnedConn.awaitLeaf`
  park gate, and no external network, peer process, live clock or fixture file. Its three rows
  are: `pinned-await-exchange`, where `send`, `sendAll`, `sendAsync` and `sendAllAsync` deliver
  the exact concatenated bytes in program order, `recvAsync`, `recvWith?` with default controls,
  `recv?` and `recv` return the scripted reply bytes in order and clean EOF, zero-size
  `sendAsync` and empty `sendAllAsync` settle `.ok ()` without wire bytes beside a one-byte
  `sendAsync` control, every awaited operation's before/after owner-lane TID equals the
  accepting route-call lane, and the route returns `.ok ()`; `pinned-await-stop-cancel-close-race`,
  where a fired caller stop on `recvWith?` yields `.error .cancelled` once for the parked
  receive beside a valid data control, a deadline armed on a wrapped non-swept `HarnessClock`
  and advanced after the arm signal yields `.ok none` beside a data-returning control, owner
  executor stop while `recvAsync` is pending yields the typed `.error .closed` settlement once
  and the client observes connection close with no extra bytes, an explicit live-owner
  `PinnedConn.close` while `recvAsync` is pending yields `.error (.io detail)` once with a
  non-empty detail, never `.error .closed`, the client observes connection close with no extra
  bytes and a same-row data-returning read control succeeds, operation-context cancellation of
  `recvAsync`, `sendAsync` and `sendAllAsync` each yields `.error .cancelled` once, and
  explicit live-owner `PinnedConn.close` followed by non-empty `sendAsync` and `sendAllAsync`
  yields `.error (.io detail)` with a non-empty detail and no extra bytes; and
  `serve-pinned-owner-lane-stop-drain`, where an unbound loop and another thread's loop both
  return `.error (.refused .nonOwner)` with no announce or body, a `count? := some 2` run accepts
  two connections on the accepting worker-0 owner lane with body entry TID equal to the
  route-call TID, serves the second connection while the first body is parked on a gate,
  delivers the scripted echo bytes without loss and returns `.ok ()`, executor stop while one
  accepted body is parked keeps the route in flight until the gate release and then returns
  `.error (.failed)` with the typed closed-await detail and no wire bytes, and a control run
  without stop returns `.ok ()`. It prints one `PASS`/`FAIL` line per assertion and exits
  nonzero on failure. The credit, reset-drain, dispatch, inline fast-path, failure, shared-serve,
  caller-owned serve and pinned raw-op commands run under the outer `timeout`; a hang is that
  case's failure.

- `http-server-leanin` HTTP/2 seam contract. The seam contract pairs the repository's own HTTP/2
  client stack with the public `serveH2CarrierGroupPinnedStreaming` route over one real loopback `127.0.0.1` TCP connection:
  a Lean caller builds the client pool from `TransportLeanin.H2.h2Pool`, derives the session
  transport with `Http.Session.Pool.toTransport`, and issues `Http.Session.Session.openStream` on
  the owner thread inside the `Runtime.withCarrierLoop` continuation while the route serves each
  scenario on its own executor. The check-owned raw HTTP/2 client (`H2Peer.lean`) and the C
  fixture peers remain the peers of the pre-existing route and client contracts; this seam
  contract adds the client-stack↔server pairing those contracts do not exercise. The only doubles
  are scripted handlers and a check-owned handler register; no external network, peer process,
  model, clock, or fixture file is involved. The check executable runs under an outer `timeout`.
  The single-stream scenario pins one response's status, headers and body octets byte-exact
  against the same scripted body source the handler returns; the two-concurrent-streams
  scenario opens two streams on one connection before awaiting either handle and pins the peer
  stream identifiers 1 and 3 in some assignment, each cross-bound to the server handler's recorded
  stream identifier for its request path, with each handle receiving its own scripted response; and
  the failure-scoping scenario raises in the handler before any response byte on one stream while a
  sibling is served, pinning the failing handle's typed `StreamFailure.transport` carrying
  `TransportLeanin.Error.receiveFailed` with the route's `RST_STREAM` refusal rendered for
  `ProtocolError.reset 2` (`INTERNAL_ERROR`) while the sibling's response completes.
  The seam contract must run after the server-contracts block below has built the `H2` contract
  modules: the route-checks block's import-closure check resolves every registered check module,
  including the seam module, so the block that builds the h2 server-contract modules must precede
  any block whose import-closure check runs after the seam module is registered. A standalone run
  of the route-checks block reproduces the ordering defect: the import-closure check fails with
  `unknown module prefix 'H2SeamContract'` until the server-contracts block has built the module.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-h2-server-core-contract &&
    lake build http-server-leanin-h2-seam-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-seam-contract'
  ```

- `http-server-leanin` HTTP/2 outbound seam contract. The outbound seam contract pairs the
  repository's dispatched HTTP/2 client with the public `serveH2CarrierGroupPinnedStreaming` route over one real loopback
  `127.0.0.1` TCP connection, with per-stream dispatch on the client side: a Lean caller opens a
  session with `TransportLeanin.H2.Outbound.connect` on the owner thread inside the
  `Runtime.withCarrierLoop` continuation, issues `Outbound.Session.openStream` for each stream,
  awaits each per-stream `Outbound.StreamHandle.await` (one await from the owner thread, one from
  a non-owner OS thread), and closes with `Outbound.Session.close`, while the route serves the
  scenario on its own executor. The only doubles are scripted handlers, a check-owned handler
  register recording each request's path and stream identifier, and in-process one-shot gates
  shared between the check and the scripted `/parked` and `/held` handlers; no external network,
  peer process, model, clock, or fixture file is involved. The check executable runs under an
  outer `timeout`.
  The gated-consumer scenario opens stream A (`GET /parked`) and sibling stream C
  (`GET /released`) on one connection before awaiting either; the route's scripted `/parked`
  handler parks on the in-process gate before returning A's response, so the non-owner thread
  T_A's await on A is outstanding with no response yet in existence; the owner pins C's scripted
  status, headers, body octets, and version major 2 on C's own handle while the gate is still
  closed and T_A's await is still unresolved — an outstanding parked client-side await does not
  occupy the connection lane while the server completes the sibling — then releases the gate,
  awaits A's own handle from the owner thread (driving the carrier loop that wakes T_A), and
  T_A's await on A returns A's own scripted status, headers, body octets, and version major 2 on
  A's own handle; the handler register records both request paths as started and completed with
  distinct peer stream identifiers 1 and 3 in some assignment, and `Session.close` returns none.
  A second scenario, `outbound-seam-cancel-witness`, opens `GET /held` whose server-side scripted
  handler is held by a second in-process one-shot gate; the owner calls `StreamHandle.cancel` and
  it returns `.ok`, awaits the stream's own handle to drive the loop, and the parked non-owner
  consumer's recorded outcome is the typed `StreamFailure.cancelled` — a non-owner await
  demonstrably entered and received an owner-caused typed cancellation through the real pairing —
  before the gate releases and the session closes. The
  outbound seam contract must run after the server-contracts block below has built the `H2`
  contract modules: the route-checks block's import-closure check resolves every registered check
  module, including this seam module, so the block that builds the h2 server-contract modules
  (including this new target) must precede any block whose import-closure check runs after the
  outbound seam module is registered. A standalone run of the route-checks block reproduces the
  ordering defect: the import-closure check fails with `unknown module prefix 'H2OutboundSeamContract'` until the server-contracts block has built the module.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/http-server-leanin &&
    lake build http-server-leanin-h2-server-core-contract &&
    lake build http-server-leanin-h2-outbound-seam-contract &&
    timeout --kill-after=1s 40s lake exe http-server-leanin-h2-outbound-seam-contract'
  ```

- `transport-std` base and runtime checks. The runtime check compiles the pinned TLS peer on
  loopback and generates temporary localhost certificates, so `cc` and `openssl` must be on
  `PATH`; it uses no public network. It also drives TLS 1.3 post-handshake authentication
  requested after the request bytes: a configured identity is accepted and the peer's raw
  post-verification report reaches the engine as its ordinary protocol failure, a request with no
  configured identity yields `.clientIdentityRequired`, and the h2 carrier's raw extension-status
  pair shows the opt-in and default-false difference.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-std &&
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-std-peer peer/peer.c &&
    cc -O2 -std=c11 -Wall -Wextra -o peer/transport-std-runtime-peer peer/runtime-peer.c &&
    lake build &&
    lake exe transport-std-check &&
    lake exe transport-std-runtime-check'
  ```

- `transport-std` H2 carrier check. The check compiles the tracked `fixtures/h2/h2-peer.c` peer
  with `cc` and drives it only over loopback; `cc` must be on `PATH` and no public network is
  used.

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-std && lake build transport-std-h2-carrier-check && lake exe transport-std-h2-carrier-check'
  ```

- `transport-std` TLS server-name override contract.
  `transport-std-tls-server-name-contract` (`check/TlsServerNameContract.lean`, root module
  `TlsServerNameContract`, `srcDir := "check"`; loopback peer `check/TlsServerNamePeer.c`) is a
  native executable target linking `-lssl -lcrypto` and runs from the package directory after
  generating runtime certificates and compiling the peer into a temporary directory outside the
  repository (a CA, an untrusted CA, a server leaf with
  `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`, and a client CA and identity for
  mTLS), binding only `127.0.0.1` and using no public network. It requires
  `TRANSPORT_STD_TLS_SERVER_NAME_PEER` and `TRANSPORT_STD_TLS_SERVER_NAME_CERTS`. Its nineteen
  rows are `direct-exchange-override-success`, `direct-open-exchange-override-success`,
  `direct-connect-override-success`, `direct-h2carrier-connect-override-success`,
  `direct-negotiation-preserves-override`, `direct-no-override-hostname-mismatch`,
  `direct-wrong-override-hostname-mismatch`, `direct-untrusted-ca-refusal`,
  `direct-invalid-override-setup`, `direct-mtls-identity-preserved`,
  `direct-default-none-preserved`, `client-negotiate-override-success`,
  `client-http1-override-success`, `client-no-override-hostname-mismatch`,
  `client-wrong-override-hostname-mismatch`, `client-untrusted-ca-refusal`,
  `client-invalid-override-setup`, `client-mtls-preserved` and `client-default-none-preserved`;
  they assert exact typed success and refusal outcomes, peer SNI, `Host`, ALPN and client subject
  against `127.0.0.1:<port>` or `localhost:<port>`, resolver lookups only for `127.0.0.1`, and
  zero resolver calls and accepted sockets for invalid overrides. Each row prints `PASS <id>` or
  `FAIL <id>: detail`; the executable exits nonzero on failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
    set -e
    cd packages/transport-std
    artifacts=$(mktemp -d /tmp/transport-std-tls-server-name.XXXXXX)
    trap "rm -rf \"$artifacts\"" EXIT
    mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=transport-std tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=transport-std tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=transport-std tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
    printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
    openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=transport-std tls server-name client/O=Scidonia Check"
    printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
    openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-peer" check/TlsServerNamePeer.c -lssl -lcrypto
    lake build transport-std-tls-server-name-contract
    TRANSPORT_STD_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-peer" TRANSPORT_STD_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe transport-std-tls-server-name-contract
  '
  ```

- `transport-std` deferred BodySource HTTPS contract.
  `transport-std-bodysource-contract` (`packages/transport-std/check/BodySourceContract.lean`, root
  module `BodySourceContract`, `srcDir := "check"`; loopback capture peer
  `packages/transport-std/check/BodySourcePeer.c`) is a native executable target linking
  `-lssl -lcrypto`. It creates a fresh temporary directory outside the repository with
  `IO.FS.createTempDir`, generates a CA and localhost leaf certificate with `openssl`, compiles
  `BodySourcePeer.c` with `cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`, runs one
  fresh peer per row, and removes the temporary directory afterwards. It requires `cc` and
  `openssl` on `PATH`; the peer binds only `127.0.0.1`, no public network is used, and no
  certificates are committed. Its eight rows are `bs-tls-16384-boundary`,
  `bs-tls-16385-first-over-threshold`, `bs-tls-32768`, `bs-tls-16m-one-piece`,
  `bs-tls-16m-split-16k`, `bs-tls-16m-split-64k`, `bs-tls-16m-whole-body` and
  `bs-plain-32768`. The deferred TLS rows drive the public `TransportStd.openExchange` +
  `Exchange.nextEventWhileSending` route with a known-length `Http.BodySource`; the whole-body
  control uses `TransportStd.exchange` + `Exchange.nextEvent`, and the plain control uses plain
  HTTP. Each row configures a relative 5000 ms `Config.deadline` under an outer
  `timeout --kill-after=1s 120s` safety bound and asserts the exact captured request head bytes,
  exact body byte count, the order-sensitive FNV-1a 64 digest of the deterministic pattern body,
  a response status 200 with body `body-ok` and `.complete`, and peer `complete=1` with exit 0.
  Each row prints `PASS <id>: <summary>` or `FAIL <id>: <details>`, and the executable exits
  nonzero on failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 120s bash -c '
    cd packages/transport-std &&
    lake build transport-std-bodysource-contract &&
    lake exe transport-std-bodysource-contract
  '
  ```

- `transport-std` protocol negotiation contract. The standalone contract
  `packages/transport-std/check/ProtocolNegotiationContract.lean` has no `lake_exe` target and
  imports both `TransportStd.Negotiation` and `TransportLeanin.Negotiation`, so it runs through
  `lake env lean --run` from the `tests/suite` Lake environment with the self-contained
  LeanIn `libleanin_LeanIn.so` loaded. It prints one `PASS <id>: ...` or `FAIL <id>: ...` line per row
  and exits nonzero on failure; `cc` must be on `PATH` to compile the loopback peer. PN1–PN2 pin
  the pure `Http.Protocol` decision table and the
  `TransportStd` defaults/capabilities/`plan`/`configure` rows; PN3–PN6 drive cleartext loopback
  rows against the tracked `packages/transport-std/peer/peer.c` in `length` mode (`.negotiate`
  HTTP/1.1 fallback, explicit `.http1`, and typed `.http2`/`.http3` refusals paired with a
  same-peer `.http1` control, no TLS bridge, no public network); PN7 pins the
  `TransportLeanin.Negotiation` pure rows (`capabilities` with `h2OverTls := true`; `plan` for
  HTTPS `.negotiate` as `http2`/`tls` ALPN `["h2", "http/1.1"]` with `fallback := some .http1`;
  `plan` for explicit `.http2` on HTTPS as `http2`/`tls` ALPN `["h2"]`; `configure`; and
  `prepare` values including configured `tlsAlpn := #["h2"]` for `.http2` on HTTPS), and PN8 pins
  the one-shot `openStream`/`openExchange` typed refusals (explicit `.http2` on HTTP/HTTPS,
  `.http3`, and unsupported scheme) with an injected recording resolver and same-wrapper `.http1`
  control, no socket. The LeanIn rows import `TransportLeanin.Negotiation`, so build
  `TransportStd` first in addition to the `tests/suite` build. It compiles its
  `length` peer into a fresh directory under
  `packages/transport-std/.lake/build/protocol-negotiation-contract/` and removes that peer
  directory afterwards.

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-std && lake build TransportStd && cd ../../tests/suite && lake build && lake env lean --load-dynlib=../../packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run ../../packages/transport-std/check/ProtocolNegotiationContract.lean'
  ```

- `transport-std` pure client protocol policy contract. The contract
  `packages/transport-std/check/ProtocolPolicyContract.lean` has no `lake_exe` target and is a
  pure contract over `Http.Protocol` and `Http.Client` policy values: it opens no socket, reads
  no clock, starts no peer, and imports no runtime. It prints one `PASS PP<n>` or
  `FAIL PP<n>: ...` line per row for PP1-PP6 and exits nonzero on mismatch: PP1 classifies
  `Http.Protocol.Preference.isAutomatic` and `Http.Protocol.Preference.requestsHttp3` over all
  four preferences; PP2 checks `Http.Protocol.automaticAlpn` (`["h2", "http/1.1"]` with HTTP/2
  over TLS, `["http/1.1"]` for HTTP/1.1 only, `#[]` otherwise) never contains `"h3"` over all
  capability combinations; PP3 checks `.negotiate` plans select only HTTP/1.1 or HTTP/2 with the
  automatic ALPN offer and no `.http3` selection or fallback; PP4 checks explicit `.http3`
  returns `.error (.reserved .http3)` with a paired `.http1` control; PP5 checks
  `Http.Client.DestinationConfig.requestsHttp3` is false for `.negotiate`/`.http1`/`.http2` and
  true only for `.http3`, with `protocolPlan` h3-free for accepted preferences and
  `.reserved .http3` for explicit `.http3`; PP6 checks no plan
  silently selects `.http3`, upgrades to it, or gives `.http2` a fallback. Its command is:

  ```bash
  nix develop "path:$PWD" -c bash -c 'lake build && lake env lean --run packages/transport-std/check/ProtocolPolicyContract.lean'
  ```

- `transport-std` standalone client contract. The standalone contract
  `packages/transport-std/check/ClientStandaloneContract.lean` has no `lake_exe` target and
  imports `TransportStd.Client` and the pure `Http.Client` values, so it runs from the package
  Lake environment with no LeanIn dynamic libraries loaded. It prints one `PASS <id>: ...` or
  `FAIL <id>: ...` line per row and exits nonzero on failure; `cc` must be on `PATH` to compile
  the tracked loopback peer. CL1 pins the pure negotiation plan/refusal rows with a same-peer
  `.http1` control, and CL2 drives the profile defaults/auth/overrides merge against the loopback
  peer; CL3–CL4 drive same-origin redirect and cross-origin-refused loopback rows; CL5–CL6 cover connection
  reuse/serialization, close idempotence, later-run
  `.closed` refusal, and the bounded body route; CL7–CL9 cover signer refusal before any write,
  per-worker acquisition typed unsupported, and unresolved/foreign initial destinations refused
  before any socket; CL10–CL11 cover retry/replay gated by signer `allowRetry` and lazy first-run
  connection acquisition. It compiles its `peer/peer.c` into a fresh directory under
  `packages/transport-std/.lake/build/client-standalone-contract/` and removes that peer
  directory afterwards. It uses loopback only, no public network or TLS, and reads no wall clock.
  The root `lake build` builds the root
  `Http` library (including `Http.Client.Request`), the package build builds `TransportStd.Client`,
  and the package environment runs the contract:

  ```bash
  nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneContract.lean'
  ```

- `transport-std` standalone client verification contract. The independent verification contract
  `packages/transport-std/check/ClientStandaloneVerification.lean` has no `lake_exe` target and
  imports `TransportStd.Client` and the pure `Http.Client` values, so it runs through the package
  Lake environment after the root and package builds with no LeanIn dynamic libraries. It drives
  the public `TransportStd.Client` `capabilities`, `plan`, `Client.new`, `Client.newPerWorker`,
  `Client.run` and `Client.close` entry points against check-owned `Std.Async.TCP.Socket.Server`
  loopback listeners bound to `127.0.0.1` ephemeral ports, recording accepts, request heads,
  headers, bodies and closes with post-run control connections; no wall-clock read, sleep, timer,
  TLS peer, C peer or public network is used. Each row prints `PASS <id>: summary` or
  `FAIL <id>: detail` and any failed assertion exits nonzero; `GAP` is never used as a pass. Its 5
  rows are `SV1` pure plans and typed refusals (`.http2`/`.http3` constructions return typed
  `protocolRefused` before any socket with the same listener serving an `.http1` control request,
  `newPerWorker` returns typed `.perWorkerUnsupported` with no socket, and the standalone public
  surface elaborates); `SV2` lazy single connection opening, concurrent runs bound to distinct
  per-path response bodies with nonblocking no-pending-second-request observation, idempotent
  close, post-close typed `closed` refusal with no further client connection, and clean
  connection disposition with peer-observed close and fresh later connection; `SV3` defaults merge
  (request line, `Host`, profile default/auth/override and single auth header), same-origin
  redirect with per-hop signer contexts, cross-origin redirect typed refusal before foreign
  connect/write, hop cap and body bound (`bodyTooLarge 4` beside a successful bound-5 control);
  `SV4` signer destination binding (bound signer foreign, unresolved initial and unresolved
  redirect-hop destinations; any-destination signer unresolved/foreign initial refusals),
  whole-body/empty-body signer acceptance and refusal before request bytes, preflight refusals and
  `allowRetry`-gated retry; and `SV5` standalone public surface and two independent single-context
  clients. Existing standalone contract rows `CL1`-`CL11` are preserved by running
  `check/ClientStandaloneContract.lean` separately. `TransportStd.Client` exposes no source-body
  route (`sendSource? := none`), so streaming source-body digest views are neither probed nor
  claimed; live TLS ALPN handshake is not re-run here and remains covered by the package's
  existing TLS contract; a non-clean carrier close note is not deterministically inducible over
  plaintext loopback and remains an inspection limitation.

  ```bash
  nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'
  ```

- `transport-leanin` check. Peer binaries and copies of tracked server certificate fixtures live
  in a temporary artifact directory. The peers bind only `127.0.0.1`; the check runtime uses loopback
  only. `lake` may materialize pinned dependencies on first use, so the whole command is not
  necessarily offline. The check executable runs under a 60-second process-group timeout because a
  stalled peer/alert readiness or case must not hang the check; compiler and build steps are un-timed.
  A check of the owner-lane `pooledCarrier`/`pooledPool` route must create its loop with
  `Runtime.withCarrierLoop` on the calling thread, call every pool operation from that owner thread
  inside the continuation, and keep the pool and carriers inside the continuation; the pool submits
  each operation's root on worker 0's pinned lane and `Runtime.runOn` drives worker 0 and the loop
  only for the wait. A `sharedPooledPool` check may use either supported caller shape: the
  supplied-loop owner (`sharedPooledPool` dispatches an owner caller on the owner lane through the
  owner-TID check and `Runtime.runOn`) or a loopless non-carrier caller (dispatched to a worker),
  keeping worker 0 and its owner loop actively driven until calls finish; a caller owning a
  *different* loop is refused, and LeanIn carrier-task callers are avoided; the wrapper starts no
  driver. Finish calls and close carriers on the owner lane before loop/executor shutdown. The
  conformance suite's `POOL5-leanin` case exercises the loopless non-carrier caller shape, with the
  loop owner driving worker 0 and the loop until both callers complete.

  ```bash
  artifacts=$(mktemp -d /tmp/transport-leanin-check.XXXXXX)
  trap 'rm -rf "$artifacts"' EXIT
  mkdir -p "$artifacts/certificates"
  cp packages/transport-leanin/peer/fixtures/ca.crt \
     packages/transport-leanin/peer/fixtures/server.crt \
     packages/transport-leanin/peer/fixtures/server.key \
     packages/transport-leanin/peer/fixtures/untrusted.crt "$artifacts/certificates/"
  export ARTIFACTS="$artifacts"
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-peer" peer/peer.c -lssl -lcrypto &&
    cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-mtls-peer" check/MtlsPeer.c -lssl -lcrypto &&
    lake build &&
    lake build transport-leanin-check &&
    timeout --kill-after=1s 60s lake exe transport-leanin-check "$ARTIFACTS/transport-leanin-peer" "$ARTIFACTS/certificates" "$ARTIFACTS/transport-leanin-mtls-peer"'
  ```

- `transport-leanin` client facade contract. `transport-leanin-client-facade-contract` runs from
  the package directory and drives the public `TransportLeanin.Client` surface through
  check-owned in-process loopback HTTP/1.1 and HTTP/2 peers bound to `127.0.0.1` ephemeral ports,
  recording socket accepts and closes, request heads, headers, paths and bodies, HTTP/2 frames
  and serve scripts, with a harness clock for drain deadlines; no external process, fixture file,
  public network, wall-clock sleep, elapsed-time assertion or private adapter state is used.
  CF26-CF29 read only the Linux process `/proc/self/stat` fields 14+15 and `/proc/self/status`
  `VmRSS` as fixed-count segment observations; no elapsed time or throughput is asserted. Each
  row prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure.
  Its 36 rows are `CF1` multi-worker `Client` partition and owner resolution; `CF2` HTTP/2 single
  connection and stream-limit queue; `CF3` HTTP/1.1 default queue, typed `busy` and cancelled
  waiter; `CF4` HTTP/1.1 lazy growth and reuse; `CF5` HTTP/1.1 backpressure, body bound and stream
  laziness; `CF6` per-standalone negotiation (cleartext h2c, h1 and `.negotiate` rows, socketless https
  `.http2` construction and typed `.http3` refusal); `CF7` HTTP/2 flow-control backpressure and
  consumer-gated `WINDOW_UPDATE`; `CF8` default-retry GOAWAY replay and no-replay controls; `CF9`
  GOAWAY drain deadline; `CF10` default-retry transport loss and failed-open controls; `CF11`
  HTTP/2 close lifecycle; `CF11-client` multi-worker `Client.close` and worker-stop outcomes;
  `CF12` `OriginPool` refcount, compatibility key and closing; `CF13` and `CF13-h2` standalone
  worker binding and no registry; `CF14`, `CF14-client` and `CF14-h2` owner-bound stream handles;
  `CF15-profile` defaults, redirects and body bound; `CF15-signer` signing per attempt and hop;
  `CF15-retry` retry policy semantics; `CF15-retry-buffered` buffered started-body retry/redirect
  control; `CF16` owner observation and pinned lifecycle; and `CF17-preserve` a compile-time
  preservation control that elaborates exact-signature bindings for the existing
  `TransportLeanin.pooledCarrier`/`pooledPool`/`sharedPooledPool`, `Connection`/`Stream`/
  `Takeover`/`Exchange` types and `H2`/`H2.Outbound` exports before printing its row. The additive
  rows are `CF18-fastpath-h2-buffered` HTTP/2 buffered fast-path control;
  `CF19-fastpath-h2-fallback` HTTP/2 fallback body-source and stream controls;
  `CF20-fastpath-h2-failures` HTTP/2 buffered completion-latch failure and queue controls;
  `CF21-fastpath-h1-pool` HTTP/1.1 idle-slot reuse, non-reusable close, lazy growth, queueing,
  cancellation and opening-reservation controls; `CF22-fastpath-h1-stream-fallback` HTTP/1.1
  buffered/stream fallback and body-source controls; `CF23-fastpath-h1-close-ordering` HTTP/1.1
  close-during-connect, close-command priority and queued-waiter FIFO controls;
  `CF24-fastpath-h2-stream-pull` HTTP/2 streaming, fragmentation, interleaving and fallback
  controls; `CF25-fastpath-h2-stream-failures` HTTP/2 buffered-frame failure, loss, reset,
  GOAWAY and stream-queueing controls; `CF26-h2-handle-reuse` bounded handle-table reuse and
  stale-token isolation; `CF27-h2-cancel-goaway-close` cancel/deadline, GOAWAY/connection-loss
  and close lifecycle controls; `CF28-h2-handle-release` open-failure, policy retry/redirect
  supersession and upload/duplex/subscription release controls; and `CF29-h2-long-run`
  fixed-count segmented steady-state CPU/RSS regression over buffered and `openStream` paths.
  `CF21` and `CF23` pin the corrected HTTP/1.1 opening-reservation capacity accounting and close
  ordering at the existing public pool boundary, with `CF22` as the preserved control. The
  existing `Pool` and `H2` surfaces and the root `Http` import closure are unchanged.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-client-facade-contract &&
    lake exe transport-leanin-client-facade-contract'
  ```

  The repository full gate is unchanged:

  ```bash
  nix develop "path:$PWD" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run "$f"; done && cd tests/suite && lake build && lake exe http-suite'
  ```

  The root `Http` import-closure check is unchanged:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
  ```

- `transport-leanin` client HTTP/2 duplex receive-cancellation contract.
  `transport-leanin-client-h2-duplex-receive-contract` runs from the package directory as its own
  check executable against a check-owned in-process loopback h2c peer on `127.0.0.1` ephemeral
  ports with deterministic gates and a harness clock; no external process, fixture file, public
  network, wall-clock sleep, elapsed-time assertion or private adapter state is used. Each row
  prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure. Its
  two rows are `client-h2-duplex-receive-cancellation-retains-frames` (eight concurrent `.duplex`
  POST streams on one public `Standalone` connection, each stream's gated request `BodySource`
  offering one non-empty piece per round while the peer answers each client DATA frame with one
  contiguous response burst — `HEADERS 200` once, then response DATA chunks with `END_STREAM` on
  the final burst — under an explicit ordering where stream 0's round-0 response burst is written
  while a harness-clock-scheduled owner-lane gate body pulls its first piece through the public
  handle and the other streams start only after that burst; each stream's `next?` returns exactly
  the scripted response DATA pieces in wire order as `some (.piece (.data bytes))`, `await`
  returns status 200, version major 2, exact headers and exact concatenated body octets, and the
  peer observes each request HEADERS path, concatenated request DATA equal to the scripted body
  pieces, END_STREAM and no client `RST_STREAM`) and
  `client-h2-duplex-receive-intact-burst-control` (a bodyless GET on a fresh public `Standalone`
  connection to the same peer whose response is the same scripted shape sent as one intact burst
  with no concurrent request-body offers; `next?` returns every scripted DATA piece in order,
  `await` returns the exact 200/major-2 response, and the peer validates its request HEADERS and
  observes no client `RST_STREAM`).

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-client-h2-duplex-receive-contract &&
    lake exe transport-leanin-client-h2-duplex-receive-contract'
  ```

- `transport-leanin` client facade verification contract. The independent verification contract
  `packages/transport-leanin/check/ClientVerificationContract.lean` is ordinary non-`module` Lean
  with no `lake_exe` target and runs from the `packages/transport-leanin` package Lake environment
  after `lake build TransportLeanin` with the self-contained LeanIn `libleanin_LeanIn.so`
  `--load-dynlib` flag. It drives the
  public `TransportLeanin.Client` facade (`Client`, `Standalone`, `OriginPool`, `StreamHandle`,
  config values, `Negotiation.plan` and `Http.Protocol.decide`) through check-owned in-process
  loopback HTTP/1.1 and h2c peers bound to `127.0.0.1` ephemeral ports, observing accepts/closes,
  request heads/headers/paths/bodies, HTTP/2 frames and stream ids, and source pull counts, with
  `HarnessClock` for drain deadlines; no external process, fixture file, C peer, TLS peer, public
  network, wall-clock sleep or private adapter state is used. Each row prints `PASS <id>`,
  `FAIL <id>: detail`, or `GAP <id>: detail`; the executable exits nonzero on any `FAIL`, and a
  `GAP` never counts as a `PASS`. Its 12 rows are `CV1` connection counts and lazy single-flight
  open (construction opens no socket, concurrent first requests share one accepted h2 connection,
  per-worker and per-origin separation, idle retention with no background reconnect, h1.1 default
  connection, lazy `maxConnections := 2` growth, `Standalone` single connection and independent
  standalones); `CV2` `OriginPool` refcount and compatibility key (origin, protocol, TLS/mTLS/
  verification, limits, `recvChunkSize`, `connectTimeout`, path/query/resolver exclusion, shared
  pooled accept counts, closing one and closing the last, typed `OriginPool.close` refusal and
  idempotence, foreign-executor refusal, standalone not pooled); `CV3` owner/wrong-worker
  refusals and owner-pinned stream handles (all six handle operations refuse worker 1, unbound
  and foreign-executor contexts typed before peer frames or closes, owner operations return the
  handle's own stream id/pieces/body, sibling stream unaffected); `CV4` bounded queue/typed busy
  and flow-control backpressure (h1.1 pending queue bound, no queued request bytes, typed `busy`
  overflow, FIFO admission, cancelled waiter slot removal; h2 `MAX_CONCURRENT_STREAMS=1` pending
  queue; zero-window upload HEADERS only, one source piece pulled, control frames, credit-bounded
  DATA in source order/END_STREAM after `WINDOW_UPDATE`, consumer-gated response `WINDOW_UPDATE`);
  `CV5` GOAWAY no-overlap drain, `lastStreamId` retry and drain deadline (stream 1 drains while
  stream 3 retries on a replacement accepted only after close 0; POST above `lastStreamId` typed
  `goAwayUnprocessed 1` with no replay; `maxAttempts := 1` control; draining pending overflow
  typed `busy`; repeated lower `lastStreamId` GOAWAY observed with drain/no-overlap invariants;
  `HarnessClock` `drainDeadlineMs` expiry typed `drainDeadline` and deferred request lazily
  opening a replacement); `CV6` transport loss vs clean close (abrupt h1/h2 loss fails active work
  typed transport failure with h2 `connectionLost` and h1 typed adapter transport failure, no
  silent replay, started sources not reopened, allowed retry on a replacement, queued work follows
  replacement; clean h1 `Connection: close` and h2 end/close preserve the response outcome and a
  later request opens a fresh connection); `CV7` `Client.close` and worker stop (two-worker close
  and queued refusals, active drain, worker-lane busy close, idempotence, post-close closed,
  stopped-executor mapping, `drainDeadline` expiry, and worker stop settling active/queued work
  held across it typed `laneStopped` with no hang); `CV8` per-worker protocol negotiation (pure
  `Negotiation.plan`/`Http.Protocol.decide` ALPN/h2c/h1/http3 evidence including `h2OverTls := true`, the HTTPS `.negotiate` `["h2", "http/1.1"]` fallback plan and the explicit `.http2`
  `["h2"]` plan, cleartext live h2c and h1 peers, socketless `Standalone` construction for
  explicit `.http2` over HTTPS, `Client` HTTPS `.http2` first-request/openStream
  `connectionLost` under an empty resolver before any socket, typed `.http3` refusal before any
  socket with same-peer `.http1` control, cross-worker divergence, independent per-worker Client
  connections, replacement re-negotiation); `CV9` defaults merge and cross-origin redirect
  stripping (profile defaults/auth/overrides and case-insensitive overrides on Client and
  Standalone, same-origin redirect keeps credentials with a signer observing them, cross-origin
  stripping removes `Authorization`/`Cookie`/`Proxy-Authorization` including defaults and keeps
  non-credential defaults with a signer observing the stripped state, bound-origin signer and
  foreign standalone refusal before foreign connect/write, hop cap and unsupported `Location`);
  `CV10` signer per attempt/hop, destination binding and streaming digest (bound destination
  refusal before source open or sign callback with source open/pull counts, any-destination signer
  observing credential state after stripping with same-origin control, fresh `SignerContext` per
  attempt/hop with no accumulation, profile signer ordering and failure before any request byte,
  precomputed digest, left-to-right streaming fold with end and source read error, `.wholeBytes`
  streaming refusal before source open, `.wholeOrDigest` without digest refusal, hook refusal,
  `allowRetry`/profile-only/no-signer replay gates over GOAWAY); `CV11` honest gaps and limitations
  (h2 `.awaitOnly` non-streaming `maxBodyBytes` typed `bodyTooLarge 4` outcome observed at await
  while retaining HTTP/2 `.streaming` enforces incrementally and is covered by
  `transport-leanin-client-h2-retaining-body-bound-contract`, repeated lower-`lastStreamId` GOAWAY
  observed in `CV5`, h1 cancel/deadline terminal await synthetic head response known limitation,
  H2 config `limits`/`recvChunkSize` application as an inspection limitation, idle retention/no
  reconnection observed in `CV1`); and `CV12` preservation/no production changes (compile-time
  public export/type bindings for `TransportLeanin.Client` and existing `Pool`/`H2` surfaces,
  `Subclient` absence recorded as an inspection note, root `Http` import closure and existing
  contracts checked separately). Known limitations are not masked: `GAP CV11` is emitted only when
  the observed h1 cancel/deadline terminal awaits match the synthetic `ok status 200 body ""`
  shape (otherwise the row fails) and states the known h1 stream-policy limitation; h2
  `.awaitOnly` (non-streaming kind) observes the typed `bodyTooLarge 4` outcome at await while
  retaining HTTP/2 `.streaming` enforces the bound incrementally at DATA arrival (covered by
  `transport-leanin-client-h2-retaining-body-bound-contract`); repeated lower-`lastStreamId` GOAWAY while draining is observed in
  `CV5` (the draining connection ignores it, both streams complete on the old connection and no
  replacement is accepted, with drain/no-overlap invariants holding); H2 `ConnectionConfig`
  `limits`/`recvChunkSize` application is an inspection limitation (`CV2` verifies only that they
  are part of `PoolKey`; HTTP/2 `limits` is not applied, while the verified TLS HTTP/2 route uses
  `recvChunkSize` as its TLS plaintext read bound and refuses zero before connecting, and the
  cleartext h2c route does not use it); no h2 idle TTL, eviction or background reconnect exists by
  design and `CV1` observes idle retention/no reconnect with peer accept counts; live TLS ALPN
  handshake is not re-run here because `lake env lean --run` loads LeanIn dynlibs but does not
  link sc_tls's `extern_lib openssl` and the suite owns no `lake_exe`/lakefile target, while live
  TLS ALPN selection/refusal remains covered by existing `transport-leanin-check` tls-alpn rows
  and by `transport-leanin-tls-h2-client-contract`; `Client` has no `openExchange` method and
  `CV8` uses `Client.run`/`Client.openStream` for before-socket negotiation refusals.

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 180s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientVerificationContract.lean'
  ```

  Paired client runtime profile/timing rows, per-request counts and remaining LeanIn #302 asks
  are recorded in `packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`.

- `transport-leanin` verified TLS HTTP/2 and adaptive ALPN client contract.
  `transport-leanin-tls-h2-client-contract` (`check/TlsH2ClientContract.lean`, root module
  `TlsH2ClientContract`, `srcDir := "check"`; loopback peer `check/TlsH2Peer.c`) runs from the
  package directory as its own `lake_exe` executable linking `-luv -lssl -lcrypto`. It requires
  `TRANSPORT_LEANIN_TLS_PEER` (absolute path to the peer compiled from `check/TlsH2Peer.c` with
  `cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`) and `TRANSPORT_LEANIN_CERTS` (a
  writable directory outside the repository), generates a loopback CA, a `DNS:localhost` leaf
  and an independent untrusted CA in that directory with `openssl` at startup, and writes no
  certificate into the repository. It prints one `PASS <id>` or `FAIL <id>: detail` line per row
  and exits nonzero on any failure. Its twenty-nine rows are
  `tls-h2-standalone-multiplex-reuse`, `tls-h2-standalone-independence`,
  `tls-h2-client-multiplex-reuse`, `tls-h2-originpool-shared-refcount-key`,
  `tls-h2-alpn-refusal-no-fallback`, `tls-h2-certificate-refusals`,
  `tls-h2-reset-goaway-scoping-reuse`, `tls-h2-flow-control-zero-window`,
  `tls-h2-cancel-deadline-scoping`, `tls-h2-truncation-connection-loss`,
  `tls-negotiation-capabilities-plan`, `tls-h1-preserved-http1`,
  `h2c-cleartext-preserved`, `tls-h2-non-retaining-streaming`,
  `adaptive-negotiate-h2-selected`, `adaptive-negotiate-h1-selected`,
  `adaptive-negotiate-no-alpn-h1`, `adaptive-negotiate-alpn-unsupported`,
  `adaptive-explicit-preserved`, `adaptive-cert-refusal-preserved`,
  `adaptive-client-worker-cache`, `adaptive-originpool-shared-decision`,
  `adaptive-h2-sse-multiplex`, `adaptive-h2-goaway-loss-replacement`,
  `adaptive-h2-reset-cancel-deadline`, `adaptive-h1-pool-sizing`,
  `adaptive-h1-streaming-abandon`, `adaptive-close-idempotent-drain` and
  `adaptive-tls-refusals`. The non-retaining row covers the
  `h2-nonretaining` events/empty-DATA omission/trailers/cached empty-body `await` with connection
  reuse and default retaining control, non-retaining `h2-signal-cancel` and `deadline`, and
  `h2-reset` path-bound `nr-reset-b`/`nr-after` with typed `.streamProtocol (.reset 7)` failure
  matched structurally by `isResetStream 7` and reuse; the adaptive rows cover one-handshake ALPN
  selection and H2/H1 adoption
  (`adaptive-negotiate-*`), unoffered-selection refusal taxonomy beside explicit `.http2`
  controls, per-worker `Client` caching and `OriginPool` shared decision, adaptive H2
  non-retaining SSE multiplex, GOAWAY/connection-loss replacement with H2-only offers,
  typed `.streamProtocol` reset matching and GOAWAY scoping, cancel/deadline scoping, adaptive H1
  pool growth/FIFO/typed stream refusals, adaptive H1 streaming retain/abandon, close idempotence
  and drain deadlines, and adaptive TLS
  refusals/zero geometry/truncation; `check/TlsH2Peer.c` adds the `serve-adaptive`,
  `serve-adaptive-h1`, `serve-h1-no-alpn`, `serve-h1-multi`, `serve-alternating`,
  `serve-hold-handshake`, `serve-h2-sse` and refusal modes while keeping its prior modes. It
  covers verified TLS HTTP/2 multiplexing and one-connection reuse on `Standalone`, `Client` and
  shared `OriginPool`; typed ALPN refusal with no fallback and no second connection; trusted,
  untrusted-CA, hostname-mismatch and zero-`recvChunkSize` outcomes; reset and GOAWAY scoping,
  zero-window upload credit, cancel/deadline CANCEL reset, and truncation connection loss beside
  clean-close controls; the pure `Negotiation` capability/plan/configure/prepare values; the
  preserved explicit HTTPS `.http1` H1 TLS route and adaptive HTTPS `.negotiate`
  single-handshake selection; and preserved cleartext h2c.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 60s bash -c 'cd packages/transport-leanin && artifacts=$(mktemp -d /tmp/transport-leanin-tls-h2.XXXXXX) && trap "rm -rf \"$artifacts\"" EXIT && mkdir -p "$artifacts/certificates" && cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-h2-peer" check/TlsH2Peer.c -lssl -lcrypto && lake build transport-leanin-tls-h2-client-contract && TRANSPORT_LEANIN_TLS_PEER="$artifacts/tls-h2-peer" TRANSPORT_LEANIN_CERTS="$artifacts/certificates" lake exe transport-leanin-tls-h2-client-contract'
  ```

- `transport-leanin` HTTPS HTTP/2 streaming `bodySource` contract.
  `transport-leanin-https-h2-streaming-contract` (`check/HttpsH2StreamingContract.lean`, root
  module `HttpsH2StreamingContract`, `srcDir := "check"`; loopback peer
  `check/HttpsH2StreamingPeer.c`) is a native executable target linking `-luv -lssl -lcrypto`
  and runs from the package directory against a check-owned loopback OpenSSL TLS peer selecting
  ALPN `h2` on `127.0.0.1` at an ephemeral port, with runtime-generated certificates under an
  absolute temporary directory outside the repository and no public network. It requires
  `TRANSPORT_LEANIN_HTTPS_H2_PEER` (absolute path to the compiled peer) and
  `TRANSPORT_LEANIN_HTTPS_H2_CERTS` (writable certificate directory outside the repository), and
  drives public `TransportLeanin.Client` `Standalone`, `openStream`, `StreamHandle` and typed
  outcomes with gated `Request.bodySource` and `options := { retainBody := false }`. Its six
  rows are `https-h2-streaming-bidi-early-response` (two concurrent `.streaming` POSTs; response
  `.head`/`.data` arrive before request END_STREAM while gated body pulls continue under
  flow-control credit, with exact both-direction request bytes/END and response
  bytes/trailers/end), `https-h2-streaming-nonretaining-credit` (connection `WINDOW_UPDATE 0`
  restored immediately for A's data, zero stream-level `WINDOW_UPDATE` for A before `.data`
  consumption, exactly one stream update after the pop, sibling completion, and reuse/close/reuse
  on one connection), `https-h2-streaming-headers-only` (one HEADERS block with
  `END_HEADERS|END_STREAM` yields `.head` then `.end` with no `.trailers`, status and headers in
  `.head` and the terminal `Response`, empty trailers and body, and cached `await`),
  `https-h2-streaming-cancel-deadline` (cancel and deadline each reset only their stream with
  `RST_STREAM` CANCEL code 8 while the sibling completes; late body offers stop via `BodyGate`;
  a parked `BodyReader.next` is not force-interrupted and unblocks only on the caller's own stop
  or queue close, with the later piece discarded and zero late DATA after reset),
  `https-h2-streaming-interleaved-burst` (an interleaved TLS bidirectional burst with exact
  both-stream reconstruction and no `.wantRead`-during-write failure) and
  `https-h2-streaming-interleaved-burst-keyupdate` (the same script with a TLS 1.3 KeyUpdate
  request on the first response write; neither schedule reproduced `.wantRead`, with the caveat
  that the client read arm may process the KeyUpdate before the next write, so no production fix
  is claimed). Each row prints `PASS <id>` or `FAIL <id>: detail`; the executable exits nonzero
  on failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 60s bash -c 'cd packages/transport-leanin && artifacts=$(mktemp -d /tmp/transport-leanin-https-h2.XXXXXX) && trap "rm -rf \"$artifacts\"" EXIT && mkdir -p "$artifacts/certificates" && cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/https-h2-streaming-peer" check/HttpsH2StreamingPeer.c -lssl -lcrypto && lake build transport-leanin-https-h2-streaming-contract && TRANSPORT_LEANIN_HTTPS_H2_PEER="$artifacts/https-h2-streaming-peer" TRANSPORT_LEANIN_HTTPS_H2_CERTS="$artifacts/certificates" lake exe transport-leanin-https-h2-streaming-contract'
  ```

- `transport-leanin` TLS server-name override direct contract.
  `transport-leanin-tls-server-name-contract` (`check/TlsServerNameContract.lean`, root module
  `TlsServerNameContract`, `srcDir := "check"`; loopback peer `check/TlsServerNamePeer.c`) is a
  native executable target linking `-luv -lssl -lcrypto` and runs from the package directory after
  generating runtime certificates and compiling the peer into a temporary directory outside the
  repository (a CA, an untrusted CA, a server leaf with
  `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`, a bad CA file, and a client CA and
  identity for mTLS), binding only `127.0.0.1` and using no public network. It requires
  `TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER` and `TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS`. Its eight
  rows are `h1-direct-override-success`, `h1-no-override-hostname-mismatch`,
  `h1-wrong-override-hostname-mismatch`, `h1-untrusted-ca-refusal`,
  `h1-invalid-override-setup`, `h1-negotiation-preserves-override`,
  `h1-mtls-identity-preserved` and `h1-default-none-preserved`; they assert typed
  `TransportLeanin.Error` success and refusals, peer-observed `Host`, SNI and client subject,
  resolver lookups only for `127.0.0.1`, and zero resolver calls and accepted sockets for invalid
  overrides. Each row prints `PASS <id>` or `FAIL <id>: detail`; the executable exits nonzero on
  failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
    set -e
    cd packages/transport-leanin
    artifacts=$(mktemp -d /tmp/transport-leanin-tls-server-name.XXXXXX)
    trap "rm -rf \"$artifacts\"" EXIT
    mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    printf "not a pem certificate\n" > "$certs/bad-ca.crt"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
    printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
    openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=transport-leanin tls server-name client/O=Scidonia Check"
    printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
    openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-peer" check/TlsServerNamePeer.c -lssl -lcrypto
    lake build transport-leanin-tls-server-name-contract
    TRANSPORT_LEANIN_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-peer" TRANSPORT_LEANIN_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe transport-leanin-tls-server-name-contract
  '
  ```

- `transport-leanin` TLS server-name override client contract.
  `transport-leanin-tls-server-name-client-contract` (`check/TlsServerNameClientContract.lean`,
  root module `TlsServerNameClientContract`, `srcDir := "check"`; loopback peer
  `check/TlsServerNameClientPeer.c`) is a native executable target linking `-luv -lssl -lcrypto`
  and runs from the package directory after generating runtime certificates and compiling the peer
  into a temporary directory outside the repository (a CA, an untrusted CA, a server leaf with
  `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`, a bad CA file, and a client CA and
  identity for mTLS), binding only `127.0.0.1` and using no public network. It requires
  `TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER` and
  `TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS`. Its thirteen rows are
  `client-standalone-override-protocol-matrix`, `client-client-override-protocol-matrix`,
  `client-originpool-override-protocol-matrix`, `client-no-override-hostname-mismatch`,
  `client-wrong-override-hostname-mismatch`, `client-untrusted-ca-refusal`,
  `client-invalid-override-setup`, `client-mtls-override-success-preserved`,
  `client-default-none-preserved`,
  `client-poolkey-equality-includes-server-name-excludes-resolver`,
  `client-standalone-different-overrides-isolated`, `client-originpool-same-override-shared` and
  `client-originpool-different-overrides-isolated`; they drive `Standalone`, `Client` and
  `OriginPool` across explicit `.http2`, adaptive `.negotiate` and explicit `.http1`, asserting
  typed success and exact error constructors, per-connection SNI, `Host`/`:authority` from the URL
  authority, resolver lookups only for `127.0.0.1`, mTLS identity, zero resolver calls and
  accepted sockets for invalid overrides, and pool-key isolation by `tls.serverName` with the
  resolver still excluded. Each row prints `PASS <id>` or `FAIL <id>: detail`; the executable
  exits nonzero on failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 240s bash -c '
    set -e
    cd packages/transport-leanin
    artifacts=$(mktemp -d /tmp/transport-leanin-tls-server-name-client.XXXXXX)
    trap "rm -rf \"$artifacts\"" EXIT
    mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=transport-leanin tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    printf "not a pem certificate\n" > "$certs/bad-ca.crt"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
    printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
    openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=transport-leanin tls server-name client/O=Scidonia Check"
    printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
    openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-client-peer" check/TlsServerNameClientPeer.c -lssl -lcrypto
    lake build transport-leanin-tls-server-name-client-contract
    TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_PEER="$artifacts/tls-server-name-client-peer" TRANSPORT_LEANIN_TLS_SERVER_NAME_CLIENT_CERTS="$artifacts/certificates" lake exe transport-leanin-tls-server-name-client-contract
  '
  ```

- `transport-leanin` pinned-receive contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after `lake build TransportLeanin`; its check-owned loopback h2c peer `check/contracts/OutboundPinnedRecvPeer.c`
  is compiled into a temporary directory outside the repository with `-pthread` and no TLS
  library, and the check executable takes the compiled peer as its argument. It drives the public
  `Outbound.connect`, `Session.openStream`, `StreamHandle.await` and `Session.close` entries with
  the public `Controls` (`hooks`, `clock`, `stop`, `readDeadline`, `deadlineAt`) and covers five
  rows: `outbound-default-handshake-control` (fresh never-set stop, no read deadline and no
  absolute deadline: connect returns `.ok session`, one bodyless GET yields version major 2,
  status 200 and body `ok`, and `Session.close` returns `none`), `outbound-handshake-stop-red`
  (pre-fired stop makes connect return `.error (.receiveFailed "the HTTP/2 server SETTINGS read was stopped")`), `outbound-handshake-deadline-red` (a spent zero read deadline makes connect
  return `.error (.receiveFailed "the HTTP/2 server SETTINGS read reached its deadline")`),
  `outbound-session-stop-red` (a fired stop after a clean handshake makes the awaited handle
  report `.error (.connectionLost "the HTTP/2 connection read was stopped")` and `Session.close`
  report `some (.receiveFailed "the HTTP/2 connection read was stopped")`), and
  `outbound-session-deadline-red` (a harness-clock advance to the absolute deadline before
  opening a bodyless GET makes the handle report `.error (.connectionLost "the HTTP/2 connection read reached its deadline")` and `Session.close` report `some (.receiveFailed "the HTTP/2 connection read reached its deadline")`). Each row runs on the carrier loop's owner thread with
  an executor that starts no background carriers, so the lane is driven only by
  `StreamHandle.await` and `Session.close` and the observation order follows the check's call
  order without sleeping.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-pinned-recv.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundPinnedRecvPeer.c &&
    timeout --kill-after=1s 60s lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/contracts/OutboundPinnedRecvContract.lean "$artifacts/peer"'
  ```

- `transport-leanin` outbound mailbox contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after
  `lake build TransportLeanin`; its check-owned loopback h2c peer
  `check/contracts/OutboundMailboxPeer.c` is compiled into a temporary directory outside the
  repository with `-pthread` and no TLS library, and the check executable takes the compiled peer
  as its argument. The rows cover capacity-64 full refusal/FIFO, cross-thread wake cycles,
  blocking body offer and close, and closed refusal/idempotence. It drives only the public
  outbound session boundary (`Outbound.connect`,
  `Session.openStream`, `openStreamDuplex`, `openSubscription`, `Session.close`,
  `StreamHandle.await`/`cancel`/`deadline`, `SubscriptionHandle.await`/`complete`) beside the
  peer and caller-owned body sources and gates; no private command mailbox, queue, or wake state
  is named or reached. It covers four rows: `outbound-mailbox-capacity-full-fifo` (with the peer
  withholding ordinal 65, 64 bodyless opens fill the capacity-64 mailbox before lane drive, the
  65th open and a cancel while full return the exact full-mailbox refusal, awaiting handles 0..63
  yields status 200, version major 2 and each handle's decimal ordinal body in FIFO order, a later
  open yields `64`, cancelling `/sig` before any await yields canceled while `/keep` completes,
  and the peer observes REQ 0..66 and one RST 65 8), `outbound-mailbox-wake-cycles-cross-thread`
  (four cycles where a dedicated non-owner OS thread opens a bodyless stream while the owner
  drives no lane until `StreamHandle.await`, yielding 200/version 2 and the cycle's ordinal body
  in order), `outbound-mailbox-body-offer-waiting` (a gated three-piece streamed body parks an
  off-lane worker, observes no further pull and a full-mailbox refusal while the body offer waits,
  drains 64 queued opens and echoes the joined body with one `openReader` and four `next`
  observations; and in a second phase closing the session while the body offer waits is
  idempotent, fails the streamed handle with `.error (.connectionLost "the outbound HTTP/2 session was closed before the stream completed")`, and produces no wire for the queued opens),
  and `outbound-mailbox-close-closed-refusal-idempotent` (two bodyless streams and a bodyless
  subscription open before lane drive, first and second `Session.close` both return `none`,
  post-close open/cancel/deadline return the exact closed-session failures,
  `SubscriptionHandle.complete` returns `.ok ()`, awaiting the handles fails with the exact
  closed-before-complete failure, and the peer prints no REQ or RST). Each row runs on the carrier
  loop's owning thread with an executor that starts no background carriers, so the lane is driven
  only by `StreamHandle.await` and `Session.close`; the peer binds only `127.0.0.1`, no public
  network is used, and the standalone interpreter run runs under a 60-second outer timeout. The
  contract is implementation-agnostic and remains green on the current `Mpsc` owner-wake mailbox
  bytes.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-mailbox.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&
    timeout --kill-after=1s 60s lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/contracts/OutboundMailboxContract.lean "$artifacts/peer"'
  ```

- `transport-leanin` outbound lane-handoff wake contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after
  `lake build TransportLeanin`; its check-owned loopback h2c peer
  `check/contracts/OutboundMailboxPeer.c` is compiled into a temporary directory outside the
  repository with `-pthread` and no TLS library, and the check executable takes the compiled peer
  as its argument. It drives only the public outbound session boundary (`Outbound.connect`,
  `Session.openStream`, `Session.close`, `StreamHandle.await`) and covers two rows:
  `outbound-lane-wake-while-read-parked` (a peer withholding ordinal 0 leaves stream 0 live with
  its response withheld while a dedicated non-owner OS thread observes `REQ 0`, opens stream 1,
  awaits its own 200/version-major-2/body `"1"` response, and closes the session while the
  owner's stream-0 await returns the exact closed-before-complete failure) and
  `outbound-lane-close-wakes-parked-owner` (a helper stream 1 completes while stream 0 is
  withheld and the owner's `Session.close` returns `none`, waking the parked lane and failing
  stream 0 with the exact closed-before-complete detail); both rows expect peer lines
  `["REQ 0", "REQ 1"]` with no `RST` and peer exit 0. Each row runs on the carrier loop's owner
  thread with an executor that starts no background carriers and no sleeping, passes the compiled
  peer as its first argument or through `TRANSPORT_LEANIN_PEER`, and runs under a 60-second outer
  timeout; the peer binds only `127.0.0.1` and no public network is used.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-lane-handoff.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/contracts/OutboundMailboxPeer.c &&
    timeout --kill-after=1s 60s lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/H2OutboundLaneHandoffContract.lean "$artifacts/peer"'
  ```

- `transport-leanin` pinned HTTP/2 contracts. Each pinned h2 route contract is its own check
  executable under `packages/transport-leanin/check/`, built and run from the package directory
  against a loopback HTTP/2 peer the command compiles at run time into a temporary directory
  outside the repository — the tracked fixture peer for most contracts, and for the outbound
  lane-release, connection-loss, reset-scoping, stream-signals, duplex and profile contracts a
  package-local peer; the peers bind only `127.0.0.1`,
  and the peer's path is handed to the executable through `TRANSPORT_LEANIN_PEER` or its first
  argument (the profile-close contract takes its three peer paths as positional arguments). The
  `h2-carrier` contract pins one request over the owner-lane carrier bridge, the
  `h2-session` contract pins `h2Pool` → `Pool.toTransport` → `Session.openStream` end to end, the
  `h2-two-streams` contract pins two concurrent session streams with the nghttp2 peer's own
  stream-identifier assertion (peer compiled with the flags `pkg-config --cflags --libs libnghttp2`
  reports), the `h2-failure-scoping` contract pins a mid-connection stream reset as a typed failure
  on its own stream while the sibling completes, and a peer GOAWAY as typed failures on both active
  handles, and the `h2-credit-row` contract pins request-body uploads whose DATA frames the peer
  validates against every granted credit row. The `h2-outbound-session` contract pins the outbound
  dispatcher's owner-thread connect, bodyless stream and close end to end, an off-owner connect
  refusal, and a non-owner thread opening and awaiting its own stream while the owner drives the
  loop, the `h2-outbound-lane-release` contract pins a stream awaited on the owner thread and one
  awaited on a non-owner thread each completing on its own handle, and a sibling completing while
  another stream's consumer is parked before awaiting its handle, the `h2-outbound-loss` contract
  pins a peer GOAWAY, an end of input, and an abrupt reset each failing both active handles with
  `StreamFailure.connectionLost` carrying the cause while `Session.close` reports
  `Error.receiveFailed` with the same episode's detail, and a non-owner close during a parked owner
  await failing the handle typed while that close reports clean, and the `h2-outbound-credit`
  contract pins streamed and buffered bodies waiting for granted credit under a zero initial
  stream window while the peer validates every DATA frame's stream, octets, credit, frame limit
  and END_STREAM position, a failing `bodySource` ending its stream typed `refused`, and a refused
  post-close open pulling no source, the `h2-outbound-reset-scoping` contract pins a peer
  RST_STREAM with INTERNAL_ERROR (2) on the first-arrived of two active streams failing that
  stream's own handle typed `StreamFailure.transport` carrying the refusal rendered for
  `ProtocolError.reset 2` while the sibling completes with its own 200/`ok` response and
  `Session.close` reports clean, the `h2-outbound-stream-signals` contract pins a caller-delivered
  deadline signal and a handle-cancel signal each retiring only its own stream with
  `StreamFailure.deadline` or `StreamFailure.cancelled`, a second signal on the settled handle
  returning `.ok ()`, and the sibling completing with its own 200/`ok` response while the peer
  validates on the wire that exactly one RST_STREAM carrying the CANCEL code (8) arrives on the
  signaled stream and no other stream is reset, and the `h2-outbound-duplex` contract pins a gated
  streamed request body still pulling while `DuplexHandle.read?` delivers response DATA pieces
  `early` then `late` before the handle's `await` reports the assembled 200/`earlylate` response
  at retirement, the sibling completing with its own 200/`ok` response, and the peer validating on
  the wire that request DATA arrives after response DATA on the duplex stream, the
  `h2-outbound-profile-routing` contract pins two subscription streams opened before either is
  awaited each delivering only their own stream's interleaved response DATA payloads in wire order
  to their own dedicated off-owner worker and each `await` reporting its own assembled 200 response
  while the package-local profile peer `check/H2OutboundProfilePeer.c` (compiled with `-pthread`
  and no TLS library) validates the wire, the `h2-outbound-profile-fanout` contract pins one
  subscription's consumer parked inside its `onMessage` callback while the lane keeps publishing
  and a sibling subscription delivers both its payloads and awaits its own 200 response, then the
  parked consumer draining its queued payloads in wire order after release while the package-local
  profile peer `check/H2OutboundProfilePeer.c` (compiled with `-pthread` and no TLS library)
  validates the wire, and the `h2-outbound-profile-close` contract pins a streamed-body
  subscription's `complete` ending the request side with an empty DATA frame carrying END_STREAM
  on the wire after the already-sent `req-alpha` piece, the peer serving its responses only after
  that END_STREAM and every delivery arriving after `complete` returned, while a second `complete`
  and a bodyless request's `complete` return `.ok ()`, a peer RST_STREAM carrying INTERNAL_ERROR
  (2) failing a subscription typed `StreamFailure.transport` with the rendered
  `ProtocolError.reset 2` detail while its sibling
  completes, connection loss failing both subscriptions typed `StreamFailure.connectionLost`
  matching `Session.close`'s `Error.receiveFailed` detail, and a caller cancel retiring only its
  own stream with one RST_STREAM carrying the CANCEL code (8) and typed `StreamFailure.cancelled`
  while its sibling completes, with the package-local profile peer `check/H2OutboundProfilePeer.c`,
  loss peer `check/H2OutboundLossPeer.c`, and signal peer `check/H2OutboundSignalPeer.c` (all
  compiled with `-pthread` and no TLS library and passed as the check's three positional arguments).
  A pinned h2 check
  creates its loop with
  `Runtime.withCarrierLoop` on the calling thread, issues every operation through `Runtime.runOn`
  against that loop, and keeps the connection inside the continuation; a multi-row check gives
  each row its own
  `withCarrierLoop`, since each loop is bound to its own harness clock.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build &&
    for t in transport-leanin-h2-carrier-contract transport-leanin-h2-session-contract \
             transport-leanin-h2-two-streams-contract transport-leanin-h2-failure-scoping-contract \
             transport-leanin-h2-credit-row-contract \
             transport-leanin-h2-outbound-session-contract \
             transport-leanin-h2-outbound-lane-release-contract \
             transport-leanin-h2-outbound-loss-contract \
             transport-leanin-h2-outbound-credit-contract \
             transport-leanin-h2-outbound-reset-scoping-contract \
             transport-leanin-h2-outbound-stream-signals-contract \
             transport-leanin-h2-outbound-duplex-contract \
             transport-leanin-h2-outbound-profile-routing-contract \
             transport-leanin-h2-outbound-profile-fanout-contract \
             transport-leanin-h2-outbound-profile-close-contract; do
      lake build "$t" || exit 1
      artifacts=$(mktemp -d /tmp/transport-leanin-h2.XXXXXX)
      if [ "$t" = transport-leanin-h2-two-streams-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" ../../fixtures/h2/h2-nghttp2-peer.c $(pkg-config --cflags --libs libnghttp2) || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-lane-release-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundLaneReleasePeer.c || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-loss-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundLossPeer.c || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-reset-scoping-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundLossPeer.c || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-stream-signals-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundSignalPeer.c || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-duplex-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundDuplexPeer.c || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-profile-routing-contract ] || [ "$t" = transport-leanin-h2-outbound-profile-fanout-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundProfilePeer.c || exit 1
      elif [ "$t" = transport-leanin-h2-outbound-profile-close-contract ]; then
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c || exit 1
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/loss-peer" check/H2OutboundLossPeer.c || exit 1
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/signal-peer" check/H2OutboundSignalPeer.c || exit 1
      else
        cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto || exit 1
      fi
      if [ "$t" = transport-leanin-h2-outbound-profile-close-contract ]; then
        lake exe "$t" "$artifacts/profile-peer" "$artifacts/loss-peer" "$artifacts/signal-peer" || exit 1
      else
        TRANSPORT_LEANIN_PEER="$artifacts/peer" lake exe "$t" || exit 1
      fi
      rm -rf "$artifacts"
    done'
  ```

- `transport-leanin` Unix-domain carrier contract. The Linux-only
  `transport-leanin-unix-carrier-contract` target is a non-default Lake target and is not part of
  the default build or gate. It drives the public `TransportLeanin.Unix` entries —
  `FixedAuthority.of?` and `FixedAuthority.hostHeader`, `sessionTransport` directly and through
  `Http.Session`, and `TransportLeanin.exchangeOverTransport` — against an in-process raw Unix
  peer on a temporary filesystem socket path inside `Runtime.withCarrierLoop`, with deterministic
  gates and a harness clock and no external network, external process, or wall-clock elapsed-time
  assertion. Its ten rows are `UNIX1` fixed-authority validation/canonicalization, `UNIX2`
  fixed-length exchange and canonical URL/Host mapping, `UNIX3` chunked exchange and non-default
  port, `UNIX4` authority and `Host` refusal before connect/write with an acceptance control,
  `UNIX5` same-authority redirect follow versus absent-`Host` refusal, `UNIX6` cross-authority
  redirect refusal and credential stripping, `UNIX7` retry preservation with fresh carriers,
  `UNIX8` bounded body limit and capability surface, `UNIX9` owner-lane precondition and
  `connectPinned`, and `UNIX10` cancellation/deadline/bounded close. It prints one `PASS UNIX<n>` or
  `FAIL UNIX<n>: detail` line per row (rows UNIX1–UNIX10) and exits nonzero when any assertion
  fails:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-unix-carrier-contract && lake exe transport-leanin-unix-carrier-contract'
  ```

- `transport-leanin` unified stream policy contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after
  `lake build TransportLeanin`; it compiles three loopback peer executables into a temporary
  directory outside the repository and passes them as positional arguments
  `[duplexPeer, profilePeer, h2Peer]`: `check/H2OutboundDuplexPeer.c`,
  `check/H2OutboundProfilePeer.c`, and the tracked `fixtures/h2/h2-peer.c` with `-lssl -lcrypto`,
  all compiled with `-pthread`. It loads the self-contained LeanIn `libleanin_LeanIn.so`
  `--load-dynlib` flag. Its 18
  rows are `csp-unified-await-policy`, `csp-unified-streaming-policy`,
  `csp-unified-duplex-policy`,
  `csp-unified-subscription-policy`, `csp-subscription-delivery-failure`,
  `csp-owner-guard-refusals`, `csp-unsupported-kind-and-raw-errors`,
  `csp-pool-owner-single-connection`, `csp-pool-owner-handle-refusal`,
  `csp-pool-idle-eviction-no-reconnect`, `csp-pool-goaway-vs-loss`,
  `csp-pool-closure-drain`, `csp-pool-duplex-and-unsupported-kind`,
  `csp-pool-policy-stream-limit`, `csp-h2pool-owner-lane`,
  `csp-loopback-duplex-unified-policy`, `csp-loopback-subscription-unified-policy`, and
  `csp-loopback-owner-guard`. The fourteen in-memory session/pool rows and
  `csp-h2pool-owner-lane` run in process regardless of peer arguments; each missing peer argument
  fails its loopback row with a named `setup:` failure and makes the executable exit nonzero. Each
  row prints `PASS <row-id>` or `FAIL <row-id>: <details>`.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-client-stream-policy.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/duplex-peer" check/H2OutboundDuplexPeer.c &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/profile-peer" check/H2OutboundProfilePeer.c &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
    timeout --kill-after=1s 60s lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/ClientStreamPolicyContract.lean "$artifacts/duplex-peer" "$artifacts/profile-peer" "$artifacts/h2-peer"'
  ```

- `transport-leanin` client streaming contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after
  `lake build TransportLeanin`; it drives the public `TransportLeanin.Client` and
  `TransportLeanin.Client.Standalone` `.streaming` handles and pooled `Client`
  (`Config.pool := some pool`) through check-owned in-process loopback HTTP/1.1 and h2c peers on
  `127.0.0.1` ephemeral ports, with deterministic gates and no external peer files, wall-clock
  sleep, elapsed-time assertion, or private adapter state. It loads the self-contained LeanIn
  `libleanin_LeanIn.so` `--load-dynlib` flag. Its five rows are CS1 HTTP/2 early head before DATA,
  ordered data pieces, trailers, end and terminal response trailers; CS2 HTTP/2
  cancel/deadline/reset and pooled connection reuse/close; CS3 HTTP/1.1 incremental
  head/data/trailers/end, keep-alive reuse, close-on-abandon, write-first request body, and
  `.duplex`/`.subscription` refusals; CS4 generic `Http.Session.Pool` carrier-stream streaming,
  reuse, close-on-abandon and missing-`exchangeStream` refusal plus pooled HTTP/1.1 reuse; and
  CS5 delayed-token SSE complete/cancel/deadline and pooled reuse rows for HTTP/1.1 and HTTP/2.
  Each row prints `PASS <id>` or `FAIL <id>: detail` and the process exits nonzero on any FAIL.

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && timeout --kill-after=1s 120s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/ClientStreamingContract.lean'
  ```

- `transport-leanin` client non-retaining streaming contract.
  `transport-leanin-client-non-retaining-stream-contract` runs from the package directory as its
  own check executable against a check-owned in-process loopback HTTP/1.1 peer on `127.0.0.1`
  ephemeral ports, with deterministic gates and no external process, fixture file, C peer, TLS,
  public network, wall-clock sleep, elapsed-time assertion or private adapter state. It drives
  the public `TransportLeanin.Client` `Standalone`, `Client` and `OriginPool` `openStream`
  entries with `kind := .streaming` and `options := { retainBody := false }` beside the default
  `{}` retaining control. Its seven rows are `nr-default-retaining-control` (default retaining
  event order, exact 8 MiB body and reuse control), `nr-event-order-no-retention` (event order,
  exact bytes, metadata/trailers with empty cached `await` body, empty-piece omission and bounded
  `VmRSS` delta), `nr-await-semantics` (direct, partial-consumption and cached `await`,
  cancel/deadline/read-failure typed outcomes and carrier close), `nr-max-body-bytes` (exact-bound
  delivery, sticky and cumulative refusal with close, under-limit completion with reuse),
  `nr-reuse-close-on-abandon` (completion reuse and fresh carrier after cancel, deadline,
  over-bound refusal and read failure), `nr-multiworker-client-originpool` (two-worker shared
  `OriginPool` per-worker connection reuse and close) and `nr-refusals` (typed
  `.refusal (.unsupportedKind …)` for H1 non-`.streaming` kinds with `retainBody := false`,
  with 0 accepts and 0 request bytes; HTTP/2 `.streaming` non-retaining is served and covered
  by the new HTTP/2 client contract). Each row prints `PASS <id>` or
  `FAIL <id>: detail` and the executable exits nonzero on any FAIL.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-client-non-retaining-stream-contract &&
    lake exe transport-leanin-client-non-retaining-stream-contract'
  ```

- `transport-leanin` client HTTP/2 non-retaining streaming contract.
  `transport-leanin-client-http2-non-retaining-contract` (`check/ClientHttp2NonRetainingContract.lean`,
  root module `ClientHttp2NonRetainingContract`, `srcDir := "check"`, `lake_exe` linking
  `-luv -lssl -lcrypto`) runs from the package directory against a check-owned in-process
  loopback h2c peer on `127.0.0.1` ephemeral ports, with deterministic gates and no external
  process, fixture file, C peer, TLS, public network, wall-clock sleep, elapsed-time assertion
  or private state. It drives public `TransportLeanin.Client` `Standalone`, `Client` and
  `OriginPool` `openStream` entries with `kind := .streaming` and
  `options := { retainBody := false }` beside the default collecting control. Its eleven rows
  are `http2nr-default-retaining-control`, `http2nr-event-order-no-retention`,
  `http2nr-await-semantics`, `http2nr-max-body-bytes`, `http2nr-end-reuse`,
  `http2nr-nonstreaming-refusals`, `http2nr-concurrent-large-range`,
  `http2nr-long-lived-sse-over-frame-cap`, `http2nr-slow-consumer-backpressure`,
  `http2nr-goaway-drain-loss-scoping` (cancel/deadline/reset scoping with reset failures matched
  structurally as typed `Error.streamProtocol (.reset 7)`, GOAWAY drain, drain deadline and
  connection loss phases) and `http2nr-large-range-slow-reader`. Each row prints
  `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-http2-non-retaining-contract && lake exe transport-leanin-client-http2-non-retaining-contract'
  ```

- `transport-leanin` client HTTP/2 DATA coalescing contract.
  `transport-leanin-client-h2-coalesce-contract` (`check/ClientH2CoalesceContract.lean`, root
  module `ClientH2CoalesceContract`, `srcDir := "check"`, `lake_exe` linking
  `-luv -lssl -lcrypto`) runs from the package directory against a check-owned in-process
  loopback h2c peer and a compact check-owned in-process loopback HTTP/1.1 peer on `127.0.0.1`
  ephemeral ports, with deterministic gates and no external process, fixture file, C peer, TLS,
  public network, wall-clock sleep, elapsed-time assertion or private state. It drives public
  `TransportLeanin.Client` `Standalone` and `Client` `openStream` entries with
  `kind := .streaming` and `StreamOptions.coalesceChunkSize` beside `retainBody` and
  `maxBodyBytes` controls. Its eight rows are `HC1` (a lone small non-retaining DATA piece is
  delivered promptly without waiting for the coalescing target or later network frames), `HC2`
  (multiple already-queued small DATA pieces coalesce up to the target with exact boundaries,
  ordering, totals and stream credit in non-retaining and retaining modes beside a default
  per-frame control and a queued-window-bounded stream), `HC3` (partial queued data flushes on
  idle/end, queue ordering is preserved, empty and padding-only DATA frames are omitted without
  splitting coalescing, and exact application and wire credit totals hold), `HC4` (lone oversize
  piece, target-equal pieces and 16 KiB-frame controls with the advertised frame and window
  limits recorded as evidence), `HC5` (cumulative `maxBodyBytes` counting over coalesced events,
  sticky refusal, single stream-scoped `RST_STREAM` CANCEL, sibling progress, connection reuse,
  exact and under-bound acceptance and cached await semantics), `HC6` (non-retaining summed wire
  credit including padding, no stream credit before consumption, padded coalesced delivery and
  flat memory over a long coalesced stream), `HC7` (peer reset matched structurally as typed
  `Error.streamProtocol (.reset 7)`, GOAWAY, caller cancel/deadline and abrupt loss with queued
  coalesced data, preserving queued delivery and exact typed terminal scoping) and `HC8`
  (default retaining and non-retaining per-frame preservation
  controls, HTTP/1.1 unchanged with and without the option, and the cleartext/TLS scope note).
  Each row prints `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any
  failure:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-h2-coalesce-contract && lake exe transport-leanin-client-h2-coalesce-contract'
  ```

- `transport-leanin` client HTTP/2 receive-window contract.
  `transport-leanin-client-h2-receive-window-contract`
  (`check/ClientH2ReceiveWindowContract.lean`, root module `ClientH2ReceiveWindowContract`,
  `srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`) runs from the package directory
  against the check-owned loopback TLS peer `check/ClientH2ReceiveWindowPeer.c` (compiled with
  `cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto` into a temporary directory outside
  the repository), binding only `127.0.0.1`; it requires `TRANSPORT_LEANIN_H2_RW_PEER` (absolute
  peer path) and `TRANSPORT_LEANIN_CERTS` (a writable certificate directory outside the repository
  where the contract generates a loopback CA and `DNS:localhost` leaf with `openssl`) and prints
  one `PASS <id>` or `FAIL <id>: detail` line per row. Its six rows are
  `client-rw-refusal-poolkey` (invalid `h2ReceiveWindow` refused typed with detail before any
  peer accept on `Standalone.new` and a `Client` request, distinct `PoolKey` values for
  configurations differing only in `h2ReceiveWindow`, and explicit `.http1` ignoring the invalid
  H2 setting), `client-rw-many-streams` (tuned TLS `.negotiate` advertising
  `SETTINGS_INITIAL_WINDOW_SIZE 262144` and stream-0 `WINDOW_UPDATE 1048576-65535`, 8/16/32
  concurrent small and large `.streaming` retaining responses with exact bytes on one accepted
  connection, fewer batched `WINDOW_UPDATE`s than DATA frames with exact restored sums, and a
  default control advertising no `INITIAL_WINDOW_SIZE`), `client-rw-nonretaining-backpressure` (a
  paused non-retaining stream stalling at the configured stream window while a sibling completes,
  consumption restoring credit, `coalesceChunkSize` none vs 65536 with exact bytes and summed
  credit, and a `maxBodyBytes` crossing as a sticky stream-scoped refusal over a reusable
  connection), `client-rw-peer-window-settings` (zero server initial window parking an upload
  until a peer `WINDOW_UPDATE`, tuned-window response reception, a peer SETTINGS overflow failing
  connection-level typed, and a small peer window still receiving the tuned response),
  `client-rw-reset-goaway-sibling` (peer `RST_STREAM`, caller cancel and caller deadline each
  scoped to their own stream while the sibling and a later request complete on one connection)
  and `client-rw-h1-pool-control` (`.negotiate` against an HTTP/1.1-only ALPN peer completing
  concurrent gated requests at `maxConnections` 1/2/4/8 within the pool bound with no H3 offered
  and H2 settings not changing H1 behavior, while explicit `.http2` refuses the H1-only peer
  typed). Its focused command is:

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-h2-rw.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-rw-peer" check/ClientH2ReceiveWindowPeer.c -lssl -lcrypto &&
    lake build transport-leanin-client-h2-receive-window-contract &&
    TRANSPORT_LEANIN_H2_RW_PEER="$artifacts/h2-rw-peer" TRANSPORT_LEANIN_CERTS="$artifacts/certificates" \
      lake exe transport-leanin-client-h2-receive-window-contract'
  ```

- `transport-leanin` client HTTP/2 retaining response-frame-budget contract.
  `transport-leanin-client-h2-retaining-budget-contract` (`check/ClientH2RetainingBudgetContract.lean`,
  root module `ClientH2RetainingBudgetContract`, `srcDir := "check"`, `lake_exe` linking
  `-luv -lssl -lcrypto`) runs from the package directory against a check-owned in-process loopback
  h2c peer on `127.0.0.1` ephemeral ports, with deterministic gates and no external process,
  fixture file, C peer, TLS, public network, wall-clock sleep, elapsed-time assertion or private
  state. Its four rows are `HB1` (the `Http.H2.maxFramesPerStreamResponse == 1024` constant and a
  16 MiB retaining over-budget response refused with the typed `h2ResponseFrameBudgetExceeded 1024`
  error at streaming `next?`, streaming and await-only `await`, and buffered `run` on `Standalone`
  and `Client`, with sticky repeated calls and no replay), `HB2` (a concurrent sibling on the same
  connection observes the same typed refusal, no client per-stream `RST_STREAM` is sent, the
  connection ends, and a later request succeeds on a replacement connection), `HB3` (an 8 MiB
  retaining response within the budget succeeds with exact head, 512 DATA pieces, trailers, full
  body and connection reuse) and `HB4` (a 16 MiB `retainBody := false` non-retaining response
  succeeds with all 1024 DATA pieces, credit updates, empty cached `await` body and no client
  `RST_STREAM`). Its reset helper matches the typed `Error.streamProtocol (.reset code)`
  constructor rather than rendered prose. Each row prints `PASS <id>` or `FAIL <id>: detail` and
  the executable exits nonzero on any failure:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-h2-retaining-budget-contract && lake exe transport-leanin-client-h2-retaining-budget-contract'
  ```

- `transport-leanin` client HTTP/2 retaining-body-bound contract.
  `transport-leanin-client-h2-retaining-body-bound-contract`
  (`check/ClientH2RetainingBodyBoundContract.lean`, root module
  `ClientH2RetainingBodyBoundContract`, `srcDir := "check"`, `lake_exe` linking
  `-luv -lssl -lcrypto`) runs from the package directory against check-owned in-process loopback
  h2c and H1 peers on `127.0.0.1` ephemeral ports with deterministic gates and no wall-clock
  sleep, elapsed-time assertion, public network or private state. Its rows are `RBB1`–`RBB8`:
  incremental crossing before completion with sticky refusal, dropped queued events and a single
  stream-scoped `RST_STREAM` CANCEL before release/reuse; exact-bound success; padding/empty
  DATA and application-octet-only crossing; coalescing with the bound plus a non-retaining
  control; the retaining 1,024-frame budget control; non-retaining control; reset/GOAWAY/cancel/
  deadline/loss scoping and sibling continuation; and H1 unaffected. Each row prints
  `PASS <id>` or `FAIL <id>: detail` and the executable exits nonzero on any failure:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build transport-leanin-client-h2-retaining-body-bound-contract && lake exe transport-leanin-client-h2-retaining-body-bound-contract'
  ```

- `transport-leanin` async shared-Executor embedding contract/benchmark.
  `transport-leanin-async-embed-contract` (`check/AsyncEmbedContract.lean`, root module
  `AsyncEmbedContract`, `srcDir := "check"`, `lake_exe` linking `-luv -lssl -lcrypto`) with
  focused loopback TLS peer `check/AsyncEmbedPeer.c` drives one shared multi-carrier
  `LeanIn.Runtime.Executor` over loopback TLS H1/H2 peers on `127.0.0.1` ephemeral ports only,
  with no public network, and runtime-generated `openssl` certificates outside the repository.
  It needs env `TRANSPORT_LEANIN_ASYNC_PEER` (absolute compiled peer path) and
  `TRANSPORT_LEANIN_ASYNC_CERTS` (absolute writable cert directory); the peer is compiled into a
  temporary directory outside the repository with
  `cc -O2 -std=c11 -Wall -Wextra -pthread ... -lssl -lcrypto`. Rows `AE1`-`AE10` cover placement
  helpers/refusals with signature preservation bindings, `Standalone.*On`, stream owner-lane
  `*On` semantics, H1 pool `maxConnections` 1/2/4/8 with 4 KiB GET concurrency 8/16/32 and
  16/64 MiB non-retaining streams, H2 multiplex concurrency 2/4/8, cancel/deadline/reset/GOAWAY
  scoping, mixed FUSE-like lane tasks with held-gate sibling progress, per-endpoint `.negotiate`
  H2/H1 selection with explicit `.http2`/`.http3` refusal controls, `closeAsync`
  drain/deadline/pooled/standalone/unpinned close, and the shared matrix printing observed
  `OBSERVE` diagnostics with no elapsed-time thresholds. Each row prints `PASS <id>` or
  `FAIL <id>: detail` and the executable exits nonzero on any failure:

  ```bash
  artifacts=$(mktemp -d /tmp/transport-leanin-async-embed.XXXXXX)
  trap 'rm -rf "$artifacts"' EXIT
  mkdir -p "$artifacts/certificates"
  export ARTIFACTS="$artifacts"
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    cc -O2 -std=c11 -Wall -Wextra -pthread \
      -o "$ARTIFACTS/async-embed-peer" check/AsyncEmbedPeer.c -lssl -lcrypto &&
    lake build transport-leanin-async-embed-contract &&
    TRANSPORT_LEANIN_ASYNC_PEER="$ARTIFACTS/async-embed-peer" \
    TRANSPORT_LEANIN_ASYNC_CERTS="$ARTIFACTS/certificates" \
      lake exe transport-leanin-async-embed-contract'
  ```

- `transport-leanin` client HTTP/2 protocol-error contract.
  `transport-leanin-client-h2-protocol-error-contract` (`check/ClientH2ProtocolErrorContract.lean`,
  root module `ClientH2ProtocolErrorContract`, `srcDir := "check"`, `lake_exe` linking
  `-luv -lssl -lcrypto`) runs from the package directory against the tracked plaintext loopback
  HTTP/2 peer `fixtures/h2/h2-peer.c` compiled into a temporary directory outside the repository
  (peer modes `two-stream-reset` and `two-stream-goaway`, binding `127.0.0.1` on an ephemeral port,
  with no public network or TLS), taking the peer executable from `TRANSPORT_LEANIN_PEER` or the
  program argument. It uses harness-clock controls and retry pinned to one attempt. Its three rows
  are `h2-protocol-error-values` (public `Error.streamProtocol` preserves the whole typed
  `Http.H2.ProtocolError`, its one-line `toString` is `HTTP/2 protocol refusal: {reprStr error}`,
  existing `Error` representations and `toString` arms are unchanged, and `Error.unprocessedFor?`
  implements the reset-7, other-reset, GOAWAY above/at-or-below and non-protocol truth table),
  `h2-protocol-error-reset-loopback` (peer mode `two-stream-reset` resets stream 1 with code 7;
  the caller receives typed `.streamProtocol (.reset 7)` with the one-line rendered detail,
  `StreamHandle.unprocessed?` is true for the returned error and false for `.reset 8`, and the
  stream-3 sibling completes with status 201 and body `sibling`) and
  `h2-protocol-error-goaway-loopback` (peer mode `two-stream-goaway` sends GOAWAY code 11 with
  `lastStreamId 1`; stream 3 receives typed `.goAwayUnprocessed 1`, `StreamHandle.unprocessed?`
  is true above `lastStreamId 1` for both `.goAwayUnprocessed 1` and
  `.streamProtocol (.goAway 11 1)` and false on the at-or-below stream-1 handle, and cleanup is
  deterministic). Each row prints `PASS <id>` or `FAIL <id>: detail` and the executable exits
  nonzero on any failure:

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && artifacts=$(mktemp -d /tmp/transport-leanin-h2-protocol-error.XXXXXX) && trap "rm -rf \"$artifacts\"" EXIT && cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto && lake build transport-leanin-client-h2-protocol-error-contract && TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-client-h2-protocol-error-contract'
  ```

- `transport-leanin` opacity contract. Pins each public handle's generated eliminator as
  unreachable from outside the package — `Connection`, `Stream`, `Takeover`, `Exchange`, and the
  outbound dispatcher's `Session`, `StreamHandle`, `DuplexHandle`, and `SubscriptionHandle` —
  with the public `Config` recursor control compiled beside each absence probe to establish the
  environment the probe was compiled in; the documented public observations must still
  elaborate.

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build TransportLeanin && bash check/contracts/verify-connection-opaque.sh'
  ```

- `transport-leanin` connect-budget contract. Pins through `Config.resolver` the DNS-inclusive
  connect budget on the pinned HTTP/2 and ordinary HTTP/1.1 connect paths, and resolver-order
  failover on the default pinned HTTP/1.1 connect path, against the package-local loopback peer
  compiled into a temporary artifact directory outside the repository and driven only over
  loopback; the check executable takes the compiled peer through `TRANSPORT_LEANIN_PEER`.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-connect-budget-contract &&
    artifacts=$(mktemp -d /tmp/transport-leanin-connect-budget.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -o "$artifacts/peer" peer/peer.c -lssl -lcrypto &&
    TRANSPORT_LEANIN_PEER="$artifacts/peer" timeout --kill-after=1s 60s lake exe transport-leanin-connect-budget-contract'
  ```

- `transport-leanin` seam contracts. Three targets run from the package directory: the
  connect-race contract drives the public `TransportLeanin.connect` resolution race with a
  recording resolver, binds only a check-owned `127.0.0.1` listener in its lookup-win row, and
  opens no peer process; the send-admission contract drives the public exchange send-pump
  admission against the tracked `fixtures/suite/peer.c` fixture peer, which it compiles with `cc`
  into a temporary directory outside the repository and starts on loopback; and the pool-wait
  contract drives the public `sharedPooledPool` raw-`IO.Error` rethrow through an injected
  resolver and opens no peer process or listener. The checks use loopback only and no external
  network.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-connect-race-contract &&
    lake exe transport-leanin-connect-race-contract &&
    lake build transport-leanin-send-admission-contract &&
    lake exe transport-leanin-send-admission-contract &&
    lake build transport-leanin-pool-wait-contract &&
    lake exe transport-leanin-pool-wait-contract'
  ```

- `transport-leanin` connect-redirect contract. Pins the outbound HTTP/2 dispatcher's
  redirect-following route `Outbound.connectRedirecting` end to end against the package-local
  loopback h2c peer `check/H2OutboundRedirectPeer.c` (compiled with `-pthread` and no TLS
  library, five-plus scripted modes, one listener or two, `PORT <n>` or `PORT <p1> <p2>`
  readiness, `ACCEPT`/`HEAD`/`REQ`/`EARLY`/`DONE` record lines, loopback only): the
  same-authority 302/302/200 chain on one accepted connection with the byte-equal final body and
  the exact trace sequence (per-hop attempt numbering restarting at one, each resolved
  destination bound to the next attempt's request URL), hop-cap exhaustion against the in-run
  cap-3 control with the capped 302 carrying its own `Location`, the as-is 304/404 rows with no
  redirect event, the typed unrepresentable `Location` derived from the shared `Url` model's
  refusal, the plain-200 detector control, the cross-authority row (the peer's own second port
  composed into the `Location`, the `ACCEPT 1, DONE 1, ACCEPT 2, DONE 2` interleaving binding
  close-before-next-opens, the controlled resolver record binding host and served array), the
  origin-rule phases (case-shifted scheme and host keep one connection with zero resolver
  lookups, a differing port opens the next session), the https-`Location` refusal before any
  resolution, the off-owner typed refusal beside its owner-thread control, the credential rows
  (same-origin `Authorization`/`Cookie`/`Proxy-Authorization` retained byte-exact, cross-origin
  stripped, `:authority` rebound per hop), the buffered replay matrix (302/303 drop the body with
  framing removed, 303 keeps HEAD, 307/308 preserve method, body and framing), the gated-source
  rows (not-started 307 replayed through a fresh cursor, started 307 blocked with exactly one
  request and one `openReader`, started 302 followed bodiless), and the early-response rows
  (`await` reporting the response while the source's
  cursor is still latched with zero post-response DATA after the latch release, the full-body
  control, and the route's early 302 hop followed with the dropped source never reopened). The
  check executable takes the compiled peer through `TRANSPORT_LEANIN_PEER`.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build transport-leanin-connect-redirect-contract &&
    artifacts=$(mktemp -d /tmp/transport-leanin-redirect.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/peer" check/H2OutboundRedirectPeer.c &&
    TRANSPORT_LEANIN_PEER="$artifacts/peer" timeout --kill-after=1s 60s lake exe transport-leanin-connect-redirect-contract'
  ```

- `transport-leanin` connect-placement standalone contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after `lake build TransportLeanin`; its peer is the tracked `fixtures/h2/h2-peer.c` compiled with `-pthread` and the
  TLS libraries into a temporary directory. A lane-1 task on a three-carrier executor, with lane
  0's carrier thread held from the B-open wait through `Session.close` and lane 2 held across both
  stream outcomes, gets `.ok session` homed on lane 1, streams A and B complete with their own
  responses (200/`first-body` and 201/`second`, version major 2), and `Session.close` returns
  `none`.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-connect-placement.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
    timeout --kill-after=1s 20s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/contracts/ConnectPlacementContract.lean "$artifacts/h2-peer"'
  ```

- `transport-leanin` connect-wake-key standalone contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after `lake build TransportLeanin`; its peer is the tracked `fixtures/h2/h2-peer.c` compiled with `-pthread` and the
  TLS libraries into a temporary directory. It drives the same public route with the tracked
  `fixtures/h2/h2-peer.c` and the same lane-0 and lane-2 holds, pinning that the command wake and
  completion pushes reach owner lane 1.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-connect-wake-key.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
    timeout --kill-after=1s 20s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/contracts/ConnectWakeKeyContract.lean "$artifacts/h2-peer"'
  ```

- `transport-leanin` owner-affinity-pool standalone contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after `lake build TransportLeanin`; its peer is the tracked `peer/peer.c` compiled into a temporary directory and
  started in mode `reuse-distinct-response`. It pins the owner-affinity `pooledPool` route: two
  path-distinct requests `/caller-a` and `/caller-b` return `first` and `other` on one reused
  carrier under a live competing carrier 1 and worker-0 pump controls, with the carrier-1 gate task
  held and the sweep reporting no close failure.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    artifacts=$(mktemp -d /tmp/transport-leanin-owner-affinity-pool.XXXXXX) &&
    trap "rm -rf \"$artifacts\"" EXIT &&
    cc -O2 -std=c11 -Wall -Wextra -o "$artifacts/peer" peer/peer.c -lssl -lcrypto &&
    timeout --kill-after=1s 30s lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/contracts/OwnerAffinityContract.lean "$artifacts/peer"'
  ```

- `transport-leanin` item-guard contract. Runs from the package directory through
  `lake env lean ... --run` because no `lake_exe` target exists for it, after
  `lake build TransportLeanin`. It drives the production connect-race helper at the existing
  package-local `TransportLeanin.InternalTesting.raceResolution` seam with an injected resolution
  child and a parked deadline child, with no socket, DNS, real clock, sleep, peer, or external
  file. Its two rows pin that a raw `IO.Error` thrown from the resolution child's first step
  (`settle-guard-first-step-raw-error`) or from an item queued through its shared route
  (`settle-guard-route-pushed-raw-error`) stays that child's settled `.error` value and the race
  outcome, the cancelled deadline child settles with its token set while the winner's token is
  unset, and no exception escapes the run.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/transport-leanin &&
    lake build TransportLeanin &&
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run check/SettleAsDataGuardContract.lean'
  ```

- `websocket-leanin` client check. The peer binds only `127.0.0.1` and uses the LeanIn
  fixtures directory; no public network. Its LeanIn deadline case is the third real-clock
  case (a 100 ms deadline under a 10 s outer ceiling), and the stop path is tested
  separately.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/websocket-leanin &&
    cc -O2 -std=c11 -Wall -Wextra -o /tmp/websocket-leanin-peer peer/peer.c -lssl -lcrypto &&
    lake build websocket-leanin-check &&
    lake exe websocket-leanin-check /tmp/websocket-leanin-peer ../transport-leanin/peer/fixtures'
  ```

- `websocket-leanin` standalone contracts. The eighteen contract files under
  `packages/websocket-leanin/check/` — `CloseAdmissionContract`, `CloseTimeoutContract`,
  `CloseWhileReadContract`, `ConcurrentWritersContract`, `SocketCloseCodeContract`,
  `SocketConnectContract`, `SocketDeferredPongContract`, `SocketEmptyMessageContract`,
  `SocketEofNoCloseContract`, `SocketMixedUseContract`, `SocketParkedCloseContract`,
  `SocketStreamRecvContract`, `SocketWriteAfterPeerCloseContract`, `StreamErrorMappingContract`,
  `SendQueueViewContract`, `ClientReceiveConfigContract`, `SendMailboxContract`, and
  `PumpContract` — run because no `lake_exe` target exists for them. `SendQueueViewContract` is
  pure, takes no argument, and runs from the repository root after `lake build Http` with
  `lake env lean --run packages/websocket-leanin/check/SendQueueViewContract.lean`. The other
  seventeen run from the package directory through `lake env lean ... --run` after
  `lake build WebSocketLeanin`; `SocketConnectContract` takes the compiled loopback peer path as
  its argument, `ConcurrentWritersContract` takes the compiled
  `check/fixtures/concurrent-peer.c` path as its argument, and `ClientReceiveConfigContract`,
  `SendMailboxContract`, and `PumpContract` take no argument.

  ```bash
  nix develop "path:$PWD" -c bash -c '
    cd packages/websocket-leanin &&
    lake build WebSocketLeanin &&
    lake env lean --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so --run check/<Name>.lean'
  ```

- `websocket-leanin` TLS server-name override `wss` contract.
  `websocket-leanin-tls-server-name-contract` (`check/TlsServerNameWssContract.lean`, root module
  `TlsServerNameWssContract`, `srcDir := "check"`; loopback peer
  `check/TlsServerNameWssPeer.c`) is a native executable target linking `-luv -lssl -lcrypto` and
  runs from the package directory after generating runtime certificates and compiling the peer
  into a temporary directory outside the repository (a CA and a server leaf with
  `SAN DNS:service.example.test,DNS:localhost`), binding only `127.0.0.1` and using no public
  network. It requires `WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER` and
  `WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS`. Its four rows are
  `wss-override-upgrade-and-echo`, `wss-no-override-hostname-mismatch`,
  `wss-wrong-override-hostname-mismatch` and `wss-invalid-override-setup`; they assert public
  `WebSocketLeanin.connect`/`sendText`/`receive?`/`close` success and exact
  `WebSocketLeanin.Error` refusals, the Upgrade `Host: 127.0.0.1:<port>` header, echo round-trip,
  resolver lookups only for `127.0.0.1`, and zero resolver calls and accepted sockets for invalid
  overrides. Each row prints `PASS <id>` or `FAIL <id>: detail`; the executable exits nonzero on
  failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
    set -e
    cd packages/websocket-leanin
    artifacts=$(mktemp -d /tmp/websocket-leanin-tls-server-name.XXXXXX)
    trap "rm -rf \"$artifacts\"" EXIT
    mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=websocket-leanin tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
    printf "subjectAltName=DNS:service.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
    openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-wss-peer" check/TlsServerNameWssPeer.c -lssl -lcrypto
    lake build websocket-leanin-tls-server-name-contract
    WEBSOCKET_LEANIN_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-wss-peer" WEBSOCKET_LEANIN_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe websocket-leanin-tls-server-name-contract
  '
  ```

- Loopback interop harness smoke. This is a developer validation harness for the interop
  suites under `tests/interop/`, not a supported client route. It starts nghttpd (h2c) and
  nginx (TLS) on dynamically allocated `127.0.0.1` ports with a temporary document root,
  certificates and logs, fetches the same static file with `nghttp` over h2c and with OpenSSL's
  `s_client` over TLS, and exercises readiness failure and bounded termination. No public network
  is used.

  ```bash
  nix develop "path:$PWD" -c bash tests/interop/smoke.sh
  ```

- `websocket-std` setup-phase check. Package-only, real-clock and bounded: a loopback
  target with a configured setup deadline, guarded by a 10 s outer ceiling; it uses no
  public network and is not part of the deterministic suite.

  ```bash
  nix develop "path:$PWD" -c bash -c 'cd packages/websocket-std && lake build WebSocketStd && timeout --kill-after=1s 10s lake env lean --run check/Runtime.lean'
  ```

- `websocket-std` session core contracts. Two pure contracts under
  `packages/websocket-std/check/` pin `Http.WebSocket.Session`:
  `SessionCoreContract.lean` exercises the neutral transitions under both policies, and
  `SessionPolicyParityContract.lean` compares `Policy.ordered` and `Policy.exclusive` on
  identical inputs to pin shared outcomes and documented policy differences. Both run from the
  repository root after building `Http`.

  ```bash
  nix develop "path:$PWD" -c bash -c 'lake build Http && lake env lean --run packages/websocket-std/check/SessionCoreContract.lean && lake env lean --run packages/websocket-std/check/SessionPolicyParityContract.lean'
  ```

- `websocket-std` TLS server-name override `wss` contract.
  `websocket-std-tls-server-name-contract` (`check/TlsServerNameWssContract.lean`, root module
  `TlsServerNameWssContract`, `srcDir := "check"`; loopback peer
  `check/TlsServerNameWssPeer.c`) is a native executable target linking `-lssl -lcrypto` and runs
  from the package directory after generating runtime certificates and compiling the peer into a
  temporary directory outside the repository (a CA, an untrusted CA, a server leaf with
  `SAN DNS:service.example.test,DNS:alt.example.test,DNS:localhost`, and a client CA and identity for
  mTLS), binding only `127.0.0.1` and using no public network. It requires
  `WEBSOCKET_STD_TLS_SERVER_NAME_PEER` and `WEBSOCKET_STD_TLS_SERVER_NAME_CERTS`. Its seven rows
  are `wss-override-upgrade-and-echo`, `wss-no-override-hostname-mismatch`,
  `wss-wrong-override-hostname-mismatch`, `wss-untrusted-ca-refusal`,
  `wss-invalid-override-setup`, `wss-mtls-preserved` and `wss-default-none-preserved`; they
  assert exact `ConnectFailure` phases and causes (including phase `.setup` with cause
  `.transport (.tls .setup)` for invalid overrides and phase `.tlsHandshake` with the typed
  `hostnameMismatch`/`untrustedCa` cause), the Upgrade `Host: 127.0.0.1:<port>` or
  `localhost:<port>` header, echo round-trip, peer SNI and client subject, and zero accepted
  sockets for invalid overrides. Each row prints `PASS <id>` or `FAIL <id>: detail`; the
  executable exits nonzero on failure.

  ```bash
  nix develop "path:$PWD" -c timeout --kill-after=1s 180s bash -c '
    set -e
    cd packages/websocket-std
    artifacts=$(mktemp -d /tmp/websocket-std-tls-server-name.XXXXXX)
    trap "rm -rf \"$artifacts\"" EXIT
    mkdir -p "$artifacts/certificates"; certs="$artifacts/certificates"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/ca.key" -out "$certs/ca.crt" -days 2 -subj "/CN=websocket-std tls server-name CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/untrusted-ca.key" -out "$certs/untrusted-ca.crt" -days 2 -subj "/CN=websocket-std tls server-name untrusted CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client-ca.key" -out "$certs/client-ca.crt" -days 2 -subj "/CN=websocket-std tls server-name client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/server.key" -out "$certs/server.csr" -subj "/CN=service.example.test"
    printf "subjectAltName=DNS:service.example.test,DNS:alt.example.test,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" > "$certs/server.ext"
    openssl x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" -CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/server.ext"
    openssl req -newkey rsa:2048 -nodes -sha256 -keyout "$certs/client.key" -out "$certs/client.csr" -subj "/CN=websocket-std tls server-name client/O=Scidonia Check"
    printf "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n" > "$certs/client.ext"
    openssl x509 -req -in "$certs/client.csr" -CA "$certs/client-ca.crt" -CAkey "$certs/client-ca.key" -CAcreateserial -out "$certs/client.crt" -days 2 -sha256 -extfile "$certs/client.ext"
    cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/tls-server-name-wss-peer" check/TlsServerNameWssPeer.c -lssl -lcrypto
    lake build websocket-std-tls-server-name-contract
    WEBSOCKET_STD_TLS_SERVER_NAME_PEER="$artifacts/tls-server-name-wss-peer" WEBSOCKET_STD_TLS_SERVER_NAME_CERTS="$artifacts/certificates" lake exe websocket-std-tls-server-name-contract
  '
  ```

- HTTP/1.1 interop against nginx. The suite starts one nginx on three dynamically allocated
  `127.0.0.1` ports with a temporary document root and logs, and a stalling C stub compiled into
  that same temporary root. It drives the public `Http.Session.Session.run` through
  `TransportStd.pooledPool` and asserts the client outcomes against nginx's own access log: the
  five methods and their request bodies, chunked and close-delimited SSI responses, connection
  reuse, a followed redirect, HEAD, 204, 304, a duplicate `Content-Length` from nginx, and the
  1-second deadline against the stalled upstream. The deadline case alone runs as a child under
  `timeout --kill-after=1s 10s`; the suite invocation itself is not wrapped. No public network is
  used. The suite builds `TransportStd` and runs its Lean check with
  `lake env lean --run` from that package's directory, so the check resolves the adapter's
  modules from the package environment while the source itself lives under `tests/`.

  ```bash
  nix develop "path:$PWD" -c bash tests/interop/http1/run.sh
  ```

- HTTP/2 import closure and pure-core gate. The check resolves every module under `Http/`
  compiler-side and reads the resolved environment: the library's transitive closure must
  contain no `LeanIn` or `Std.Async` module, and every declaration whose declaring module is
  `Http.H2` or `Http.H2.*` must reference no effectful constant in its declared type, value or
  constructor field types. The effectful families are `IO`, `BaseIO`, `EIO`, `ST`, `Task`,
  `Std.Mutex`/`Std.Sync.Mutex`, `Std.Condvar`/`Std.Sync.Condvar`, `Std.Async` and `LeanIn`,
  matched by exact name or name prefix; `Http.H2Driver` is outside the scanned family by name.
  The detector is shown to fire first on `Http.Session`, naming `Http.Session.Session.run` and
  the `Http.Session.Transport` structure among its offenders, before the `Http.H2` family is
  asserted clean. This proves declaration-level purity of the HTTP/2 core and the
  no-`LeanIn`/no-`Std.Async` closure, not behavior: it executes no route, does not inspect the
  driver's topology, and cannot observe an effect reached through a constant outside the listed
  families or through a non-`Http.H2` helper beyond the library's closure constraint. Run from
  the repository root after the library is built:

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h2/ImportClosureCheck.lean
  ```

- HTTP/2 interop against nghttpd. The suite starts one h2c and one TLS nghttpd instance on
  dynamically allocated `127.0.0.1` ports with a temporary document root and logs, both with
  `--echo-upload` and `--window-bits=8`. Each run generates its own CA and `localhost` server
  certificate below the harness per-run temporary root, presents the generated key and certificate
  to the TLS instance, and points the TLS check and the `nghttp -nv` and `h2load` TLS controls at
  the generated CA through an explicit CA-file argument and `SSL_CERT_FILE`; no tracked fixture
  certificate is read. Its Lean check drives the public `Http.H2.Multiplexer` over a loopback
  socket carrier for h2c and through `TransportStd.H2Carrier` for TLS, submits two gated uploads
  so both request HEADERS are written before any body octet is released, and asserts distinct
  ordered stream identifiers, status 200, and each stream's own echoed body. The runner asserts
  the nghttpd verbose logs for both request paths and stream identifiers, the inbound DATA totals,
  and the server-sent connection and stream `WINDOW_UPDATE` credit, then runs `nghttp -nv` and
  `h2load` as independent controls against the same two instances. No assertion is made about
  DATA frame alternation or interleaving between the two streams, about response completion order,
  or about elapsed time. GOAWAY is covered only by the existing peer-based `h2-multiplexer-goaway`
  case of `http-h2-check`, which runs against the tracked `fixtures/h2/h2-peer.c` peer; nothing
  here claims nghttpd emitted GOAWAY. No public network is used. The suite builds the check as a
  native executable from its own Lake package under `tests/interop/h2/`, which requires the root
  `http` package and `packages/transport-std` by path. A native executable is required because the
  TLS route links the pinned OpenSSL bridge as an external library, and `lake env lean --run` does
  not link that archive, so the interpreter cannot start the TLS case. The runner runs that
  executable from the nested package directory, passing the generated CA path explicitly for the
  TLS case.

  ```bash
  nix develop "path:$PWD" -c bash tests/interop/h2/run.sh
  ```

- Strict client-identity interop against nginx. The suite starts one TLS 1.3 nginx on a dynamically
  allocated `127.0.0.1` port with `ssl_verify_client on`, a temporary document root and logs, and
  per-run material below the harness temporary root: a server CA and `localhost` leaf, a trusted
  client CA with one client identity, and a separate untrusted client CA with its own identity.
  Its Lean check is a native executable from its own Lake package under `tests/interop/mtls/`, for
  the same reason the HTTP/2 TLS case needs one: the TLS route links the pinned OpenSSL bridge,
  which `lake env lean --run` does not link. The check drives one fresh one-shot
  `TransportStd.exchange` and two sequential requests through `TransportStd.pooledPool` with the
  trusted identity, and asserts the exact status and body of each response. A session presenting no
  identity and a session presenting an identity signed by the untrusted client CA each complete the
  TLS handshake; nginx verifies the presented identity and answers the request with HTTP 400, which
  the check asserts instead of a typed TLS refusal. The runner asserts nginx's own access log: all
  five requests appear; the three successful ones carry `$ssl_client_verify=SUCCESS` and the
  trusted identity's subject; the missing-identity row carries `NONE`; the untrusted-identity row
  carries `FAILED:`; and the two pooled requests share one worker PID and `$connection` at request
  ordinals 1 and 2 on a connection distinct from the one-shot exchange. Typed
  `clientIdentityRequired` and handshake or record-layer TLS refusals remain covered by the
  packages' strict-peer runtime checks and are not claimed for nginx. Normal cleanup removes the
  per-run directory; if a failed cleanup must keep it for its logs, every private key file is
  removed first, and a scrub that cannot remove a key removes the whole directory instead so no
  private material survives. A directory removal that fails before the scrub is retried after it,
  whatever the scrub's outcome, and cleanup fails and reports the per-run root without key material
  either way. The suite's own checks exercise that retained-root scrub, the fallback removal, and
  injected removal failures before starting nginx. No public network is used.

  ```bash
  nix develop "path:$PWD" -c bash tests/interop/mtls/run.sh
  ```

- WebSocket interop against independent loopback peers. The suite starts a Python `websockets`
  server, an independent `websocat` mirror and a TLS nginx that proxies `/ws` to the Python
  server, each on a dynamically allocated `127.0.0.1` port with a temporary document root and
  logs, and a per-run CA and `localhost` leaf below the harness temporary root. The dev shell
  provides a Python interpreter carrying the locked nixpkgs input's
  `python3Packages.websockets` package, and the `websocat` binary. Its Lean check
  is a native executable from its own Lake package under `tests/interop/ws/`, because the `wss`
  route links the pinned OpenSSL bridge that `lake env lean --run` does not link. The
  check drives only the public `WebSocketStd.connect`, `sendText`, `sendBinary`, `receive?` and
  `close` operations: a Python text echo and binary echo, a server-fragmented text message
  reassembled into one message, the continuation text the Python server sends only after its pong
  waiter completes, a client close with code 4002 and reason `client goodbye`, the client's
  observation of the server's close code 4001, the independent `websocat` text echo, and a `wss`
  upgrade whose success is the client-validated 101 plus an echo through the nginx proxy. The
  script runs an independent Python client directly against the Python server and asserts the
  server's own records (`PONG` and `client-close|4002|client goodbye`) and nginx's access-log row
  for `GET /ws` with status 101. Autobahn `wstest`, outbound fragmentation and an explicit client
  ping are reported as named `GAP` lines, never as passes. Normal harness cleanup stops every
  server and removes the per-run root; no public network is used.

  ```bash
  nix develop "path:$PWD" -c bash tests/interop/ws/run.sh
  ```

The benchmark surface has its own advisory (non-gating) checks, which assert the benches'
observable structure and are not part of the gating set; the recorded figures and each bench's
construction live in `docs/PERFORMANCE.md`, and the benchmarks themselves are measurement tools,
not checks. The paired serving and dispatcher drivers (`bench/scripts/run-paired-serving.sh` and
`bench/scripts/run-paired-dispatcher.sh`) measure two exported trees in one session beside the
paired `h2-serve-4` driver, and the recorded LaneHandoff paired results, revert decision, and
outbound wake-path measurement live in `docs/PERFORMANCE.md` under **Paired workstation run:
Dispatch mailbox LaneHandoff adoption and outbound mailbox revert (LeanIn v0.22.1)** and
**Paired workstation run: outbound CommandMailbox LaneHandoff wake path (LeanIn v0.23.0)**. The
final measured H1 verification rows live in `docs/PERFORMANCE.md` under **Final workstation
development-loop H1 verification (LeanIn v0.26.0)** and in `bench/scripts/H1-VERIFICATION.md`
under **Recorded workstation development-loop final verification (LeanIn v0.26.0)**. The paired
HTTP/2 serving and gated callgrind drivers (`bench/scripts/run-paired-h2-serving.sh` and
`bench/scripts/run-h2-callgrind.sh`) measure two exported trees in one session and record gated
before/after profiles; the recorded rows live in `docs/PERFORMANCE.md` under **Recorded
workstation development-loop HTTP/2 inline response fast-path measurement (LeanIn v0.26.0)**.
In `bench/ServeBench.lean`, the `h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline` arms set `inlineResponsePrefetch := true` for non-attested sources; the bench handler's fixed 200-byte `BodySource.ofBytes` response is a strict attested eager response, so all H2 bench arms take the attested fast path regardless of the option, `h2-carrier-group-pinned-streaming` sends the attested response as one response batch event and uses the direct worker for bodyless requests, and default routes (`inlineResponsePrefetch := false`) stream non-attested inline sources and ignore the option on non-attested `.mailbox` sources. The final v0.26.0 workstation development-loop verification at LeanIn `v0.26.1` (measured code state `0537c96`) is recorded in `docs/PERFORMANCE.md` under **Final v0.26.0 workstation development-loop verification (LeanIn v0.26.1)** and in `bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final verification (LeanIn v0.26.1)**; its shared-scaling rows are incomplete under issue #217, and canonical reference-instance rows remain pending.

- Dev-shell anchor toolchains: asserts the dev shell resolves `node`, `cargo`, and `rustc`
  hermetically under `/nix/store` with `h2load` present; invoked with plain bash from the
  repository root because the script shells out to the flake itself:

  ```bash
  bash bench/contracts/devshell-toolchains.sh
  ```

- Microbench structure: asserts the seven microbench executables (including the three HTTP/3
  pure-codec executables) build natively and print per-arm per-pass ns/op with arms alternating
  A B A B:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/microbench-structure.sh
  ```

- Serving modes: asserts each plain HTTP serving mode it drives announces its port, serves a small
  h2load load cleanly bound to the announced port, and exits 0 on stdin EOF; drives the extended
  rows including `h2-carrier-group-pinned-streaming-dispatch-inline --workers 4`,
  `h2-carrier-group-pinned-streaming-inline`, and
  `h2-carrier-group-pinned-streaming-inline --workers 4` alongside the existing rows, preserving
  `h2-carrier-group-pinned-streaming` and `h2-carrier-group-pinned-streaming --workers 4`, and
  adds one `h2-carrier-group-pinned-streaming --metered` run; also drives the `h1-carrier-group-queued-buffered` and `h1-carrier-group-queued-buffered --workers 4` rows and the `h1-carrier-group-pinned-buffered` and `h1-carrier-group-pinned-buffered --workers 4` rows with sorted `serve-connection` rows and one `serve-connection-total` row for the row's mode, and also the `h1-single-queued-buffered` and `h1-single-queued-buffered --workers 4` rows with sorted `serve-connection` rows and one `serve-connection-total` row for the row's mode, and the `h1-single-pinned-streaming` row with sorted `serve-connection` rows and one `serve-connection-total` row for the row's mode;
  the `h1-carrier-group-pinned-streaming-upgrade` upgrade mode is covered by the WebSocket shape contract instead; the `h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline` arms set `inlineResponsePrefetch := true` in `bench/ServeBench.lean`
  for non-attested sources while the handler's fixed attested `BodySource.ofBytes` response takes
  the attested fast path regardless of the option, `h2-carrier-group-pinned-streaming` sends the
  attested response as one response batch event and uses the direct worker for bodyless requests,
  and default routes (`inlineResponsePrefetch := false`) stream non-attested inline sources and
  ignore the option on non-attested `.mailbox` sources; each driven HTTP
  serving mode also emits one truthful
  `serve-server mode=<canonical mode> runtime=leanin workers=<actual> declared_workers=<declared>`
  line after `PORT <n>` and before its `serve-carrier` rows, and
  `h1-carrier-group-pinned-streaming` honors `--workers N` (default 1) and emits N carrier rows and
  no `serve-connection` rows; it asserts the `serve-carrier` row count, carrier-to-worker binding,
  cadence, and metered flag, with snapshot values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/serving-modes.sh
  ```

- Serving matrix shape: asserts the matrix driver executes all twenty arms (ours and the anchors,
  including the matched `-m 1` h2 arms) in alternating rounds with keyed summaries, version
  metadata, and raw files, including the added `h2-carrier-group-pinned-streaming-dispatch-inline-4`,
  `h2-carrier-group-pinned-streaming-inline`,
  `h2-carrier-group-pinned-streaming-inline-m1`, and
  `h2-carrier-group-pinned-streaming-inline-4` arms and the
  `h2-carrier-group-pinned-streaming-inline` mode binding, asserts `matrix-carrier` row grouping
  beside each measured Lean arm's `matrix` row and their absence for anchors and warmup, and
  observes each `h2load` invocation's argv (request count, protocol/concurrency flags, and target
  URL port bound to its matrix line) through a transparent wrapper that `exec`s the real
  `h2load`; every `matrix` row carries `workers`, `runtime`, and `max`, each `matrix` row is
  immediately preceded by a validated `matrix-server` attestation, observer Lean arms forward
  `matrix-connection`/`matrix-connection-total` rows summed to the total, anchors and warmup emit
  none, and meta carries `profile=default`, keyed `server_workers`, and `construction`, with
  snapshot values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/serving-matrix-shape.sh
  ```

- Matched-worker matrix shape: asserts `bench/scripts/run-serving-matrix.sh --profile matched`
  runs the fixed 26 matched-worker arms in declared order (Node cluster, hyper single/explicit-multi,
  and Lean carrier-group workers at 1/2/4/8 for H1 and H2) under one fixed h2load construction with
  worker-count matching by attested server workers (Node cluster worker processes, hyper runtime
  threads, Lean carrier workers) rather than CPU budget, and with unmatched-thread comparisons
  diagnostic-only, never headline or acceptance evidence; asserts validated `serve-server`
  attestation, one `matrix-server` row before each `matrix` row, `workers`/`runtime`/`max` fields,
  Lean accepted-loop `matrix-connection` distribution rows for every matched Lean arm and none for
  anchors, 60 `matrix-carrier` rows, 52 raw files, meta `profile=matched` and keyed
  `server_workers`, and refusal controls for unknown profile and missing values, with snapshot
  values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/matched-worker-matrix-shape.sh
  ```

- H2 serving shape: asserts the loopback shape of the multi-worker
  `h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline`
  modes (`--workers 4` carrier rows) and the preserved `h2-carrier-group-pinned-streaming` and
  `h2-carrier-group-pinned-streaming --workers 4` shapes, with the usage/help line listing the thirteen supported mode tokens including `h2-carrier-group-pinned-streaming-inline`, `h1-carrier-group-queued-buffered`, `h1-carrier-group-pinned-buffered`, `h1-single-queued-buffered` and `h1-single-pinned-streaming`, the `h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline` arms set `inlineResponsePrefetch := true` in `bench/ServeBench.lean` for non-attested sources while the handler's fixed attested `BodySource.ofBytes` response takes the attested fast path regardless of the option, `h2-carrier-group-pinned-streaming` sends the attested response as one response batch event and uses the direct worker for bodyless requests, and default routes (`inlineResponsePrefetch := false`) stream non-attested inline sources and ignore the option on non-attested `.mailbox` sources; snapshot and throughput values never
  asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h2-serving-shape.sh
  ```

- Paired HTTP/2 serving driver shape: asserts `bench/scripts/run-paired-h2-serving.sh` prints
  keyed `h2paired-meta` metadata bound to the inputs (timestamp, h2load/Lean/host metadata, git
  heads, LeanIn revisions, server paths, mode, workers, requests, warmup, rounds, clients,
  `h2_max_concurrent_streams`, construction notes, pinning and caveat) and alternating A/B
  `h2paired` rows for `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline` with one fresh server process per arm per run
  (FIFO-held stdin), one discard warmup run per arm before round 1, `h2load -n <requests> -p h2c -m <streams> -c <clients>` on loopback, clean request counts, numeric `req_s`/`p50`/`p99`/
  `wall_s`/load fields, and raw per-(round, arm) files; its options are `--mode h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline`,
  `--workers N`, `--clients N`, `--h2-streams N`, `--requests N`, `--warmup N`, `--rounds N`,
  `--server-a PATH`, `--server-b PATH`, `--git-head-a REV`, `--git-head-b REV`, `--leanin-a REV`,
  `--leanin-b REV`, and `--out DIR`, with defaults `--mode h2-carrier-group-pinned-streaming-inline --workers 1 --clients 4 --h2-streams 8 --requests 4000 --warmup 1000 --rounds 3`; it asserts construction and output
  shape only, with measured values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serving-shape.sh
  ```

- Gated HTTP/2 callgrind driver shape: asserts `bench/scripts/run-h2-callgrind.sh` refuses missing
  host `valgrind`, `callgrind_control`, `taskset`, `node` or `python3` tools before any build, run
  or output directory with exit status 2 and a named `callgrind-tooling-unavailable` diagnostic,
  validates `--arm h2-carrier-group-pinned-streaming-inline|h2-carrier-group-pinned-streaming-dispatch-inline` and `--workers` before the gate, and runs one
  `bench-serving` arm under `valgrind --tool=callgrind --instr-atstart=no` with `callgrind_control -i on` before `GO` and `-i off` after `DONE` validated while the connection stays open over 200
  sequential keep-alive `GET /bench` requests on one loopback connection with disjoint `taskset`
  CPUs; it prints 20 ordered `cg-meta` keys, nine ordered monotonic `cg-event` boundary lines,
  one `PORT`, one `READY`, one bound `DONE`, a non-empty profile, and the summarizer `cg` rows
  (`Ir`, five categories, `alloc`, `call`, symbol rows), with options `--arm`, `--workers`,
  `--requests`, `--path`, `--server-cpu`, `--client-cpu`, `--out`, `--server-bin`, `--valgrind`,
  `--callgrind-control`, and `--no-build`; it asserts output shape only and never asserts measured
  values:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h2-callgrind-shape.sh
  ```

- Focused scaling driver shape: asserts `bench/scripts/run-shared-scaling.sh` runs the fixed
  seventeen arms `h1-carrier-group-queued-buffered-1`, `h1-carrier-group-queued-buffered-2`, `h1-carrier-group-queued-buffered-4`, `h1-carrier-group-queued-buffered-8`, `h1-carrier-group-pinned-buffered-1`, `h1-carrier-group-pinned-buffered-2`, `h1-carrier-group-pinned-buffered-4`, `h1-carrier-group-pinned-buffered-8`, `h1-single-queued-buffered-1`, `h1-single-queued-buffered-2`, `h1-single-queued-buffered-4`, `h1-single-queued-buffered-8`, `h1-single-pinned-streaming-1`, `h2-carrier-group-pinned-streaming-inline-1`, `h2-carrier-group-pinned-streaming-inline-2`, `h2-carrier-group-pinned-streaming-inline-4`, `h2-carrier-group-pinned-streaming-inline-8`
  (odd rounds
  declared order, even rounds exact reverse), maps `h1-carrier-group-queued-buffered-n` through
  `bench-serving --mode h1-carrier-group-queued-buffered --workers n` to `serveH1CarrierGroupQueuedBuffered`
  (carrier-group/queued/buffered/h1), `h1-carrier-group-pinned-buffered-n` through
  `bench-serving --mode h1-carrier-group-pinned-buffered --workers n` to `serveH1CarrierGroupPinnedBuffered`
  (carrier-group/pinned/buffered/h1), `h1-single-queued-buffered-n` through
  `bench-serving --mode h1-single-queued-buffered --workers n` to `serveH1SingleQueuedBuffered`
  (single/queued/buffered/h1, one dedicated acceptor on the caller-owned loop plus `n` queued
  pool workers, `acceptors = 1`), `h1-single-pinned-streaming-1` through
  `bench-serving --mode h1-single-pinned-streaming --workers 1` to `serveH1SinglePinnedStreaming`
  (single/pinned/streaming/h1, 1 acceptor on the caller-owned loop and worker 0 on that loop,
  `acceptors = 1`), and `h2-carrier-group-pinned-streaming-inline-n` through
  `bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n` to `serveH2CarrierGroupPinnedStreamingInline`
  (carrier-group/pinned/streaming/h2), records the carrier-group count convention `n` workers =
  `n` carriers = `n` acceptors with `workers` and `acceptors` fields, the
  `h1-single-queued-buffered-n` convention of 1 dedicated acceptor on the caller-owned loop + `n` queued
  pool workers with `acceptors = 1`, and the `h1-single-pinned-streaming-1` convention of 1 acceptor on the
  caller-owned loop and worker 0 on that loop with `acceptors = 1`, defaults to 5 rounds, 2 s
  discard warmup and 10 s measured window in h2load duration mode (5 rounds across the seventeen
  arms = 85 measured runs), checks metadata including runtime
  `nproc`/`nproc --all`/`lscpu`/online CPU mask/affinity/thread env, server/client CPU, load
  before and after, connection count and accepted-loop distribution rows, raw per-arm/round files
  and `metadata.txt`, and a bounded short-window dry-run with the documented overrides, paired
  mode (`--server-a PATH` and `--server-b PATH` together, requiring both and skipping the build)
  accepts `--arms CSV` (a subset of the fixed seventeen declared arms), `--git-head-a REV`,
  `--git-head-b REV`, `--leanin-a REV`, and `--leanin-b REV`, runs one fresh server process per
  (arm, side, round) with odd rounds side A then side B and even rounds side B then side A, emits
  `scaling-pair` rows carrying `side=A|B` and `scaling-connection` rows carrying `side`, and
  names raw files `<arm>-<side>-r<round>.txt`, and the stage decomposition driver
  `bench/scripts/run-stage-decomposition.sh` accepts `--server-bin PATH`, `--no-build`, and
  `--git-head REV` with its defaults unchanged; while asserting output shape and bindings only
  and never measured values; `serveH1SinglePinnedBuffered` and
  `serveH2SinglePinnedStreaming` are single shapes and are not scaling arms (`h1-single-pinned-buffered`/`serveH1SinglePinnedBuffered` is preserved for the historical 20-arm matrix (legacy `h1-shared`/`serveShared`)), and the historical 20-arm list, order, and recorded rows remain unchanged:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/shared-scaling-shape.sh
  ```

- Serving matrix build failure: asserts the matrix driver reports a failed `bench-serving` build or
  a missing binary as an exact `FAIL` line on stderr and exits nonzero while keeping the stub build
  marker and any `matrix-meta` or `matrix` line off stdout, with a same-run control that the shared
  matrix-line detector matches `matrix-meta` and `matrix` samples and rejects carrier, indented,
  and `PASS` samples:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/serving-matrix-build-failure.sh
  ```

- Paired `h2-serve-4` driver shape: asserts the paired driver prints keyed metadata and
  alternating A/B paired lines with load before and after, clean counts, and raw files, with
  values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/paired-h2-serve-4-shape.sh
  ```

- Paired serving-arm shape: asserts `bench/scripts/run-paired-serving.sh` prints keyed
  `pairsrv-meta` metadata bound to the inputs and alternating A/B `pairsrv` lines with load before
  and after, mode, workers, request and warmup counts, clean server runs and raw per-(round, arm)
  files for `h1-carrier-group-pinned-dispatch-mailbox` (legacy `h1-dispatched-mailbox` accepted as a deprecated input alias), with observed values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/paired-serving-shape.sh
  ```

- Paired dispatcher shape: asserts `bench/scripts/run-paired-dispatcher.sh` prints keyed
  `pairdisp-meta` metadata bound to the inputs, alternating tree order across rounds (A then B on
  odd rounds, B then A on even rounds), four pass rows per tree run in baseline pass 1,
  worker0-contention pass 1, baseline pass 2, worker0-contention pass 2 order, load before and
  after, clean peer/client runs and raw per-(round, tree) files, with observed values never
  asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/paired-dispatcher-shape.sh
  ```

- Decomposition shape: asserts the decomposition instrument builds natively and prints its keyed
  meta lines, one validation line per component row, the six component rows in pipeline order over
  two passes, and cycle, throughput, and remainder lines per pass against a loopback peer, with
  figures never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/decomp-shape.sh
  ```

- H1 decomposition shape: asserts the HTTP/1.1 decomposition instrument builds natively and
  prints its keyed meta lines, one validation line per component row, the four component rows in
  pipeline order over two passes, and cycle and remainder lines per pass against a
  `bench-serving --mode h1-single-pinned-buffered` loopback peer (legacy `h1-shared` accepted as a deprecated input alias), with figures never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h1-decomp-shape.sh
  ```

- Anchor servers: asserts each anchor announces its port, serves cleanly, serves the
  byte-identical fixed body (digest relation against `bench-serving`), and exits 0 on stdin EOF;
  covers the Node single-process (`--execution single --workers 1`) and cluster
  (`--execution cluster --workers N`) anchors, hyper server `--runtime single|multi` and
  `--tokio-workers N` controls, each server's
  `serve-server runtime=<token> workers=<N> declared_workers=<N|auto>` metadata row after
  `PORT <n>`, and refusal of invalid worker/runtime combinations with usage text and no `PORT`;
  structural assertions only, never measured values:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/anchor-servers.sh
  ```

- Dispatcher shape: asserts the dispatcher's two arms alternate A B A B with keyed meta and
  summary lines against a loopback peer on plain and metered runs, and asserts `dispatcher-carrier`
  row pass binding and adjacency to the summary lines, with snapshot values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/dispatcher-shape.sh
  ```

- WebSocket shape: asserts the WebSocket bench driver builds and runs `bench-serving --mode h1-carrier-group-pinned-streaming-upgrade` and the raw TCP octet echo ceiling peer (`bench/scripts/ws-ceiling-peer.c`), prints
  the keyed `wsbench-meta` lines with required keys once (including `connections`, `in_flight`,
  `workers`, and `concurrent_construction`), one `wsbench validation <arm>=ok` line per declared
  arm, and the measured upgrade, echo, concurrent, socket, and ceiling lines in declared arm
  order across rounds with their `peer` bindings (including the `wsbench concurrent` lines with
  their `size`, `connections`, `in_flight`, `messages`, and `peer` bindings), while asserting output shape only and never
  asserting measured values; covers 32 declared arms (22 existing plus 10 concurrent), the wrapper and driver options
  `--connections`, `--in-flight`, and `--workers` (each defaulting to `4`), both pinned and ordinary connection tasks
  bound to their starting carrier lane, `bench-websocket`, `bench/scripts/run-websocket-bench.sh`, and the `h1-carrier-group-pinned-streaming-upgrade`; the `h1-carrier-group-pinned-streaming-upgrade` upgrade mode is covered by the WebSocket shape contract:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/websocket-shape.sh
  ```

- WebSocket client shape: asserts the WebSocket client shape contract runs
  `bench/scripts/run-websocket-client-bench.sh` from the repository root inside the dev shell,
  and that the runner compiles `packages/websocket-leanin/check/fixtures/nats-shape-peer.c` into a
  temporary directory, copies `bench/scripts/websocket-client-fixture.lean` into a per-run
  directory under the package build tree, builds `WebSocketLeanin`, and runs the driver over
  loopback `127.0.0.1` with `--out` writing a byte-identical `websocket-client.log`; after the
  parser's positive and twelve negative self-controls, the six declared `wsclient-bench scenario=...` rows (nats-shape with 16 subscriptions, 128 messages, 4 writers, and 128 frames;
  coalesced-batch-slice with 48 batch messages; keepalive-pump; peer-close-full with peer close
  code 1008; stop-before-close; and close-timeout) appear once in order before the `wsclient-bench summary scenarios=6 ok=6 fail=0` row, asserting output shape only and never measured values:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/websocket-client-shape.sh
  ```

- Streaming proxy fixture shape: asserts the streaming proxy fixture check `tests/proxy/ProxyStreamingFixtureCheck.lean` and the four-cell benchmark `bench/scripts/run-proxy-streaming.sh` with its Node loopback SSE upstream `bench/scripts/proxy-upstream.mjs` and shape contract `bench/contracts/proxy-streaming-shape.sh`; the test-only fixture composes the public streaming-sink routes and streaming client in application-shaped code with no library proxy route, policy, or configuration, covering delayed-token head/no-lookahead ordering, headers/status/trailers, more than four concurrent streams, bounded backpressure and credit, cancel/abort, upstream reset/timeout/GOAWAY mapping (typed `.streamProtocol (.reset 8)` reset expectation), H1 request streaming/`RequestLimits`, the H2 bodyful deterministic finite 502 refusal with a bodyless control, and connection reuse/drain, while the v0.27.0 recorded coverage reports H2 request-body streaming/duplex as unsupported over the public primitives and the current fixture adds PX9 opt-in live H2 request-body forwarding and `.streaming` head pass-through rows with bodyless, default-gap and reset-scoping controls using a dedicated test-only upstream-client executor lane; the shape contract runs positive and negative parser self-controls before a bounded 180s runner, requires the four fixed cell rows `h1_to_h1`, `h1_to_h2`, `h2_to_h1`, `h2_to_h2` plus the summary in exact key order with fixed counts and stdout/`--out` identity, and asserts fixture/bench output shape only with measured values never asserted:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/proxy-streaming-shape.sh
  ```

- Client facade benchmark: asserts `bench/contracts/client-facade-bench.sh` runs from the
  repository root inside one dev-shell invocation (`nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh`, never calling nested `nix develop`), builds
  `bench-serving` once with `(cd bench && lake build bench-serving)` and runs
  `bench/.lake/build/bin/bench-serving` directly, builds
  `TransportLeanin` once, starts one fresh server per arm (`--mode h2-carrier-group-pinned-streaming` or
  `--mode h1-single-pinned-buffered`, `--workers 1`, FIFO-held stdin; legacy `h2-serve`/`h1-shared` accepted as deprecated input aliases), generates a temporary Lean driver under
  `packages/transport-leanin/.lake/build/client-facade-bench/` that is removed on exit, and
  validates the keyed `cfbench-meta` lines (15 fixed keys once each in order) and the 11 `cfbench`
  rows in declared arm order for groups (a) per-worker h2 connection/handshake overhead, (b) h2
  stream concurrency and h1.1 backpressure throughput/latency, and (c) h1.1 `maxConnections`
  sizing, asserting construction and shape relations only with same-run affirmative and negative
  parser controls and never asserting measured values; the recorded runs, host metadata and raw
  rows are in `docs/PERFORMANCE.md` under **Recorded workstation development-loop client facade
  benchmark (LeanIn v0.26.0)** for the historical run and **Final workstation development-loop
  client facade benchmark and verification (LeanIn v0.26.0)** for the final re-run and final
  verification contracts (CF, CV, csp, CL, SV, and H1 rows). The historical client facade
  benchmark and its `cfbench` rows remain preserved as workstation development-loop smoke and
  history, not replaced by the focused client harness. The final v0.26.0 workstation
  development-loop verification rows are recorded in `docs/PERFORMANCE.md` under **Final v0.26.0
  workstation development-loop verification (LeanIn v0.26.1)** and in
  `bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final verification (LeanIn
  v0.26.1)**; canonical reference-instance rows remain pending. This is an advisory, non-gating benchmark
  entry consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/client-facade-bench.sh
  ```

- Large-body client streaming benchmark: asserts `bench/scripts/run-client-large-body.sh` runs
  from the repository root inside one dev-shell invocation, compiles the loopback peer
  `bench/scripts/large-body-peer.c` into a temporary directory, copies the driver template
  `bench/scripts/client-large-body-driver.lean` into the package build tree, starts one fresh
  `127.0.0.1` peer per `(mode, route, size)` row, runs `--warmup` discard passes and one measured
  pass, and keeps raw per-run files under `--out`; it prints the fixed-order `clarge-meta` lines
  and one `clarge` row per row with throughput (`wall_s`, `mib_per_s`), process CPU
  (`client_cpu_s`, `cpu_s_per_mib`) and RSS (`rss_before_kib`, `rss_after_kib`, `rss_peak_kib`)
  fields, asserting output shape only and never measured values. The recorded workstation run,
  construction, commands, provenance and limits are in `docs/PERFORMANCE.md` under **Recorded
  non-retaining H1 client streaming benchmark (LeanIn v0.34.0)**. This is an advisory,
  non-gating benchmark entry consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-client-large-body.sh --sizes 1,4,16 --rounds 1 --warmup 1
  ```

- HTTPS/TLS client H2 vs H1 benchmark: asserts `bench/scripts/run-tls-client-bench.sh` runs from
  the repository root inside one dev-shell invocation, builds `TransportLeanin` once, compiles
  the loopback TLS peer `bench/scripts/tls-client-peer.c` into a temporary directory outside the
  repository, copies the driver template `bench/scripts/tls-client-driver.lean` into the package
  build tree, generates a loopback CA and `DNS:localhost` leaf with `openssl` in that temporary
  directory, and runs one fresh `127.0.0.1` peer per arm and round over `--warmup` discard passes
  and measured rounds with raw per-run files under `--out`; it compares explicit `.http2` HTTPS
  (`h2-tls-c1`, `h2-tls-c8`, one reused TLS connection carrying multiplexed streams) against
  `.http1` HTTPS (`h1-tls-c1`, `h1-tls-c8`, the bounded HTTP/1.1 TLS pool with
  `maxConnections := concurrency`), prints fixed-order `tlsmeta` keys and one `tlsbench` row per
  arm and round, and asserts output shape only and never measured values. The recorded
  workstation run, construction, provenance and limits are in `docs/PERFORMANCE.md` under
  **Recorded HTTPS/TLS client H2 vs H1 benchmark (LeanIn v0.34.0)**. This is an advisory,
  non-gating benchmark entry consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-tls-client-bench.sh --requests 1000 --rounds 1 --warmup 1 --out <external raw output directory>/tls-client-bench-final
  ```

- HTTP/2 client non-retaining streaming benchmark: `bench/scripts/run-client-http2-nonretaining-bench.sh`
  (driver template `bench/scripts/client-http2-streaming-driver.lean`, loopback peer
  `bench/scripts/http2-streaming-peer.c`) compares default retaining (`--modes retain`,
  `options := {}`) and opt-in non-retaining (`--modes no-retain`,
  `options := { retainBody := false }`) HTTP/2 `.streaming`; the additive `retain-coalesce`
  (`options := { coalesceChunkSize := some 65536 }`) and `no-retain-coalesce`
  (`options := { retainBody := false, coalesceChunkSize := some 65536 }`) modes are accepted
  beside them while the default `--modes` remains `retain,no-retain`, and the retaining
  frame-budget precheck covers `retain-coalesce` like `retain`. It drives one worker, one public
  `Client` configured `protocol := .http2` and `maxConnections := 1`, and one shared connection
  per row, with `N` pinned streaming tasks. Workloads are bounded SSE (`--sse-streams`,
  `--sse-frames`, `--sse-frame-bytes`, `--sse-interval-ms` with `usage`/`done` trailers),
  large-body ranges (`--sizes` MiB in `--chunk-bytes` DATA frames with `x-checksum`/`x-tail`
  trailers) and paused-consumer (`--paused-bytes` for a paused stream A plus an active sibling
  B, sampling `rss_paused_kib`). It is cleartext h2c only (`--routes tls-h2` is refused by the
  peer); each pass starts a fresh loopback peer, runs `--warmup` discard passes and one measured
  pass per row, prints fixed-order `h2bmeta` metadata lines and one `h2bench` row per row, and
  asserts no measured value. The paired large sizes are 1 and 4 MiB; the 16 MiB row is
  non-retaining-only because the retaining 1024-frame response budget counts HEADERS, DATA and
  trailers (1024 DATA + 2 header frames = 1026 > 1024), not because of a runtime budget. The
  recorded workstation run, construction, commands, provenance and limits are in
  `docs/PERFORMANCE.md` under **Recorded non-retaining HTTP/2 client streaming benchmark (LeanIn
  v0.34.0)**, and the coalescing run is recorded under **Recorded HTTP/2 client DATA coalescing
  benchmark (LeanIn v0.34.0)**; TLS benchmark rows and a same-workload HTTP/1.1 comparison are
  not measured in either section. This is an advisory, non-gating benchmark entry consistent
  with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
    --workloads sse,large,paused --modes retain,no-retain --routes h2c \
    --sse-streams 8,16,32 --sse-frames 256 --sse-frame-bytes 128 --sse-interval-ms 1 \
    --sizes 1,4 --paused-bytes 4194304 --chunk-bytes 16384 --rounds 1 --warmup 1 \
    --out <external raw output directory>/n240-h2nonretaining-final
  nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
    --workloads large --modes no-retain --routes h2c --sizes 16 --chunk-bytes 16384 \
    --rounds 1 --warmup 1 --out <external raw output directory>/n240-h2nonretaining-16mib
  nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
    --workloads sse,large,paused --modes retain,no-retain,retain-coalesce,no-retain-coalesce \
    --routes h2c --sse-streams 8,16,32 --sse-frames 256 --sse-frame-bytes 128 \
    --sse-interval-ms 1 --sizes 1,4 --paused-bytes 4194304 --chunk-bytes 16384 \
    --rounds 1 --warmup 1 --out <external raw output directory>/h2-coalesce-full
  nix develop "path:$PWD" -c bash bench/scripts/run-client-http2-nonretaining-bench.sh \
    --workloads large --modes no-retain,no-retain-coalesce --routes h2c --sizes 16 \
    --chunk-bytes 16384 --rounds 1 --warmup 1 \
    --out <external raw output directory>/h2-coalesce-16mib
  ```

- TLS server H1/H2 vs cleartext serving benchmark: asserts `bench/scripts/run-tls-server-bench.sh`
  runs from the repository root inside one dev-shell invocation, builds
  `bench/ServeTlsBench.lean` (`bench-serve-tls`) and `bench/TlsServeClientBench.lean`
  (`bench-tls-serving-client`) once, generates a loopback CA and `DNS:localhost` leaf with
  `openssl` in a temporary directory outside the repository, and runs one fresh `127.0.0.1` server
  per arm and round over `--warmup` discard passes and one measured pass with raw per-run files
  under `--out`; its arms are `h1-cleartext`, `h2-cleartext`, `h1-tls` and `h2-tls` over the
  fixed workload bodyless `GET /` with a fixed 200-byte response, one sequential client on one
  configured connection, through `serveH1CarrierGroupPinnedStreaming`,
  `serveH2CarrierGroupPinnedStreamingInline`, `serveTlsH1CarrierGroupPinnedStreaming` and
  `serveTlsH2CarrierGroupPinnedStreaming`, printing fixed-order `tlsmeta` keys and one `tls-serve`
  row per arm and round, and asserting output shape only and never measured values. The recorded
  workstation run, construction, provenance and limits are in `docs/PERFORMANCE.md` under
  **Recorded loopback server TLS H1/H2 vs cleartext serving benchmark (LeanIn v0.34.0, sc_tls
  v0.9.0)**; raw outputs stay untracked under `bench/results/`. This is an advisory, non-gating
  benchmark entry consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-tls-server-bench.sh --requests 1000 --rounds 1 --warmup 1 --out bench/results/tls-server-bench-final
  ```

  `--dry-run` validates the arguments, files and tools and prints one `tls-dry-run` line without
  building, generating certificates, writing output files or starting a server, and `--help`
  prints usage; both are non-measuring smoke/validation invocations.

- Mixed HTTP/2 and HTTP/1.1 loopback client benchmark: asserts `bench/scripts/run-client-h2-mixed-bench.sh`
  (driver template `bench/scripts/client-h2-mixed-driver.lean`, loopback TLS peer
  `bench/scripts/http2-mixed-peer.c`) runs from the repository root inside one dev-shell
  invocation, builds `TransportLeanin` once, compiles the peer into a temporary directory outside
  the repository, generates runtime loopback CA and `DNS:localhost` leaf certificates with
  `openssl` there, copies the driver into
  `packages/transport-leanin/.lake/build/client-h2-mixed-bench/` and removes temporary state on
  exit, and starts fresh `127.0.0.1` H1 and H2 peers per pass. It covers the tv-fuse shape: Blob
  H1 `.negotiate` small pages (4 KiB, closed-loop 1000 requests) with `maxConnections` ladder
  1/2/4/8, concurrency 8/16/32 and Executor workers 1/2/4/8; Blob large non-retaining bodies
  (16/64 MiB, optional `--large-sizes 16,64,450`) at concurrency 1/2/4; Cosmos H2
  manifest/slice/title-card/point/body mix at concurrency 2/4/8 under `default`, `tuned` and
  `large` receive-window profiles plus an H1 comparison; mixed shared-Executor traffic (400
  small page GETs at concurrency 16 or 32 plus two coalesced large H2 streams and four Cosmos
  queries); and coalescing none vs 65536 on H2 streaming non-retaining. Options are `--arms`/`--matrix`,
  `--workers-list`, `--max-connections-list`, `--concurrency-list`, `--requests`,
  `--large-sizes`, `--h2-profiles`, `--rounds`, `--warmup`, `--out`, `--server-cpus`,
  `--client-cpus`, `--driver-timeout` and `--help`; it prints fixed-order `h2mixmeta` keys
  (including `git_head`, pin values and `script_sha256`/`driver_sha256`/`peer_sha256`,
  `certs=generated`, `public_network=none`) and one fixed-order `h2mix` row per pass with
  workload, route, protocol, settings, latency, throughput, CPU/RSS and peer accept fields, runs
  with no public network and asserts no measured threshold; the recorded rows live in
  `docs/PERFORMANCE.md` under **Recorded workstation development-loop mixed HTTP/2 and HTTP/1.1
  client benchmark**. The shape contract is
  `bench/contracts/h2-client-flow-shape.sh`; both commands are advisory, non-gating benchmark
  entries consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h2-client-flow-shape.sh
  flock /run/current-system/sw/bin/flock /tmp/maren-heavy-build.lock \
    nix develop "path:$PWD" -c bash bench/scripts/run-client-h2-mixed-bench.sh --out <external raw output directory>/h2-client-mixed
  ```

- Anchor workload contract: asserts the `anchor-workloads.sh` contract exercises the
  `anchor-hyper` server workload modes (`bodyless`, `small`, `upload`, `streaming`, `duplex`,
  `subscription`, `backpressure`) and the Node `bench/anchor-node/client.mjs` and
  `anchor-hyper --role client` single-process/single/multi-runtime anchors on loopback
  `127.0.0.1` with FIFO-held stdin, announced `PORT`, status/body/digest/chunk validation, H2
  advertised max concurrent streams, one keyed `cperf-client` row per client run, stdin-EOF hold
  and exit 0, parser controls for malformed rows, refused arguments, and `--help`; measured values
  are never asserted, and the existing fixed-body anchor server contract and Node server remain
  unchanged. This is an advisory, non-gating benchmark entry consistent with the benchmark surface
  statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh
  ```

- Focused client performance harness: asserts `bench/scripts/run-client-perf.sh` runs from the
  repository root inside one dev-shell invocation, builds `TransportLeanin`, `TransportStd`, and
  the `anchor-hyper` release binary once, copies the owned templates
  `bench/scripts/client-perf-leanin-driver.lean` and
  `bench/scripts/client-perf-std-driver.lean` into the package `.lake/build/client-perf/`
  directories and removes them on exit, and runs the declared 13 arms (`lean-client-n1`,
  `lean-client-n2`, `lean-client-n4`, `lean-client-n8`, `lean-standalone`, `lean-originpool`,
  `std-standalone`, `node-h1`, `node-h2`, `hyper-h1-single`, `hyper-h1-multi`,
  `hyper-h2-single`, `hyper-h2-multi`) over the 8 workloads (`bodyless`, `small`, `upload`,
  `streaming`, `duplex`, `subscription`, `handshake`, `backpressure`) with one fresh
  `anchor-hyper` loopback `127.0.0.1` peer per job (FIFO-held stdin, `PORT`, workload modes, H2
  `--max-streams 8`). It validates the leading 40-key `cperf-meta` block, per-job 40-key `cperf`
  rows (28 legacy core keys plus 12 standardized tail keys after `peer_port`; 42-key for LeanIn
  H2 backpressure with `backpressure_prefix_bytes=98304` and `backpressure_cancel=true` last
  after `cpu_construction`), 41-key `cperf-headroom` rows after each `hyper-h1-multi`/
  `hyper-h2-multi` row with `source_arm=hyper-<proto>-multi` last, raw `cperf-client` rows in
  per-job `.row` files under `--out` (legacy 21-key/22-token rows for `std-standalone`, Node, and
  hyper; 30-key/31-token LeanIn rows appending `window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s max_ns sampler_kind sampler_buckets task_count lane_loops` after `p99_ns`; and
  32-key/33-token LeanIn H2 backpressure rows with the suffix last), `metadata.txt`, alternating
  round order, topology, standardized timing fields (`wall_s` measured-window wall,
  `client_cpu_s` equal to `window_cpu_s` measured-window process CPU, `pre_window_cpu_s` process
  start through warmup, `total_cpu_s` at measure end, `total_wall_s` driver entry to row),
  `cpu_construction` (`client-window-self`, `client-window-child-sum`,
  `loadgen-window-proc-tree`, or `std-invocation-proc-tree`), `server_cpu_s` peer process-tree
  with `server_cpu_construction=peer-proc-tree-invocation`, opt-in `ANCHOR_METRICS_DIR` sidecar
  (`window_cpu_s pre_window_cpu_s total_cpu_s total_wall_s measure_wall_s`) with the default
  21-key anchor stdout row unchanged, `client_process_model`, `client_role=client-vs-anchor`,
  `server_construction` from the peer `serve-server` line, `match_class=diagnostic-only`,
  `matched_against=none`, `diagnostic_reason=focused-client-harness`, bounded 514-bucket
  `bounded-log-histogram` sampling (`sampler_buckets=514`, `task_count`, `lane_loops`), separate
  warmup and measure phases with strict `completed>0` retained (the earlier `completed=0`
  observation under issue #225 came from warmup in-flight work consuming the measure window and
  is fixed by the separate phases), load before and after, pinning via
  `--server-cpus`/`--client-cpus`, `--arms`/`--workloads` subsets, `--help`, a bounded
  short-window dry-run, and prompt cleanup, with same-run parser controls and measured values
  never asserted. The LeanIn H2 backpressure
  limit is the production 1024-frame per-stream response cap
  (`Http.H2.Multiplexer.maxFramesPerStreamResponse = 1024`). That 1024-frame budget bounds a
  retaining response (HEADERS, DATA and trailers); non-retaining responses exempt DATA frames
  while header blocks keep the budget, and the HTTP/2 benchmark uses 1/4 MiB paired
  retain/no-retain rows plus a 16 MiB non-retaining-only row. An over-budget retaining response
  surfaces through the client facade as the typed connection-level permanent
  `h2ResponseFrameBudgetExceeded 1024` refusal with no replay. It documents the LeanIn H2
  backpressure validated 96 KiB prefix plus cancel finding, the pending canonical reference-instance
  baseline, and the final v0.26.0 workstation development-loop verification rows (including
  paired client fast-path and client scaling rows) in `docs/PERFORMANCE.md` under **Focused
  client performance harness** and **Final v0.26.0 workstation development-loop verification
  (LeanIn v0.26.1)**. Its bounded duplex selections exercise the stable Lean arms `lean-client-n1`,
  `lean-client-n2`, `lean-standalone`, and `lean-originpool` and exempt exactly `lean-client-n4`
  and `lean-client-n8` H2 duplex under the issue #211 production receive-cancellation finding,
  while the full 13-arm/8-workload harness keeps those rows selectable. The historical
  `bench/contracts/client-facade-bench.sh` remains preserved as
  workstation development-loop smoke and history:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-client-perf.sh \
    --rounds 1 --warmup-seconds 0 --measure-seconds 0.1 --out bench/results/client-perf-dry
  nix develop "path:$PWD" -c bash bench/contracts/client-perf-shape.sh
  ```

- Client facade performance investigation: asserts the client investigation harness
  (`bench/scripts/run-client-investigation.sh` with `profile`, `timing`, and `compare` modes,
  its owned templates `bench/scripts/client-investigation-leanin-driver.lean` and
  `bench/scripts/client-investigation-std-driver.lean`, and the raw callgrind summarizer
  `bench/scripts/client-callgrind-summarize.py`) exposes its declared arms and workloads,
  host-gate and validation refusals, fixed-order `cinv-meta`/`cinv-event`/`cinv-client`/
  `cinv-timing`/`cinv-meter`/`cinv-cg` rows, and bounded dry-runs, with the default
  interpreted `lake env lean --run` execution measured separately from native compiled
  `--native` execution (all metadata and rows record `execution=interpreted|native`), while
  asserting output shape only and never asserting measured values. The investigation scripts,
  report section, host and construction metadata, raw callgrind attribution, Node/hyper
  comparisons, ranked fix candidates, and residual limits live in `docs/PERFORMANCE.md` under
  **Client facade per-request performance investigation (LeanIn v0.26.1)**. This is an
  advisory, non-gating benchmark entry consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/client-investigation-shape.sh
  ```

- Client scaling and cluster anchors: asserts the client scaling harness
  `bench/scripts/run-client-scaling.sh`, the repository's direct LeanIn timing driver
  `bench/scripts/client-scaling-leanin-driver.lean` with per-lane offered-concurrency
  distribution, its native scratch cache under untracked
  `bench/results/client-scaling/native-build/leanin/` (`Main.lean`, generated `lakefile.lean` and
  `lake-manifest.json`, `lean-toolchain`, materialized `leanin`/`sc_tls`,
  `.lake/cscale-provenance`, `.lake/build/bin/cscale_leanin_driver`, cache reuse, and
  `--no-build` provenance/binary/dependency refusals), the Node cluster wrapper
  `bench/scripts/node-cluster-client.mjs`, hyper single/multi runtime parity, 35 declared arms
  including `loadgen-anchor-h1`/`loadgen-anchor-h2`, `--matrix default|matched` (the matched
  profile selects 24 matched reference/ceiling arms at bodyless and concurrency 8, producing 26
  matched-reference rows plus 2 ceiling-reference rows across both protocols), fixed-order
  `cscale-meta` (56 keys with `cpu_quota_source`, `matrix_profile`, and `matched_construction`
  before `caveat`), `cscale` (57 keys with the 11 standardized tail keys after `source_row` and
  the optional LeanIn H2 delegated backpressure suffix last after `diagnostic_reason`), and
  `cscale-child` (24 keys) rows plus the 46-key wrapper `cscale` prefix grammar, declared
  versus observed connection distribution, standardized timing and CPU constructions (`wall_s`,
  `client_cpu_s` equal to `window_cpu_s`, `pre_window_cpu_s`, `total_cpu_s`, `total_wall_s`,
  `client-window-self`, `client-window-child-sum`, `loadgen-window-proc-tree`, or
  `std-invocation-proc-tree`, and `server_cpu_s` peer process-tree with
  `server_cpu_construction=peer-proc-tree-invocation`), role and match classification
  (`client_role=client-vs-anchor|loadgen-anchor-server-ceiling`,
  `match_class=matched-reference|diagnostic-only|ceiling-reference`, `server_construction`,
  `matched_against`, `diagnostic_reason`), opt-in `ANCHOR_METRICS_DIR` sidecars with the default
  21-key anchor stdout row unchanged, `cpu_quota=unavailable` accepted with
  `cpu_quota_source=none`, bounded 514-bucket histogram sampling, separate warmup and measure
  phases with strict `completed>0` (issue #225), loadgen ceiling rows distinct from the
  serving-matrix server-side h2load rows, delegated `std-standalone` timing and C1 backpressure
  rows, option/validation and cache provenance/binary/dependency refusals, issue #211 duplex
  refusal/stable-arm rules, raw campaign rows under untracked
  `bench/results/client-scaling/`, and bounded dry-run/cleanup shape, asserting shape and
  construction only and never measured values. Construction, commands, recorded workstation
  rows, limits, and the pending reference-instance selection are in `docs/PERFORMANCE.md`
  under **Client scaling and cluster anchors (LeanIn v0.26.1)**. The final v0.26.0 workstation
  development-loop client scaling rows are recorded under **Final v0.26.0 workstation
  development-loop verification (LeanIn v0.26.1)**; canonical reference-instance rows remain
  pending. Its shape contract is
  `bench/contracts/client-scaling-shape.sh`. This is an advisory, non-gating benchmark entry
  consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/client-scaling-shape.sh
  ```

- Client fast-path paired harness: asserts the paired harness
  `bench/scripts/run-client-fastpath-ab.sh` exposes `canonical`, `timing`, and `profile` modes,
  extracts the nominated base revision with `git archive`, unsets `GIT_*`, validates and
  materializes the pinned LeanIn/sc_tls dependencies, builds the base and optimized trees
  sequentially, invokes `bench/scripts/run-client-perf.sh` and
  `bench/scripts/run-client-investigation.sh` as subprocesses in alternating base/optimized
  order per round, accepts both legacy 28/30-key `cperf` rows and standardized 40/42-key rows
  (pairing mixed legacy-base/standardized-optimized runs) and both legacy 44-key and
  standardized 50-key `cinv-timing` rows with the six-key sampler tail before `server_cpu_s`,
  emits fixed-order 34-key `cfab-meta`, ordered `cfab-event`, and `cfab-pair`
  rows with row-local `unit`/`construction` and `ratio_opt_over_base` fields, refuses invalid
  selections and `#211` `lean-client-n4`/`n8` H2 duplex, and writes raw logs/rows/metadata
  under `--out` while removing its temporary base tree; the wrapper shape contract reports
  fourteen phase `PASS` lines plus the summary `PASS` line (15 `PASS` lines total) with
  help/validation/host-gate/repository-base-dependency-provenance refusals, legacy,
  standardized, mixed-schema and real new-schema row coverage, canonical/timing/profile parser
  controls, paired-row and metadata checks, cleanup, and same-run affirmative controls, while
  asserting output shape only and never asserting measured values. The recorded paired rows, host/toolchain/pinning/load metadata, raw paths,
  preserved contracts, behavior correction, and limits are in `docs/PERFORMANCE.md` under
  **Client fast-path implementation and paired measurements (LeanIn v0.26.1)**. This is an
  advisory, non-gating benchmark entry consistent with the benchmark surface statement above:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/client-fastpath-shape.sh
  ```

- H1 verification fixture: exercises `bench/scripts/run-h1-old-shape.sh` for the old-shape
  request-throughput table over `h1-single-pinned-buffered`, `h1-compat`, and `node-h1`; the
  canonical arm `h1-single-pinned-buffered` drives `HttpServerLeanin.serveH1SinglePinnedBuffered`,
  `h1-compat` is kept and is not a matrix route cell, and legacy `h1-shared` is a deprecated input alias. It exercises
  `bench/scripts/run-h1-callgrind.sh` for the gated 200-request callgrind profiles of both Lean
  arms, with the construction, commands, output grammar, and recorded rows documented in
  `bench/scripts/H1-VERIFICATION.md`. The contract `bench/contracts/h1-verification-shape.sh`
  runs bounded fixture shape and refusal checks and both gated callgrind arms when the host tools
  are present, asserting output shapes only and never asserting measured values, and a
  `bench/scripts/H1-VERIFICATION.md` doc-shape phase asserting its headings, historical
  preservation, final verification facts, and whole-document guards as recorded documentation
  facts only. The final measured rows are recorded in `docs/PERFORMANCE.md` under **Final
  workstation development-loop H1 verification (LeanIn v0.26.0)** and in
  `bench/scripts/H1-VERIFICATION.md` under **Recorded
  workstation development-loop final verification (LeanIn v0.26.0)**; the final v0.26.0
  workstation development-loop verification rows at LeanIn `v0.26.1` are recorded in
  `docs/PERFORMANCE.md` under **Final v0.26.0 workstation development-loop verification (LeanIn
  v0.26.1)** and in `bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final
  verification (LeanIn v0.26.1)**:

  ```bash
  nix develop "path:$PWD" -c bash bench/scripts/run-h1-old-shape.sh
  nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-single-pinned-buffered
  nix develop "path:$PWD" -c bash bench/scripts/run-h1-callgrind.sh --arm h1-compat
  nix develop "path:$PWD" -c bash bench/contracts/h1-verification-shape.sh
  ```

- Inline HTTP/2 connection overhead shape: asserts the focused inline HTTP/2 structural contract
  runs `bench-serving` from the repository root inside a dev-shell invocation with FIFO-held
  stdin and `H2_STAGE_INSTRUMENT=<dump>|1`, serves sequential `h2c` `h2load -n 10 -c 1` requests
  cleanly for every row, and parses non-empty `h2-stage` request records so the
  `inline-direct-read-crossings` rows (`--mode h2-carrier-group-pinned-streaming-inline` and `--mode h2-carrier-group-pinned-streaming-dispatch-inline`) report
  `spawns=0` and `channel=0` while the `mailbox-fallback-control` row (`--mode h2-carrier-group-pinned-streaming`) reports
  `spawns>=1`, asserting structural crossings only with no timing, throughput, or Ir assertion:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h2-inline-overhead.sh
  ```

- Route matrix shape: asserts the route-matrix shape contract covers the route-matrix glossary, canonical route matrix, count conventions, old-to-new mapping, compatibility and deprecation policy, LeanIn upstream mapping, upstream-issue decision, historical-name annotation policy, and doc inventory pointers across the package README, root README, AGENTS, transport READMEs, docs/PERFORMANCE.md, and bench/scripts/H1-VERIFICATION.md, with same-run absence detector controls:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/route-matrix-shape.sh
  ```

- Performance doc shape: asserts `docs/PERFORMANCE.md` carries its construction, fairness,
  cadence, and reproduction sections with the recorded facts, including the final H1 verification
  section with its construction, host, commands, recorded metadata and rows, callgrind summary,
  limits, and cadence facts, the final client facade benchmark and verification section with
  its construction, host, commands, script hash, recorded metadata, raw rows, summary tables,
  verification contract rows, limits, and cadence facts, and the recorded workstation
  development-loop HTTP/2 inline response fast-path measurement section before Reproducing with
  its paired throughput construction, raw rows, median/min-max/delta table, gated callgrind
  construction, Ir/alloc/category summary tables and ratio unit/construction cells, limits, and
  cadence facts, its opt-in arm statement that `bench/ServeBench.lean`'s `h2-carrier-group-pinned-streaming-dispatch-inline` and `h2-carrier-group-pinned-streaming-inline` arms set `inlineResponsePrefetch := true` while default routes remain streaming and
  `h2-carrier-group-pinned-streaming` mailboxes are unchanged, its following historical-scope note on the attested eager fast path and bodyless mailbox direct-worker behavior, its per-tree `lake update` materialization, pinned
  checkout, rev-parse verification, and before/after build commands, and no process vocabulary,
  and the recorded workstation development-loop HTTP/2 inline connection overhead measurement
  section before Reproducing with its host and `systemd-run` scope metadata, callgrind/stage/
  scaling construction and tables, ratio unit/construction cells, paired options, limits,
  cadence, and focused structural-contract facts, and the client fast-path implementation and
  paired measurements section before Reproducing with its host/toolchain/revision/raw-path/
  command facts, implemented fast paths and fallbacks, 36-row ClientFacadeContract and
  CV/CSP/std/shape contract preservation, HTTP/1.1 behavior correction, native and canonical
  paired tables with row-local unit/construction cells, `#211` limits, out-of-scope asks, and
  cadence facts, the recorded workstation development-loop matched-client reference matrix
  section after the matched-worker section before the v0.29.0 pin adoption section with its
  date, git head, metadata timestamp, host/toolchain, matched-client construction, loadgen
  ceiling role separation, standardized metric definitions, 514-bucket histogram and profile
  concurrency parity, #225 status, exact command, 28-row recorded table, and limits/cadence
  facts, and the final v0.26.0 workstation development-loop verification section before
  Historical benchmark naming with its measured code state, host/cgroup/scope and tool facts,
  exact commands and raw paths, incomplete shared-scaling rows under issue #217 (two 9-row
  round-1 tables, no complete 17-arm median or stability claim), 27-row H1 old-shape and 4-row
  callgrind summary with deltas, 2-row H2 callgrind and 3-row stage attribution, 7-row canonical
  representative and 3-round timing paired client tables with multiplier ratio units, 19-row
  client scaling table, limitations/reference-instance-pending/#211/#214 and cadence facts, and
  stale current-prose fixes with historical-table preservation:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/performance-doc-shape.sh
  ```

- H3 client documentation and benchmark shape: asserts the documented `Http.H3` core and
  `TransportQuic` surface, exact `leanin-quic` and inherited pins, core/package check commands,
  honest limits, and pure-codec benchmark rows, plus the H3D2 client protocol policy facts in
  `README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`, and the transport READMEs and the
  comment-stripped source absence of Alt-Svc/QUIC/UDP/`h3` tokens in the client policy sources,
  with same-run positive and negative controls and guards against premature route, peer, or
  protocol advertisement and local identifiers:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h3-client-shape.sh
  ```

- HTTP/3 end-to-end client benchmark shape: asserts `bench/scripts/run-h3-client-bench.sh`
  builds and runs the native `transport-quic-bench` executable and its benchmark-owned loopback
  peer (separate peer and client processes on `127.0.0.1`, runtime-generated CA/server/client
  mTLS credentials, no public network) in a tiny bounded run, checking the fixed-order
  `h3bench-meta` block, the keyed `h3bench` row grammar (declared scenario and arm order, key
  order, numeric formats, count relations, connection/handshake bindings, and `pin_status`
  from the lakefile pin), and the per-round `h3bench-peer` summary row, with help and
  invalid-CLI refusals before build or peer start, raw files under `--out` including the
  default untracked `bench/results/` path, temporary credential cleanup, certificate absence,
  no leftover peer process, and same-run positive and negative parser/refusal/cleanup controls;
  the behavior contract additionally demonstrates the unpaced upload completing through the
  `#254` congestion-refusal retry, asserting output shape and deterministic relations only and
  never asserting measured values:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/h3-client-bench-shape.sh
  ```

- Inventory shape: asserts `AGENTS.md`'s benchmark check inventory lists every benchmark
  contract command exactly once (with selected commands in the appended advisory block), keeps
  the advisory statement, `docs/PERFORMANCE.md` pointer, and route/check facts, and guards
  against forbidden vocabulary, local paths, escape artifacts, and follow-on item names, with
  same-run absence detector controls:

  ```bash
  nix develop "path:$PWD" -c bash bench/contracts/agents-inventory.sh
  ```

## Dependencies

The adapter and server packages pin their native dependencies. All ten LeanIn-bearing manifests
directly pin LeanIn at the same `v0.37.0` tag: `transport-leanin`, `http-server-leanin`,
`websocket-leanin`, `packages/transport-quic`, `packages/http-otel`, the nested
`http-server-leanin/check/contracts` and `packages/http-otel/check/contracts` packages, `bench`,
`tests/suite` and `tests/proxy`, whose lakefiles now declare LeanIn directly. Each manifest resolves the inherited
`«leanin-core»` package-relative at `.lake/packages/leanin/leanin-core`, and no `«leanin-core-proofs»`
package appears in the ordinary build graph.

- `packages/http-otel` is an optional adapter package. Its main manifest requires only `http` by
  path, `leanin-otel-api` `v0.4.0` (`ab218332e098a0f46114dfd5bcd783a08ae2922d`, package
  subdirectory `packages/api`) and LeanIn `v0.37.0` (`2e26b6a4ba14334a3b6ccef70828019dda986a52`,
  plus inherited `leanin-core`), and contains no `transport-leanin`, `http-server-leanin`, `sc_tls`,
  root `leanin-otel` SDK, OTLP or journald package; `http-otel-no-telemetry-closure-contract` pins
  that exact main manifest dependency set. The nested `packages/http-otel/check/contracts` package
  is a separate Lake package requiring `http-otel`, `transport-leanin`, `http-server-leanin`,
  `http`, LeanIn `v0.37.0`, `sc_tls` `v0.9.0` and `leanin-otel-api` `v0.4.0` directly for the
  loopback integration contract, so the main package closure stays minimal. The `no-telemetry`
  target imports only non-`Otel` HTTP modules and its compiler-resolved closure contains zero `Otel`
  modules and zero `Otel`/`Otel.Observer` constant references.

- `sc_tls` is pinned to the `v0.9.0` release tag (`d6496a88`), so the delivered tree builds without
  a sibling checkout; it is the shared TLS session and its OpenSSL bridge, and the adapters keep
  the socket and feed the session. `v0.4.0` added an optional client certificate/key pair for mTLS
  and the typed `clientCertificate`/`clientKey`/`clientKeyCheck`/`clientIdentityRequired`
  refusals. `v0.5.0` added `Tls.Session.failure?`: it processes ciphertext already
  fed to the session, reports a pending fatal TLS alert without consuming
  application plaintext, and records it so a following `read` replays the same
  typed refusal. It reports `none` when application plaintext is buffered,
  the session is idle or needs more input, a failure is not a fatal alert, or
  the connection closes orderly. `Session.shutdown` reports a typed
  `ShutdownOutcome` (`queued`, `wantRead`, `wantWrite`, `refused`); the adapters treat
  `queued`/`want*` as the close path and record `refused` as a record failure, because a
  session in the middle of a write produces no `close_notify`.
  `v0.6.0` added `Tls.Config.postHandshakeAuth`, an opt-in TLS 1.3 post-handshake authentication
  offer whose default `false` leaves the `post_handshake_auth` extension out of the ClientHello.
  `TransportStd.Config.tlsPostHandshakeAuth` forwards it. That adapter covers only a peer that
  requests the identity after it has received the request bytes: the write path feeds ciphertext
  without servicing the session's read, so a request arriving before those bytes is not supported,
  may surface the existing `Error.sendFailed` outcome, and no before-data result is claimed.
  `v0.7.0` finds the platform trust store when OpenSSL's compiled-in default yields no certificate.
  The platform store is the file and directory OpenSSL resolves from `SSL_CERT_FILE`,
  `SSL_CERT_DIR` and its compiled-in defaults, and `caFile` is added to it rather than replacing
  it. When neither trust override is in effect (`SSL_CERT_FILE` and `SSL_CERT_DIR` are unset, or
  ignored for an elevated process) and the effective trust file yields no certificate, the first
  common distribution bundle that yields one is used. A session with no `caFile` and no anchor
  from the effective trust file or those bundles is refused as `setup` before the handshake, and
  an allocation failure while probing the trust directories is `allocation`. An explicit `caFile`
  stands alone: with unusable store paths, a session that sets one verifies the peer.
  `v0.8.0` adds record-free TLS 1.3 `Tls.Handshake`; the direct packages stay on `v0.9.0`, and
  `packages/transport-quic` inherits `sc_tls` `v0.9.0` through leanin-quic `v0.2.0` for its
  QUIC/TLS 1.3 handshake. `Tls.Session` behavior is unchanged, and the bridge requires
  OpenSSL >=3.5.0 at compile time (the dev shell provides OpenSSL 3.5.8).
  `v0.9.0` adds `Tls.Server` (`Tls.Server.Context`, `Tls.Server.Session`, `Tls.Server.AlpnPolicy`
  and the typed `Tls.Server.Error` constructors): the server-side TLS 1.3 context and
  per-connection record session the `http-server-leanin` TLS routes use. The client
  `Tls.Session`/`Tls.Handshake` behavior is unchanged, and the bridge still requires OpenSSL
  3.5.0 or later at compile time (the dev shell provides OpenSSL 3.5.8).

- `packages/transport-quic` is a separate Lake package for the client-side HTTP/3 adapter. It
  pins `leanin-quic` at `1dedd4dd56bb7dcdd9072ad612bf157817d77ae8` (release tag `v0.2.0`,
  package subdirectory
  `packages/quic-driver`) and declares a direct top-level `leanin` at `v0.37.0`
  (`2e26b6a4ba14334a3b6ccef70828019dda986a52`; overriding the upstream driver's inherited
  `leanin` `v0.34.1` at `8fd028ee28d00368e40c2fcfad1c31258f4ef099`) so the inherited
  `leanin-core` path entry resolves inside the materialized checkout without editing upstream; its
  inherited pins are `sc_tls` `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`) and
  `sc-crypto-ffi` `v0.2.0` (`8541e02454cc9202f4bc681607d2ef726efc6662`). The four tracked fixture
  bundles under `packages/transport-quic/tests/fixtures/` (including `leanin-v0.37.0.bundle`)
  provision these pins offline for `packages/transport-quic/tests/contract-package.sh`; no
  existing package, `bench`, `tests/suite` or `tests/proxy` manifest requires `transport-quic`, so
  the direct LeanIn `v0.37.0` and `sc_tls` `v0.9.0` pins are unchanged. There is no `Http.Client` integration and
  no server-side HTTP/3 route; `Http.Protocol.decide .http3` keeps its typed `.http3` refusal.
  The QPACK encoder is static-table/literal-only and emits no dynamic inserts; no independent
  HTTP/3 peer is available in the dev shell. An ALPN mismatch hangs upstream under `QuicDriver`
  DRV8; the adapter refuses an offer omitting `h3` locally as `Error.alpnRefused`.

- `transport-leanin`, `websocket-leanin`, `http-server-leanin`, `packages/transport-quic`,
  `packages/http-otel`, the nested `http-server-leanin/check/contracts` and
  `packages/http-otel/check/contracts` packages, `bench`, `tests/suite` and `tests/proxy` pin LeanIn to the
  `v0.37.0` release tag (`2e26b6a4ba14334a3b6ccef70828019dda986a52`). It carries
  `cancelled` in
  `LeanIn.Net.Error`, reported distinctly from `deadline` (`v0.15.0` re-typed the
  `ConnectedStream` error channel from `IO.Error` to `Net.Error`); the carrier failure mapping
  keeps those two reasons distinct in the detail it
  reports, though both surface as `TransportLeanin.Error.connectFailed`. LeanIn supplies the
  concurrency runtime and the transport carriers only: `v0.37.0` declares no `sc_tls` requirement and
  ships no TLS module, so a route that needs TLS uses this repository's direct `sc_tls` `v0.9.0`
  requirement or the engine's own ownership. No tracked source imports a `LeanIn.Net.WebSocket`
  module; the WebSocket clients and handshake encode through the core
  `Http.WebSocket.Base64.encode`. The `leanin` package requirement remains for the TCP and
  Unix-domain carriers and runtime. The 0.13 line made the pinned lane a private native cell, narrowed its ordering promise
  to owner-push order plus each foreign producer's submission order, and made `Join` an opaque
  wrapper with no exposed `lock` field. The three adapter libraries set `precompileModules := true`,
  because LeanIn 0.15 module files carry `@[extern]` opaques whose native implementation lives in
  LeanIn's `netuv` and `pinned_cell` extern archives, and a plain olean build of a downstream
  library that imports them cannot resolve the symbols. `v0.14.0` adds `ConnectedStream`,
  `BufReader` and `BufferedWriter`, the `Listener` and `Connector` capability records,
  `Conn.servePinned`, `Conn.rehome`, Unix-domain and pipe endpoints, and a timer-wheel wake fix.
  `v0.15.0` adds awaitable channels and mailboxes with heterogeneous `select`, awaitable
  `async def` nesting, the pinned twin stream record and shared buffered-read core, the cancelable
  stream read seam, the `ConnectedStream` error channel re-type to `Net.Error`, spawn ownership
  linearization, the UDS pathname lifecycle, `Runtime.Pinned.placeOn` with strict and reroute
  policies, and the public raw receive seams. `v0.15.1` is a patch over `v0.15.0` with no public
  surface changes; `Io.stop` now aborts registered carrier loops as well as the default context.
  The server package's `Std.Http` compatibility routes carry a package-local compatibility driver
  on those runtime and transport APIs with the pinned v0.9.2 request parsing, framing, and raw
  response encoding, and import no `LeanIn.Http` module; the package has fourteen canonical serving routes plus six streaming-response-sink sibling entry points and three trailer-aware H2 sibling entry points (23 named serving entry points), plus two additive unified H1/h2c streaming-sink routes (25 named serving entry points in total): `serveUnifiedCarrierGroupPinnedStreamingSink` and `serveTlsUnifiedCarrierGroupPinnedStreamingSink`; its twelve HTTP/1.1 serving routes (the nine core routes, the two IP H1 streaming-response-sink siblings `serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink`, and the Unix-domain H1 streaming-sink sibling `serveH1SinglePinnedStreamingSinkUnix`: `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1SinglePinnedBuffered`, `serveH1CarrierGroupQueuedBuffered`, `serveH1CarrierGroupPinnedBuffered`,
  `serveH1SingleQueuedBuffered`, `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedDispatch`, `serveH1CarrierGroupPinnedDispatchWithReport`, `serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink` and `serveH1SinglePinnedStreamingSinkUnix`) keep using the
  shared `Http` parser, framing, and encoder, and
  `serveH2CarrierGroupPinnedStreaming` serves h2c HTTP/2 over the pure `Http.H2.Server` connection core,
  with trailer-aware siblings `serveH2CarrierGroupPinnedStreamingTrailers`,
  `serveH2CarrierGroupPinnedStreamingInlineTrailers`, and
  `serveH2SinglePinnedStreamingTrailers` over `H2Response`/`H2TrailerStreamingHandler`. The six streaming-response-sink sibling entry points
  `serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingSink`,
  `serveH2CarrierGroupPinnedStreamingInlineSink`, `serveH2SinglePinnedStreamingSink` and the separate Unix-domain H1 sibling `serveH1SinglePinnedStreamingSinkUnix` reuse the five corresponding route-matrix cells (the five IP entries map to the canonical cells and the Unix sibling reuses the single/pinned/streaming/h1 cell over a filesystem Unix socket path) and add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts; the Unix sibling reads peer credentials once on the owner lane before parsing and builds `HttpServerLeanin.Admission.ConnectionFacts` with `connectionContext?` and required `onConnectionFailure` fail-closed admission; they expose runtime-neutral `Http.Server.StreamingResponseHead`/`Http.Server.ResponseSinkStatus`, opaque `ResponseSink`/`H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`), `PinnedResponsePlan`/`ResponsePlan`/`PinnedResponsePlanHandler`, `PinnedStreamingRequest`/`PinnedBodyRead`/`PinnedStreamingBodyReader`, and `H2ResponsePlan`/`H2ResponsePlanResult`/`H2ResponsePlanHandler`, commit/flush heads before producers, use capacity-1 `StreamJob` paths with no blocking-pool pinning per idle/gated stream, and keep `.finite` delivery unchanged. The four server-side TLS listener routes `serveTlsH1CarrierGroupPinnedStreaming`, `serveTlsH2CarrierGroupPinnedStreaming`, `serveTlsH1CarrierGroupPinnedStreamingUpgrade` and `serveTlsCarrierGroupPinned` and the two additive unified H1/h2c streaming-sink routes `serveUnifiedCarrierGroupPinnedStreamingSink` and `serveTlsUnifiedCarrierGroupPinnedStreamingSink` are also additive non-canonical wrappers over the existing H1/H2/upgrade and streaming-sink route cells; they add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts, and offer no HTTP/3 or legacy `Upgrade: h2c`.

  The `TransportLeanin.Pool` dispatched-call context swapped its owner-wake push to
  `tryPushPinnedRaw` because a 0.14-era foreign pinned push did not wake a native-poll-parked
  carrier. LeanIn `v0.17.0` supersedes that rationale: upstream #175, release notes section
  "Executor wake hardening (#175)" (`docs/releases/0.17.0.md`), makes the accepted foreign pinned
  push run the installed carrier wake unconditionally, and `pushPinnedRaw` remains defined as the
  try-form with the outcome discarded. The swap is therefore semantically redundant but
  source-compatible, and the call sites stay unchanged. This note documents superseded rationale
  and claims no behavior change for this repository.

  LeanIn `v0.18.0` adds `LeanIn.Net.BufReader.recvUntil` for delimiter-delimited reads
  (`docs/releases/0.18.0.md`, section "`recvUntil`: delimiter-delimited reads (#184)"),
  `Runtime.connectPinned` for pinned outbound connect (section "Outbound pinned story
  (#179)"), and `Runtime.Pinned.race2` for the pinned two-arm race (section
  "Stop-raced receive and the pinned two-arm race (#180)"). Of the three, `recvUntil` remains
  deliberately unadopted (the head scanning stays pure and theorem-backed); `connectPinned` is
  adopted by the outbound h2 dispatcher (`TransportLeanin/H2/Outbound.lean`), whose contracts
  pin its use, and `race2` was adopted there until the `v0.20.0` note below superseded it.
  This note records the upstream additions.

  LeanIn `v0.20.0` retires `Runtime.Pinned.race2`: the machine-target cutover deletes the
  transitional combinator together with its `tcpClient pinnedrace2` mode and `PRS2` scenario,
  and the replacement selection API is `LeanIn.Runtime.select` over `SelectArm` cell and
  timer arms, pinned by `tests/select-contract.md` and `tests/persistent-read-probe.md`
  (`docs/releases/0.20.0.md`, section "Machine target (M1–M5)", item M5 "migrated-surface
  cutover and `Pinned.race2` retirement"). At the `v0.20.0` pin the outbound h2 dispatcher
  (`TransportLeanin/H2/Outbound.lean`) adopted that replacement: its lane park awaited
  `LeanIn.Runtime.select` over the connection read cell and the mailbox wake cell through the
  connection route's machine-await (`PinnedConn.route`), which delivers the resumed lane step
  on the owner lane and registers the parked await under the connection's owner stop, so a
  stop while parked aborts the await once with the route's closed settlement error and a late
  cell completion runs no lane continuation (composition in `docs/design/12-machine-spec.md`,
  sections "Spawn, select, and timer forms", "Composition: machine-to-machine call as
  semantics", and "The await story: context-independence and delivery"). The `v0.18.0`
  `race2` adoption noted above was therefore superseded. That `Runtime.select` lane park is
  itself superseded at the current `v0.37.0` pin by the `LaneHandoff.Mpsc` owner-wake path
  described above, which removes the read cell, wake cell and `Runtime.select` park. This
  note records the upstream retirement and the dispatcher's historical adoption.

  LeanIn `v0.21.0` carries the awaited-pinned-connection waiter-delivery fix (#217): awaited
  `Io.recv`, `recvOnRegistered`, `send`, `sendAll`, `sendAllWithRefusal`, `shutdown`,
  `closeWaitWithRefusal` and `recvStall` completions on pinned connections route through the
  connection route's `ownerPush` rather than shared inject/spawnLocal, keeping resumed
  continuations on the owner lane across LIFO flush and sibling-carrier delivery
  (`docs/releases/0.21.0.md`, section "Pinned-connection awaited waiters (#217)"). The server
  package's HTTP/2 route now runs one long-lived compiled connection machine per connection
  (handshake and frame/event loop in one machine, launched once through the connection route's
  `route.run` from the single `runPinnedMachine` site in `serveConnection`, with compiled
  event-loop children called recursively and, under both `.inline` and `.mailbox`, the reader
  spawned as a compiled child feeding the connection's event channel through
  `PinnedConn.recvWith?`), and
  awaits each coalesced write batch from that compiled machine through `PinnedConn.sendAsync` (one
  chunk) or `PinnedConn.sendAllAsync` (several chunks) on the owner lane's machine-await, so no
  owner-lane writer child or write channel remains; the per-event route-event awaits and the
  interim CPS retention comment and its flip condition are retired. The compiled-machine/finalizer
  work (#205) is now adopted for response-delivery, per-stream worker, server-shell, Exchange
  watcher and Exchange send shells:
  `pumpBody` and `deliverResponse` run as compiled machines whose blocking-pool awaits go through
  `LeanIn.Async.awaitOp` on the route's shared push; `streamWorker` is a compiled machine
  launched through `spawnShared` with the ordinary join/withdrawal task handle; `serveH1SinglePinnedBuffered`
  schedules a compiled per-connection body whose `handleConnectionBuffered` loop is itself a
  compiled `async def`/`recurse` machine with a per-request `RawCell` exchange slot and raw
  receive/send leaves on worker 0's pinned lane through public
  `Runtime.Spawn.spawnCallerLane` inside `Runtime.serveSingleOwner`, and `mailboxJobWithState`
  offers a compiled job through the
  `Task.Async Unit` mailbox seam; and Exchange `wakeOn` and `startStopWatcher` are compiled
  machine children started through `Task.Async.spawn`, with `spawnSendStep` a compiled machine
  whose top-level `finally do` finalizer closes the exactly-once admission announcement. The
  remaining retained sites name their real remaining prerequisites: under `.mailbox`, H2
  `readerLoopMachine` runs as a compiled pinned-body child spawned from the connection's
  long-lived compiled machine through the connection route's owner-lane machine-await using
  `PinnedConn.recvWith?` with the route's clock and per-call controls, feeding the event channel
  under both `.inline` and `.mailbox` dispatch, and `serveConnection` starts no writer child (`Pinned.spawn` no longer starts any
  writer child at `serveH2CarrierGroupPinnedStreaming`, because the compiled connection machine awaits
  `PinnedConn.sendAsync`/`sendAllAsync` directly); Exchange
  `settleAsData` keeps its item guard because raw IO step throws remain outside compiled
  finalizers and caller-supplied resolver children can throw, so its prerequisite is a compiled
  item-guard/finalizer covering raw step throws or a changed caller-child contract; and
  `spawnSendStep`'s raw `pool.submit` throw remains outside the finalizer guarantee, an
  unreachable path after pool shutdown on the public entries. The `v0.21.0`
  `ConnectedStream.recv?` field is advertised by
  `packages/websocket-leanin`'s `Socket.stream`
  over `Socket.readWith?`, carrying each receive's stop token and relative deadline through
  `ReceiveControls` — outer `none` for a caller stop, `some none` for end of stream,
  `some (some bytes)` for data, and the typed `StreamError.deadline` on expiry — pinned by
  `check/SocketStreamRecvContract.lean`. `PinnedConn.recvWith?` itself (#209) is now adopted at the remaining pinned-conn read sites:
  under both `.mailbox` and `.inline` H2 `readerLoopMachine` via the owner-route machine-await,
  spawned as a compiled child of the connection's long-lived compiled machine (`Pinned.spawn`
  starts no writer child at `serveH2CarrierGroupPinnedStreaming`; the compiled connection machine
  awaits writes through `PinnedConn.sendAsync`/`sendAllAsync`), the
  server pinned route read sites
  (`readHeadPinned`, `PinnedBodyCursor.next`) and
  `UpgradeChannel` (`recv` through `recvWith?`; additive `UpgradeChannel.recvWith?` with the typed
  receive outcome), with the additive route `ReadControls` (`clock?`, `stop?`,
  `readDeadline?`) accepted as `H2Options.readControls` and as the trailing optional parameter on
  `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedDispatchWithReport` and `serveH1CarrierGroupPinnedDispatch`, and Outbound
  `readServerSettings`/`readChild` through the existing caller `Controls` (`clock`, `stop`,
  `readDeadline`, `deadlineAt`); the default empty controls preserve the existing read behavior,
  and `DispatchOptions.stop?` remains route teardown only. The remaining `v0.21.0` additions are
  not adopted in this change and remain follow-up scope: the
  heterogeneous-awaitable select idiom documentation (#211), the listener abort flake fix
  (#207), and the lane-handoff common core with SPSC/MPSC handoffs (#214/#215). `serveH1CarrierGroupPinnedDispatch`
  adopts `Runtime.Drain` as its route-level handler and group teardown episode, composed with
  `Task.Cancel` cooperation for its
  handlers (#197 narrow ownership; #208 teardown ordering and refusal remedy): a stop token stops
  route admission and handlers, not LeanIn's listener, and inline handlers that ignore cancellation
  keep its close waiting; those limits are recorded in the package README. The benchmark drivers adopt the
  plain-executor carrier snapshot (#212): `bench-serving` and `bench-dispatcher` read
  `Executor.carrierSnapshot`/`Executor.carrierSnapshots` per carrier beside the headline rows,
  printing `serve-carrier` and `dispatcher-carrier` rows, and `run-serving-matrix.sh` forwards
  the server's rows beside each measured Lean arm's `matrix` row as `matrix-carrier` rows. The
  rows are diagnostic corroboration of CPU burn versus parked waiting per carrier, with values
  never asserted; they are emitted on plain and metered runs and never metered-only, read after
  route or pass return and before executor stop (the dispatcher includes the discard warmup
  baseline pass 0), and leave the metered `Metrics.carriers` counters untouched. This note
  records the upstream fix and the route's adoption, together with the benchmark drivers' snapshot
  adoption.

  LeanIn `v0.22.1` is the release at commit
  `cc6a4c3987580e1473dd51e3fe70974e92933d1b` (`docs/releases/0.22.1.md`), a patch over
  `v0.22.0` (`1970f969e747ee680efae4af3e7a5a50bb4c753b`, PR #221, `docs/releases/0.22.0.md`)
  that carries the v0.22.0 contents: a backend-neutral lower-layer runtime contract and abstract
  Lean protocol model (#218/#228; an abstract protocol model, with no weak-memory or
  implementation proof claimed), a pure-Lean wake/waiter wrapper pass preserving owner-lane,
  cancellation and typed-outcome semantics (#219), and a pinned-lane foreign batch detach that
  keeps the owner FIFO mutex-free (#125). Compiled machines gain a direct-machine fast path (#220
  evaluation, #227 implementation: ready-first `select` lowering, in-step ready
  channel/mutex/semaphore paths, and immediate single-use `spawn`+`join` collapse to
  `spawnAwait`), while parked/cancellation direct waiter descriptors remain deferred and CPS
  remains reference semantics. The 0.22.0 line adds a compiled item guard that routes raw
  `IO.Error` throws from caller-supplied `Task.Async` computations, awaited-token entries and
  pushed context-route entries once into the machine failure channel and settles spawned child
  handles (#223), the plain machine-awaitable pinned receive `PinnedConn.recvAsync` alongside
  `recvWith?` (#224), machine-awaitable bracket settlement preserving ordinary-completion
  finalizer-failure precedence through an optional failure sink on `Async.finallyWith` (#225),
  and machine-typed callback interface guidance (#226). The fixed-worker 0.22 rerun (#222) fixes
  the intermittent SPSC benchmark hang and pins it by the handoff-hang contract (#229); the
  fixed-worker Node/Tokio comparison (#230) records device, commit, load and limits; software-only
  perfstat and the separate-host echo limits are recorded in #213. The v0.22.1 patch fixes the
  `serveH1SinglePinnedBuffered` handler-entry placement regression (#233) at commit
  `fe816818dc56dfe5d596cd80fee33cbc2aa985d1`: `ConnImpl.joinPush` uses the published non-pinned
  connection route's non-deferred `foreignPush` for capability-less awaited contexts instead of
  `ctx.resumeShared`, so the served body entry stays on the loop owner thread as observed by
  leanin's CMS2 check. No source adoption of #223/#224/#225 at keep-list sites or of the
  LaneHandoff common core (#214/#215) is made in this pin update; those remain follow-up scope,
  and the `v0.22.1` tag with the #229 fix satisfies the LaneHandoff prerequisite.

  LeanIn `v0.23.0` is the release at commit
  `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` (`docs/releases/0.23.0.md`), which adds the
  machine-awaitable pinned send surface and pins the remaining M4 machine-effects scope
  (#185 S0). `PinnedConn.sendAsync (pc : PinnedConn) (data : ByteArray) : Task.EAsync LeanIn.Net.Error Unit` and `PinnedConn.sendAllAsync (pc : PinnedConn) (chunks : Array ByteArray) : Task.EAsync LeanIn.Net.Error Unit` are machine-ops through
  `Machine.awaitOp`/`Task.Async.await` and lower through `(PinnedConn.route c).awaitOp` with no
  compiler or classifier change; the existing `PinnedConn.send`/`sendAll` signatures and
  behavior remain unchanged. Success is `.ok ()` only for a full write in order; an empty
  `ByteArray` or empty chunks array is an explicit `.ok ()` no-op after the owner-lane check,
  without a socket submission or stop registration. The typed `LeanIn.Net.Error` channel covers
  `closed` (owner-stop settlement), `cancelled` (operation-context cancellation), and `io`
  (raw write/loop failure, refused submission, absent/foreign-lane refusal); an explicit
  live-owner `PinnedConn.close` leaves a later send to submit against the closed handle and
  report `.io detail`, and no `deadline` or `busy` is produced. One call is one write submission
  in program order, with no hidden coalescing, reordering, retry or resend; cleanup withdraws
  the Lean write registration once, late completions are inert, and a native accepted write
  cannot be recalled. The #185 S0 scope pins the remaining M4 socket-ownership scope as an
  ownership-and-outcome contract over existing machine-operable socket paths, not a new
  compiler form, public effect verb, resource-lifetime type or awaitability row: compiled
  machines keep the existing machine-direct raw leaves and typed op-route operations, pinned
  operations validate owner lane and executor before socket work, close and shutdown stay
  explicit, short writes preserve the accepted prefix and remaining suffix without hidden
  retry or coalescing, and no socket refinement proof is claimed. The owner-origin commit fast
  path (#232 S2) remains deferred.

  LeanIn `v0.24.0`, `v0.25.0`, `v0.26.0`, `v0.26.1`, `v0.27.0`, `v0.27.1`, `v0.28.0`, `v0.28.1`, `v0.29.0`, `v0.29.1`, `v0.29.2`, `v0.29.3`, `v0.30.0`, `v0.31.0`, `v0.32.0`, `v0.32.1`, `v0.33.0`, `v0.34.0`, `v0.34.1`, `v0.34.2`, `v0.35.0`, `v0.36.0` and `v0.37.0`
  are the releases on the current line; the current pin is `v0.37.0` at commit
  `2e26b6a4ba14334a3b6ccef70828019dda986a52` (tag `v0.37.0`, merge PR #342, merge commit `2e26b6a4ba14334a3b6ccef70828019dda986a52`, release commit `51a50656`).
  `v0.24.0` adds controlled no-loss UDP receive and caches the
  `NETUV_RAW_CHECK` flag at context init. `v0.25.0` adds echo-path allocation/refcount/GC and
  lock/waiter-registration reductions (#243, #244), the public `Task.Async.currentOwnerLane?` and
  `worker?` observations (#249), `Runtime.serveSingleOwner` with
  `Io.CarrierLoop.directOpCounts` (#246), the VM no-scope leaf path and lock-free `VM.runAsync`
  cell with direct `VM.attempt` `.tryE` (#251), and the public
  `Pinned.start`/`startOn`/`startShared`/`startOnShared` entry with opaque `PinnedEntry.await`/
  `awaitShared`/`cancel`/`cancelShared` and the typed `PinnedEntryRefusal`/`PinnedEntrySettlement`/
  `PinnedEntryCancel` vocabularies (#252). `HttpServerLeanin.serveH1SinglePinnedBuffered` adopts
  `Runtime.serveSingleOwner` and schedules its compiled connection body on worker 0's pinned lane
  through `Runtime.Spawn.spawnCallerLane`; the H1 compatibility route keeps its compiled loop and
  uses the VM no-scope path. The adoption contract
  `http-server-leanin-h1-fastpath-adoption-contract` pins the public pinned entry, the
  worker/owner-lane observations and the qualifying `serveH1SinglePinnedBuffered` direct-op counts. No production
  client facade consuming `Pinned.start` is changed by this pin move.

  LeanIn `v0.26.0` adds public `Runtime.servePinned` (P259) for `PinnedConn → Pinned Unit` bodies
  on a caller-owned `CarrierLoop` with `count?`/announce/close-once rollback, non-blocking
  per-connection launch on the accepting worker's owner lane with pinned delivery installed, typed
  `PinnedServeRefusal`/`PinnedServeFailure`, and stop-safe drain; ordinary qualified `serveH1SinglePinnedBuffered`
  direct delivery (#254) and the D254 `serveSingleOwner` inline-body documentation clarification;
  compiled async allocation/refcount reductions (#255, A255); lock/syscall and executor hot-path
  reductions (#256, L256); and native-registration expectation reconciliation (#248, R248).
  Existing `Runtime.serveShared`/`serveSingleOwner`/`Conn.servePinned`/`servePinnedJoin`/group serving
  behavior is unchanged, and no source adoption of `Runtime.servePinned` is made by this pin move.

  LeanIn `v0.26.1` is a patch release carrying #261 slice A: the ticketed raw registry fast-outs
  when the overflow pool is empty and withdrawable raw actions skip the exact-ticket native take
  once their completion is marked settled, with `raw_extra_count` occupancy accounting under
  `raw_lock` and overflow occupancy consistency checked by `raw_occupancy_check` under
  `NETUV_RAW_CHECK=1`. It changes no public API, contract or semantics. The focused
  `http-server-leanin-h2-pinned-raw-op-contract` checks the public `PinnedConn` awaited raw
  operations, per-call controls, cancellation and close races, and the `Runtime.servePinned`
  owner-lane and stop-drain behavior at the patch pin; the existing pinned route and client
  contracts are re-run at the new pin. No production source changes, and neither a response fast
  path nor #261 slice B is included.

  LeanIn `v0.27.0` carries upstream #247, #276, #264, #265, #273, #188 and #275. The release
  line changes no downstream production Lean source at this pin, and no `LeanIn.Http` module
  exists upstream.

  LeanIn `v0.27.1` carries #279, which builds `libleanin_LeanIn.so` as one self-contained shared
  library loading the bundled native archives so downstream commands use a single
  `--load-dynlib=.../libleanin_LeanIn.so` entry; #280 splits the private inject cell into hot and
  cold paths with the public `InjectState` fields and signatures unchanged. The active
  documented and scripted LeanIn runner commands in this repository, its package READMEs and its
  contract headers adopt that one-library loader entry, closing #214 and #216; historical recorded
  commands and rows at earlier pins remain preserved.

  LeanIn `v0.28.0` carries #283 (additive owner-lane `OwnerArmRefusal`, `Submitted`, and
  `SelectArm` `submitted`/`deadline` with `selectOwner`, leaving the existing `select` signature
  unchanged), #284 (additive defaulted `ConnectedStream.finish?`, `PinnedStream.finish?`,
  `FinishError`, and carrier `finish`, while `close` remains full release), and the pure-Lean
  model work #266, #268, #270, #271 and #272. No public API is removed, no downstream production
  Lean source change is needed, and no new HTTP feature (`finish` or `selectOwner`) is adopted by
  this pin move.

  LeanIn `v0.28.1` is a patch release carrying the #217 fixes: #286 marks raw callbacks MT before
  publication in `c/netuv.c` (`lean_mark_mt` registration), and #287 drains raw and direct
  carrier-loop registrations on abort/stop in `LeanIn/Runtime/Io.lean`. The release notes state no
  public API or documented contract-shape change. The full standard gate, affected package
  contracts, and bounded #217 stress and idle-peer EOF verification run green at this pin, with
  the results recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn v0.28.1 pin adoption and
  runtime verification**. No production source change, new HTTP feature, release, or canonical
  reference-instance claim is included.

  LeanIn `v0.29.0` carries #285 (`leanin-core`/`leanin-core-proofs` package split with the
  one-entry `libleanin_LeanIn.so` loader preserved and `LeanIn.Model.RuntimeContract` relocated to
  `LeanInCore.Model.RuntimeContract`, unused downstream), #291 (netuv event-ready return, parked
  wake handshake, owner-loop wheel wake elision, wake-registry unlock, no write-request allocation
  on full/partial `uv_try_write`), #290 (owner-origin commit fast paths, TLS lane provenance and
  fast owner predicates, targeted per-lane wakes, owner raw delivery wake skip), #292 (Pinned
  owner-lane primitives), #293 (chosen-worker placement, rehome and direct raw-slot lanes), #294
  (async/executor primitives), and carried #286/#287; #278 is deferred. All six LeanIn-bearing
  lakefiles, including `bench/lakefile.lean` and `tests/suite/lakefile.lean`, declare LeanIn
  directly at `v0.29.0`, and all six manifests resolve inherited `«leanin-core»` package-relatively
  at `.lake/packages/leanin/leanin-core` with no `«leanin-core-proofs»` entry. No public API is
  removed, no downstream production Lean source adaptation is needed, and no new HTTP feature is
  adopted. The full standard gate, focused contracts, and bounded #217 stress and idle-peer EOF
  verification run green at this pin, with results recorded in `docs/PERFORMANCE.md` under
  **Recorded LeanIn v0.29.0 pin adoption and runtime verification**.

  LeanIn `v0.29.1` is a patch release carrying #295: an owner-lane eager pinned send fast path
  on the existing `PinnedConn.sendOnDeliverRoute`, `sendAllOnDeliverRoute`, `send` and
  `sendAll` APIs, with no public API, signature, typed-outcome or awaitability-row change. On
  full eager owner-lane success, one synchronous owner-thread borrowed `uv_try_write` or
  `uv_try_writev` settles inline with the existing typed outcome and no per-send
  `Std.Mutex`/`Std.Condvar`, `Task.Join`, stop/raw/direct registry, `Leaf.watchCancel`,
  `sub_lock`/wake/`uv_async_send`/wake-all, or payload copy or malloc; a fixed per-connection
  native atomic write-order guard covers write, writev, shutdown, close and rehome ordering.
  Decline, `EAGAIN`, partial-prefix exact remainder (never resent), close, stop and cancel use
  the existing fallback engine unchanged. Empty input is a no-op after the owner-lane refusal; a
  foreign lane is refused before socket work; explicit close reports `.io`, owner stop
  `.closed`, and context cancel `.cancelled`. OWN9/OWN10 contracts and deterministic
  callgrind/paired P295 records are recorded upstream; wall time is inconclusive and no
  throughput claim is made. All six LeanIn-bearing lakefiles, including `bench/lakefile.lean`
  and `tests/suite/lakefile.lean`, declare LeanIn directly at `v0.29.1`, and all six manifests
  resolve inherited `«leanin-core»` package-relatively at `.lake/packages/leanin/leanin-core`
  with no `«leanin-core-proofs»` entry. No public API is removed, no downstream production Lean
  source adaptation is needed, and no new HTTP feature is adopted. The standard full gate,
  focused contracts, upstream OWN9/OWN10, and bounded #217 stress and idle-peer EOF verification
  run green at this pin, with results recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn
  v0.29.1 pin adoption and runtime verification**.

  LeanIn `v0.29.2` is a patch release carrying #297: an internal owner-lane eager pinned
  receive fast path on the existing `PinnedConn.recvOnDeliverRoute`, `recv?`, `recvWithPinned`,
  `recvWith?` and `recvAsync` APIs, with no public API, signature, typed-outcome,
  awaitability-row or semantic change. The eager path uses a new owner-read slot and the
  lock-free atomic `np_ticket_next`, removing per-read `carrierLoops` lookup, raw/direct
  registry registration and withdrawal, per-read Lean ticket lock, and per-loop table/poll
  mutex work from eager receive; the native `sub_lock` park/wake/application handshake remains
  (+2 `uv_mutex_lock` per read). Decline (foreign/closed/busy/stopped), direct-view, timed or
  stalled, and awaited Join receives use the existing general/fallback path unchanged, and the
  `recvAsync` mutex/condvar arbiter is unchanged. OWN8-OWN12 contracts (including the OWN12
  eager-receive callgrind relations) and P297 callgrind records are upstream; callgrind supplies
  deterministic symbol-count evidence only, with no wall-time, throughput, ratio or threshold
  claim. Retained #298 residuals are stop registration/`commitStopItemCore`,
  `Leaf.watchCancel`/context-cancel observer, `Task.Cancel.new`, `ProcessWaits.register`,
  pinned scheduling `pinnedTaken`, mailbox basemutex/pthread costs and the metered executor
  `fireMetered` lock, plus the remaining owner-read fast-path costs (owner-thread TLS
  admission/direct-gate atomics, per-entry atomic spin bit, `np_ticket_next`, native `sub_lock`
  +2 `uv_mutex_lock`/read, foreign withdrawal context-registry lock); there is no
  lossless-cancelable receive promise and no general weak-memory proof. All six LeanIn-bearing
  lakefiles, including `bench/lakefile.lean` and `tests/suite/lakefile.lean`, declare LeanIn
  directly at `v0.29.2`, and all six manifests resolve inherited `«leanin-core»`
  package-relatively at `.lake/packages/leanin/leanin-core` with no `«leanin-core-proofs»`
  entry. Production `PinnedConn.recvWith?` call sites gain the eager path without source
  change when route controls are the default empty controls; WebSocket and transport carrier
  reads through `LeanIn.Net.Tcp.PinnedClient.recv?`/`Tcp.recv?` are outside the five surfaces
  and unchanged. No public API is removed, no downstream production Lean source adaptation is
  needed, and no new HTTP feature is adopted. The standard full gate, focused contracts,
  upstream OWN8-OWN12, and bounded #217 stress and idle-peer EOF verification run green at
  this pin, with results recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn v0.29.2 pin
  adoption and runtime verification**.

  LeanIn `v0.29.3` is a patch release carrying #300: a no-controls owner-lane eager
  receive/settlement fast path on the direct `PinnedConn.recvOnDeliverRoute`, `recv?`,
  `recvWithPinned`, `recvWith?` and `recvAsync` APIs and the narrow internal compiled carried
  pinned-body `route.awaitOp` receive shape for `recvWith?`/`recvAsync`. Already-buffered bytes
  or observed EOF settle inline on the owner lane through the new internal
  `np_ctx_owner_read_buffered` export (`OwnerBufferedRead`/`OwnerBufferedReadPlan`/
  `ownerBufferedRead` bridge), removing per-request `OwnerStop` registration/commit,
  `Leaf.watchCancel`, `Task.Cancel.new`, `ProcessWaits.register` and pinned scheduling
  `pinnedTaken` on that common no-controls shape; no public API, signature, awaitability-row,
  typed-outcome, stop, fresh-token or fallback-semantics change. A decline, controls-present
  (deadline or stop), parked or empty buffer, first EOF before EOF observation,
  closed/cancelled/error gate, or aliased/stored/ascribed/different-`PinnedConn` operand keeps
  the existing typed fallback (`fastControlledRecv`/general controlled receive or
  `(PinnedConn.route c).awaitOp`). Retained residuals remain mailbox/`Task.Join`/`Drain`,
  native `sub_lock` (+2 `uv_mutex_lock`/read), owner-thread TLS admission/direct-gate atomics,
  per-entry atomic spin bit, `np_ticket_next`, foreign withdrawal context-registry lock,
  generic `Pinned.placeOn`/`route.run` wrapper floors, and the metered executor `fireMetered`
  lock; there is no lossless-cancelable receive promise and no general weak-memory proof.
  OWN8-OWN14 contracts, including OWN13/OWN14 eager zero-delta and callgrind relations, and
  P300 callgrind records are upstream; callgrind supplies deterministic symbol-count evidence
  only, with no wall-time, throughput, ratio or threshold claim. All six LeanIn-bearing
  lakefiles, including `bench/lakefile.lean` and `tests/suite/lakefile.lean`, declare LeanIn
  directly at `v0.29.3`, and all six manifests resolve inherited `«leanin-core»`
  package-relatively at `.lake/packages/leanin/leanin-core` with no `«leanin-core-proofs»`
  entry. Production carried `PinnedConn.recvWith?` call sites gain the eager path without
  source change when route controls are the default empty controls; WebSocket and transport
  carrier reads through `LeanIn.Net.Tcp.PinnedClient.recv?`/`Tcp.recv?` are outside the five
  surfaces and unchanged. No public API is removed, no downstream production Lean source
  adaptation is needed, and no new HTTP feature is adopted. The standard full gate, focused
  contracts, upstream OWN8-OWN14, and bounded #217 stress and idle-peer EOF verification run
  green at this pin, with results recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn
  v0.29.3 pin adoption and runtime verification**.

  LeanIn `v0.30.0` is the current release on the line carrying #303, #304, #305 and #298,
  plus carried v0.29.3 #300. #303 adds owner-lane non-blocking readiness and select:
  `PinnedConn.readEvent` (`Task.EAsync LeanIn.Net.Error PinnedConnEvent` with `.readable bytes`/`.peerClose`/`.peerReset`), sticky `PinnedConn.state`/`PinnedConnState` (`closed`,
  `writeShutdown`, `peerClosed`, `peerReset`), and successful `PinnedConn.shutdown` recording
  the sticky `PinnedConnState.writeShutdown` field. #304 adds public Pinned owner-lane client
  streaming: `Pinned.liftIO`, `Pinned.awaitTask` (the verified public name; no
  `Pending.awaitTask` exists), `PinnedClient.openSession`, and
  `PinnedBodySource`/`ClientSession`/`StreamHandle` with one active stream per session and
  one-chunk pump/backpressure. #305 adds per-carrier client actor/session ownership and
  chosen-worker stream jobs through `WorkerBinding`, `OwnerSession` and `StreamJobOwner`,
  reusing the existing typed placement refusal constructors. #298 adds the bounded native
  `LeanIn.Runtime.StreamJob` queue over `c/stream_job.c` (fixed positive capacity of
  accepted-but-unsettled items, borrowed/owned push, FIFO batches, settle-released
  backpressure, strict owner-route single-waiter wakes, idempotent close/cancel/destroy).
  Limits and residuals: no wall-time, throughput, ratio, latency or timing threshold claim,
  and no C/weak-memory/linearizability/zero-copy/async-borrowed-write proof claim; accepted
  concurrent native operations are non-recallable; the `StreamMailbox` per-job
  ticket/waiter-list path and its targeted-wake residual remain the unchanged explicit
  fallback on #298; the client runtime remeasurement of #302, paired profile/timing rows,
  per-request counts and exact asks are recorded in
  `packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`; #302 remains next-minor
  work with those exact asks; generic pollable
  fd/IoSource #308 and FUSE primitives remain separate future/0.31.0 work (FUSE
  adapter-side); #311 BlockingPool cooperative cancellation remains a later general
  candidate; #309/#310/#312/#313 closed with no separate LeanIn work requested; carried
  v0.29.3 #300 eager receive/settlement and its documented fallback and retained costs are
  unchanged, and v0.30.0 adds no claim superseding those limits. All six LeanIn-bearing
  lakefiles, including `bench/lakefile.lean` and `tests/suite/lakefile.lean`, declare LeanIn
  directly at `v0.30.0`, and all six manifests resolve inherited `«leanin-core»`
  package-relatively at `.lake/packages/leanin/leanin-core` with no `«leanin-core-proofs»`
  entry. The client runtime adopts `Pinned.liftIO` (internal `pinnedLift` in
  `Client/Runtime.lean`) for short owner-lane state operations and `PinnedConn.recvWithPinned`
  for HTTP/2 connection reads, alongside per-call owner-check/pool-resolution caching and
  reusable H1/H2 stop tasks; the paired rows, counts and remaining LeanIn #302 asks are
  recorded in `packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`; no new HTTP
  route or feature is adopted. The standard full gate,
  focused contracts, upstream v0.30.0 readiness/streaming/queue/ownership contracts, and
  bounded #217 stress and idle-peer EOF verification are recorded in `docs/PERFORMANCE.md`
  under **Recorded LeanIn v0.30.0 pin adoption and runtime verification**; upstream CW7 fails
  on the pristine `v0.30.0` tag README bullet placement and `http-pumptrace-contract` carries
  two pre-existing base failures, both recorded in that section.

  LeanIn `v0.34.0` carries `v0.31.0` through `v0.34.0`: `v0.31.0`
  carries #308 generic pollable fd/`IoSource` and #315 `Pinned.finally` cleanup under
  owner-executor stop; `v0.32.0` carries #316 teardown-safe owner-lane delivery and opt-in
  `Submitted.cancel`/`drain`/`cancelAndDrain`, #317 `PinnedConnReadiness`/`observeReadiness`/
  `readinessAsync` with connection-private lookahead drained in order by every receive surface,
  #298 bounded owner-wake fast path for `StreamJob`/`Mpsc`, and #302 bounded client and internal
  fast paths with removal of `PinnedClient.requireOwner`; `v0.32.1` carries #319 `FastRecvState`
  allocation trim; `v0.33.0` carries #311 cooperative `BlockingToken` cancellation for
  `BlockingPool` plus #319/#322 design notes; and `v0.34.0` carries #322 the caller-owned
  `BlockingPool` filesystem File bridge (`LeanIn.FS`) and #323 path-based
  `LeanIn.FS.Namespace`, with `libfile_core.a` folded into `libleanin_LeanIn.so` (`file_core`
  added to `productionNativeLibs`, `coreNativeLibs` and `coreLeanObjectPaths` upstream and to
  five upstream whole-archive loader fixtures). The streaming-response-sink driver teardown in
  `packages/http-server-leanin/HttpServerLeanin/Server.lean` adopts `LeanIn.Runtime.Pinned.finally`
  and removes the former try/catch inline `PinnedConn.awaitLeaf` workaround; synchronous teardown
  bookkeeping keeps the private `pinnedCallback` (`PinnedConn.awaitLeaf`) because
  `Pinned.liftIO`/`PinnedConn.liftIO` refuse when `env.routeLive` is false, and all unrelated
  mailbox and `PinnedConn.awaitLeaf` uses are preserved. Follow-up `#233` additionally adopts the
  #316 `Submitted.start`/`SelectArm.submitted`/`Submitted.cancelAndDrain` submission primitives
  for the streaming driver's retained read wait (`PinnedConn.recvAsync`) and job wait
  (`StreamJob.awaitOwner`), keeping the response-body producer a `Pinned.spawn` child and
  cancelling/draining through `PinnedConn.awaitLeaf` and the bound owner-lane context while
  preserving `pinnedClosedMessage`, the synchronous `pinnedCallback` bookkeeping and the
  sink/job/producer/`WakeRegistration` cleanup; `#234` remains follow-up. Limits and residuals:
  `StreamMailbox` list bookkeeping remains deferred under #298; broader client runtime #302 asks
  and the `Pinned` representation cleanup remain deferred; #319 makes no strict lock-free
  sequential-receive claim; #311 is cooperative only with no forced syscall preemption;
  #322/#323 cover POSIX regular files and directories only, with no `io_uring`, no FIFO/buffered
  sequential wrapper, no `openat` or fd-relative handles, and cancellation cannot recall an
  admitted syscall; no timing, ratio, throughput or weak-memory claim is made. `PinnedClient.requireOwner`
  is removed with zero downstream call sites; the only `requireOwner` mention in the repository is
  the unrelated `PinnedConnRoute.requireOwner` route capability in `docs/PERFORMANCE.md`. No
  downstream production Lean source adaptation is needed beyond the streaming-driver `#316`
  adoption above, and no new HTTP route or feature is adopted. All seven LeanIn-bearing
  lakefiles, including `bench/lakefile.lean`,
  `tests/suite/lakefile.lean` and `tests/proxy/lakefile.lean`, declare LeanIn directly at
  `v0.34.0`, and all seven manifests resolve inherited `«leanin-core»` package-relatively at
  `.lake/packages/leanin/leanin-core` with no `«leanin-core-proofs»` entry; `sc_tls` is at
  `v0.9.0`. The pin, upstream audit, stop-drain SC7 red/green evidence, focused contract results
  and verification commands for this pin are recorded in `docs/PERFORMANCE.md` under
  **Recorded LeanIn v0.34.0 pin adoption and runtime verification**.

  LeanIn `v0.34.1` was the release pin at commit
  `8fd028ee28d00368e40c2fcfad1c31258f4ef099` (tag `v0.34.1`, merge commit
  `8fd028ee28d00368e40c2fcfad1c31258f4ef099`, release commit `0f8324dc97`), carrying upstream #325,
  which places `LeanIn.Runtime.Pinned.spawn`'s child first step on the owner pinned lane with no
  public API or awaitability change. The v0.34.1 adoption verified all seven LeanIn-bearing
  lakefiles and manifests then present, and the `packages/transport-quic` pin bump brings the set
  to all eight LeanIn-bearing lakefiles declaring LeanIn directly at `v0.34.1` and all eight
  manifests recording LeanIn rev `8fd028ee28d00368e40c2fcfad1c31258f4ef099` and inputRev
  `v0.34.1` with the inherited `«leanin-core»` entry at
  `.lake/packages/leanin/leanin-core` and no `«leanin-core-proofs»` entry; `sc_tls` is unchanged
  at `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`). The three
  local `spawnStarted` helpers and their doc comments in
  `packages/http-server-leanin/HttpServerLeanin/WebSocket.lean`, `Server.lean` and `H2.lean` are
  removed, and all eight uses (six in `WebSocket.lean`, one in `Server.lean` and one in `H2.lean`)
  call plain `LeanIn.Runtime.Pinned.spawn`; no public route or API changes. The materialized LeanIn
  checkouts in all seven workspaces verified at adoption read back `8fd028ee28d00368e40c2fcfad1c31258f4ef099`;
  `packages/http-server-leanin` `lake build` ran 442 jobs and exited 0 and root `lake build` ran 55
  jobs and exited 0. The pin, #325 adoption, workaround removal and observed shape/build results
  are recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn v0.34.1 pin adoption and runtime
  verification**.

  LeanIn `v0.34.2` was the previous release pin at commit
  `10af664b9d93b25d63bb23b7f5d16472c01a5964` (tag `v0.34.2`, merge PR #333, merge commit
  `10af664b9d93b25d63bb23b7f5d16472c01a5964`, release commit `5c30ac0d`), carrying upstream #332,
  the IoSource cross-carrier wake patch, with no public API or awaitability change. All eight
  LeanIn-bearing lakefiles declare LeanIn directly at `v0.34.2`, and all eight manifests record
  LeanIn rev `10af664b9d93b25d63bb23b7f5d16472c01a5964` and inputRev `v0.34.2` with the inherited
  `«leanin-core»` entry at `.lake/packages/leanin/leanin-core` and no `«leanin-core-proofs»`
  entry; `sc_tls` is unchanged at `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`). The
  materialized LeanIn checkouts in all eight workspaces read back
  `10af664b9d93b25d63bb23b7f5d16472c01a5964`; the pin, upstream #332 audit, shape contract
  `bench/contracts/leanin-0342-shape.sh`, observed builds and verification results are recorded
  under **Recorded LeanIn v0.34.2 pin adoption and runtime verification** in `docs/PERFORMANCE.md`.

  LeanIn `v0.35.0` was the previous release pin at commit
  `919801f4aae2acb81992d727fce05d5dc84fe33e` (tag `v0.35.0`, merge PR #330, merge commit
  `919801f4aae2acb81992d727fce05d5dc84fe33e`, release commit `9bdd5a98`). It carries upstream
  #327/#328 `Task.Local` propagation and typed `TraceContext` with opt-in `HandlerWithLocal`/
  `Service.newWithLocal`, #329 opt-in metered task-lifecycle counters, the bounded #319 native
  owner-close wait-slot Stage 0 and partial stop-registration slice, and carried #332 (IoSource
  cross-carrier wake), with additive public API and the awaitability table byte-identical to
  0.34.x. All eight LeanIn-bearing lakefiles declare LeanIn directly at `v0.35.0`, and all eight
  manifests record LeanIn rev `919801f4aae2acb81992d727fce05d5dc84fe33e` and inputRev `v0.35.0`
  with the inherited `«leanin-core»` entry at `.lake/packages/leanin/leanin-core` and no
  `«leanin-core-proofs»` entry; `sc_tls` is unchanged at `v0.9.0`
  (`d6496a88f9a08288b9fb418a40144095175deb86`). The generated internal runner signature carries
  a hidden `Task.Local` after the connection; the two hand-written `runWithAbort` call sites in
  `TransportLeanin.H2.Outbound` and `HttpServerLeanin.H2` pass `ctx.«local»` through their
  `runPinnedMachine` wrappers. The shape contract `bench/contracts/leanin-0350-shape.sh`
  (8 passed, 0 failed), observed builds and verification results are recorded under **Recorded
  LeanIn v0.35.0 pin adoption and runtime verification** in `docs/PERFORMANCE.md`.

  LeanIn `v0.36.0` was the previous release pin at commit
  `02b5feb520ee03e2a33eef7cb38591c84be6e70a` (tag `v0.36.0`, merge PR #336, merge commit
  `02b5feb520ee03e2a33eef7cb38591c84be6e70a`, release commit `20c5bc23`). It carries upstream
  #334 additive public `Pinned.local : Pinned Task.Local` and `Pinned.withLocal` with lexical
  restore, seeding at every Pinned entry, propagation through Pinned ops/derived contexts and
  compiled/hand-written `Task.EAsync` wrappers seeing `ctx.«local»`, and per-request keep-alive
  installation via `withLocal`; existing Pinned signatures and awaitability unchanged. All eight
  LeanIn-bearing lakefiles declare LeanIn directly at `v0.36.0`, and all eight manifests record
  LeanIn rev `02b5feb520ee03e2a33eef7cb38591c84be6e70a` and inputRev `v0.36.0` with the inherited
  `«leanin-core»` entry at `.lake/packages/leanin/leanin-core` and no `«leanin-core-proofs»`
  entry; `sc_tls` is unchanged at `v0.9.0` (`d6496a88f9a08288b9fb418a40144095175deb86`). The shape
  contract `bench/contracts/leanin-0360-shape.sh`, observed builds and verification results are
  recorded under **Recorded LeanIn v0.36.0 pin adoption and runtime verification** in
  `docs/PERFORMANCE.md`.

  LeanIn `v0.37.0` is the current release pin at commit
  `2e26b6a4ba14334a3b6ccef70828019dda986a52` (tag `v0.37.0`, merge PR #342, merge commit
  `2e26b6a4ba14334a3b6ccef70828019dda986a52`, release commit `51a50656`). It carries upstream
  #337 fail-closed Unix peer credentials and #338 listener-generic long-lived pinned serve and
  the Unix connection abstraction, with additive public API and no production Lean source
  adaptation. All ten LeanIn-bearing lakefiles declare LeanIn directly at `v0.37.0`, and all ten
  manifests record LeanIn rev `2e26b6a4ba14334a3b6ccef70828019dda986a52` and inputRev `v0.37.0`
  with the inherited `«leanin-core»` entry at `.lake/packages/leanin/leanin-core` and no
  `«leanin-core-proofs»` entry; `sc_tls` is unchanged at `v0.9.0`
  (`d6496a88f9a08288b9fb418a40144095175deb86`). The shape contract
  `bench/contracts/leanin-0370-shape.sh`, observed builds and verification results are recorded
  under **Recorded LeanIn v0.37.0 pin adoption and runtime verification** in
  `docs/PERFORMANCE.md`.

### LeanIn 0.10 follow-ups

- #74: a write or close after its loop has been released now reports `.closed`; the fix landed in
  `v0.9.2`, so the current pins carry it.
- #75: an owner-affine outbound TCP client, so a handler's outbound connection can be bound to the
  serving loop instead of opened on another.
- #90: a deterministic clock seam for connect and accept, which the loopback server checks would
  use instead of the live clock.

### LeanIn v0.22.1 compiled item guard adoption in Exchange

The `Exchange.settleAsData` retention clause above and the note that #223 adoption at keep-list
sites remains follow-up scope are superseded for this site: `settleAsData` now runs each
connect-race child program through the compiled item guard shipped in LeanIn v0.22.0
(`LeanIn.Async.awaitOp`, #223) on the v0.22.1 pin, awaiting the caller-supplied `Task.Async`
program in a compiled `async def` participant.
The participant keeps the spawned child's `Task.Ctx` cancellation token and ambient/identity
fields, routes pushed items through the guard's wrapped `resume`/`routeAt`/`resumeShared` routes
over the shared push with `ownerWake` at the guard's `none`, and delivers a raw `IO.Error` throw
once into the machine failure channel so the spawned child handle settles with `.error` before the
race select returns. The hand-written item guard and its flip-condition note are retired.

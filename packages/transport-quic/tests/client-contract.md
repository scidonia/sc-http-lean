# `TransportQuic` client behavior contract (H3T1, H3R1, H3S1–H3S5)

Scenario headings are the pinned behavior-contract register; the executable scenarios live in
`check/TransportQuicCheck/Contracts/`.

### H3T1 — loopback connect with ALPN `h3`, certificates, mTLS, and typed config/ALPN refusals

- **Actor:** a client caller using `TransportQuic.Client.start`/`connect`.
- **Boundary:** public `TransportQuic.Client`, `ClientConfig`, `TlsConfig`, `Limits`,
  `RequestOptions`, `Error`, `Observation`, `TlsConfig.validate`/`Limits.validate`/
  `ClientConfig.validate`, and `ClientConfig.driverEngineConfig`/`toDriverConfig` over
  `QuicDriver.Client.startWithOptions` and the check-owned HTTP/3 server peer.
- **Outcome:** pre-endpoint configuration refusals return typed
  `Error.invalidConfiguration`/`Error.alpnRefused` before any endpoint or driver session starts
  (no driver `Client.start` call): blank or whitespace-only host; host containing a control
  octet; missing CA file; empty CA file; client certificate without key; key without certificate;
  empty client key file; invalid ALPN entry (empty string or comma-bearing), ALPN offer empty, or
  ALPN offer omitting `h3`; zero `maxBufferedResponseBytes`, `maxFrameSize`, `sendBufferBytes`,
  `maxPendingRequests`, or `maxPendingOpens`; QPACK capacity or blocked-streams count over the
  protocol limit; `maxFieldSectionSize` over the variable-length integer range; and transport
  parameters over that range. `TlsConfig.alpnProtocols` defaults to `#["h3"]`, an offer omitting
  `h3` (for example `#["h2"]`) is refused locally as `Error.alpnRefused` before endpoint
  creation, and `ClientConfig.driverEngineConfig.alpnProtocols` carries the validated offer.
  **Honest upstream limit:** upstream `QuicDriver` intentionally leaves a client with
  mismatched ALPN handshaking forever (its DRV8 contract); H3T1 tests the local ALPN offer
  refusal and does not drive a wire-mismatched peer to a hang, and no `leanin-quic` edit is made.
  A real loopback QUIC/TLS 1.3 connection establishes with offered ALPN `h3` against the peer
  selecting `h3` with generated-CA credentials; `Client.start` succeeds on the owner lane,
  `Client.observation` reports driver status `.established`, `handshakeComplete = true`,
  `started = true`, `closed = false`, `activeRequests = 0`, and `bufferedResponseBytes = 0`,
  and shutdown is clean. A client configured with a generated client certificate/key completes
  mutual TLS against the check peer, whose server role requires and verifies the client identity
  against the generated CA; missing or incomplete client identity pairs are refused before
  endpoint. This contract does not pin a typed refusal for a client that omits its certificate:
  the client can observe handshake establishment before the peer's certificate-required
  rejection arrives. An untrusted CA returns typed `Error.certificateRefused`; a hostname mismatch
  (`wrong.example` against the `localhost` certificate) returns typed
  `Error.certificateRefused`; neither establishes a client and peer shutdown cleans up.
  `Error.ofCloseCode`/`Error.ofTlsError`/`Error.ofDriver` classify ALPN alerts `0x78`/`0x178` as
  `.alpnRefused`, certificate alert ranges as `.certificateRefused`, other TLS refusals as
  `.handshakeFailed`, and HTTP/3/QPACK codes as `.protocolError`, with paired controls.

### H3R1 — basic request/response with whole, incremental, and `Http.Request` mapping

- **Actor:** a client caller opening requests via `TransportQuic.Client.openRequest` /
  `openHttpRequest`.
- **Boundary:** public `Client.openRequest`/`openHttpRequest`, `RequestHandle.{next?,sendBody, finishBody}`, `Request`, `RequestField`, `RequestOptions`, `ResponseHead`, `ResponseEvent`,
  `Error`, and `TransportQuic.Request.ofHttp`/`toH3` over the check-owned loopback HTTP/3 peer.
- **Outcome:** a bodyless GET (`GET https://localhost/hello`, regular header `x-req: one`) sends
  HEADERS on a client bidirectional stream; the peer observes the exact fields `:method GET`,
  `:scheme https`, `:authority localhost`, `:path /hello`, regular header `x-req: one`, and an
  empty body; response events arrive in order `.head` with status 200 and headers
  `content-type: text/plain` and `x-peer: yes`, nonempty DATA chunks `"hello "` then `"h3"` in
  wire order, trailers `[x-trailer: done]`, and one `.completed`; the head event precedes body
  pieces, trailers precede `.completed`, `.completed` is delivered once, a following `next?`
  returns `none`, and the peer observation has no error. A whole-body POST (`POST /echo`, body
  `payload-body`) sends HEADERS and DATA; the peer observes POST and the exact body and the
  response completes. An incremental request body (`PUT /stream`, `incrementalBody = true`) sends
  HEADERS from `openRequest`, DATA from `sendBody "part-one" false`, `sendBody "part-two" false`,
  and an empty final DATA from `finishBody`; the peer observes PUT and concatenated body
  `part-onepart-two` and the response completes. A repository `Http.Request` (`POST /via-http`,
  header `x-from: http`, body `via-http`) converts through `Request.ofHttp`; the peer observes
  POST, `/via-http`, header `x-from: http`, and body `via-http`. Local refusals occur before any
  request stream is opened: a request carrying `bodySource` and the conflicting
  both-body-and-source form return typed `Error.unsupportedRequest`; an invalid request field
  (for example uppercase `X-Uppercase`) returns typed `Error.requestRefused`; local refusals
  leave the peer's observed request streams unchanged with no peer error. Each handled request's
  `streamId` is a client-initiated bidirectional stream (`streamId % 4 == 0`) matching the peer's
  observed request stream, the response head arrives before body pieces, nonempty DATA chunks
  arrive in wire order, trailers precede `.completed`, and `.completed` is delivered once and
  last. `Client.observation` reports no active requests or buffered response bytes and not
  closed after completion, and `Client.shutdown`/peer shutdown completes cleanly.

### H3S1 — concurrent streams and dynamic QPACK blocked response

- **Actor:** a client application opening two concurrent requests and a server peer using a
  dynamic QPACK encoder stream and named release gates.
- **Boundary:** public `TransportQuic.Client.start`, `Client.openRequest`, `RequestHandle.next?`,
  `Client.observation`, `Client.shutdown`, `Error`, `ResponseEvent`, over the check-owned
  `PeerExt` loopback HTTP/3 peer (`PeerExtScript` dynamic capacity/inserts/headers,
  `sendHeadBeforeInserts`, `insertGate`, `afterHeadSignal`, `responseGate`, `bodyChunkGates`,
  `chunkSignals`, `PeerExtObservation`).
- **Outcome:** on one connection the client opens two concurrent request handles with distinct
  client-bidirectional stream ids `0` and `4`, and the peer observes both request streams. The
  dynamic response (`/dynamic`) sends its blocked HEADERS before the server encoder-stream
  inserts (`dynamicCapacity 220`, inserts `x-dyn: alpha` and `x-dyn2: beta`, response field
  section indexed on both, `sendHeadBeforeInserts`, `insertGate "dyn-insert"`, signal
  `dyn-head-sent`), and the peer wire log records `head-sent:<stream>` before
  `insert-sent:<stream>:x-dyn` with no dynamic insert sent when the blocked head arrives. While
  the dynamic inserts stay gated, the plain sibling response (`/plain`, gate `plain-start`,
  status 201, header `x-plain: yes`, body `plain-body`, trailer `x-end: plain`) completes its
  ordered events `.head`, `.data`, `.trailers`, `.completed` and the dynamic response remains
  pending and uncompleted. Releasing `dyn-insert` resolves the blocked response to `.head` status
  200 with headers `x-static: one`, `x-dyn: alpha`, `x-dyn2: beta`, `.data dynamic-`, `.data body`, `.trailers [x-end: dynamic]`, `.completed`; a following `next?` returns `none`; the
  client sends a Section Acknowledgment for the dynamic stream on its decoder stream; both peer
  responses complete and the peer records no error. No wall-clock sleeps are used; the peer is
  reached only on loopback.

### H3S2 — per-stream cancellation, deadline, reset, and STOP_SENDING

- **Actor:** a client application cancelling or timing out one request while a sibling is
  active, and a peer sending `RESET_STREAM`/`STOP_SENDING`.
- **Boundary:** public `Client.openRequest`, `RequestHandle.{next?,sendBody,cancel}`,
  `RequestOptions.deadline`, `Client.observation`, `Error`, over the check-owned `PeerExt` peer
  (`resetRequestStream`, `stopSendingRequestStream`, `serverResets`/`serverStops`/`resets`
  observations, gates).
- **Outcome:** cancel: an incremental POST `/cancel` with a partial body is cancelled while a
  gated sibling `/sibling` is active; `RequestHandle.cancel` succeeds, the cancelled handle's
  `next?` raises typed `Error.streamCancelled`, the peer observes `RESET_STREAM` code `0x10c`
  (`H3_REQUEST_CANCELLED`) on that stream, the sibling completes its `.head x-sib: yes` / `.data sibling-ok` / `.completed` events, a new `/after-cancel` request completes on the same
  connection, the peer error is none, and shutdown cleans up. Explicit deadline: a POST
  `/deadline` with `RequestOptions.deadline := some (now + 50_000_000)` is driven by
  `HarnessClock` (no wall clock); its handle's `next?` raises typed `Error.deadline`, the peer
  observes reset `0x10c`, the gated sibling completes, a later `/after-deadline` request
  completes on the same connection, and the peer error is none. Peer terminals: peer
  `RESET_STREAM` `0x105` maps the handle's `next?` to typed `Error.streamReset 0x105`, peer
  `STOP_SENDING` `0x10c` maps to typed `Error.stopSending 0x10c`, the connection remains usable
  for `/after-peer-term`, the peer records its own reset/STOP_SENDING, and the peer error is
  none. **Narrowing:** no assertion requires the peer to observe client-sent `STOP_SENDING` on
  cancel or deadline, because peer `STOP_SENDING` is not independently observable alongside
  `RESET_STREAM` through the public `StreamHandle` surface unless the peer attempts a send; H3S2
  asserts the peer-observed
  `RESET_STREAM` `0x10c` on cancel and deadline and separately asserts the typed client
  `Error.stopSending` when the peer sends `STOP_SENDING`, with no staged cut and no weakened
  reset or typed-terminal assertion.

### H3S3 — flow control and bounded backpressure

- **Actor:** a slow response consumer pausing one request while a sibling proceeds, and an
  uploader sending incremental body chunks under constrained QUIC credit.
- **Boundary:** public `Client.openRequest`, `RequestHandle.{next?,sendBody,finishBody}`,
  `Client.observation` (`bufferedResponseBytes`, `activeRequests`), `Limits`
  (`maxBufferedResponseBytes`, `maxFrameSize`, `maxData`, `maxStreamData`, `sendBufferBytes`),
  `Error.bodyTooLarge`, over the check-owned `PeerExt` peer (`serverSendBufferBytes`, per-chunk
  gates/signals, `responseChunksStarted`/`responseChunksSent`/`responseBytesSent`,
  `maxData`/stream-credit configuration, request body observation).
- **Outcome:** paused response: with client `maxBufferedResponseBytes = 1024`,
  `maxFrameSize = 512`, `maxData = 8192`, `maxStreamData = 4096`, `sendBufferBytes = 1024` and
  peer `serverSendBufferBytes = 1024`, the large response (32×512-byte chunks, gate at chunk 5)
  delivers its head before the consumer pauses; after the peer sends the first four chunks and
  holds, a sibling `/large-sibling` completes while the large consumer is paused;
  `Client.observation.bufferedResponseBytes ≤ 1024`; the large response does not complete.
  Releasing `large-continue` shows the peer starts a chunk it has not yet sent (send blocked on
  QUIC flow control/send-buffer capacity), the peer sent a bounded prefix `< 32 * 512` bytes, a
  probe `/large-probe` completes while the large send stays blocked, client buffered bytes
  remain `≤ 1024`, and the peer records no error. Constrained upload: with peer `maxData` and
  initial stream credit `1024` and client `sendBufferBytes = 4096`, `maxFrameSize = 256`, an
  incremental POST `/upload` sends 16×256 = 4096 bytes via `sendBody` with bounded retry on
  `Error.bodyTooLarge` and peer request-progress awaits; each retry is bounded (no infinite
  loop); a single 8192-byte `sendBody` is refused typed `Error.bodyTooLarge 4096`; `finishBody`
  completes the stream; the response `.head x-upload: ok` / `.data uploaded` / `.completed`
  arrives; the peer observes the exact 4096-byte body and records no error. No wall-clock sleeps
  or elapsed-time assertions are used; the peer is reached only on loopback.

### H3S4 — GOAWAY, close/drain, idle timeout, and connection errors

- **Actor:** a client application and peer exercising GOAWAY scoping, graceful close/drain, idle
  timeout, and mid-stream connection close.
- **Boundary:** public `Client.openRequest`, `RequestHandle.next?`, `Client.close`,
  `Client.drain`, `Client.observation` (`closed`), `Error.goAway`, `Error.closed`,
  `Error.idleTimeout`, `Error.connectionClosed`, over the check-owned `PeerExt` peer
  (`sendGoAway`, `closeConnectionApplication`, `idleTimeoutMs`, gates, `goAwaySent`,
  `connectionClosed`, `closeCode`, `closeSource`).
- **Outcome:** GOAWAY: two active requests `/low` (gated release) and `/high` (never released);
  the peer sends GOAWAY with last stream id `0`; the high handle's `next?` raises typed
  `Error.goAway 0`, the low handle completes `.head` / `.data low-ok` / `.completed`, the peer
  records `goAwaySent = some 0` and the low completion, and the peer error is none. Close/drain:
  with one active held request, `Client.close` is idempotent (two calls succeed), the peer
  observes connection close with code `0x100` (`H3_NO_ERROR`) and source `peer`; `HarnessClock`
  drains the close timer; `Client.drain` is idempotent (two calls succeed);
  `Client.observation.closed = true`; the active handle's `next?` raises typed `Error.closed`; a
  new `openRequest` after close raises typed `Error.closed`; the peer records connection closed
  with code `0x100`, then shuts down. Idle timeout: peer `idleTimeoutMs = 1000` with an active
  held request; `HarnessClock` advances to `now + 2s` until `Client.observation.closed`, the
  active handle's `next?` raises typed `Error.idleTimeout`, observation is closed, and peer/client
  are cleaned up. Mid-stream connection close: with an active held request, the peer closes the
  connection with application code `0x42` and reason `peer-close`; the active handle's `next?`
  raises typed `Error.connectionClosed 0x42`; observation is closed, the clock is driven, the
  peer records connection closed, and cleanup completes. **Honest limits:** there is no abrupt
  transport-loss injection in these loopback scenarios; the mid-stream connection-close scenario
  uses a peer application `CONNECTION_CLOSE` (`0x42`), so client transport-loss classification is
  not separately pinned here; and a local submit after GOAWAY maps to typed
  `Error.requestRefused` (production behavior; H3S4 exercises GOAWAY accounting on already-open
  high/low handles rather than a post-GOAWAY new request). No wall-clock sleeps or elapsed-time
  assertions are used; the peer is reached only on loopback.

### H3S5 — congestion-refusal retry on unpaced incremental upload with fatal-refusal controls

- **Actor:** a caller using the public `TransportQuic.Client` / `RequestHandle` API against the
  check-owned loopback HTTP/3 peer (`PeerExt` over `QuicDriver.Server`), with runtime-generated
  OpenSSL CA and server credentials and a `LeanIn.Runtime.HarnessClock`.
- **Boundary:** public `TransportQuic.Client.start`, `Client.openRequest`,
  `RequestHandle.sendBody` / `finishBody` / `next?`, `Client.observation`, typed
  `TransportQuic.Error`, and the peer's decoded request observation and stream controls
  (`PeerExt.stopSendingRequestStream`, request progress); process exit status and the group's
  `PASS` / `FAIL` output. No private adapter state is read, no socket leaves loopback, and no
  wall-clock sleep or elapsed-time assertion is used.
- **Outcome:** with peer receive windows of 65536 octets and client `sendBufferBytes = 4096`,
  `maxFrameSize = 1024`, an incremental-body POST `/upload-congestion` sends 32 x 1024-octet
  chunks without wall-clock pacing, retrying only typed `Error.bodyTooLarge` at the configured
  send bound after peer request progress; `finishBody` then yields response events `.head 200
  [x-upload: ok]`, `.data uploaded`, `.completed`, the peer observes the exact 32768-octet
  body, `Client.observation` reports `closed = false` with the driver established, and a
  following small GET on the same connection completes normally. On the same connection, an
  oversized 8192-octet chunk on a fresh incremental upload handle returns typed
  `Error.bodyTooLarge 4096` without being swallowed or retried and the connection stays usable.
  An incremental upload stream to `/upload-refused` whose request the peer observes, after which
  the peer sends STOP_SENDING with code `0x10c`, surfaces typed `Error.stopSending 0x10c` on the
  handle rather than completion or congestion retry, the peer records its STOP_SENDING, and the
  following small GET completes with no peer error.

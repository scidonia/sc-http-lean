# `TransportQuic` client behavior contract (H3T1, H3R1, H3S1–H3S4)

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
- **Boundary:** public `Client.openRequest`/`openHttpRequest`, `RequestHandle.{next?,sendBody,
  finishBody}`, `Request`, `RequestField`, `RequestOptions`, `ResponseHead`, `ResponseEvent`,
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

### H3S1 — concurrent streams and dynamic QPACK response decode (future scenario slot)

_Future scenario slot (not yet pinned)._ Multiple concurrent handles on one client receive their
own interleaved responses; a response field section blocked on a server dynamic-table insert
resolves from the server encoder stream within configured limits.

### H3S2 — per-stream cancellation, deadline, reset, and STOP_SENDING (future scenario slot)

_Future scenario slot (not yet pinned)._ Cancelling or timing out one handle emits
`H3_REQUEST_CANCELLED` reset/STOP_SENDING for that stream only while siblings complete; peer
reset/STOP_SENDING map to typed handle errors.

### H3S3 — flow control and bounded backpressure (future scenario slot)

_Future scenario slot (not yet pinned)._ With a paused response consumer, buffered response bytes
stay within `Limits.maxBufferedResponseBytes` while peer stream credit blocks further data and a
sibling proceeds; request body sends under constrained credit make bounded progress.

### H3S4 — GOAWAY, close/drain, idle timeout, and connection errors (future scenario slot)

_Future scenario slot (not yet pinned)._ GOAWAY last-stream scoping marks higher requests typed
unprocessed while lower complete; `Client.close`/`drain` graceful close is idempotent; idle
timeout and mid-stream connection loss surface as distinct typed errors on active handles.

/-
  The HTTP/2 protocol routes.

  These are new protocol routes, parallel to `Http.Engine`: they do not feed frames through the
  HTTP/1.1 engine and the engine does not see HTTP/2 bytes. The modules this facade imports hold
  the pure protocol core; the byte-level `Carrier` — two effects over a connection that is already
  established: write these octets, read at most this many — and the IO drivers that use it live
  in `Http.H2Driver`, which this facade does not import. Because the carrier is caller-supplied,
  the routes are independent of the plaintext/TLS choice: an h2c connection and an `https`
  connection whose `h2` protocol was negotiated through ALPN carry the same frame work. TLS, ALPN,
  session and pool integration are outside this module. `Http.H2` imports no runtime: the
  library's closure stays free of LeanIn and `Std.Async`.

  The retained one-shot route is `Http.H2.exchange` in `Http.H2Driver`. It sends the client
  connection preface and a
  SETTINGS frame, acknowledges the server's SETTINGS, sends one request as a HEADERS frame with
  `END_STREAM` on client stream 1, and reads the response on stream 1 to `END_STREAM`. The four
  request pseudo-header fields are bound to the request: `:method` to `Request.method`, `:scheme`
  to `Request.url.scheme` exactly as the URL carries it, `:authority` to
  `Http.Wire.requestAuthority`, and `:path` to `Http.Wire.requestTarget`. Connection-specific
  request fields RFC 9113 §8.2.2 forbids, and the `Host` field `:authority` replaces, are not
  sent. The exchange has no request-body surface, so a request carrying a body or a body source
  is refused before anything is written rather than silently sent without it. The response is
  read strictly in frame order on stream 1: HEADERS (possibly assembled from CONTINUATION
  frames), DATA, and a trailing HEADERS block. One `Hpack.DynamicTable` is threaded from block to
  block, so a dynamic-table reference in a later block reads the state the earlier blocks left. A
  1xx block before the final head is skipped; a 101 is a protocol refusal. Each HPACK field octet
  becomes one `Http.Header` carrier character rather than a UTF-8 decode, so a raw obs-text octet
  survives. `Result` carries `status`, `headers`, `body`, and `trailers`.

  `Multiplexer` adds connection-owned coordination for concurrent streams on one carrier. It
  sends the same preface and SETTINGS handshake once, then owns one reader and one serialized
  writer: the reader reads frames in wire order and routes each frame to the stream its
  identifier names, and writes are serialized so HEADERS, RST_STREAM and control frames never
  interleave. `Multiplexer.submit` allocates client stream identifiers in increasing odd order
  and returns a `StreamHandle` per request; the identifier is allocated in the same critical
  section that writes its HEADERS frame. Each handle has one independent terminal outcome, read
  through `StreamHandle.await`: its own status, headers, body and trailers, or a typed
  `StreamError`. `StreamHandle.cancel` and `StreamHandle.deadline` record such an outcome for that
  one handle and serialize an RST_STREAM carrying its identifier; they do not close the
  connection or change another handle's outcome. The deadline signal is a caller-delivered value,
  not a timer: it does not interrupt an already-blocked `Carrier.read`, and no elapsed-time or
  preemption behavior is promised. A request on the multiplexed route may carry its existing
  whole-body `Request.body` or its incremental `Request.bodySource`, but not both: two body forms
  are refused with the typed unsupported-request outcome before any stream identifier is
  allocated. The whole body, or the source's pieces as the source yields them, is emitted as
  request DATA from a separate task. `Http/H2/Multiplexer.lean` states the reader's frame and
  payload bounds.

  Refusals are typed and belong to the layer that produced them: `ExchangeError.transport` (or
  `StreamError.transport`) for the caller's carrier, the `protocol` family for the peer's HTTP/2
  behavior (frame structure, SETTINGS, an unexpected frame, RST_STREAM with its error code,
  GOAWAY with its error code and last-stream identifier), the `hpack` family for an unreadable
  header block, and the `unsupportedRequest` family for a request the route cannot frame,
  including a body on the one-shot route or two body forms on the multiplexed one.

  The two routes make different flow-control promises. The one-shot `exchange` applies no flow
  control of its own: it sends no `WINDOW_UPDATE`, and the client's SETTINGS leave the protocol's
  window defaults in force, so the route promises no general flow-control behavior. The
  multiplexed route obeys the peer's send windows and replenishes its own receive credit. Its
  connection send window starts at the protocol default of 65,535 octets, and each stream's send
  window starts from the peer's `SETTINGS_INITIAL_WINDOW_SIZE` (65,535 unless the peer changes
  it); a later `INITIAL_WINDOW_SIZE` adjusts every open stream's send window by the difference.
  A delta that would take an active stream's send window above the 31-bit maximum is a
  connection-level `ProtocolError.flowControl` error: the changed setting is not committed and
  every active handle receives that typed failure. A stream-0 `WINDOW_UPDATE` adds connection
  credit and a nonzero stream identifier's `WINDOW_UPDATE` adds that stream's credit. Each
  request DATA frame carries at most the smallest of the remaining connection credit, that
  stream's credit, and the peer's `SETTINGS_MAX_FRAME_SIZE`, and its octets debit both windows.
  When the available credit is not positive, that stream's sender waits on a condition the
  connection's reader can signal, with the state lock released, so the one reader stays free to
  process SETTINGS and `WINDOW_UPDATE`. A local connection write failure that closes the
  multiplexer wakes a sender parked on zero credit, so it rechecks the closed connection and
  terminates instead of waiting forever.
  The client advertises no `INITIAL_WINDOW_SIZE`, so both receive windows start at 65,535 octets.
  The reader charges each received DATA frame's full wire payload, including padding, at the
  connection and stream levels, and returns that credit with matching stream and connection
  `WINDOW_UPDATE` frames as it consumes the frame; DATA that arrives for an already-retired
  stream returns only connection credit. A response's DATA is accumulated until its stream ends,
  with no incremental body surface and no body-size negotiation. The multiplexed route adds no
  priority scheduling, no server push, and no congestion-control tuning, and it promises no
  fairness, stream arrival order, or completion order.

  The one-shot reader is bounded: one response may occupy at most 1,024 frames, and each inbound
  frame is read with a 16,384-octet payload limit (`Codec.defaultMaxFrameSize`), so one
  response's aggregate frame payload is bounded by 16,777,216 octets (16 MiB); a frame for any
  stream other than 1 is a protocol refusal. The multiplexer applies the same per-frame limit and
  a per-response frame bound to each stream it opened; its reader treats a frame for a stream it
  never opened, and a framing or compression violation, as a connection-level refusal that closes
  the connection and gives every open handle the typed connection-level failure. Only the
  multiplexer demultiplexes more than one stream; `exchange` remains a one-shot stream-1
  exchange.
-/
import Http.H2.Codec
import Http.H2.Exchange
import Http.H2.Connection
import Http.H2.Stream
import Http.H2.Multiplexer

/-
  The HTTP/2 protocol routes.

  These are new protocol routes, parallel to `Http.Engine`: they do not feed frames through the
  HTTP/1.1 engine and the engine does not see HTTP/2 bytes. The modules this facade imports hold
  the pure protocol core: `Http.H2.Stream` is the pure one-shot machine, whose `Reading` state
  accumulates stream 1's response and whose `step` applies one validated frame and returns the
  next state together with any SETTINGS or PING acknowledgement frames the driver must write;
  `Http.H2.Multiplexer` is the pure connection core for concurrent streams, whose `State`,
  `Event`, `Action`, deterministic `step` and `failAll` own stream identifier allocation, queue
  admission, header-block assembly and the connection-wide HPACK table, flow-control accounting,
  request DATA framing, and the frame budgets, with each stream tokenized by its client stream
  identifier. The byte-level `Carrier` — two effects over a connection that is already
  established: write these octets, read at most this many — and the IO drivers that use it live
  in `Http.H2Driver`, which this facade does not import. Because the carrier is caller-supplied,
  the routes are independent of the plaintext/TLS choice: an h2c connection and an `https`
  connection whose `h2` protocol was negotiated through ALPN carry the same frame work. TLS, ALPN,
  session and pool integration are outside this module. `Http.H2` imports no runtime: the
  library's closure stays free of LeanIn and `Std.Async`.

  The retained one-shot route is `Http.H2.exchange` in `Http.H2Driver`; its exchange loop drives
  the pure `Http.H2.Stream.step` over the caller's `Carrier`. It sends the client connection
  preface and a SETTINGS frame, acknowledges the server's SETTINGS, sends one request as a
  HEADERS frame with `END_STREAM` on client stream 1, and reads the response on stream 1 to
  `END_STREAM`. The four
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

  The pure multiplexer core in `Http.H2.Multiplexer` adds connection-owned protocol state for
  concurrent streams on one carrier. A deterministic `step` applies one `Event` — a frame read in
  wire order, a validated submission carrying its pre-encoded HPACK block and body bytes or
  declared length, a source body piece or failure, a cancel, or a deadline signal — and returns
  the next state together with ordered `Action`s: frames to write and stream terminal outcomes to
  publish. A stream's handle token is its client stream identifier, which is unique on one
  connection, so an outcome is carried as `(streamId, outcome)` and no completed response remains
  in the core. The core owns client stream identifier allocation in increasing odd order, queue
  admission under the peer's `MAX_CONCURRENT_STREAMS` (oldest first, wire order equal to submission
  order), header-block assembly and the connection-wide HPACK table, both send and receive
  flow-control windows, the SETTINGS delta and overflow rule and the 31-bit flow-control cap,
  request DATA framing, the per-response frame budget and the retired-header frame budget, and
  declared-length accounting. `failAll` is the connection-level refusal transition: every active
  and queued stream fails with the same error and the connection closes.

  The pure server-side core in `Http.H2.Server` carries the protocol logic a server route drives
  over one connection. Its handshake decisions validate the client connection preface and initial
  SETTINGS frame and build the server's SETTINGS answer, which advertises `MAX_FRAME_SIZE`,
  `INITIAL_WINDOW_SIZE`, and `MAX_CONCURRENT_STREAMS` when configured and never `ENABLE_PUSH`. Its
  `State`, `Event`, `Action`, deterministic `step` and `failAll` own inbound HEADERS and
  CONTINUATION assembly with the connection-wide HPACK dynamic table, request-head decoding of
  `:method`, `:scheme`, `:authority` and `:path`, request DATA delivery with a cumulative stream
  offset per body piece, receive-side flow control whose stream and connection `WINDOW_UPDATE`
  credit stays withheld in state until the driver reports handler consumption, response HEADERS
  and DATA sending under the peer's send windows and frame-size limit, RST_STREAM, PING, SETTINGS
  acknowledgement tracking, GOAWAY and connection-level failure, and one terminal outcome per
  active stream. Like the client core, it is pure and effect-free, and this facade still imports
  no driver module.

  The driver in `Http.H2Driver` supplies the byte-level `Carrier` and the IO topology around that
  pure core. It sends the same preface and SETTINGS handshake once, then owns one reader task and
  one serialized writer: the reader reads frames in wire order and feeds each to `step`, and
  writes are serialized so HEADERS, RST_STREAM and control frames never interleave. The driver
  also owns the per-handle completion cells keyed by client stream identifier, the body tasks,
  and the condition variable a parked sender or admission waiter uses. `Multiplexer.submit`
  validates the request, encodes its header block, allocates client stream identifiers in
  increasing odd order in the same critical section that writes its HEADERS frame, and returns a
  `StreamHandle` per request. Each handle has one independent terminal outcome, read through
  `StreamHandle.await`: its own status, headers, body and trailers, or a typed `StreamError`.
  `StreamHandle.cancel` and `StreamHandle.deadline` record such an outcome for that one handle and
  serialize an RST_STREAM carrying its identifier; they do not close the connection or change
  another handle's outcome. The deadline signal is a caller-delivered value, not a timer: it does
  not interrupt an already-blocked `Carrier.read`, and no elapsed-time or preemption behavior is
  promised. A request on the multiplexed route may carry its existing whole-body `Request.body`
  or its incremental `Request.bodySource`, but not both: two body forms are refused with the typed
  unsupported-request outcome before any stream identifier is allocated. The whole body, or the
  source's pieces as the source yields them, is emitted as request DATA from a separate driver
  task; buffered body pieces beyond available credit stay in the pure stream entry until a later
  event grants credit. `Http/H2/Multiplexer.lean` states the frame and payload bounds.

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
  When the available credit is not positive, buffered body bytes stay in the pure stream entry;
  in `Http.H2Driver` that stream's sender waits on a condition the connection's reader can signal,
  with the state lock released, so the one reader stays free to process SETTINGS and
  `WINDOW_UPDATE`. A local connection write failure that closes the multiplexer wakes a sender
  parked on zero credit, so it rechecks the closed connection and terminates instead of waiting
  forever.
  By default the client advertises no `INITIAL_WINDOW_SIZE`, so both receive windows start at
  65,535 octets; a caller-supplied `ReceiveWindowSettings` may advertise
  `SETTINGS_INITIAL_WINDOW_SIZE`, raise the connection receive window with a stream-0
  `WINDOW_UPDATE`, and batch returned credit. The core charges each received DATA frame's full
  wire payload, including padding, at the connection and stream levels, and returns that credit
  with matching stream and connection `WINDOW_UPDATE` frames as it consumes the frame; DATA that
  arrives for an already-retired stream returns only connection credit. A response's DATA is
  accumulated until its stream ends, with no incremental body surface and no body-size
  negotiation. The multiplexed route adds no priority scheduling, no server push, and no
  congestion-control tuning, and it promises no fairness, stream arrival order, or completion
  order.

  The one-shot reader is bounded: one response may occupy at most 1,024 frames, and each inbound
  frame is read with a 16,384-octet payload limit (`Codec.defaultMaxFrameSize`), so one
  response's aggregate frame payload is bounded by 16,777,216 octets (16 MiB); a frame for any
  stream other than 1 is a protocol refusal. The multiplexer route applies the same per-frame
  limit and a per-response frame bound to each stream it opened; a frame for a stream it never
  opened, and a framing or compression violation, are connection-level refusals that close the
  connection and give every open handle the typed connection-level failure. Only the multiplexer
  demultiplexes more than one stream; `exchange` remains a one-shot stream-1 exchange.
-/
import Http.H2.Codec
import Http.H2.Exchange
import Http.H2.Connection
import Http.H2.Stream
import Http.H2.Multiplexer
import Http.H2.Server

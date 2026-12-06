/-
  The HTTP/2 protocol routes.

  These are new protocol routes, parallel to `Http.Engine`: they do not feed frames through the
  HTTP/1.1 engine and the engine does not see HTTP/2 bytes. The declarations in this module
  operate on a `Carrier` — two effects over a connection that is already established: write these
  octets, read at most this many — so the routes are independent of the plaintext/TLS choice: an
  h2c connection and an `https` connection whose `h2` protocol was negotiated through ALPN carry
  the same frame work. TLS, ALPN, session and pool integration are outside this module. `Http.H2`
  imports no runtime: the library's closure stays free of LeanIn and `Std.Async`.

  `exchange` is the retained one-shot route. It sends the client connection preface and a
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
  preemption behavior is promised. Requests on the multiplexed route are bodyless in this
  delivery: a body is refused with the typed unsupported-request outcome and no request DATA is
  emitted. `Http/H2/Multiplexer.lean` states the reader's frame and payload bounds.

  Refusals are typed and belong to the layer that produced them: `ExchangeError.transport` (or
  `StreamError.transport`) for the caller's carrier, the `protocol` family for the peer's HTTP/2
  behavior (frame structure, SETTINGS, an unexpected frame, RST_STREAM with its error code,
  GOAWAY with its error code and last-stream identifier), the `hpack` family for an unreadable
  header block, and the `unsupportedRequest` family for a request a bodyless route cannot send.

  Neither route promises general flow control: no `WINDOW_UPDATE` is sent, and the client's
  SETTINGS leave the protocol's window defaults in force. A response's DATA is accumulated until
  its stream ends, with no incremental body surface and no body-size negotiation. The one-shot
  reader is bounded: one response may occupy at most 1,024 frames, and each inbound frame is read
  with a 16,384-octet payload limit (`Codec.defaultMaxFrameSize`), so one response's aggregate
  frame payload is bounded by 16,777,216 octets (16 MiB); a frame for any stream other than 1 is
  a protocol refusal. The multiplexer applies the same per-frame limit and a per-response frame
  bound to each stream it opened; its reader treats a frame for a stream it never opened, and a
  framing or compression violation, as a connection-level refusal that closes the connection and
  gives every open handle the typed connection-level failure. Only the multiplexer demultiplexes
  more than one stream; `exchange` remains a one-shot stream-1 exchange.
-/
import Http.H2.Codec
import Http.H2.Exchange
import Http.H2.Connection
import Http.H2.Stream
import Http.H2.Multiplexer

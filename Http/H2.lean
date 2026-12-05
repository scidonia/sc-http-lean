/-
  The one-stream HTTP/2 exchange.

  This is a new protocol route, parallel to `Http.Engine`: it does not feed frames through the
  HTTP/1.1 engine and the engine does not see HTTP/2 bytes. A caller imports this module,
  constructs a `Carrier` over a connection it has already established, and calls
  `exchange` with a request. The carrier is two effects — write these octets, read at most this
  many — so the route is independent of the plaintext/TLS choice: an h2c connection and an
  `https` connection whose `h2` protocol the caller negotiated through ALPN carry the same
  exchange. TLS, ALPN, session and pool integration belong to the caller and are not
  implemented here. `Http.H2` imports no runtime: the library's closure stays free of LeanIn
  and `Std.Async`.

  The route sends the client connection preface and a SETTINGS frame, acknowledges the server's
  SETTINGS, and sends one request as a HEADERS frame with `END_STREAM` on client stream 1. The
  four request pseudo-header fields are bound to the request: `:method` to `Request.method`,
  `:scheme` to `Request.url.scheme` exactly as the URL carries it, `:authority` to
  `Http.Wire.requestAuthority`, and `:path` to `Http.Wire.requestTarget`. Connection-specific
  request fields RFC 9113 §8.2.2 forbids, and the `Host` field `:authority` replaces, are not
  sent. The exchange has no request-body surface, so a request carrying a body or a body source
  is refused before anything is written rather than silently sent without it.

  The response is read strictly in frame order on stream 1: HEADERS (possibly assembled from
  CONTINUATION frames), DATA, and a trailing HEADERS block. One `Hpack.DynamicTable` is threaded
  from block to block, so a dynamic-table reference in a later block reads the state the earlier
  blocks left. A 1xx block before the final head is skipped; a 101 is a protocol refusal. Each
  HPACK field octet becomes one `Http.Header` carrier character rather than a UTF-8 decode, so a
  raw obs-text octet survives. `Result` carries `status`, `headers`, `body`, and `trailers`.

  Refusals are typed and belong to the layer that produced them: `ExchangeError.transport` for
  the caller's carrier, `ExchangeError.protocol` for the peer's HTTP/2 behavior (frame structure,
  SETTINGS, an unexpected frame, RST_STREAM with its error code, GOAWAY with its error code and
  last-stream identifier), `ExchangeError.hpack` for an unreadable header block, and
  `ExchangeError.unsupportedRequest` for a request this route cannot send.

  This delivery makes one claim, and it is deliberately narrow: **one stream per connection,
  always stream 1, with no multiplexing.** It also promises no general flow control: the
  response is read to `END_STREAM`, no `WINDOW_UPDATE` is sent, and the client's SETTINGS leave
  the protocol's window defaults in force. A response's DATA is accumulated until the stream
  ends, with no incremental body surface. The reader is bounded: one response may occupy at
  most 1,024 frames, and each inbound frame is read with a 16,384-octet payload limit
  (`Codec.defaultMaxFrameSize`), which the connection layer enforces against the announced
  length. Together those limits imply an aggregate frame-payload bound of 16,777,216 octets
  (16 MiB) for one response, and so a finite response-body cap as well; no separate body-size
  parameter is configured. Receiving a frame for any other stream is a protocol refusal, not an
  invitation to open one.
-/
import Http.H2.Codec
import Http.H2.Exchange
import Http.H2.Connection
import Http.H2.Stream

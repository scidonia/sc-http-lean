/-
  The pure HTTP/3 protocol core.

  These modules hold the RFC 9114 wire codec as pure functions over `ByteArray` values:

  * `Http.H3.VarInt` is the RFC 9000 §16 variable-length integer: canonical one-to-eight-octet
    encoding, bounds-checked decoding with typed errors, and the 2^62 - 1 value bound.
  * `Http.H3.Error` is the RFC 9114 §8 and RFC 9204 §6 error-code vocabulary (`H3_*`,
    `QPACK_*` and `NO_ERROR`), with wire names, one-line descriptions, the error-code family
    and a `ProtocolError` carrier pairing a code with a detail.
  * `Http.H3.Settings` is the SETTINGS parameter vocabulary and its payload codec: defined
    identifiers only, at most one occurrence each, each value within the range its identifier
    admits, with typed refusals mapping to `H3_SETTINGS_ERROR` or `H3_FRAME_ERROR`.
  * `Http.H3.Frame` is the HTTP/3 frame codec: variable-length type and length headers, the
    DATA, HEADERS, CANCEL_PUSH, SETTINGS, PUSH_PROMISE, GOAWAY and MAX_PUSH_ID types and their
    payload codecs, refusal of the reserved HTTP/2-only frame types, preservation of unknown
    extension frames, a maximum frame-size bound, and stream-kind checks.
  * `Http.H3.Field` is the wire field and message-head codec: raw name and value octets,
    lowercase token-name and field-value validation, the connection-specific field refusals and
    the `te: trailers` rule, request, response and trailer pseudo-header validation, and the
    RFC 9114 §4.2.2 field-section size bound.
  * `Http.H3.Qpack` is the RFC 9204 QPACK codec: the 99-entry static table, bounded Huffman and
    prefixed-integer/string primitives, the dynamic table and Required Insert Count
    arithmetic, the connection-level decoder with incremental encoder-stream instructions,
    dynamic inserts and blocked field sections, the static-table/literal-only field-section
    encoder, and typed errors mapped to the QPACK error codes.
  * `Http.H3.Request` holds the pure request, response-event and per-request outcome values,
    request pseudo-header field construction, and request-head validation.
  * `Http.H3.Connection` is the deterministic client connection engine: `State`, `Event`,
    `Action`, `step`, and `failAll` sequence request streams, control and QPACK streams,
    SETTINGS, GOAWAY, cancellation, deadline, and typed connection failures.

  Nothing here opens a socket, reads a clock, or imports a runtime, a driver, or an effectful
  module: a consumer can carry these bytes over any transport it already owns. The codec and
  connection engine make no transport calls themselves; an adapter performs the actions the
  connection engine returns.
-/
import Http.H3.VarInt
import Http.H3.Error
import Http.H3.Settings
import Http.H3.Frame
import Http.H3.Field
import Http.H3.Qpack
import Http.H3.Request
import Http.H3.Connection

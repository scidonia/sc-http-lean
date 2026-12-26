/-
  The pure QPACK codec (RFC 9204).

  The modules this facade imports hold the wire codec and the connection-level decoding state
  as pure values:

  * `Http.H3.Qpack.Static` is the RFC 9204 Appendix A static table: 99 entries, one-based
    appendix lookup and zero-based wire lookup, plus the first name and exact-match index
    searches the encoder uses.
  * `Http.H3.Qpack.Huffman` holds the bounded RFC 7541 Huffman wrapper over the existing pure
    table, prefixed integers bounded by 2^62 - 1, and RFC 9204 string literals with their H bit
    and length prefix.
  * `Http.H3.Qpack.Table` is the dynamic table: capacity and maximum capacity bounded by
    2^30 - 1, entry size name + value + 32, newest-first inserts, eviction and clearing, duplicate,
    relative/absolute/post-base lookup, Required Insert Count encoding and decoding, and Delta
    Base resolution.
  * `Http.H3.Qpack.Decoder` is the connection-level decoder state: incremental encoder-stream
    instruction decoding with pending-byte buffering, dynamic inserts and capacity updates,
    field-section decoding with Required Insert Count / Delta Base and static, relative and
    post-base references, blocked field sections within the configured limit, field-section
    size checks, cancellation, and the outgoing decoder-stream instruction queue
    (Section Acknowledgment, Stream Cancellation, Insert Count Increment).
  * `Http.H3.Qpack.Encoder` is the static-table/literal-only field-section encoder (no dynamic
    references or inserts), the decoder-stream instruction decoder, and helpers for encoding
    encoder-stream instructions.

  Every refusal is typed and maps through `h3Code` to `QPACK_DECOMPRESSION_FAILED`,
  `QPACK_ENCODER_STREAM_ERROR`, `QPACK_DECODER_STREAM_ERROR`, or an HTTP/3 code for a local
  size or configuration limit. Nothing here opens a socket, reads a clock, or imports a
  runtime or driver module.
-/
import Http.H3.Qpack.Static
import Http.H3.Qpack.Huffman
import Http.H3.Qpack.Table
import Http.H3.Qpack.Decoder
import Http.H3.Qpack.Encoder

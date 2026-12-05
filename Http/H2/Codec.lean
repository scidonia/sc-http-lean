/-
  The pure HTTP/2 codec: frame and SETTINGS framing, and HPACK header compression.

  `Http.H2.Codec.Frame` carries the 9-octet frame header, the type-specific flags, padding
  and the SETTINGS payload structure; `Http.H2.Codec.Settings` decodes and encodes the
  individual SETTINGS parameters and their required ranges; `Http.H2.Codec.Hpack` is the
  RFC 7541 header compression, with the static table, the dynamic table, the integer and
  string primitives, and Huffman coding.

  Every operation is a pure function over `ByteArray` or a byte slice. Nothing here opens a
  socket, reads a clock, or uses a runtime, so a consumer can carry these bytes over any
  transport it already owns. This is a codec, not a connection: it does not sequence
  streams, apply flow control, or exchange frames.
-/
import Http.H2.Codec.Frame
import Http.H2.Codec.Settings
import Http.H2.Codec.Hpack

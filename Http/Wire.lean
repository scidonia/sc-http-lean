/-
  The wire codecs: the head and body framing, plus the opt-in content-coding decode.

  `Http.Wire.Types` carries the shared limits, refusals, and head value; `Http.Wire.Body`
  parses a head and the incremental body framing; `Http.Wire.Head` writes a request head and
  reads one response head; `Http.Wire.Coding` decodes a complete response body's content coding
  when a caller asks for it.

  The incremental decoder and the exchange paths keep the body in its wire framing and transfer
  coding. Content-coding decode is a separate one-shot call over a body that has already ended,
  so importing this facade does not change a request, a response, an exchange, or a stream.
-/
import Http.Wire.Types
import Http.Wire.Body
import Http.Wire.Head
import Http.Wire.Coding

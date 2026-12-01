/-
  One increment of the response, in the order the engine emits it.

  The head arrives before any body bytes, body bytes arrive as the socket delivered them, the
  trailer section arrives once, and `complete` is the last event. The adapter never joins the
  body chunks into a whole body: the caller consumes them as they come.
-/
import Http.Engine

namespace TransportStd

/-- One response increment. -/
inductive Event where
  /-- The final response head, delivered exactly once. -/
  | head (head : Http.Wire.ResponseHead)
  /-- One nonempty body chunk, as it was read from the socket. -/
  | body (bytes : ByteArray)
  /-- The trailer section, empty when the message carried none. -/
  | trailers (fields : Array Http.Header)
  /-- The exchange completed successfully. Nothing follows. -/
  | complete
deriving BEq

end TransportStd

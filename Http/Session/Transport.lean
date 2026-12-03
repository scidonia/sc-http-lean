/-
  How a session sends one exchange.

  This is the single-exchange boundary a session drives: one `Request` goes to the transport, and
  one whole `Response` or the transport's own typed failure comes back. The failure type is the
  adapter's, so a session reports the class the adapter chose — a refused connection, a TLS
  refusal, a deadline — instead of folding it into a status code or a string.

  The structure carries no socket, runtime, clock, or retry decision. A transport that delivers a
  response incrementally assembles it behind this function, and the caller that owns the
  connection decides when a new one is opened.
-/
import Http.Value

namespace Http.Session

/-- How a session sends one exchange. -/
structure Transport (Error : Type) where
  /-- Send `request` and return the whole response, or the transport's typed failure. -/
  send : Request → IO (Except Error Response)

end Http.Session

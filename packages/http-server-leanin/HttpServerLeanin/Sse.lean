/-
  Server-sent events as an ordinary response body source.

  An event stream is a response whose body never has a known length: the server sends one event,
  waits for the producer to have the next one, and keeps the connection open in between. The
  executor-local `serve` route already knows how to write such a body — a `BodySource` with no
  length is chunked on HTTP/1.1 and its head is written before the first piece is pulled — so an
  event stream needs only the two response fields that announce it and a source that turns the
  producer's observations into body pieces.

  Nothing here parses or serialises an event. The producer supplies the bytes of one event at a
  time, and this module supplies the transport-facing pieces: the response fields and the wrapper
  that maps `some piece`/`none` onto the body reader the route pulls.
-/
import Http.Value

namespace HttpServerLeanin

namespace Sse

/-- The response fields that announce an event stream: `text/event-stream` as the media type, and
`no-cache` so an intermediary does not hold on to a response whose body changes over time. The
route adds the body framing itself — a source with no length becomes `Transfer-Encoding: chunked`
on HTTP/1.1 — so these fields carry no length. -/
def headers : Array Http.Header :=
  #[Http.Header.ofValid "Content-Type" "text/event-stream" (by decide),
    Http.Header.ofValid "Cache-Control" "no-cache" (by decide)]

/-- A response body source over a producer's successive observations: `some piece` is one piece of
the stream and `none` ends it. The source declares no length, so the route frames the pieces as
chunked on HTTP/1.1 and never waits for the producer to know how many events are coming.

Each call to `openReader` runs the same action, so a producer that must be replayed has to make
the action itself restartable; a producer that cannot is still usable for the one exchange that
opens it, which is what a live event stream is. An exception the action raises reaches the route
as that connection's failure, exactly as a failed body reader does, and ends the stream without a
terminal chunk. -/
def bodySource (next : IO (Option ByteArray)) : Http.BodySource :=
  { length := none,
    openReader := pure { next := do
      match ← next with
      | some piece => pure (.piece piece)
      | none => pure .end } }

end Sse

end HttpServerLeanin

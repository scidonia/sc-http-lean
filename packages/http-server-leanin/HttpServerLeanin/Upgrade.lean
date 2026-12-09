/-
  The executor-local route's handover refusal and head: the typed refusal that stops a handover
  before any response byte, the request-framing guard behind it, and the writer of the committed
  head.

  A handover leaves HTTP dispatch for one connection. Its continuation receives the bytes the
  route had already read past the request head and a channel over the same accepted connection,
  so it must not parse HTTP: those bytes belong to the new protocol. That channel and the route
  that builds it beside the accepted connection are the serving route's and live in `Server`, so
  a continuation reaches the connection only through the channel's `recv` and `send`, which issue
  every connection operation through `Runtime.runOn` on the caller's loop and executor, the same
  bridge the live request body uses. `Conn.serveBody` closes the connection after this route's
  body returns, so the continuation stays inside that body.

  A handover is admitted only as `101 Switching Protocols`, with no response body and no
  `Content-Length` or `Transfer-Encoding` response field, over a request that announces no entity
  octets. Any such field is refused case-insensitively; the route never strips or rewrites the
  handler's fields. Any other handover is refused with a typed `HandoverRefusal` before a byte
  is written: `serveUpgrade` delivers that value to its caller-supplied `onRefusal` channel and
  closes only that connection, so the typed refusal is never flattened to an `IO.Error` and the
  route keeps serving. The request guard is the shared `Http.H1.requestBodyFraming` verdict: an
  absent framing and a zero-length fixed count both carry no entity, and every other verdict — a
  fixed count above zero, chunked framing, or an inconsistent framing the route refuses before
  dispatch — would make the continuation read HTTP body octets as protocol data.
-/
import Http.H1
import Http.Server
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Task.Error

namespace HttpServerLeanin

open Http

/-- Why the executor-local route refused a handover before writing any response byte. -/
inductive HandoverRefusal where
  /-- The handover's response is not a `101 Switching Protocols` result. -/
  | statusNotSwitching (status : Http.Status)
  /-- The handover's response declares a body source, which a switching-protocols head carries no
  bytes for. -/
  | responseCarriesBody
  /-- The handover's response head carries a `Content-Length` or `Transfer-Encoding` field. A
  `101 Switching Protocols` response is informational, and an informational response carries
  neither field regardless of its value: RFC 9110 §8.6 forbids `Content-Length` and RFC 9112
  §6.1 forbids `Transfer-Encoding` on any 1xx response. -/
  | responseCarriesForbiddenFraming
  /-- The request announces an entity, whose octets the continuation would read as protocol data
  rather than as the HTTP body they are framed as. -/
  | requestCarriesEntity (framing : Http.Wire.RequestFraming)
deriving Repr, BEq, DecidableEq

/-- Whether this request framing announces no entity octets: an absent framing and a zero-length
fixed count are the only two. A chunked body or a nonzero fixed count carries octets the
continuation would read as protocol data. -/
def requestFramingCarriesNoEntity (framing : Http.Wire.RequestFraming) : Bool :=
  match framing with
  | .none => true
  | .fixed 0 => true
  | _ => false

/-- Write a handover's response head, and nothing else. The status line and fields are the
handler's: the handshake fields a switching-protocols response needs are part of that response,
so this route neither adds nor rewrites a field, and `Connection: Upgrade` in particular stays
the handler's rather than becoming the route's ordinary connection policy. -/
def writeHandoverHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (response : Http.Server.Response) : LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H1.encodeResponseHead response.status response.headers response.version "" with
  | .error error =>
      throw (.userError s!"cannot encode the handover head: {reprStr error}")
  | .ok head => LeanIn.Runtime.Conn.send conn hooks head

end HttpServerLeanin

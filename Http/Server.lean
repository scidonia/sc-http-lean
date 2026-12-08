/-
  The runtime-neutral server core: what a server hands a handler, and the handler interface.

  A parsed request head carries an origin-form target, which names no scheme and no authority.
  Those are connection facts the adapter owns: whether it terminated TLS, and which host and port
  the client reached. `Origin` carries them, and `urlOf` composes the absolute `Url` from them and
  the head's raw target without touching the target's bytes. The shared `Url` is still the
  absolute-URL model, and the server's target is still the received request line's text.

  A `Handler` is a function from the adapter's context and the request to the response effect.
  The context type is the adapter's, so this library supplies no runtime, no socket, and no
  concurrency: an adapter selects a handler, calls it once per parsed request, and writes the
  `Response` it returns.
-/
import Http.Value
import Http.H1

namespace Http.Server

open Http

/-- The connection facts an adapter supplies, which an origin-form request target does not carry:
the scheme the adapter terminated, and the authority the client reached. -/
structure Origin where
  /-- The scheme the connection used, for example `https`. -/
  scheme : String := "http"
  /-- The host the client addressed. -/
  host : String
  /-- The port the client addressed, when it named one. -/
  port : Option Nat := none
deriving Repr, BEq

/-- The path and query an origin-form target names, in the same split the shared `Url` parse
uses: the path keeps its received spelling, an absent query is `Query.empty`, and a query that
arrived is `Query.raw` with its text unchanged. -/
private def splitTarget (target : String) : String × Query :=
  match target.splitOn "?" with
  | [] => ("/", Query.empty)
  | [path] => (if path.isEmpty then "/" else path, Query.empty)
  | path :: rest =>
    (if path.isEmpty then "/" else path, Query.raw (String.intercalate "?" rest))

/-- The absolute URL of one request: the adapter's scheme and authority compose with the head's
raw origin-form target. The target is not rewritten — its path spelling, percent escapes, `+`,
and query bytes become `Url.path` and `Url.query` exactly as they arrived — so the rendered URL
ends with the same target bytes the request carried. -/
def urlOf (origin : Origin) (head : H1.RequestHead) : Url :=
  let (path, query) := splitTarget head.target
  { scheme := origin.scheme, host := origin.host, port := origin.port, path, query }

/-- A request as a server delivers it to a handler: the head as it arrived, and the body bytes an
adapter or a body decoder supplied. -/
structure Request where
  /-- The parsed head, whose target is the origin-form target exactly as it arrived. -/
  head : H1.RequestHead
  /-- The request's body bytes. -/
  body : ByteArray := .empty

/-- A handler: the adapter-supplied context, the request, and the response the server returns.
The context type is the adapter's, so this library needs no runtime of its own; a handler is an
effectful value the adapter selects and calls once per request. -/
abbrev Handler (Context : Type) := Context → Request → IO Response

end Http.Server

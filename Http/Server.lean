/-
  The runtime-neutral server core: what a server hands a handler, and the handler interface.

  A parsed request head carries an origin-form target, which names no scheme and no authority.
  Those are connection facts the adapter owns: whether it terminated TLS, and which host and port
  the client reached. `Origin` carries them, and `urlOf` composes the absolute `Url` from them and
  the head's raw target without touching the target's bytes. The shared `Url` is still the
  absolute-URL model, and the server's target is still the received request line's text.

  A `Handler` is a function from the adapter's context and the request to the response effect.
  The request carries a live `BodyReader`, which the handler pulls piece by piece, and the
  response carries an optional `BodySource` the adapter streams back, so neither body has to be
  materialised as a whole. The context type is the adapter's, so this library supplies no runtime,
  no socket, and no concurrency: an adapter selects a handler, calls it once per parsed request,
  and writes the response it returns.

  A handler written for the earlier whole-body interface is expressed as a `BufferedHandler`,
  which an adapter selects explicitly: it receives the complete body bytes and returns a buffered
  `Http.Response`. `Handler` denotes the streaming interface and never the buffered one.

  A `Handler` returns the response and leaves the connection in the adapter's HTTP request loop.
  An `UpgradeHandler` returns a `HandlerResult`: either that same response, or a `Handover` that
  writes the response head and then runs a scoped continuation over the bytes the adapter already
  read past the request head. The continuation's channel type is the adapter's, so this module
  still supplies no runtime; an adapter that admits handovers owns the channel and the scoped
  execution.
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

/-- A request as a server delivers it to a streaming handler: the head as it arrived, and a live
cursor over the body bytes the adapter frames from the connection. The handler pulls pieces on
demand, so the body is not held as one array; a body with no bytes reports `end` on its first
pull. -/
structure Request where
  /-- The parsed head, whose target is the origin-form target exactly as it arrived. -/
  head : H1.RequestHead
  /-- A live cursor over the request body. -/
  body : BodyReader

/-- A response a streaming handler builds: the head the adapter writes, and, when the response
has one, a live body source it streams. `none` is a response with no body bytes. A source that
knows its exact length gives the adapter a `Content-Length`; one that does not leaves the adapter
to frame the pieces it pulls. -/
structure Response where
  /-- The protocol version the adapter writes. -/
  version : Version := .http11
  /-- The status the adapter writes. -/
  status : Status
  /-- The field lines the adapter writes, in the order the handler assembled them. -/
  headers : Array Header := #[]
  /-- The live response body, or `none` for a response with no body bytes. -/
  body : Option BodySource := none

/-- The head a streaming response plan commits and flushes before its producer runs: the version,
status, and field lines the adapter writes. It carries no body source because the plan's producer
delivers the body pieces through the adapter's response sink. -/
structure StreamingResponseHead where
  /-- The protocol version the adapter writes. -/
  version : Version := .http11
  /-- The status the adapter writes. -/
  status : Status
  /-- The field lines the adapter writes, in the order the handler assembled them. -/
  headers : Array Header := #[]
deriving Repr, BEq

/-- Whether a response sink accepted one sink operation. `ok` means the piece was accepted or the
observation completed while the response was open; `closed` means the response is ended,
downstream-cancelled or reset, or the route stopped. It carries no reason string and no transport
failure: each route reports its transport and protocol failures through its own failure channel. -/
inductive ResponseSinkStatus where
  | ok
  | closed
deriving Repr, BEq, DecidableEq

/-- A handler: the adapter-supplied context, the request, and the response the server returns.
The context type is the adapter's, so this library needs no runtime of its own; a handler is an
effectful value the adapter selects and calls once per request. The request body is a live reader
and the returned response body is a live source, so a handler streams in both directions. -/
abbrev Handler (Context : Type) := Context → Request → IO Response

/-- A handover: a handler returns the response head and asks the adapter to leave HTTP dispatch
for this connection. The continuation receives the bytes the adapter had already read past the
request head — the new protocol's first bytes, not an HTTP body — and the adapter's channel for
the same connection. The channel type is the adapter's, so this library names no runtime. -/
structure Handover (Channel : Type) where
  /-- The response head the adapter writes before the continuation runs. A handover is an
  upgrade, so an adapter admits it only as `101 Switching Protocols`. -/
  response : Response
  /-- The scoped continuation over the connection. The adapter calls it once, after writing the
  response head, and the connection returns to the adapter only when it returns. -/
  continuation : ByteArray → Channel → IO Unit

/-- What a handler returns for one request: an ordinary response the adapter writes while the
HTTP request loop continues, or a handover that takes the connection out of that loop. -/
inductive HandlerResult (Channel : Type) where
  /-- The response the adapter writes; the connection stays an HTTP connection. -/
  | response (response : Response)
  /-- The handover: the adapter writes the response head and runs the continuation, and parses
  no further HTTP request on this connection. -/
  | handover (handover : Handover Channel)

/-- An upgrade-capable handler: like `Handler`, but it may hand its connection to a scoped
continuation. The channel type is the adapter's, so the core still names no runtime, no socket,
and no concurrency. -/
abbrev UpgradeHandler (Context Channel : Type) := Context → Request → IO (HandlerResult Channel)

/-- An ordinary handler's result, as an upgrade-capable one that never hands its connection
over. An adapter selects this when it serves ordinary responses through a route that also
accepts handovers. -/
def Handler.asUpgrade {Context Channel : Type} (handler : Handler Context) :
    UpgradeHandler Context Channel :=
  fun context request => HandlerResult.response <$> handler context request

/-- A request as the buffered compatibility handler receives it: the head as it arrived, and the
request's complete body bytes, which the adapter accumulated before dispatch. -/
structure BufferedRequest where
  /-- The parsed head, whose target is the origin-form target exactly as it arrived. -/
  head : H1.RequestHead
  /-- The request's body bytes, accumulated in full. -/
  body : ByteArray := .empty

/-- The buffered compatibility handler, selected explicitly by an adapter that accumulates the
request body before dispatch: it receives the complete body bytes and returns a buffered
`Http.Response`, the shape the streaming `Handler` no longer has. -/
abbrev BufferedHandler (Context : Type) := Context → BufferedRequest → IO Http.Response

/-- Accumulate a streaming request's body into the buffered compatibility request: pull the
reader's pieces until it reports `end`, concatenating them in arrival order, and keep the head. A
reader that reports `error` stops the accumulation and returns its detail, so a partial body is
never passed off as a complete one. -/
def Request.buffer (request : Request) : IO (Except String BufferedRequest) := do
  let mut pieces : Array ByteArray := #[]
  let mut failure : Option String := none
  let mut finished := false
  while !finished do
    match ← request.body.next with
    | .piece piece => pieces := pieces.push piece
    | .end => finished := true
    | .error detail =>
      failure := some detail
      finished := true
  match failure with
  | some detail => pure (.error detail)
  | none => pure (.ok { head := request.head, body := Http.Wire.concatBytes pieces })

end Http.Server

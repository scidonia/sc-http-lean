/-
  A pure request builder.

  The builder starts from a URL and carries method, readable headers, and one of the two body
  forms. Its constructor and body fields are private, and every operation sets one form while
  clearing the other, so no caller can construct or update a builder that carries both whole-body
  bytes and a body source. `fromRequest` refuses a conflicting request with the detail from
  `Request.bodyConflict?` instead of silently dropping a form, and `build` always produces a
  request whose `bodyConflict?` is `none`.

  Header replacement matches field names ASCII-case-insensitively through `Header.nameEq` and
  removes every existing same-name field before appending the replacement, while append keeps
  caller order. Building returns the ordinary `Http.Request` value; no socket or effect is reached
  here. A body source is carried as data, and its reader is opened by the transport once per
  attempt.
-/
import Http.Value

namespace Http.Client

/-- A builder for a valid `Http.Request`. The constructor and the two body fields are private, so
a builder can never carry both whole-body bytes and a body source: whole bytes are set through
`withBody`, and a replayable incremental source through `withBodySource`, each clearing the other
form. `method`, `url`, and `headers` are readable. -/
structure RequestBuilder where
  private mk ::
  /-- Request method; readable, not externally constructible or updatable. -/
  method : Method := .get
  /-- Request URL; readable. -/
  url : Url
  /-- Request header fields; readable. -/
  headers : Array Header := #[]
  /-- Whole-body bytes; private so the two body forms stay mutually exclusive. -/
  private body : ByteArray := .empty
  /-- Incremental body source; private so the two body forms stay mutually exclusive. -/
  private bodySource : Option BodySource := none

namespace RequestBuilder

/-- Start a `GET` builder for `url` with no headers or body. -/
def new (url : Url) : RequestBuilder :=
  { url := url }

/-- Copy an existing request into a builder, refusing a request that carries both whole-body
bytes and a body source with `Request.bodyConflict?`'s detail string. -/
def fromRequest (request : Request) : Except String RequestBuilder :=
  match request.bodyConflict? with
  | some detail => .error detail
  | none =>
      .ok
        { method := request.method
          url := request.url
          headers := request.headers
          body := request.body
          bodySource := request.bodySource }

/-- Replace the method. -/
def withMethod (builder : RequestBuilder) (method : Method) : RequestBuilder :=
  { builder with method := method }

/-- Replace every header whose name matches `header.name` case-insensitively with `header`,
or append it when absent. -/
def withHeader (builder : RequestBuilder) (header : Header) : RequestBuilder :=
  { builder with
    headers := (builder.headers.filter fun h => !h.nameEq header.name).push header }

/-- Append `header` without replacing any existing field. -/
def addHeader (builder : RequestBuilder) (header : Header) : RequestBuilder :=
  { builder with headers := builder.headers.push header }

/-- Parse `Header.of? name value`, then replace case-insensitively. -/
def withHeader? (builder : RequestBuilder) (name value : String)
    : Except HeaderError RequestBuilder :=
  match Header.of? name value with
  | .error error => .error error
  | .ok header => .ok (builder.withHeader header)

/-- Parse `Header.of? name value`, then append. -/
def addHeader? (builder : RequestBuilder) (name value : String)
    : Except HeaderError RequestBuilder :=
  match Header.of? name value with
  | .error error => .error error
  | .ok header => .ok (builder.addHeader header)

/-- Set whole-body bytes and clear any body source. -/
def withBody (builder : RequestBuilder) (body : ByteArray) : RequestBuilder :=
  { builder with body := body, bodySource := none }

/-- Set a body source, clear whole-body bytes, and require a fresh cursor per attempt. -/
def withBodySource (builder : RequestBuilder) (source : BodySource) : RequestBuilder :=
  { builder with bodySource := some source, body := .empty }

/-- Produce the request value. Because the constructor and body fields are private and every
builder operation clears the opposite body form, the result always has
`Request.bodyConflict? = none`: a present source projects with empty `body`, and an absent
source projects the stored body. -/
def build (builder : RequestBuilder) : Request :=
  let body := match builder.bodySource with
    | none => builder.body
    | some _ => .empty
  { method := builder.method
    url := builder.url
    headers := builder.headers
    body := body
    bodySource := builder.bodySource }

end RequestBuilder

end Http.Client

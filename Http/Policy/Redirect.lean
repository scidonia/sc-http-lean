/-
  A pure redirect decision.

  The destination arrives already resolved. This module does not parse a `Location` field and
  does not resolve a relative reference, because the caller is the one that knows the base
  URL. The decision says whether the response's status is followed, how the next request
  differs in method, body and stale framing fields, and whether the hop crossed origins so the
  caller must re-supply credentials.

  301 and 302 replay a `POST` as a bodiless `GET`, keep `HEAD` as `HEAD`, and preserve every
  other method together with its body. 303 always becomes a bodiless `GET` except that `HEAD`
  remains `HEAD`; its stale body framing fields are removed. 307 and 308 preserve method, body
  and fields. 300, 304, 305, 306 and a 3xx outside the five supported codes are not followed
  and report the status that caused it, and so is a non-3xx status.

  Every followed hop counts against the caller's explicit cap. A cross-origin hop removes the
  credential fields (`Authorization`, `Cookie`, `Proxy-Authorization`) and reports the crossing.
  Every followed hop also removes a caller-supplied `Host` field, including one whose value still
  matches the destination: the destination URL is authoritative, and the request renderer derives
  `Host` from it. Origin compares scheme and host without case and compares effective ports, with
  an implicit HTTP 80 and HTTPS 443 equal to their explicit spellings. No signing, no I/O, and no
  execution happens here.
-/
import Http.Value

namespace Http.Policy.Redirect

open Http

/-- The caller's redirect bounds. -/
structure Limits where
  /-- The most redirects one exchange may follow; every followed hop counts, including the
  first. -/
  maxRedirects : Nat := 10
deriving Repr, BEq, DecidableEq

/-- Why a response's redirect is not followed. -/
inductive Reason where
  /-- The status is not a 3xx redirect. -/
  | notRedirect (code : Nat)
  /-- The status is a 3xx this policy does not follow: 300, 304, 305, 306, or an unknown
  redirect status. -/
  | unsupportedRedirectStatus (code : Nat)
  /-- Following would exceed the caller's redirect cap. -/
  | hopLimit (limit : Nat)
deriving Repr, BEq, DecidableEq

/-- The sanitized request for the next hop, and the facts the caller needs about this hop. -/
structure Next where
  /-- The request to send to the destination: destination URL, adjusted method, body and
  fields, with cross-origin credentials removed. -/
  request : Request
  /-- The number of redirects followed including this one. -/
  followed : Nat
  /-- Whether this hop crossed origins, so the caller must re-supply credentials. -/
  crossOrigin : Bool

/-- What to do with a redirect response. -/
inductive Decision where
  /-- Follow the redirect with the sanitized next request. -/
  | follow (next : Next)
  /-- Do not follow the redirect, for the reported reason. -/
  | notFollowed (reason : Reason)

/-- The statuses a redirect response can be followed on: 301, 302, 303, 307 and 308. -/
def isFollowable (status : Status) : Bool :=
  status.code == 301 || status.code == 302 || status.code == 303
    || status.code == 307 || status.code == 308

/-- Whether the status is in the 3xx redirect class. -/
private def isRedirectStatus (status : Status) : Bool :=
  300 ≤ status.code && status.code < 400

/-- The port that identifies the URL's origin. An implicit HTTP port is 80 and an implicit
HTTPS port is 443; another scheme keeps only the explicit port, so an absent port stays absent.
-/
def effectivePort (u : Url) : Option Nat :=
  match u.port with
  | some port => some port
  | none =>
    match u.scheme.toLower with
    | "http" => some 80
    | "https" => some 443
    | _ => none

/-- Whether two URLs share an origin: scheme and host compare without case, and ports compare
by their effective value. -/
def sameOrigin (a b : Url) : Bool :=
  a.scheme.toLower == b.scheme.toLower
    && a.host.toLower == b.host.toLower
    && effectivePort a == effectivePort b

/-- Whether a field declares the request body's framing. -/
private def isFramingField (h : Header) : Bool :=
  h.nameEq "Content-Length" || h.nameEq "Transfer-Encoding"

/-- Whether a field carries a credential that belongs to the old origin. -/
private def isCredentialField (h : Header) : Bool :=
  h.nameEq "Authorization" || h.nameEq "Cookie" || h.nameEq "Proxy-Authorization"

/-- The fields without body framing declarations, for a request whose body is dropped. -/
private def withoutFraming (headers : Array Header) : Array Header :=
  headers.filter fun h => !isFramingField h

/-- The fields without old-origin credentials. -/
private def withoutCredentials (headers : Array Header) : Array Header :=
  headers.filter fun h => !isCredentialField h

/-- Whether a field is the caller's `Host` field. -/
private def isHostField (h : Header) : Bool :=
  h.nameEq "Host"

/-- The fields without a caller-supplied `Host`: the destination URL is authoritative, and the
request renderer derives `Host` from it. -/
private def withoutHost (headers : Array Header) : Array Header :=
  headers.filter fun h => !isHostField h

/-- Build the request for the next hop: the destination URL, the method and body the status
prescribes, stale framing fields removed when the body is dropped, credentials removed when the
hop crosses origins, and any caller-supplied `Host` field removed so the renderer derives it from
the destination. -/
private def nextRequest (request : Request) (status : Status) (destination : Url)
    (crossOrigin : Bool) : Request :=
  let dropsBody := status.code == 303
    || ((status.code == 301 || status.code == 302) && request.method == Method.post)
  let method :=
    if status.code == 303 then
      if request.method == Method.head then Method.head else Method.get
    else if dropsBody then Method.get
    else request.method
  let body := if dropsBody then ByteArray.empty else request.body
  -- A source is the body's incremental form, so it is preserved exactly when the body is and
  -- cleared when the body is dropped; the next attempt opens a fresh cursor over it.
  let bodySource := if dropsBody then none else request.bodySource
  let headers := if dropsBody then withoutFraming request.headers else request.headers
  let headers := if crossOrigin then withoutCredentials headers else headers
  let headers := withoutHost headers
  { method := method, url := destination, headers := headers, body := body
    bodySource := bodySource }

/-- Decide whether to follow a response's redirect. The status is classified first, so an
unsupported 3xx reports the status rather than the hop count; a followable status is then
checked against the hop cap. `hops` is the number of redirects the caller has already followed,
and a followed decision reports the incremented count. -/
def decide (limits : Limits) (hops : Nat) (request : Request) (status : Status)
    (destination : Url) : Decision :=
  if !isRedirectStatus status then
    .notFollowed (.notRedirect status.code)
  else if !isFollowable status then
    .notFollowed (.unsupportedRedirectStatus status.code)
  else if hops ≥ limits.maxRedirects then
    .notFollowed (.hopLimit limits.maxRedirects)
  else
    let crossOrigin := !sameOrigin request.url destination
    .follow
      { request := nextRequest request status destination crossOrigin
        followed := hops + 1
        crossOrigin := crossOrigin }

end Http.Policy.Redirect

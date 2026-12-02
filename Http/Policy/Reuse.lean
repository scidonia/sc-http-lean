/-
  A pure connection-reuse decision.

  Reuse is a decision about the response body and the connection header, not an action: this
  module opens nothing, drains nothing, and returns no connection. A caller may reuse the
  connection only after the body it already framed is complete and self-delimiting.

  HTTP/1.1 defaults to reusable unless `Connection` lists `close`; HTTP/1.0 defaults to closing
  unless `Connection` lists `keep-alive`, and `close` wins over `keep-alive`. Tokens are matched
  without case across comma-separated lists and repeated fields, ignoring surrounding
  whitespace. A version that is neither 1.0 nor 1.1 fails closed. A close-delimited body is
  never reusable, a no-body response is already complete, and a fixed or chunked body must have
  finished.
-/
import Http.Value

namespace Http.Policy.Reuse

open Http

/-- How much of the response body the caller has framed at the point of the decision. -/
inductive BodyState where
  /-- There is no body to read: a response to `HEAD`, 204, 304, or an informational status. -/
  | noBody
  /-- A `Content-Length` body with `remaining` octets still to read; zero is complete. -/
  | fixed (remaining : Nat)
  /-- A chunked body; `complete` says whether the terminal chunk and trailers arrived. -/
  | chunked (complete : Bool)
  /-- A body that runs until the connection closes. -/
  | untilClose
deriving Repr, BEq, DecidableEq

/-- Why a connection is not reusable. -/
inductive Reason where
  /-- `Connection` carries the `close` token. -/
  | connectionClose
  /-- The response is HTTP/1.0 and does not opt into `keep-alive`. -/
  | http10Default
  /-- The response version is not HTTP/1.0 or HTTP/1.1. -/
  | unsupportedVersion (version : Version)
  /-- The body is delimited by connection close, so its end is the end of the connection. -/
  | closeDelimitedBody
  /-- A fixed or chunked body has not finished. -/
  | incompleteBody
deriving Repr, BEq, DecidableEq

/-- Whether the connection may be reused after this response. -/
inductive Decision where
  /-- The connection may carry another exchange. -/
  | reusable
  /-- The connection must not be reused, for the reported reason. -/
  | notReusable (reason : Reason)
deriving Repr, BEq, DecidableEq

/-- The tokens of one comma-separated field value, trimmed and lowercased. Empty tokens from a
stray delimiter are ignored. -/
private def tokens (value : String) : List String :=
  ((value.splitOn ",").map (fun token => token.trimAscii.toString.toLower)).filter
    (fun token => !token.isEmpty)

/-- Every `Connection` token across the response's fields, so a repeated field is combined
rather than letting the first one hide the second. -/
private def connectionTokens (headers : Array Header) : List String :=
  (headers.toList.map fun header =>
    if header.nameEq "Connection" then tokens header.value else []).flatten

/-- The refusal that the body state forces, if any. -/
private def bodyRefusal? : BodyState → Option Reason
  | .noBody => none
  | .fixed remaining => if remaining == 0 then none else some .incompleteBody
  | .chunked complete => if complete then none else some .incompleteBody
  | .untilClose => some .closeDelimitedBody

/-- Whether the version is HTTP/1.1. -/
private def isHttp11 (version : Version) : Bool :=
  version.major == 1 && version.minor == some 1

/-- Whether the version is HTTP/1.0. -/
private def isHttp10 (version : Version) : Bool :=
  version.major == 1 && version.minor == some 0

/-- Decide whether the connection may be reused after this response. A version that is neither
1.0 nor 1.1 fails closed. A `close` token wins over `keep-alive` and over the version default.
Otherwise HTTP/1.0 is reusable only when it lists `keep-alive`, and the body itself must be
complete and self-delimiting. -/
def decide (version : Version) (headers : Array Header) (body : BodyState) : Decision :=
  let connection := connectionTokens headers
  if !(isHttp11 version || isHttp10 version) then
    .notReusable (.unsupportedVersion version)
  else if connection.contains "close" then
    .notReusable .connectionClose
  else if isHttp10 version && !connection.contains "keep-alive" then
    .notReusable .http10Default
  else
    match bodyRefusal? body with
    | some reason => .notReusable reason
    | none => .reusable

end Http.Policy.Reuse

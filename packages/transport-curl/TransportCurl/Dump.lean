/-
  curl's `-D` header dump: one or more response heads, of which the final non-informational one
  is the response.

  curl writes every head it sees to the dump. An interim `1xx` head precedes the final response
  and is not the response; a proxy or authentication exchange may put one in front of it. The
  dump is read through `Http.Wire`'s head parser, so status-line, field-line, and header-injection
  refusals are the shared ones rather than a second implementation's.

  `parseDump` stops at the final response head. Trailing fields are not represented in its
  result, so this whole-response route cannot deliver them as an `Http.StreamPiece.trailers`
  event; that needs a transport path that reads them.
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Body
import TransportCurl.Error

namespace TransportCurl

open Http
open Http.Wire

/-- The response head in curl's header dump: the final non-informational head. A dump with no
complete head, a malformed head, and a head past the configured bounds are typed refusals. The
body framing is validated separately by the caller, because the request method is part of it. -/
/-
Curl's HTTP/2 status line has no reason-phrase separator (`HTTP/2 200`), while the shared HTTP
status-line parser requires the separator for HTTP/1.x. Normalize that curl-only spelling by
adding an empty reason phrase before handing it to the shared parser; leave every other byte and
status-line form untouched.
-/
private def normalizeReasonlessHttp2 (block : ByteArray) : ByteArray :=
  match findCrlf block with
  | none => block
  | some lineEnd =>
    match String.fromUTF8? (block.extract 0 lineEnd) with
    | none => block
    | some line =>
      match line.splitOn " " with
      | [version, code] =>
        match Version.ofString? version with
        | some version =>
          if version.major >= 2 && code.length == 3 && isDecimal code then
            block.extract 0 lineEnd ++ " ".toUTF8 ++ block.extract lineEnd block.size
          else
            block
        | none => block
      | _ => block

def parseDump (dump : ByteArray) (limits : Limits := {}) : Except Error ResponseHead := Id.run do
  let mut start := 0
  let mut result : Option (Except Error ResponseHead) := none
  while result.isNone do
    match findHeadEnd dump start with
    | none =>
      result := some (.error (.protocolError
        s!"the header dump has no complete head block ({dump.size} bytes)"))
    | some index =>
      match parseHeadBlock limits
          (normalizeReasonlessHttp2 (dump.extract start (index + 4))) with
      | .error wireError =>
        result := some (.error (.protocolError
          s!"the response head is not valid: {reprStr wireError}"))
      | .ok head =>
        if head.status.isInformational then
          start := index + 4
        else
          result := some (.ok head)
  return result.getD (.error (.protocolError "the header dump scan stopped without a result"))

end TransportCurl

/-
  The values the wire codecs share: the caller's limits, the typed refusals, the parsed response
  head, and the body framing a response announces.

  The wire codecs never fall back to a plausible default. A head that does not parse, and a body
  framing that is ambiguous, are typed errors: guessing a framing is how request smuggling works
  (RFC 9112 §6.3).
-/
import Http.Value

namespace Http.Wire

open Http

/-- The bounds a caller sets for one response.

`maxHeadBytes` counts octets from the first byte through the terminating CRLFCRLF, inclusive.
`maxHeaderFields` counts field lines, excluding the status line and the terminating line.
`maxBodyBytes` bounds the body bytes a bounded whole-response call may assemble; it does not
affect head parsing or the incremental decoder. -/
structure Limits where
  /-- The most head octets that may be retained, through the terminating CRLFCRLF. -/
  maxHeadBytes : Nat := 1048576
  /-- The most field lines a head or a trailer section may carry. -/
  maxHeaderFields : Nat := 128
  /-- The most assembled whole-response body octets a bounded call may retain. The default is
  1 MiB (1,048,576 octets); a caller may raise or lower it per call. -/
  maxBodyBytes : Nat := 1048576
deriving Repr, BEq, DecidableEq

/-- The shared default maximum assembled whole-response body size: the default of
`Limits.maxBodyBytes`, 1 MiB (1,048,576 octets). It is the finite bound the bounded
whole-response operations apply when the caller selects none, and it has no unbounded
counterpart. -/
def defaultMaxBodyBytes : Nat := ({} : Limits).maxBodyBytes

/-- Why a wire input is not a message: a header that could inject, a malformed head, or a body
framing that cannot be decided. -/
inductive WireError where
  /-- A field name or value is not safe to write or was not safe to read. -/
  | invalidHeader (error : HeaderError)
  /-- A request target is not an origin-form target, or carries a character a request line cannot
  hold. -/
  | invalidRequestTarget (target : String)
  /-- The URL has no host, so no `Host` authority can be derived for the request. -/
  | emptyHost
  /-- The request carries more than one `Host` field. -/
  | duplicateHost
  /-- A caller's `Host` does not name the URL's authority. -/
  | conflictingHost (caller expected : String)
  /-- The request carries `Transfer-Encoding`, which this renderer does not encode. -/
  | requestTransferEncoding
  /-- The request asks for an upgrade connection mode but carries no `Upgrade` field naming the
  protocol to switch to. -/
  | missingUpgrade
  /-- The input ended before a complete response head arrived. -/
  | headIncomplete
  /-- The response head is larger than `Limits.maxHeadBytes`. -/
  | headTooLarge (limit : Nat)
  /-- A chunk-size line, chunk-data terminator, or trailer line was retained past
  `Limits.maxHeadBytes`. -/
  | lineTooLarge (limit : Nat)
  /-- The head or a trailer section carries a line feed that is not part of a CRLF. -/
  | bareLf
  /-- A head block is structurally malformed. -/
  | malformedHead (detail : String)
  /-- A status line is not a status line. -/
  | malformedStatusLine (detail : String)
  /-- The status-line version token is not `HTTP/<major>[.<minor>]`. -/
  | invalidVersion (token : String)
  /-- The status code is not decimal. -/
  | invalidStatusCode (text : String)
  /-- The status code is outside 100 through 999. -/
  | statusOutOfRange (code : Nat)
  /-- A field line is not a field line. -/
  | malformedFieldLine (detail : String)
  /-- A field line starts with whitespace: obsolete line folding. -/
  | obsFold
  /-- The head carries more than `Limits.maxHeaderFields` field lines. -/
  | tooManyHeaderFields (limit : Nat)
  /-- More than one `Content-Length` field is present. -/
  | duplicateContentLength
  /-- `Content-Length` is not a decimal number. -/
  | invalidContentLength (text : String)
  /-- A caller's `Content-Length` does not equal the request body's byte count. -/
  | mismatchedContentLength (declared actual : Nat)
  /-- `Content-Length` and `Transfer-Encoding` are both present. -/
  | conflictingFraming
  /-- The transfer codings are neither exactly `chunked` nor `identity, chunked`. -/
  | unsupportedTransferCoding (codings : Array String)
  /-- A chunk-size line is not hexadecimal, or a chunk size is zero where data is expected. -/
  | invalidChunkSize (text : String)
  /-- Chunk data is not followed by CRLF. -/
  | chunkDataNotCrlf
  /-- The framing needs more body bytes than the input supplied. -/
  | bodyTooShort (remaining : Nat)
  /-- The assembled response body would exceed the selected body bound `limit`, in octets. The
  over-limit piece is refused before it is retained or joined, and the carried `limit` is the
  bound the caller selected for that call. -/
  | bodyTooLarge (limit : Nat)
  /-- The input ended inside a chunked body. -/
  | chunkIncomplete
  /-- Bytes follow the end of the message, either in the same input or in a later transition.
  One exchange owns one message. -/
  | trailingBytes (count : Nat)
  /-- The decoder reached a phase the framing grammar does not contain. -/
  | malformedFraming (detail : String)
  /-- The response is `101 Switching Protocols`. This package reads and frames one HTTP/1.1
  response; it does not implement a protocol upgrade, so neither a framing nor a head is
  selected for this status. -/
  | unsupportedProtocolSwitch
deriving Repr, BEq, DecidableEq

/-- A response head: the status line and the fields, without body bytes. -/
structure ResponseHead where
  version : Version
  status : Status
  headers : Array Header := #[]
deriving Repr, BEq

/-- How the rest of a response body is framed. -/
inductive BodyFraming where
  /-- There is no body: a HEAD request, 204, or 304. -/
  | noBody
  /-- A `Content-Length` count of bytes still to read. -/
  | fixed (remaining : Nat)
  /-- Chunked transfer coding. -/
  | chunked
  /-- The body runs to the end of the connection. -/
  | untilClose
deriving Repr, BEq, DecidableEq

end Http.Wire

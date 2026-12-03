/-
  The head codecs: an origin-form request head written from a `Request`, and one response head
  read from bytes.

  The request head carries the method and the origin-form target (`path` plus query) in the
  request line, with HTTP/1.1 bound there. Every header is re-checked before it is written, so a
  value that could inject a second field never reaches the bytes. Scheme, authority, and the
  managed framing headers are the caller's or the exchange engine's decision, not this encoder's.

  The response entry returns the parsed head and the bytes that follow it. A head that has not
  completed, a malformed one, and one past the configured bounds are typed errors.
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Body

namespace Http.Wire

open Http

/-- A field value's octets: each character's code point is written as the octet of the same code
point, so a `Header.value` holding `U+0080` writes the single octet `0x80` rather than its UTF-8
pair. Every value written here has passed `Header.of?` or `Header.validate`, so each character is
one octet. -/
private def fieldValueBytes (value : String) : ByteArray :=
  ByteArray.mk (value.toList.map (fun c => UInt8.ofNat c.toNat)).toArray

/-- What the request asks the peer to do with the connection after the exchange. The renderer
decides the generated `Connection` field from it; no caller-supplied field is copied through. -/
inductive ConnectionMode where
  /-- Ask the peer to close the connection: exactly one generated `Connection: close` field. -/
  | closing
  /-- Leave the connection open for a later exchange: the generated `Connection: close` field is
  omitted and no `Connection` field is written. -/
  | keepAlive
deriving Repr, BEq, DecidableEq

/-- Render an origin-form request head: the request line, one `Host` bound to the URL authority,
the caller's pass-through fields, one canonical `Content-Length` when the exchange needs one, and
exactly one `Connection: close` in the closing mode.

The connection mode is a rendering parameter, not a byte edit: the closing mode writes the
generated field, and the keep-alive mode omits it entirely. `Host`, `Content-Length`,
`Transfer-Encoding`, and `Connection` are managed fields. A caller may name the URL's host and
port once, and may state the body's byte count once; anything else is a typed refusal rather than
a silently normalized field. A caller-supplied `Connection` field is managed in both modes and is
never copied through, so a keep-alive render carries no `Connection` field at all. A request that
carries `Transfer-Encoding` is refused because this renderer never writes a chunked request body.

The `Host` authority derived from the URL uses `Url.authorityHost` to bracket colon-bearing host
text, then appends the decimal port. It is validated through `Header.of? "Host"` before it is
compared with a caller field or written, so a directly constructed `Url` whose host carries a
field control character is refused with `.invalidHeader` rather than emitting a second field or
message.

A field value is written from its octet carrier: each `Header.value` character leaves as the
octet of its own code point, never as its UTF-8 encoding, so a value that arrived as a raw
`0x80` leaves as that same single octet. A field name is ASCII by construction, and the request
line, `Host`, `Content-Length`, and `Connection` are written from ASCII text.

The target is the complete origin-form target, path plus raw query. A literal `#` is data the
`Url` preserves, because this type carries a request target rather than a document reference, but
in a request line it would begin a fragment, which origin-form does not carry. A target
containing one is therefore refused with `.invalidRequestTarget` carrying the complete target and
writes no bytes; it is never stripped or percent-encoded, since rewriting the target would send a
resource the caller did not name. An encoded `%23` is the ordinary data octet `#` and is written
unchanged. -/
def renderRequestHead (request : Request) (connection : ConnectionMode := .closing) :
    Except WireError ByteArray := do
  if request.url.host.isEmpty then
    throw .emptyHost
  let path := if request.url.path.isEmpty then "/" else request.url.path
  let target := path ++ request.url.query.render
  if !target.startsWith "/" then
    throw (.invalidRequestTarget target)
  if target.toList.any (fun c => c == '#') then
    throw (.invalidRequestTarget target)
  for c in target.toList do
    let n := c.toNat
    if n < 0x21 || n > 0x7E then
      throw (.invalidRequestTarget target)
  let authority := Url.authorityHost request.url.host ++
    (match request.url.port with
     | some port => ":" ++ toString port
     | none => "")
  match Header.of? "Host" authority with
  | .error error => throw (.invalidHeader error)
  | .ok _ => pure ()
  let hosts := headerValues request.headers "host"
  if hosts.size > 1 then
    throw .duplicateHost
  match hosts[0]? with
  | some caller =>
    if caller.trimAscii.toString.toLower != authority.toLower then
      throw (.conflictingHost caller authority)
  | none => pure ()
  if request.headers.any (fun h => h.nameEq "transfer-encoding") then
    throw .requestTransferEncoding
  let lengths := headerValues request.headers "content-length"
  if lengths.size > 1 then
    throw .duplicateContentLength
  let callerLength? ←
    match lengths[0]? with
    | none => pure none
    | some text =>
      let trimmed := text.trimAscii.toString
      if !isDecimal trimmed then
        throw (.invalidContentLength text)
      else
        match trimmed.toNat? with
        | none => throw (.invalidContentLength text)
        | some declared =>
          if declared != request.body.size then
            throw (.mismatchedContentLength declared request.body.size)
          else
            pure (some declared)
  let mut lines : Array ByteArray :=
    #[String.toUTF8 s!"{request.method.toString} {target} HTTP/1.1"]
  lines := lines.push (String.toUTF8 "Host: " ++ fieldValueBytes authority)
  for header in request.headers do
    let managed := header.nameEq "host" || header.nameEq "content-length"
      || header.nameEq "transfer-encoding" || header.nameEq "connection"
    if managed then
      pure ()
    else
      match header.validate with
      | .error e => throw (.invalidHeader e)
      | .ok () =>
        lines := lines.push
          (header.name.toUTF8 ++ String.toUTF8 ": " ++ fieldValueBytes header.value)
  if request.body.size > 0 || request.method == .post || request.method == .put
      || request.method == .patch || callerLength?.isSome then
    lines := lines.push (String.toUTF8 s!"Content-Length: {request.body.size}")
  match connection with
  | .closing => lines := lines.push (String.toUTF8 "Connection: close")
  | .keepAlive => pure ()
  let crlf := String.toUTF8 "\r\n"
  let mut pieces : Array ByteArray := #[]
  for line in lines do
    pieces := pieces.push line
    pieces := pieces.push crlf
  pure (concatBytes (pieces.push crlf))

/-- Parse one response head and return it with the bytes after it. An input that ends inside the
head is `.headIncomplete`; bytes that follow the head are returned as the remainder for the body
reader or the connection owner. -/
def parseResponseHead (limits : Limits) (input : ByteArray) :
    Except WireError (ResponseHead × ByteArray) :=
  match scanHead limits input with
  | .error e => .error e
  | .ok (.incomplete _) => .error .headIncomplete
  | .ok (.complete head rest) => .ok (head, rest)

end Http.Wire

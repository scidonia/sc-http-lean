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
  /-- Ask the peer to switch protocols: exactly one generated `Connection: Upgrade` field. The
  request must carry at least one `Upgrade` field naming the protocol the caller wants; a
  caller-supplied `Connection` field is still stripped. -/
  | upgrade
deriving Repr, BEq, DecidableEq

/-- Parse a caller's single `Content-Length` field, when present. Duplicate counts and a count
that is not ASCII decimal text are refused here; whether the number agrees with the body form is
the caller's check. -/
private def callerContentLength? (request : Request) : Except WireError (Option Nat) := do
  let lengths := headerValues request.headers "content-length"
  if lengths.size > 1 then
    throw .duplicateContentLength
  match lengths[0]? with
  | none => pure none
  | some text =>
    let trimmed := text.trimAscii.toString
    if !isDecimal trimmed then
      throw (.invalidContentLength text)
    else
      match trimmed.toNat? with
      | none => throw (.invalidContentLength text)
      | some declared => pure (some declared)

/-- The framing lines a whole-body request needs: its caller count checked against the array's
byte count, then one canonical `Content-Length` where the request needs one. -/
private def wholeBodyFraming (request : Request) : Except WireError (Array ByteArray) := do
  let callerLength? ← callerContentLength? request
  match callerLength? with
  | some declared =>
      if declared != request.body.size then
        throw (.mismatchedContentLength declared request.body.size)
  | none => pure ()
  if request.body.size > 0 || request.method == .post || request.method == .put
      || request.method == .patch || callerLength?.isSome then
    pure #[String.toUTF8 s!"Content-Length: {request.body.size}"]
  else
    pure #[]

/-- The framing lines a source-backed request needs: its declared length as `Content-Length` when
known, or generated chunked framing when not. A caller count must agree with a known declaration;
beside an unknown length it conflicts with the chunked framing this renderer would write. -/
private def sourceBodyFraming (request : Request) (source : BodySource) :
    Except WireError (Array ByteArray) := do
  let callerLength? ← callerContentLength? request
  match source.length with
  | some declared =>
      match callerLength? with
      | some caller =>
          if caller != declared then
            throw (.mismatchedContentLength caller declared)
      | none => pure ()
      pure #[String.toUTF8 s!"Content-Length: {declared}"]
  | none =>
      match callerLength? with
      | some _ => throw .conflictingFraming
      | none => pure ()
      pure #[String.toUTF8 "Transfer-Encoding: chunked"]

/-- The `Host` authority a request head writes for `url`: `Url.authorityHost url.host` with the
decimal port appended only when the URL carries one. `renderRequestHead` computes its `Host` value
with this function, so a caller that reads it sees the value the head writes. It composes the
written value rather than validating it: a control-bearing host text is still refused at
`renderRequestHead`. -/
def requestAuthority (url : Url) : String :=
  Url.authorityHost url.host ++
    (match url.port with
     | some port => ":" ++ toString port
     | none => "")

/-- The origin-form target a request head writes for `url`: the path, `/` when the path is empty,
followed by the query's own rendered text. `renderRequestHead` computes its request-line target
with this function, so a caller that reads it sees the value the request line writes. It composes
the written value rather than validating it: a target the renderer cannot write is still returned
unchanged here and refused there. -/
def requestTarget (url : Url) : String :=
  (if url.path.isEmpty then "/" else url.path) ++ url.query.render

/-- Render the request line, `Host`, the caller's pass-through fields, and the framing lines the
body form supplies, then close the head with its connection field. -/
private def renderHeadWithFraming (request : Request) (connection : ConnectionMode)
    (framing : Except WireError (Array ByteArray)) : Except WireError ByteArray := do
  if request.url.host.isEmpty then
    throw .emptyHost
  let target := requestTarget request.url
  if !target.startsWith "/" then
    throw (.invalidRequestTarget target)
  if target.toList.any (fun c => c == '#') then
    throw (.invalidRequestTarget target)
  for c in target.toList do
    let n := c.toNat
    if n < 0x21 || n > 0x7E then
      throw (.invalidRequestTarget target)
  let authority := requestAuthority request.url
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
  let framing ← framing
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
  for line in framing do
    lines := lines.push line
  match connection with
  | .closing => lines := lines.push (String.toUTF8 "Connection: close")
  | .keepAlive => pure ()
  | .upgrade =>
      if (headerValues request.headers "upgrade").isEmpty then
        throw .missingUpgrade
      else
        lines := lines.push (String.toUTF8 "Connection: Upgrade")
  let crlf := String.toUTF8 "\r\n"
  let mut pieces : Array ByteArray := #[]
  for line in lines do
    pieces := pieces.push line
    pieces := pieces.push crlf
  pure (concatBytes (pieces.push crlf))

/-- Render an origin-form request head: the request line, one `Host` bound to the URL authority,
the caller's pass-through fields, one canonical body-framing field, and exactly one
`Connection: close` in the closing mode.

The connection mode is a rendering parameter, not a byte edit: the closing mode writes the
generated field, the keep-alive mode omits it entirely, and the upgrade mode writes exactly one
generated `Connection: Upgrade`. The upgrade mode requires the request to carry at least one
caller `Upgrade` field, so an upgrade head never promises a switch the request does not name; a
request without one is refused with `.missingUpgrade` and no bytes. `Host`, `Content-Length`,
`Transfer-Encoding`, and `Connection` are managed fields. A caller may name the URL's host and
port once, and may state the body's byte count once; anything else is a typed refusal rather than
a silently normalized field. A caller-supplied `Connection` field is managed in every mode and is
never copied through, so a keep-alive render carries no `Connection` field at all and upgrade
renders carry only the generated one.

A whole-body request keeps its established framing: `Content-Length` carries the array's byte
count when the body or method needs one. A source-backed request is framed from the source's own
declared length: `Content-Length` carries that count when the source knows it, and
`Transfer-Encoding: chunked` is written when it does not. A caller-supplied `Content-Length` must
agree with a known source length, duplicate counts are refused, and a caller-supplied count beside
an unknown-length source is refused as `.conflictingFraming` because the generated chunked framing
would contradict it. A caller-supplied `Transfer-Encoding` is refused with
`.requestTransferEncoding` because this renderer is the only writer of the request body's framing;
that error names a caller field, not the generated chunked framing this renderer now writes for an
unknown-length source.

The two body forms are exclusive. This is a low-level renderer: `Engine.start` refuses a request
that carries both a nonempty `body` and a `bodySource` with a typed failure before calling it, and
no supported route reaches this renderer with both. A caller that invokes this renderer directly
must supply at most one form; the renderer emits the source framing when a source is present.

The `Host` authority and the origin-form target are computed with `requestAuthority` and
`requestTarget`, so a caller reading either accessor sees the value this renderer writes. The
authority brackets colon-bearing host text with `Url.authorityHost`, then appends the decimal
port; it is validated through `Header.of? "Host"` before it is compared with a caller field or
written, so a directly constructed `Url` whose host carries a field control character is refused
with `.invalidHeader` rather than emitting a second field or message.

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
    Except WireError ByteArray :=
  match request.bodySource with
  | some source => renderHeadWithFraming request connection (sourceBodyFraming request source)
  | none => renderHeadWithFraming request connection (wholeBodyFraming request)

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

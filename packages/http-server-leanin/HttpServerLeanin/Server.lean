import HttpServerLeanin.Context
import HttpServerLeanin.Dispatch
import HttpServerLeanin.Upgrade
import Http.H1
import Http.Server
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Error
import LeanIn.Task.Registry

namespace HttpServerLeanin

open Http
open HttpServerLeanin.Dispatch

abbrev SharedHandler (Context : Type) :=
  Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- A request body on a pinned route: each pull is a `Pinned` computation over the accepted
connection, so the handler issues the read on the connection's own worker lane and waits there for
the peer's bytes. -/
structure PinnedBodyReader where
  /-- The next observation from the request body. -/
  next : LeanIn.Runtime.Pinned Http.BodyRead

/-- A request as a pinned route delivers it to a `PinnedHandler`: the head as it arrived, and a
live cursor over the body bytes on the connection's owner lane. -/
structure PinnedRequest where
  /-- The parsed head. -/
  head : Http.H1.RequestHead
  /-- A live cursor over the request body. -/
  body : PinnedBodyReader

/-- A handler on a pinned route: the caller's own handler context and the request, in the pinned
effect. The request body's pulls and the handler's later work are the accepted connection's
owner-lane operations, and the context is the caller's value rather than `ServerContext`, so the
caller-loop pool is not exposed to a pinned route. -/
abbrev PinnedHandler (Context : Type) :=
  Context → PinnedRequest → LeanIn.Runtime.Pinned Http.Server.Response

/-- A handover on a pinned route: the response head the route writes, and the pinned continuation
that takes the connection out of HTTP dispatch. The continuation receives the bytes the route had
already read past the request head and a channel over the same accepted connection, and runs on
that connection's owner lane, so it must not parse HTTP: those bytes belong to the new protocol. -/
structure PinnedHandover (Channel : Type) where
  /-- The response head the route writes before the continuation runs. A handover is an upgrade,
  so the route admits it only as `101 Switching Protocols`. -/
  response : Http.Server.Response
  /-- The scoped continuation over the connection, run once after the head is written. -/
  continuation : ByteArray → Channel → LeanIn.Runtime.Pinned Unit

/-- What a pinned upgrade-capable handler returns for one request: an ordinary response the route
writes while the HTTP request loop continues, or a handover that takes the connection out of that
loop. -/
inductive PinnedHandlerResult (Channel : Type) where
  /-- The response the route writes; the connection stays an HTTP connection. -/
  | response (response : Http.Server.Response)
  /-- The handover: the route writes the response head and runs the continuation, and parses no
  further HTTP request on this connection. -/
  | handover (handover : PinnedHandover Channel)

/-- A pinned upgrade-capable handler: like `PinnedHandler`, but it may hand its connection to a
scoped pinned continuation. -/
abbrev PinnedUpgradeHandler (Context Channel : Type) :=
  Context → PinnedRequest → LeanIn.Runtime.Pinned (PinnedHandlerResult Channel)

/-- The bounds one serving route applies to each request's head, field lines, and body. The head
and field caps default to the wire codec's own defaults; the body cap defaults to `none`, which
leaves the request body unbounded as these routes have always left it. A caller opts into a
decoded request-body byte limit with `.some n`. `Http.Wire.Limits.maxBodyBytes` is not this cap:
that wire value bounds bounded whole-response assembly and keeps that meaning here. -/
structure RequestLimits where
  /-- The most request-head octets that may be retained, through the terminating CRLFCRLF. -/
  maxHeadBytes : Nat := ({} : Http.Wire.Limits).maxHeadBytes
  /-- The most field lines a request head or a chunked trailer section may carry. -/
  maxHeaderFields : Nat := ({} : Http.Wire.Limits).maxHeaderFields
  /-- The most decoded request-entity octets one request may deliver; `none` leaves the body
  unbounded. Exactly the cap is accepted, and the first octet over it is refused. -/
  maxBodyBytes : Option Nat := none
deriving Repr, BEq, DecidableEq

namespace RequestLimits

/-- The wire bounds these request limits select. The head and field caps are the caller's; the
wire's `maxBodyBytes` keeps its whole-response meaning, so request-body capping is applied by the
route rather than by the shared decoder. -/
private def wire (requestLimits : RequestLimits) : Http.Wire.Limits :=
  { maxHeadBytes := requestLimits.maxHeadBytes
    maxHeaderFields := requestLimits.maxHeaderFields }

end RequestLimits

/-- Lift one `IO` action into the route's failing task effect: an exception becomes the
computation's error value rather than escaping the carrier.

Mapping note: the hand-written CPS constructor is replaced by the library lift
`EAsync.ofAsync (Async.ofIO …)` over an action that catches `IO` exceptions with
`EIO.catchExceptions`, followed by the `EAsync` monad's error match. The action runs in the caller's
`Task.Ctx` verbatim and no `awaitOp` context is synthesized; a caught exception is returned as the
computation's error value and never escapes the carrier. -/
private def liftIO {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α := do
  let result ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO
    (EIO.catchExceptions (Except.ok <$> action)
      (fun (error : IO.Error) =>
        (pure (Except.error error) : BaseIO (Except IO.Error α)))))
  match result with
  | .ok value => pure value
  | .error error => throw error

/-- The width of a route's blocking pool, which serves an unknown-length response body: such a
producer may wait indefinitely between pieces — a kept-open event stream is the ordinary case — so
its `openReader` and every `next` pull run on a pool thread and the carrier that would otherwise be
parked inside the producer stays free for the next connection. Several unknown-length streams may
be waiting on their producers at the same time, so the width is more than one: one blocked provider
must not hold up another streaming body. The pool is the route's, created with the route and shut
down after the group call finishes; `shutdownAndWait` waits for every pool worker to exit and drain
its queue, so a job that never returns makes this wait unbounded. The three pinned routes (`serve`,
`serveUpgrade`, and `serveDispatched`) send every response body source's IO work through the pool
whatever its framing — the mailbox selection sends response-source work through the pool the same
way — so no producer's blocking IO parks its connection's owner lane. -/
private def streamingPoolWidth : Nat := 4

/-- Whether a header with this name is already present, matched case-insensitively. -/
private def hasHeader (headers : Array Http.Header) (name : String) : Bool :=
  headers.any fun header => header.nameEq name

/-- Whether a `Connection` field's value names the `close` option among its comma-separated
options, matched case-insensitively. -/
private def connectionHasClose (headers : Array Http.Header) : Bool :=
  headers.any fun header =>
    header.nameEq "connection" &&
      (header.value.splitOn ",").any (fun option =>
        option.trimAscii.toString.toLower == "close")

/-- Whether the route may reuse this connection after the current exchange. Persistence here is
HTTP/1.1 on both sides: an HTTP/1.0 request, or a handler response that names any version other
than HTTP/1.1, ends the connection, and either side may ask to close. -/
private def reusableConnection (head : Http.H1.RequestHead) (response : Http.Server.Response) :
    Bool :=
  head.version == Version.http11
    && response.version == Version.http11
    && !connectionHasClose head.headers
    && !connectionHasClose response.headers

/-- Build one response header, or report loudly on a name or value this wire cannot carry. -/
private def makeHeaderValue (name value : String) : Except IO.Error Http.Header :=
  match Http.Header.of? name value with
  | .ok header => .ok header
  | .error error =>
      .error (.userError s!"invalid response header {name}: {reprStr error}")

/-- Build one response header, or fail loudly on a name or value this wire cannot carry. -/
private def makeHeader (name value : String) :
    LeanIn.Task.EAsync IO.Error Http.Header :=
  match makeHeaderValue name value with
  | .ok header => pure header
  | .error error => throw error

/-! ## Reading the request head -/

/-- What one head read observed: a clean end of the connection between requests, a head over the
route's configured head-byte or field-count bound, or a parsed head with the bytes after it. -/
private inductive HeadRead where
  /-- The peer closed between requests without starting another request. -/
  | endOfConnection
  /-- No complete head fits the configured head-byte cap, or the head carries more field lines
  than the configured cap. The route answers 431 and closes before dispatching. -/
  | limit
  /-- A parsed head and the bytes after it, for the body reader. -/
  | ok (head : Http.H1.RequestHead) (rest : ByteArray)

/-- Read one request head from `input`, receiving more bytes while the head is incomplete.
Bytes after the head are returned for the body reader. `.endOfConnection` is a clean end of the
connection between requests: the peer closed without starting another request, which ends the
connection without a response. A head over the configured bounds is reported as `.limit`; every
other malformed head is a loud failure. -/
private partial def readHead? (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (requestLimits : RequestLimits) (input : ByteArray) :
    LeanIn.Task.EAsync IO.Error HeadRead := do
  match Http.H1.parseRequestHead requestLimits.wire input with
  | .ok (head, rest) => pure (.ok head rest)
  | .error error =>
      match error with
      | .headTooLarge _ => pure .limit
      | .tooManyHeaderFields _ => pure .limit
      | .headIncomplete =>
          match ← LeanIn.Runtime.Conn.recv conn hooks (65536 : UInt64) with
          | none =>
              if input.isEmpty then pure .endOfConnection
              else throw (.userError "the peer closed before a complete request head arrived")
          | some bytes => readHead? conn hooks requestLimits (input ++ bytes)
      | _ => throw (.userError s!"malformed request head: {reprStr error}")

/-! ## Route-level request framing

  A parsed head is not yet a message whose body this route can read: the framing fields are
  validated before the handler is invoked and before any body byte is consumed. `serve`,
  `serveUpgrade`, `serveDispatched` (both selections), and `serveShared` all reject the same invalid
  framing before dispatch. The shared framing verdict reports every refusal as one wire error, so
  the route maps that verdict to the status the client observes and closes the connection in every
  case. A request the client got wrong — a malformed or duplicated `Content-Length`, a
  `Content-Length` together with `Transfer-Encoding`, a transfer-coding list that does not end in
  `chunked`, or a `chunked` coding
  before the final one — is answered with 400. A final `chunked` preceded by a coding this server does
  not decode is answered with 501.

  `Transfer-Encoding` is defined only for HTTP/1.1. The shared framing verdict reads the framing
  fields alone, so a request that names another version and carries the field is refused here. -/

/-- The status a route answers when the request's framing fields are not one it can process, or
`none` when they are. The final transfer coding decides whether the body's framing is one this
server can be asked to read: a list that does not end in `chunked` is a request the client framed
wrongly (400), as is a `chunked` coding placed before the final one. A final `chunked` preceded by
a coding this server does not decode is a capability it does not implement (501). -/
private def framingRefusal? (head : Http.H1.RequestHead) : Option Http.Status :=
  let transferEncoding := Http.Wire.headerValues head.headers "transfer-encoding"
  if !transferEncoding.isEmpty && head.version != Version.http11 then
    some { code := 400 }
  else
    match Http.H1.requestBodyFraming head with
    | .ok _ => none
    | .error (.unsupportedTransferCoding codings) =>
        let codings := codings.toList
        let preceding := codings.dropLast
        if codings.getLast? != some "chunked" then
          some { code := 400 }
        else if preceding.any (fun coding => coding == "chunked") then
          some { code := 400 }
        else some { code := 501 }
    | .error _ => some { code := 400 }

/-- The final response a route writes for a request it refuses before reading its body: the
request's own version, the refusal status, no body, and a close. -/
private def refusalResponse (head : Http.H1.RequestHead) (status : Http.Status) :
    Http.Server.Response :=
  { version := head.version, status := status, headers := #[], body := none }

/-- The body length the head declares before any body byte is read. A chunked body's decoded
length is not known in advance, and a body with no framing declares none. -/
private def declaredBodyLength? (head : Http.H1.RequestHead) : Option Nat :=
  match Http.H1.requestBodyFraming head with
  | .ok (.fixed length) => some length
  | _ => none

/-- Whether the configured request-body cap refuses this head's declared fixed length before the
handler is invoked. A chunked or absent framing cannot be decided from the head alone. -/
private def fixedBodyOverLimit (requestLimits : RequestLimits)
    (head : Http.H1.RequestHead) : Bool :=
  match requestLimits.maxBodyBytes, declaredBodyLength? head with
  | some maxBytes, some length => length > maxBytes
  | _, _ => false

/-- The final response a route writes for a request head over its configured head-byte or
field-count bound before any request is parsed: 431 Request Header Fields Too Large, no body, and
a close. The route writes the connection field itself. -/
private def headLimitRefusal : Http.Server.Response :=
  { version := Version.http11, status := { code := 431 }, headers := #[], body := none }

/-! ## The buffered route's request and response bodies

  The caller-owned route keeps the whole request body in memory and drains the handler's whole
  response body before writing. These helpers are that route's; `serve`, `serveUpgrade`, and
  `serveDispatched`'s inline selection stream both bodies instead, while `serveDispatched`'s mailbox
  selection buffers the request body before dispatch and still streams the response. -/

/-- Refuse a decoded request-body piece that would carry the request past its configured byte
cap, naming the cap. Exactly the cap is accepted; the first octet over it is refused. -/
private def checkBodyLimit (requestLimits : RequestLimits) (received : Nat)
    (bytes : ByteArray) : LeanIn.Task.EAsync IO.Error Unit :=
  match requestLimits.maxBodyBytes with
  | some maxBytes =>
      if received + bytes.size > maxBytes then
        throw (.userError
          s!"the request body exceeds the configured limit of {maxBytes} bytes")
      else pure ()
  | none => pure ()

/-- The buffered route's completed body read: the body and the bytes after it, or a chunked
trailer section over the configured field cap, which the route refuses before dispatch. A
malformed or truncated body stays a loud failure. -/
private inductive BufferedBody where
  /-- The completed body and the bytes after it, for the next request on the connection. -/
  | ok (body : ByteArray) (rest : ByteArray)
  /-- The chunked trailer section carried more field lines than the configured field cap. -/
  | trailerLimit

/-- Drive the incremental request-body decoder over `input`, receiving more bytes while the
framing is incomplete and accumulating the decoded pieces. -/
private partial def readBodyPieces (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (requestLimits : RequestLimits) (state : Http.Wire.RequestBody.State) (input : ByteArray)
    (pieces : Array ByteArray) (received : Nat) :
    LeanIn.Task.EAsync IO.Error BufferedBody := do
  match Http.Wire.RequestBody.step requestLimits.wire state input with
  | .data bytes next =>
      checkBodyLimit requestLimits received bytes
      readBodyPieces conn hooks requestLimits next ByteArray.empty
        (pieces.push bytes) (received + bytes.size)
  | .completed bytes _trailers rest =>
      checkBodyLimit requestLimits received bytes
      pure (.ok (Http.Wire.concatBytes (pieces.push bytes)) rest)
  | .needMore next =>
      match ← LeanIn.Runtime.Conn.recv conn hooks (65536 : UInt64) with
      | none =>
          match Http.Wire.RequestBody.endOfInput next with
          | .completed bytes _trailers rest =>
              checkBodyLimit requestLimits received bytes
              pure (.ok (Http.Wire.concatBytes (pieces.push bytes)) rest)
          | .error error =>
              throw (.userError s!"request body framing refused: {reprStr error}")
          | _ =>
              throw (.userError
                "the request body decoder did not complete at end of input")
      | some bytes =>
          readBodyPieces conn hooks requestLimits next bytes pieces received
  | .error (.tooManyHeaderFields _) => pure .trailerLimit
  | .error error =>
      throw (.userError s!"request body framing refused: {reprStr error}")

/-- Read one request body from `input`, receiving more bytes while the declared framing is
incomplete. Each decoded piece is checked against the configured body cap before it is retained,
so the route never buffers entity octets beyond that cap. The bytes beyond the completed body are
returned for the next request on the connection; a trailer section over the field cap is
reported as `.trailerLimit` rather than as a malformed body. -/
private partial def readBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (requestLimits : RequestLimits) (head : Http.H1.RequestHead) (input : ByteArray) :
    LeanIn.Task.EAsync IO.Error BufferedBody := do
  let state ←
    match Http.H1.requestBodyDecoder head with
    | .ok state => pure state
    | .error error =>
        throw (.userError s!"request body framing refused: {reprStr error}")
  readBodyPieces conn hooks requestLimits state input #[] 0

/-- A request body reader over already-received bytes: one piece, then the end. -/
private def readerOver (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Http.BodyReader := do
  let consumed : IO.Ref Bool ← liftIO (IO.mkRef false)
  return {
    next := do
      let already ← consumed.modifyGet fun done => (done, true)
      if already || bytes.isEmpty then pure .end
      else pure (.piece bytes)
  }

/-- Pull a response body reader to its end, concatenating its pieces in delivery order. A
reader that reports an error fails the route rather than yielding a partial body. -/
private partial def drainReader (reader : Http.BodyReader) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  match ← liftIO reader.next with
  | .piece piece => drainReader reader (acc ++ piece)
  | .end => pure acc
  | .error detail =>
      throw (.userError s!"the response body source failed: {detail}")

/-- Drain a response body source into one body array. -/
private def drainBodySource (source : Http.BodySource) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let reader ← liftIO source.openReader
  drainReader reader ByteArray.empty

/-! ## The final-response status policy

  These final-response writers emit one response and do not implement interim responses or
  protocol handover. The explicit `serveUpgrade` handover branch is handled separately; an
  informational status returned as an ordinary response is refused before any response byte is
  written. A 205 response carries no content: its handler body source is never opened, the
  framing is `Content-Length: 0` unless the handler already declared a zero, and any other
  declared length is refused before the head. -/

/-- The handler's declared `Content-Length`, or a loud failure for more than one field or a value
that is not a decimal count. A response carries at most one `Content-Length`, so even two identical
fields are refused rather than folded into one. -/
private def declaredContentLengthValue (headers : Array Http.Header) :
    Except IO.Error (Option Nat) :=
  let values := headers.filterMap fun header =>
    if header.nameEq "content-length" then some header.value else none
  if values.size > 1 then
    .error (.userError
      s!"the response carries {values.size} Content-Length fields; a response must carry at most one")
  else
    match values[0]? with
    | none => .ok none
    | some text =>
        match text.trimAscii.toString.toNat? with
        | some length => .ok (some length)
        | none =>
            .error (.userError
              s!"the response declares an invalid Content-Length: {reprStr text}")

/-- The handler's declared `Content-Length`, or a loud failure for more than one field or a value
that is not a decimal count. -/
private def declaredContentLength? (headers : Array Http.Header) :
    LeanIn.Task.EAsync IO.Error (Option Nat) :=
  match declaredContentLengthValue headers with
  | .ok value => pure value
  | .error error => throw error

/-- Refuse a handler-returned informational status before the route writes any response byte. -/
private def refuseInformational (status : Http.Status) :
    LeanIn.Task.EAsync IO.Error Unit :=
  if status.isInformational then
    throw (.userError
      s!"the response status {status.code} is informational; this route writes one final response")
  else pure ()

/-- Whether the status carries no content whatever the handler's body source holds (205). -/
private def statusForbidsContent (status : Http.Status) : Bool :=
  status.code == 205

/-- A 205 response may declare no length or exactly zero; any other declared length is refused
before the head because a 205 never carries content. -/
private def checkNoContentLength? (declared : Option Nat) :
    LeanIn.Task.EAsync IO.Error Unit :=
  match declared with
  | some length =>
      if length == 0 then pure ()
      else
        throw (.userError
          s!"a 205 response must not declare Content-Length {length}; it carries no content")
  | none => pure ()

/-- The zero-length framing header a 205 response needs when the handler declared no length. -/
private def noContentFramingHeader (declared : Option Nat) :
    Option (String × String) :=
  match declared with
  | some _ => none
  | none => some ("Content-Length", "0")

/-- Write one final response for the buffered route. A handler's own `Transfer-Encoding` is
refused before the head, and an informational status is refused before anything is written. A
204 response is written bodyless and never opens its source: because it carries no content, any
supplied `Content-Length` is refused before the head rather than framing one. A 205 response is
written bodyless with zero-length framing and never opens its source; any other response drains
its whole body and the head declares the drained size. On that path a handler-declared
`Content-Length` is accepted only as one decimal field naming exactly the drained byte count; a
duplicate, non-decimal, or unequal value is refused before the head. The head is encoded by the
shared H1 encoder and the route writes the connection field itself: a response that leaves the
connection reusable carries none, and one that ends it carries exactly `Connection: close`.
Returns whether the connection remains reusable after the response. -/
private def writeResponseBuffered (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (method : Http.Method) (persist : Bool) (response : Http.Server.Response) :
    LeanIn.Task.EAsync IO.Error Bool := do
  refuseInformational response.status
  if hasHeader response.headers "transfer-encoding" then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  if response.status.code == 204 then do
    let declared ← declaredContentLength? response.headers
    match declared with
    | some length =>
        throw (.userError
          s!"a 204 response must not declare Content-Length {length}; it carries no content")
    | none => pure ()
    let mut headers := response.headers
    headers := headers.filter fun header => !header.nameEq "connection"
    if !persist then
      headers := headers.push (← makeHeader "Connection" "close")
    match Http.H1.encodeResponseHead response.status headers response.version "" with
    | .error error =>
        throw (.userError s!"cannot encode the response head: {reprStr error}")
    | .ok head =>
        LeanIn.Runtime.Conn.send conn hooks head
        pure persist
  else if statusForbidsContent response.status then do
    let declared ← declaredContentLength? response.headers
    checkNoContentLength? declared
    let mut headers := response.headers
    match noContentFramingHeader declared with
    | some (name, value) => headers := headers.push (← makeHeader name value)
    | none => pure ()
    headers := headers.filter fun header => !header.nameEq "connection"
    if !persist then
      headers := headers.push (← makeHeader "Connection" "close")
    match Http.H1.encodeResponseHead response.status headers response.version "" with
    | .error error =>
        throw (.userError s!"cannot encode the response head: {reprStr error}")
    | .ok head =>
        LeanIn.Runtime.Conn.send conn hooks head
        pure persist
  else do
    let declared ← declaredContentLength? response.headers
    let body ← match response.body with
      | none => pure ByteArray.empty
      | some source => drainBodySource source
    match declared with
    | some length =>
        if length != body.size then
          throw (.userError
            s!"the response declares Content-Length {length}, but its body supplies {body.size} bytes")
    | none => pure ()
    let mut headers := response.headers
    if declared.isNone then
      headers := headers.push (← makeHeader "Content-Length" (toString body.size))
    headers := headers.filter fun header => !header.nameEq "connection"
    if !persist then
      headers := headers.push (← makeHeader "Connection" "close")
    match Http.H1.encodeResponseHead response.status headers response.version "" with
    | .error error =>
        throw (.userError s!"cannot encode the response head: {reprStr error}")
    | .ok head =>
        LeanIn.Runtime.Conn.send conn hooks head
        if method != .head && !response.status.isNoBody && body.size > 0 then
          LeanIn.Runtime.Conn.send conn hooks body
        pure persist

/-! ## The response body framing

  The head is written before the body source is opened, and each piece is written as it is
  pulled. The source's `length` selects the framing: an exact length is written (and checked) as
  `Content-Length`, an unknown length is chunked on HTTP/1.1 and close-delimited otherwise. A
  HEAD request and a status that forbids a body write no body bytes and never open the source.

  Every source pull, known-length or not, is the source's `IO` work, so the pinned route runs it
  on its blocking pool: a producer that waits between pieces must not park the connection's owner
  lane, which keeps a gated event stream from holding the carrier. The chunk framing written here
  and every socket send stay the owner's. -/

/-- One lowercase hexadecimal digit. -/
private def chunkHexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

/-- A byte count as lowercase hexadecimal digits, most significant first. -/
private def hexDigits (n : Nat) : List Char :=
  let rec go (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then chunkHexDigit n :: acc
    else go (n / 16) (chunkHexDigit (n % 16) :: acc)
  go n []

/-- The size line of one HTTP chunk: its lowercase hexadecimal byte count and CRLF. -/
private def chunkSizeLine (size : Nat) : ByteArray :=
  String.toUTF8 (String.ofList (hexDigits size) ++ "\r\n")

/-- The CRLF that ends one chunk's data. -/
private def chunkDataEnd : ByteArray := String.toUTF8 "\r\n"

/-- The terminal zero chunk: the body's last bytes on a chunked connection. -/
private def lastChunk : ByteArray := String.toUTF8 "0\r\n\r\n"

/-- The response body framing the adapter writes. -/
private inductive ResponseFraming where
  /-- No body bytes follow the head. -/
  | noBody
  /-- Exactly this many body bytes follow the head. -/
  | fixed (length : Nat)
  /-- Chunked framing on HTTP/1.1. -/
  | chunked
  /-- Body bytes run until the connection closes. -/
  | closeDelimited

/-- The response body framing this route writes, together with the framing header it must add
when the handler did not supply one. A HEAD request and a status that forbids a body never pull
the source; a known source length is declared as `Content-Length`; an unknown length is chunked
on HTTP/1.1 and close-delimited otherwise. -/
private def chooseFraming (headOnly forbidsContentLength : Bool) (declared : Option Nat)
    (response : Http.Server.Response) : ResponseFraming × Option (String × String) :=
  let suppliedLength? : Option Nat :=
    match response.body with
    | none => if headOnly then none else some 0
    | some source => source.length
  if headOnly then
    if !forbidsContentLength && declared.isNone then
      match suppliedLength? with
      | some length => (ResponseFraming.noBody, some ("Content-Length", toString length))
      | none => (ResponseFraming.noBody, none)
    else (ResponseFraming.noBody, none)
  else
    match response.body with
    | none =>
        if declared.isNone then
          (ResponseFraming.noBody, some ("Content-Length", "0"))
        else (ResponseFraming.noBody, none)
    | some source =>
        match source.length with
        | some length =>
            if declared.isNone then
              (ResponseFraming.fixed length, some ("Content-Length", toString length))
            else (ResponseFraming.fixed length, none)
        | none =>
            if response.version == Http.Version.http11 then
              (ResponseFraming.chunked, some ("Transfer-Encoding", "chunked"))
            else (ResponseFraming.closeDelimited, none)

/-! ## Connection handling -/

/-- Serve one accepted connection on the caller-owned route: read one request, invoke the
handler, write the response after draining its body, and reuse the connection for the next
request when the route's policy leaves it reusable. The buffered body read returns the bytes
beyond the completed body, which are the next request's head. -/
private partial def handleConnectionBuffered {cap : Nat} (context : ServerContext cap)
    (hooks : LeanIn.Runtime.Hooks)
    (handler : SharedHandler (ServerContext cap)) (requestLimits : RequestLimits)
    (conn : LeanIn.Runtime.Conn) (pending : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← readHead? conn hooks requestLimits pending with
  | .endOfConnection => pure ()
  | .limit => do
      let _ ← writeResponseBuffered conn hooks .get false headLimitRefusal
      pure ()
  | .ok head afterHead => do
      match framingRefusal? head with
      | some status => do
          let _ ← writeResponseBuffered conn hooks head.method false
            (refusalResponse head status)
          pure ()
      | none => do
          if fixedBodyOverLimit requestLimits head then do
            -- A declared fixed length beyond the body cap is refused with 413 and a close
            -- before the body is read and before the handler runs.
            let _ ← writeResponseBuffered conn hooks head.method false
              (refusalResponse head { code := 413 })
            pure ()
          else do
            match ← readBody conn hooks requestLimits head afterHead with
            | .trailerLimit => do
                -- A chunked trailer section over the configured field cap is refused with 431
                -- and a close before the body is dispatched to the handler.
                let _ ← writeResponseBuffered conn hooks head.method false
                  (refusalResponse head { code := 431 })
                pure ()
            | .ok body rest => do
                let reader ← readerOver body
                let response ← handler context { head := head, body := reader }
                let reusable ←
                  writeResponseBuffered conn hooks head.method
                    (reusableConnection head response) response
                if reusable then
                  handleConnectionBuffered context hooks handler requestLimits conn rest
                else pure ()

/-! ## The upgrade handover channel

  A continuation that takes over an accepted connection reaches it only through this channel. The
  representation — the accepted `PinnedConn` — stays private to the route that accepted it: an
  opaque spec keeps a public eliminator off the type, so no caller can assemble a channel from
  parts it supplied, inspect one, or reach the connection except through the channel's operations.
  Only the pinned handover site below builds a channel, over the connection it is serving. -/

/-- The representation of an upgrade channel: the accepted pinned connection the continuation
owns. Every channel operation is a pinned effect on that connection's owner lane. -/
private structure UpgradeChannelImpl where
  /-- The accepted connection the continuation owns. -/
  pc : LeanIn.Runtime.PinnedConn

namespace UpgradeChannel

/-- The operations behind an upgrade channel, kept in a private spec so the public type has no
public eliminator: no `casesOn` can reach the connection behind one. -/
private structure Spec (cap : Nat) where
  /-- The value's own type. -/
  ty : Type
  /-- Wrap the implementation the route constructed. -/
  ofImpl : UpgradeChannelImpl → ty
  /-- Unwrap a value for an operation in this module. -/
  toImpl : ty → UpgradeChannelImpl

private def specImpl (cap : Nat) : Spec cap where
  ty := UpgradeChannelImpl
  ofImpl := id
  toImpl := id

private opaque spec (cap : Nat) : Spec cap := specImpl cap

end UpgradeChannel

/-- **A connection an upgrade continuation owns.** A token rather than the connection itself: the
accepted `PinnedConn` behind it is the private spec's, so only this route builds one, and a
continuation holds it and issues every connection operation through `recv` and `send`. -/
def UpgradeChannel (cap : Nat) : Type := (UpgradeChannel.spec cap).ty

namespace UpgradeChannel

/-- Build the channel over the connection this route has just accepted, for its continuation.
Private: only the handover site in this module constructs one. -/
private def ofConn {cap : Nat} (pc : LeanIn.Runtime.PinnedConn) : UpgradeChannel cap :=
  (UpgradeChannel.spec cap).ofImpl ⟨pc⟩

/-- The representation behind a channel, for this module's operations. -/
private def toImpl {cap : Nat} (channel : UpgradeChannel cap) : UpgradeChannelImpl :=
  (UpgradeChannel.spec cap).toImpl channel

/-- Receive up to `size` bytes on the connection, a pinned operation on its owner lane. `none` is
the peer's end of stream, which is not a failure. -/
def recv {cap : Nat} (channel : UpgradeChannel cap) (size : UInt64 := 65536) :
    LeanIn.Runtime.Pinned (Option ByteArray) :=
  LeanIn.Runtime.PinnedConn.recv (UpgradeChannel.toImpl channel).pc size

/-- Send one buffer on the connection, a pinned operation on its owner lane. -/
def send {cap : Nat} (channel : UpgradeChannel cap) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned Unit :=
  LeanIn.Runtime.PinnedConn.send (UpgradeChannel.toImpl channel).pc bytes

end UpgradeChannel

/-- The typed refusal that stops this handover before its head is written, or `none` when the
head may be committed and the continuation run. -/
def handoverRefusal? (framing : Http.Wire.RequestFraming)
    (response : Http.Server.Response) : Option HandoverRefusal :=
  if response.status.code != 101 then
    some (.statusNotSwitching response.status)
  else if response.body.isSome then
    some .responseCarriesBody
  else if !(Http.Wire.headerValues response.headers "content-length").isEmpty
      || !(Http.Wire.headerValues response.headers "transfer-encoding").isEmpty then
    some .responseCarriesForbiddenFraming
  else if requestFramingCarriesNoEntity framing then
    none
  else some (.requestCarriesEntity framing)

/-! ## The pinned group-carrier route

  `serve`, `serveUpgrade`, and `serveDispatched` run on LeanIn's pinned group-carrier entrypoint:
  the caller supplies the executor the group starts its carriers on, its own handler context, and
  the address the group binds, and LeanIn starts one dedicated worker per carrier. Each accepted
  connection is delivered as a `PinnedConn` body, so the route's reads, writes and handler dispatch
  stay on the loop that accepted the connection. The package starts no loop, executor, or listener
  of its own: the group does, and the routes never receive a `ServerContext` or a caller-loop pool.

  A pinned body cannot lift `IO` directly (`Pinned` has no `MonadLift IO`), and the accepted
  connection is not a `Conn`. The published operations are used instead: `PinnedConn.recv`/`send`
  read and write the connection on its owner lane, and `PinnedConn.awaitLeaf` runs one `IO` action
  and resumes the pinned step on that owner. The pinned routes' handlers are `PinnedHandler` and
  `PinnedUpgradeHandler`, and the dispatched route adds `DispatchHandler`, whose request body is
  live on the owner lane, and `MailboxHandler`, whose request body the route buffered before the
  offer. The pinned handlers' request-body pulls and their own work are pinned computations on the
  same owner lane: there is no IO handler thread and no body handover queue.

  The request body stays lazy on the pinned routes' inline path (the mailbox selection buffers it
  before the offer): `PinnedRequest.body.next` decodes the bytes already available and calls
  `PinnedConn.recv` only when the decoder needs more, so the peer's bytes are read by the handler's
  own pull rather than ahead of it. On the inline path, after the handler returns, the route drains
  the remainder on the owner lane before deciding reuse, so the next request starts at the
  decoder's exact rest bytes and a body-cap or trailer-field crossing is still observed and
  suppresses the response. A body that fails or is truncated hands the handler the received prefix
  followed by the typed error. Response framing, chunking and every socket write stay on the owner
  lane; only the IO response body source's `openReader`/`next` work runs on the route's blocking
  pool, which keeps a gated SSE producer from occupying the carrier. -/

/-- Map one completed leaf registration back into the pinned effect. -/
private def pinnedLeafResult {α : Type} (result : LeanIn.Runtime.PinnedConn.LeafResult α) :
    LeanIn.Runtime.Pinned α :=
  match result with
  | .value value => LeanIn.Runtime.Pinned.ret value
  | .error error => LeanIn.Runtime.Pinned.fail error
  | .abort error => LeanIn.Runtime.Pinned.fail error

/-- A `partial` definition needs an inhabitant for its nonterminating fallback, and the pinned
effect is opaque to `Nonempty` synthesis. A failed pinned computation inhabits every pinned type;
the fallback is reached only when the recursion it guards does not terminate, which these
definitions' transitions never do for a conforming peer. -/
private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

/-- Run one `IO` action on the connection's owner lane and resume the pinned step there. The
action runs in this step, under one leaf registration; its failure becomes the pinned effect's
failure, and the continuation is delivered through the connection's owner route. Only the route's
own non-blocking bookkeeping runs here — the request-body cursor's state, and the observations it
records. Anything that may block, and every response body source's `openReader`/`next`, is the
route's blocking-pool work and goes through `pinnedBlocking` instead. -/
private def pinnedLiftIO {α : Type} (pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
    LeanIn.Runtime.Pinned α := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let outcome : Except IO.Error α ←
      try
        pure (.ok (← action))
      catch error =>
        pure (.error error)
    resume (match outcome with
      | .ok value => .value value
      | .error error => .error error)
  pinnedLeafResult result

/-- Run one blocking `IO` action on the route's blocking pool and resume the pinned step on the
connection's owner lane. This is where a response body source's `IO` work runs: its `openReader`
and every `next` pull, whatever framing is written, submit to the pool and the carrier that would
otherwise be parked inside the producer stays free for the next connection. A gated event stream
is the ordinary case, and a finite body takes the same route so no producer's blocking IO ever
occupies the connection's owner lane. -/
private def pinnedBlocking {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (action : IO α) : LeanIn.Runtime.Pinned α := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let job : IO Unit := do
      let outcome : Except IO.Error α ←
        try
          pure (.ok (← action))
        catch error =>
          pure (.error error)
      resume (match outcome with
        | .ok value => .value value
        | .error error => .error error)
    try
      pool.submit job
    catch error =>
      resume (.error error)
  pinnedLeafResult result

/-- Read one request head on the accepted connection's owner lane. The semantics are the
buffered route's: a clean end between requests, a head over the configured head-byte or
field-count bound, or a parsed head with the bytes after it. -/
private partial def readHeadPinned (pc : LeanIn.Runtime.PinnedConn)
    (requestLimits : RequestLimits) (input : ByteArray) :
    LeanIn.Runtime.Pinned HeadRead := do
  match Http.H1.parseRequestHead requestLimits.wire input with
  | .ok (head, rest) => pure (.ok head rest)
  | .error error =>
      match error with
      | .headTooLarge _ => pure .limit
      | .tooManyHeaderFields _ => pure .limit
      | .headIncomplete =>
          match ← LeanIn.Runtime.PinnedConn.recv pc (65536 : UInt64) with
          | none =>
              if input.isEmpty then pure .endOfConnection
              else throw (.userError "the peer closed before a complete request head arrived")
          | some bytes => readHeadPinned pc requestLimits (input ++ bytes)
      | _ => throw (.userError s!"malformed request head: {reprStr error}")

/-- The cap error the handler's reader reports after the admitted octets. -/
private def bodyCapDetail (maxBytes : Nat) : String :=
  s!"the request body exceeds the configured limit of {maxBytes} bytes"

/-- A live request body on the accepted connection's owner lane: the incremental decoder, the
bytes the connection has delivered but the decoder has not consumed, the bytes beyond the
completed body, and the caps and observations the route reports after the handler returns. -/
private structure PinnedBodyCursor where
  /-- The accepted connection the body is read from. -/
  pc : LeanIn.Runtime.PinnedConn
  /-- The wire bounds the decoder applies: the head-line and trailer-field caps. -/
  limits : Http.Wire.Limits
  /-- The decoded request-entity byte cap, or `none` for an unbounded body. -/
  maxBodyBytes : Option Nat
  /-- The decoder's continuation state. -/
  decoder : IO.Ref Http.Wire.RequestBody.State
  /-- Bytes delivered by the connection and not yet handed to the decoder. -/
  pending : IO.Ref ByteArray
  /-- Whether the body has ended. -/
  finished : IO.Ref Bool
  /-- The first failure this cursor reported, so later pulls report the same one. -/
  failure : IO.Ref (Option String)
  /-- The bytes beyond the completed body, belonging to the next request on the connection. -/
  rest : IO.Ref ByteArray
  /-- The decoded entity octets already exposed to the handler. -/
  received : IO.Ref Nat
  /-- Whether the body crossed its configured byte cap. The route closes the connection without
  writing the handler's response for such a failure. -/
  overflowed : IO.Ref Bool
  /-- Whether the chunked trailer section crossed the configured field cap. The route suppresses
  the handler's response for that failure, as it does for a body-cap overflow. -/
  trailerLimited : IO.Ref Bool

/-- A cursor at the start of a request body whose first input is the head's remainder. -/
private def PinnedBodyCursor.new (pc : LeanIn.Runtime.PinnedConn) (limits : Http.Wire.Limits)
    (maxBodyBytes : Option Nat) (state : Http.Wire.RequestBody.State) (pending : ByteArray) :
    IO PinnedBodyCursor := do
  let decoder ← IO.mkRef state
  let pendingRef ← IO.mkRef pending
  let finished ← IO.mkRef false
  let failure ← IO.mkRef (none : Option String)
  let rest ← IO.mkRef ByteArray.empty
  let received ← IO.mkRef 0
  let overflowed ← IO.mkRef false
  let trailerLimited ← IO.mkRef false
  pure { pc := pc, limits := limits, maxBodyBytes := maxBodyBytes, decoder := decoder
         pending := pendingRef, finished := finished, failure := failure, rest := rest
         received := received, overflowed := overflowed, trailerLimited := trailerLimited }

/-- Finish the body with its final bytes and the input beyond it. -/
private def PinnedBodyCursor.finishWith (cursor : PinnedBodyCursor) (bytes rest : ByteArray) :
    IO Http.BodyRead := do
  cursor.rest.set rest
  cursor.finished.set true
  if bytes.isEmpty then pure .end else pure (.piece bytes)

/-- Report one failure, and remember it so a later pull reports the same detail. -/
private def PinnedBodyCursor.fail (cursor : PinnedBodyCursor) (detail : String) :
    IO Http.BodyRead := do
  cursor.failure.set (some detail)
  pure (.error detail)

/-- Admit decoded request-entity octets under the configured body cap. Octets up to the cap are
returned for exposure; the first octet over it is refused, and the overflow is recorded so the
route can suppress the handler's response. A piece that crosses the cap yields its admitted
prefix, which the caller exposes before the refusal is reported on the next pull. -/
private def PinnedBodyCursor.admit (cursor : PinnedBodyCursor) (bytes : ByteArray) :
    IO (ByteArray × Option Nat) := do
  match cursor.maxBodyBytes with
  | none => pure (bytes, none)
  | some maxBytes =>
      let received ← cursor.received.get
      if received + bytes.size <= maxBytes then
        cursor.received.set (received + bytes.size)
        pure (bytes, none)
      else
        cursor.overflowed.set true
        pure (bytes.extract 0 (maxBytes - received), some maxBytes)

/-- Report a body that crossed its configured cap: expose the admitted prefix, if any, and report
the refusal on the next pull. -/
private def PinnedBodyCursor.overflowRead (cursor : PinnedBodyCursor) (piece : ByteArray)
    (maxBytes : Nat) : IO Http.BodyRead := do
  let detail := bodyCapDetail maxBytes
  cursor.failure.set (some detail)
  if piece.isEmpty then pure (.error detail) else pure (.piece piece)

/-- What one decoder transition asks the cursor to do next. -/
private inductive PinnedBodyStep where
  /-- The pull is answered without reading the connection. -/
  | answer (read : Http.BodyRead)
  /-- The decoder needs more bytes, from the state it continued in. -/
  | needMore (state : Http.Wire.RequestBody.State)

/-- One pull's decoder transition over the bytes already available, recording the caps and the
terminal outcome in the cursor. This runs as one `IO` action on the connection's owner lane. -/
private def PinnedBodyCursor.step (cursor : PinnedBodyCursor) : IO PinnedBodyStep := do
  if ← cursor.finished.get then pure (.answer .end)
  else
    match ← cursor.failure.get with
    | some detail => pure (.answer (.error detail))
    | none =>
        let input ← cursor.pending.get
        cursor.pending.set ByteArray.empty
        let state ← cursor.decoder.get
        match Http.Wire.RequestBody.step cursor.limits state input with
        | .data bytes nextState =>
            cursor.decoder.set nextState
            match ← cursor.admit bytes with
            | (piece, some maxBytes) => pure (.answer (← cursor.overflowRead piece maxBytes))
            | (_, none) => pure (.answer (.piece bytes))
        | .completed bytes _trailers rest =>
            match ← cursor.admit bytes with
            | (piece, some maxBytes) => pure (.answer (← cursor.overflowRead piece maxBytes))
            | (_, none) => pure (.answer (← cursor.finishWith bytes rest))
        | .error (.tooManyHeaderFields _) =>
            cursor.trailerLimited.set true
            pure (.answer (← cursor.fail
              "the request trailer section exceeds the configured field limit"))
        | .error error =>
            pure (.answer (← cursor.fail s!"request body framing refused: {reprStr error}"))
        | .needMore nextState =>
            cursor.decoder.set nextState
            pure (.needMore nextState)

/-- The next observation from the live request body, on the accepted connection's owner lane. The
decoder's data and completion outcomes are returned to the handler; when the decoder needs more
bytes, this pull reads the connection with `PinnedConn.recv` and continues. End of input is
completed through `RequestBody.endOfInput` only when the framing is complete, and a malformed or
truncated body is a typed error. -/
private partial def PinnedBodyCursor.next (cursor : PinnedBodyCursor) :
    LeanIn.Runtime.Pinned Http.BodyRead := do
  match ← pinnedLiftIO cursor.pc cursor.step with
  | .answer read => pure read
  | .needMore nextState =>
      let read : Except IO.Error (Option ByteArray) ←
        try
          pure (.ok (← LeanIn.Runtime.PinnedConn.recv cursor.pc (65536 : UInt64)))
        catch error =>
          pure (.error error)
      match read with
      | .error error =>
          pinnedLiftIO cursor.pc
            (cursor.fail s!"the connection failed while reading the request body: {error}")
      | .ok none =>
          pinnedLiftIO cursor.pc (do
            match Http.Wire.RequestBody.endOfInput nextState with
            | .completed bytes _trailers rest =>
                match ← cursor.admit bytes with
                | (piece, some maxBytes) => cursor.overflowRead piece maxBytes
                | (_, none) => cursor.finishWith bytes rest
            | .error error =>
                cursor.fail s!"request body framing refused: {reprStr error}"
            | _ =>
                cursor.fail "the request body decoder did not complete at end of input")
      | .ok (some bytes) =>
          pinnedLiftIO cursor.pc (cursor.pending.set bytes)
          cursor.next

/-- Pull the request body cursor to its completion after the response, so the bytes beyond the
body are the next request's rather than this one's. `none` means the body did not complete: its
framing failed or the peer truncated it, so the connection cannot be reused. -/
private partial def drainRequestBodyPinned (cursor : PinnedBodyCursor) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  match ← cursor.next with
  | .piece _ => drainRequestBodyPinned cursor
  | .end => pure (some (← pinnedLiftIO cursor.pc cursor.rest.get))
  | .error _ => pure none

/-- Pull the request body cursor to its completion while retaining every delivered piece,
returning the buffered body and the bytes beyond it, or `none` when the body failed, was
truncated, or crossed its cap. The cursor's own completion path is the one used, so the body cap
and trailer-field limit are observed identically. -/
private partial def bufferRequestBodyPinned (cursor : PinnedBodyCursor) (acc : ByteArray) :
    LeanIn.Runtime.Pinned (Option (ByteArray × ByteArray)) := do
  match ← cursor.next with
  | .piece piece => bufferRequestBodyPinned cursor (acc ++ piece)
  | .end => pure (some (acc, ← pinnedLiftIO cursor.pc cursor.rest.get))
  | .error _ => pure none

/-- Write a fixed-length response body on the pinned connection, checking every piece against the
declared count and the final count against it exactly. Every pull is the source's `IO` work, so it
runs on the route's blocking pool; only the count check and the sends are the owner's. -/
private partial def streamFixedPinned (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (reader : Http.BodyReader) (declared written : Nat) :
    LeanIn.Runtime.Pinned Unit := do
  match ← pinnedBlocking pc pool reader.next with
  | .piece piece =>
      if written + piece.size > declared then
        throw (.userError
          s!"the response body exceeds its declared Content-Length {declared}: {written + piece.size} bytes were supplied")
      if !piece.isEmpty then
        LeanIn.Runtime.PinnedConn.send pc piece
      streamFixedPinned pc pool reader declared (written + piece.size)
  | .end =>
      if written != declared then
        throw (.userError
          s!"the response body ended after {written} of {declared} declared bytes")
  | .error detail =>
      throw (.userError
        s!"the response body source failed after {written} of {declared} bytes: {detail}")

/-- Write a chunked response body on the pinned connection. Each nonempty piece is its own chunk,
and the terminal zero chunk is written only after the source reports its end. Every pull runs on
the route's blocking pool, so a producer that waits between pieces does not occupy the carrier. -/
private partial def streamChunkedPinned (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (reader : Http.BodyReader) :
    LeanIn.Runtime.Pinned Unit := do
  match ← pinnedBlocking pc pool reader.next with
  | .piece piece =>
      if !piece.isEmpty then do
        LeanIn.Runtime.PinnedConn.send pc (chunkSizeLine piece.size)
        LeanIn.Runtime.PinnedConn.send pc piece
        LeanIn.Runtime.PinnedConn.send pc chunkDataEnd
      streamChunkedPinned pc pool reader
  | .end => LeanIn.Runtime.PinnedConn.send pc lastChunk
  | .error detail =>
      throw (.userError
        s!"the response body source failed before the terminal chunk: {detail}")

/-- Write a close-delimited response body on the pinned connection: the pieces as they arrive,
with the connection's close as the body's end. Every pull is the source's `IO` work, so it runs on
the route's blocking pool; only the sends are the owner's. -/
private partial def streamUntilClosePinned (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (reader : Http.BodyReader) :
    LeanIn.Runtime.Pinned Unit := do
  match ← pinnedBlocking pc pool reader.next with
  | .piece piece =>
      if !piece.isEmpty then LeanIn.Runtime.PinnedConn.send pc piece
      streamUntilClosePinned pc pool reader
  | .end => pure ()
  | .error detail =>
      throw (.userError s!"the response body source failed: {detail}")

/-- Write one response head-first on the pinned connection and stream its body piece by piece.
The status, framing, connection-field and length policies are the buffered writer's; the
difference is the transport: the head and pieces are the connection's owner-lane sends, and every
source pull is the route's blocking-pool work. -/
private def writeResponsePinned (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (method : Http.Method) (persist : Bool)
    (response : Http.Server.Response) : LeanIn.Runtime.Pinned Bool := do
  if response.status.isInformational then
    throw (.userError
      s!"the response status {response.status.code} is informational; this route writes one final response")
  if hasHeader response.headers "transfer-encoding" then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  let declared ←
    match declaredContentLengthValue response.headers with
    | .ok value => pure value
    | .error error => throw error
  let (framing, framingHeader?) ←
    if statusForbidsContent response.status then do
      match declared with
      | some length =>
          if length == 0 then pure ()
          else
            throw (.userError
              s!"a 205 response must not declare Content-Length {length}; it carries no content")
      | none => pure ()
      pure (ResponseFraming.noBody, noContentFramingHeader declared)
    else do
      let headOnly := method == .head || response.status.isNoBody
      let forbidsContentLength := response.status.code == 204
      if forbidsContentLength && declared.isSome then
        throw (.userError
          s!"the response status {response.status.code} must not carry Content-Length")
      let suppliedLength? : Option Nat :=
        match response.body with
        | none => if headOnly then none else some 0
        | some source => source.length
      match declared with
      | some declaredLength =>
          match suppliedLength? with
          | some length =>
              if declaredLength != length then
                throw (.userError
                  s!"the response declares Content-Length {declaredLength}, but its body source supplies {length} bytes")
          | none =>
              if !headOnly then
                throw (.userError
                  "the response declares Content-Length, but its body source does not know its length")
      | none => pure ()
      pure (chooseFraming headOnly forbidsContentLength declared response)
  let keepAlive :=
    match framing with
    | .closeDelimited => false
    | _ => persist
  let mut headers := response.headers
  match framingHeader? with
  | some (name, value) =>
      let header ←
        match makeHeaderValue name value with
        | .ok header => pure header
        | .error error => throw error
      headers := headers.push header
  | none => pure ()
  -- The connection's semantics are the route's, not the handler's: every handler-supplied
  -- Connection field is removed, and a connection that ends carries exactly one `Connection:
  -- close`. A response that leaves the connection reusable carries no Connection field at all.
  headers := headers.filter fun header => !header.nameEq "connection"
  if !keepAlive then do
    let closeHeader ←
      match makeHeaderValue "Connection" "close" with
      | .ok header => pure header
      | .error error => throw error
    headers := headers.push closeHeader
  match Http.H1.encodeResponseHead response.status headers response.version "" with
  | .error error =>
      throw (.userError s!"cannot encode the response head: {reprStr error}")
  | .ok head => LeanIn.Runtime.PinnedConn.send pc head
  match framing with
  | .noBody => pure ()
  | .fixed length =>
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← pinnedBlocking pc pool source.openReader
          streamFixedPinned pc pool reader length 0
  | .chunked =>
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← pinnedBlocking pc pool source.openReader
          streamChunkedPinned pc pool reader
  | .closeDelimited =>
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← pinnedBlocking pc pool source.openReader
          streamUntilClosePinned pc pool reader
  pure keepAlive

/-- Finish one ordinary response on the pinned connection: drain the request body so the bytes
beyond it are the next request's, suppress the handler's response when the body crossed its cap or
its trailer section crossed the field cap, and write the response with the route's reuse policy.
Returns the next request's already-read bytes when the connection stays in HTTP dispatch. -/
private def finishResponsePinned (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (head : Http.H1.RequestHead) (_afterHead : ByteArray)
    (cursor : PinnedBodyCursor) (response : Http.Server.Response) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  -- The body must complete before the response's connection field is decided: a response that
  -- leaves the connection reusable carries no close field, so a body that turns out incomplete
  -- has to be answered with a close instead.
  let rest? ← drainRequestBodyPinned cursor
  if ← pinnedLiftIO pc cursor.overflowed.get then
    -- The body crossed its configured byte cap. The handler's response must not be written, and
    -- the connection ends here.
    pure none
  else if ← pinnedLiftIO pc cursor.trailerLimited.get then
    -- The chunked trailer section crossed the configured field cap. No trailer field is exposed,
    -- the handler's response is suppressed, and the connection ends here without a numeric
    -- status.
    pure none
  else
    match rest? with
    | some rest => do
        let reusable ←
          writeResponsePinned pc pool head.method
            (reusableConnection head response) response
        if reusable then pure (some rest) else pure none
    | none => do
        let _ ← writeResponsePinned pc pool head.method false response
        pure none

/-- Run one valid handover on the pinned connection: validate the request's framing and the
handler's response head, write only the handler's head, and run the pinned continuation over the
same accepted connection. A refused handover is delivered to `onRefusal` as its typed value before
any response byte; the connection then closes without a response and the route keeps serving. The
continuation receives the bytes read past the request head, never a drained HTTP body. -/
private def handOverPinned {cap : Nat} (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (onRefusal : HandoverRefusal → IO Unit)
    (head : Http.H1.RequestHead)
    (afterHead : ByteArray) (handover : PinnedHandover (UpgradeChannel cap)) :
    LeanIn.Runtime.Pinned Unit := do
  match Http.H1.requestBodyFraming head with
  | .error error =>
      throw (.userError s!"request body framing refused: {reprStr error}")
  | .ok framing =>
      match handoverRefusal? framing handover.response with
      | some refusal => pinnedBlocking pc pool (onRefusal refusal)
      | none => do
          writeHandoverHead pc handover.response
          handover.continuation afterHead (UpgradeChannel.ofConn pc)

/-- Finish one result of a pinned upgrade handler: an ordinary response follows the ordinary
response policy, while a handover writes its head and runs its pinned continuation. A connection a
handover took over parses no further HTTP request. -/
private def finishUpgradePinned {cap : Nat} (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (onRefusal : HandoverRefusal → IO Unit)
    (head : Http.H1.RequestHead) (afterHead : ByteArray) (cursor : PinnedBodyCursor)
    (result : PinnedHandlerResult (UpgradeChannel cap)) :
    LeanIn.Runtime.Pinned (Option ByteArray) :=
  match result with
  | .response response => finishResponsePinned pc pool head afterHead cursor response
  | .handover handover => do
      handOverPinned pc pool onRefusal head afterHead handover
      pure none

/-- Serve one accepted connection on a pinned route: read one request head, hand the route's
`handle` a live body cursor on the connection's owner lane, and let `finish` write the result.
`finish` returns the next request's already-read bytes when the connection stays in HTTP dispatch,
and `none` when this connection is finished. The request body's framing is validated before the
handler runs, so a contradictory request never reaches it. A handler that raises writes no
response byte and ends the connection, which is the handler-error behavior of `serve`,
`serveUpgrade`, and `serveDispatched`'s inline selection. -/
private partial def handleConnectionPinned {Result : Type}
    (pool : LeanIn.Runtime.BlockingPool)
    (handle : Http.H1.RequestHead → PinnedBodyCursor → LeanIn.Runtime.Pinned Result)
    (finish : Http.H1.RequestHead → ByteArray → PinnedBodyCursor → Result →
      LeanIn.Runtime.Pinned (Option ByteArray))
    (requestLimits : RequestLimits)
    (pc : LeanIn.Runtime.PinnedConn) (pending : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← readHeadPinned pc requestLimits pending with
  | .endOfConnection => pure ()
  | .limit => do
      let _ ← writeResponsePinned pc pool .get false headLimitRefusal
      pure ()
  | .ok head afterHead => do
      match framingRefusal? head with
      | some status => do
          let _ ← writeResponsePinned pc pool head.method false
            (refusalResponse head status)
          pure ()
      | none => do
          if fixedBodyOverLimit requestLimits head then do
            -- A declared fixed length beyond the body cap is refused with 413 and a close
            -- before the body is read and before the handler runs.
            let _ ← writeResponsePinned pc pool head.method false
              (refusalResponse head { code := 413 })
            pure ()
          else do
            let decoder ←
              match Http.H1.requestBodyDecoder head with
              | .ok state => pure state
              | .error error =>
                  throw (.userError s!"request body framing refused: {reprStr error}")
            let cursor ← pinnedLiftIO pc
              (PinnedBodyCursor.new pc requestLimits.wire requestLimits.maxBodyBytes decoder
                afterHead)
            let result ← handle head cursor
            match ← finish head afterHead cursor result with
            | some rest =>
                handleConnectionPinned pool handle finish requestLimits pc rest
            | none => pure ()

/-- Run a pinned route on LeanIn's group-carrier entrypoint: create the route's hooks and
blocking pool, start the group, and shut the pool down once the group returns. LeanIn stops
accepting after the first handler error and reports it as a typed error in the inner
`Except`; it makes no promise whether bodies already accepted finish or are cancelled before the
group result returns. Each pinned connection closes on its own owner when its body or handover
returns, with no foreign close or cancel. The route then waits for the pool: `shutdownAndWait`
waits for every worker, unbounded if a job never returns. A failing group start also shuts the
pool down before the failure leaves the route. -/
def servePinned {cap : Nat} (executor : LeanIn.Runtime.Executor cap) (p : Nat)
    (address : Std.Net.SocketAddress) (count? : Option Nat) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (body : LeanIn.Runtime.BlockingPool → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  try
    let result ← LeanIn.Runtime.serveGroupCarriers executor hooks p address
      count? forceHandoff announce (body pool)
    pool.shutdownAndWait
    pure result
  catch error => do
    pool.shutdownAndWait
    throw error

/-- Serve ordinary HTTP responses on LeanIn's pinned group-carrier route. The group binds
`address` on `p` carriers of `executor`, and every accepted connection is a `PinnedConn` body
whose request reads, handler execution and response writes stay on the loop that accepted it. The
package starts no loop, executor, or listener: the group does. `handlerContext` is the caller's
own value for the handler; the route does not take or pass `ServerContext`, so the caller-loop
pool is not exposed while the pinned Context work is blocked. `count?` bounds the group's accepts
and `forceHandoff` selects its single-acceptor fallback, both LeanIn startup controls; `announce`
reports the bound address and the listener route that bound it. The handler is a
`PinnedHandler Context` invoked once per parsed request, whose body pulls are the accepted
connection's owner-lane operations and whose optional response body source the route streams. -/
def serve {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : PinnedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  servePinned executor p address count? forceHandoff announce (fun pool pc =>
    handleConnectionPinned pool
      (fun head cursor => handler handlerContext { head := head, body := { next := cursor.next } })
      (finishResponsePinned pc pool) requestLimits pc ByteArray.empty)

/-- Serve upgrade-capable results on LeanIn's pinned group-carrier route. An ordinary response is
written exactly as `serve` writes it, with the response body source's IO work on the route's
blocking pool and every framing decision and socket send on the connection's owner lane. A
handover writes its 101 head and runs its pinned continuation over the same accepted connection,
which then parses no further HTTP request. A handover the route refuses is delivered to
`onRefusal` as its typed `HandoverRefusal` before any response byte; only that connection then
closes without a response, and the route keeps serving. `onRefusal` is required, so a refusal is
never dropped. This is the only route that executes a handover: `serveDispatched`, `serveShared`,
`StdHandler`, and `Compat` keep their own response policies and no upgrade path. The handler is a
`PinnedUpgradeHandler Context (UpgradeChannel cap)` invoked once per parsed request. The group
binds `address` on `p` carriers of `executor`; `handlerContext` is the caller's own value, never
`ServerContext`, and `count?`, `forceHandoff` and `announce` are the same LeanIn startup controls
`serve` exposes. -/
def serveUpgrade {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (handler : PinnedUpgradeHandler Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  servePinned executor p address count? forceHandoff announce (fun pool pc =>
    handleConnectionPinned pool
      (fun head cursor => handler handlerContext { head := head, body := { next := cursor.next } })
      (finishUpgradePinned pc pool onRefusal) requestLimits pc ByteArray.empty)

/-- Serve on the caller-owned loop with the caller's `ServerContext`. The route binds `address` on
`context.loop`, announces the bound address and the listener route through `announce`, and places
every admitted connection's body — and its accepted-`Conn` completion — on the calling thread's
worker-0 lane. `count? = some n` stops accepting after `n` admissions; the unbounded form keeps
accepting until an accept failure stops it. The call returns with its serving result. The caller
creates and owns the loop and executor with `Runtime.withCarrierLoop` and calls this route on that
owning thread; the package starts no loop, executor, or carrier, and this route binds no listener
other than its own.

The handler is a `SharedHandler (ServerContext cap)`: it reads the complete request body before
dispatch and its response body is drained before the head declares its size. The handler enters on
the caller's worker-0 lane, as do the admitted bodies and their completion. `context.pool` is the
`TransportLeanin.sharedPooledPool` built over this same loop and executor; from the loop's owner
lane the shared pool dispatches its owner-sensitive program to worker 0's pinned lane and drives
the loop only until that operation completes, so the handler can perform the public
`context.pool.sendBounded` exchange. The shared pool's supported callers are the supplied loop's
owner and a caller that owns no carrier loop: an owner-thread call drives worker 0 and the loop
only until the operation completes, and a loopless non-carrier caller hands the operation to
worker 0's lane and waits while the application keeps worker 0 and the loop actively driven. A
caller that owns a different loop is refused, and a LeanIn carrier worker is not a supported
caller. No thread affinity is promised for code resumed after that pool call, for the
`onBodyFailure` callback, or for the response source, and a handler that directly re-enters
`Runtime.runOn` for its own client exchange stays outside this route's claimed boundary. The route
owns and shuts down neither `context.pool` nor the caller's loop: the caller keeps both inside the
`withCarrierLoop` continuation.

A failure while serving one admitted connection is that connection's: the connection carries
whatever the body wrote before failing (a refusal, nothing, or a partial response) and then
closes, and `onBodyFailure` receives the error. The route then keeps accepting the remaining
connections `count?` admits and its result stays `.ok`; startup, accept and close errors still
surface as the call's error. `onBodyFailure` is required, so every caller names its failure
policy, and a failure the callback itself raises is not contained: it fails that connection and
the call reports it as the route's error. This is this adapter's compatibility
behavior, and it differs from upstream `Runtime.serveShared`, which stops accepting on the first
admitted-body failure and reports it as the call's error. Upstream's fail-stop is available only
by not using this adapter route.
Kept in CPS form: the buffered handler body is handed to the runtime entry wrapped in
`Shared.ofEAsync` — a finalizer-style entry shell around the caller's handler, which the machine
composition does not express at this LeanIn version. Flip when LeanIn #205 lands finalizer
composition over machine bodies. -/
def serveShared {cap : Nat} (context : ServerContext cap)
    (address : Std.Net.SocketAddress) (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (handler : SharedHandler (ServerContext cap))
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit) :
    IO (Except IO.Error Unit) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let body : LeanIn.Runtime.Conn → LeanIn.Runtime.Shared (Except IO.Error Unit) :=
    fun client => LeanIn.Runtime.Shared.ofEAsync (do
      try
        handleConnectionBuffered context hooks handler requestLimits client ByteArray.empty
      catch error =>
        -- The connection already holds its refusal (or got nothing) and `Conn.serveBody`
        -- closes it; reporting here contains the failure to that connection.
        liftIO (onBodyFailure error))
  LeanIn.Runtime.serveShared context.loop context.executor hooks address count? announce body

/-- Build one mailbox job for a buffered request: spawn the handler computation on the executor
through the shared spawn route, whose completion can land on any carrier because the drain
awaiting it may be on another carrier; await that task as a runtime computation, so the drain's
carrier is released while the handler runs; then resume the suspended pinned connection on its
owner lane with the response, or report the failure through `onHandlerFailure` and resume the
connection with no response.
Kept in CPS form: the dispatched handler computation is offered to the mailbox as a
shared-executor spawn whose resume callback the route supplies — a spawn-shell with a
hand-managed resume, which the machine composition does not express with join and withdrawal
semantics at this LeanIn version. Flip when LeanIn #205 lands spawn-shell composition so a
spawned worker is a machine child with join semantics. -/
private def mailboxJob {cap : Nat} {Context : Type} (executor : LeanIn.Runtime.Executor cap)
    (mailbox : RequestMailbox Context) (context : Context) (request : BufferedRequest)
    (resume : LeanIn.Runtime.PinnedConn.LeafResult (Option Http.Server.Response) → IO Unit) :
    LeanIn.Task.Async Unit := do
  let handlerTask ← LeanIn.Task.Async.ofIO
    (LeanIn.Runtime.spawnShared executor (mailbox.handler context request))
  let outcome ← LeanIn.Task.Async.await handlerTask
  match outcome with
  | .ok response => LeanIn.Task.Async.ofIO (resume (.value (some response)))
  | .error error => LeanIn.Task.Async.ofIO do
      mailbox.onHandlerFailure error
      resume (.value none)

/-- The admission counter of one dispatched route: the bound and the occupancy of connections
currently being served, shared across the group's carriers and created before the group starts.
The count is occupancy, not cumulative admissions: a refused connection changes no slot, and an
admitted connection's slot is released when its connection ends. -/
private structure AdmissionGate where
  bound : Nat
  serving : Std.Mutex Nat

/-- Create the admission gate for a route whose options bound admissions at `bound`. -/
private def AdmissionGate.new (bound : Nat) : IO AdmissionGate := do
  pure { bound := bound, serving := ← Std.Mutex.new (0 : Nat) }

/-- Read the current occupancy and take a slot for one connection when fewer than `bound`
connections are being served. The read and the increment are one critical section, so concurrent
carriers cannot both take the same free slot. -/
private def AdmissionGate.admit (gate : AdmissionGate) : IO Bool :=
  gate.serving.atomically do
    let serving ← get
    if serving < gate.bound then
      set (serving + 1)
      return true
    else
      return false

/-- Release one admitted connection's slot when its body ends. -/
private def AdmissionGate.release (gate : AdmissionGate) : IO Unit :=
  gate.serving.atomically do
    let serving ← get
    set (serving - 1)

/-- Run one accepted connection's body under the route's admission gate. An absent gate admits
every connection with no counter traffic; `some gate` admits the connection only while the bound
is open. A connection beyond the bound returns without reading or writing a byte, and the
accepted connection then closes on its own owner through the route's existing teardown while
the route keeps serving. An admitted connection's slot is released on every exit — a successful
return, a body or handler failure, and cancellation — before a failure is rethrown, so the slot
is free for the next accept. -/
private def serveWithAdmission (gate? : Option AdmissionGate)
    (pc : LeanIn.Runtime.PinnedConn) (body : LeanIn.Runtime.Pinned Unit) :
    LeanIn.Runtime.Pinned Unit := do
  match gate? with
  | none => body
  | some gate =>
      if ← pinnedLiftIO pc gate.admit then
        let result ← try
            body
          catch error => do
            pinnedLiftIO pc gate.release
            throw error
        pinnedLiftIO pc gate.release
        pure result
      else pure ()

/-- Serve ordinary HTTP responses on the pinned group-carrier route through the one dispatch
interface. `.inline` runs the handler on the connection's owner lane with the same pipeline,
refusal, limits, framing, reuse and handler-error behavior `serve` has: a handler that raises
writes no response byte, ends the connection, and LeanIn stops accepting.

`.mailbox` drains the request body on the owner lane into a buffer, then offers the handler
computation to the selection's bounded mailbox as a job that spawns the handler off the
connection's lane and awaits its completion. The connection's progress is withheld through
`PinnedConn.awaitLeaf` until the job's outcome returns to the owner lane — a full mailbox
therefore withholds that connection without parking its lane — and the owner lane then writes a
successful response with the same reuse policy and keep-alive loop the inline path uses. A
handler computation that fails closes its connection without writing a response byte and calls
the mailbox's required `onHandlerFailure` callback; the route keeps serving the remaining
connections. That differs deliberately from the inline route's stop-accepting handler-error
behavior.

`options.admission?` bounds the connections currently being served on both selection branches:
`some n` refuses a connection accepted while `n` connections are already being served — the
connection is closed at the accept boundary on its own owner without a request byte read or a
response byte written, and the route keeps serving the connections it admitted — while `none`
admits every accepted connection. The count is occupancy, so a refused connection frees no slot
and a connection's slot is released when its keep-alive session ends. `serve` and
`serveUpgrade` are untouched. -/
def serveDispatched {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (selection : DispatchSelection Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let gate? ← match options.admission? with
    | some bound => some <$> AdmissionGate.new bound
    | none => pure none
  match selection with
  | .inline handler =>
      servePinned executor p address count? forceHandoff announce (fun pool pc =>
        serveWithAdmission gate? pc
          (handleConnectionPinned pool
            (fun head cursor => do
              let lane? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
              handler handlerContext
                { head := head, lane? := lane?, body := .live cursor.next })
            (finishResponsePinned pc pool) requestLimits pc ByteArray.empty))
  | .mailbox mailbox =>
      servePinned executor p address count? forceHandoff announce (fun pool pc =>
        serveWithAdmission gate? pc
          (handleConnectionPinned pool
            (fun head cursor => do
              let body? ← bufferRequestBodyPinned cursor ByteArray.empty
              match body? with
              | none => pure none
              | some (body, rest) => do
                  if ← pinnedLiftIO pc cursor.overflowed.get then pure none
                  else if ← pinnedLiftIO pc cursor.trailerLimited.get then pure none
                  else do
                    let lane? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
                    let outcome? ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
                      let job : LeanIn.Task.Async Unit :=
                        mailboxJob executor mailbox handlerContext
                          { head := head, lane? := lane?, body := body } resume
                      let _ ← Mailbox.offer mailbox.mailbox job
                      pure ()
                    match outcome? with
                    | .value (some response) => pure (some (response, rest))
                    | _ => pure none)
            (fun head _afterHead _cursor result =>
              match result with
              | some (response, rest) => do
                  let reusable ←
                    writeResponsePinned pc pool head.method
                      (reusableConnection head response) response
                  if reusable then pure (some rest) else pure none
              | none => pure none)
            requestLimits pc ByteArray.empty))

end HttpServerLeanin

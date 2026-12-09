import HttpServerLeanin.Context
import Http.H1
import Http.Server
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Error
import LeanIn.Task.Registry

namespace HttpServerLeanin

open Http

abbrev SharedHandler (Context : Type) :=
  Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- The request and response bounds this route uses. -/
private def limits : Http.Wire.Limits := {}

/-- Lift one `IO` action into the route's failing task effect: an exception becomes the
computation's error value rather than escaping the carrier. -/
private def liftIO {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => do
    let result ← EIO.catchExceptions (Except.ok <$> action)
      (fun (error : IO.Error) =>
        (pure (Except.error error) : BaseIO (Except IO.Error α)))
    k result ctx⟩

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

/-- Build one response header, or fail loudly on a name or value this wire cannot carry. -/
private def makeHeader (name value : String) :
    LeanIn.Task.EAsync IO.Error Http.Header :=
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
      throw (.userError s!"invalid response header {name}: {reprStr error}")

/-! ## Reading the request head -/

/-- Read one request head from `input`, receiving more bytes while the head is incomplete.
Bytes after the head are returned for the body reader. `none` is a clean end of the connection
between requests: the peer closed without starting another request, which ends the connection
without a response. -/
private partial def readHead? (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (input : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Option (Http.H1.RequestHead × ByteArray)) := do
  match Http.H1.parseRequestHead limits input with
  | .ok (head, rest) => pure (some (head, rest))
  | .error error =>
      match error with
      | .headIncomplete =>
          match ← LeanIn.Runtime.Conn.recv conn hooks (65536 : UInt64) with
          | none =>
              if input.isEmpty then pure none
              else throw (.userError "the peer closed before a complete request head arrived")
          | some bytes => readHead? conn hooks (input ++ bytes)
      | _ => throw (.userError s!"malformed request head: {reprStr error}")

/-! ## Route-level request framing

  A parsed head is not yet a message whose body this route can read: the framing fields are
  validated before the handler is invoked and before any body byte is consumed, and both public
  routes answer the same way. The shared framing verdict reports every refusal as one wire error,
  so the route maps that verdict to the status the client observes and closes the connection in
  every case. A request the client got wrong — a malformed or duplicated `Content-Length`, a
  `Content-Length` together with `Transfer-Encoding`, a transfer-coding list that does not end in
  `chunked`, or a `chunked` coding before the final one — is answered with 400. A final `chunked`
  preceded by a coding this server does not decode is answered with 501.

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

/-! ## The buffered route's request and response bodies

  The shared-scheduled route keeps the whole request body in memory and drains the handler's
  whole response body before writing. These helpers are that route's; the executor-local route
  streams both bodies instead. -/

/-- Whether a body read stopped because the connection has not delivered the rest of the body
yet, rather than because the framing is malformed. -/
private def bodyIsIncomplete : Http.Wire.WireError → Bool
  | .bodyTooShort _ => true
  | .chunkIncomplete => true
  | _ => false

/-- Read one request body from `input`, receiving more bytes while the declared framing is
incomplete. The bytes beyond the completed body are returned for the next request on the
connection. -/
private partial def readBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (head : Http.H1.RequestHead) (input : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  match Http.H1.readRequestBody limits head input with
  | .ok (body, _trailers, rest) => pure (body, rest)
  | .error error =>
      if bodyIsIncomplete error then
        match ← LeanIn.Runtime.Conn.recv conn hooks (65536 : UInt64) with
        | none =>
            throw (.userError "the peer closed before the request body completed")
        | some bytes => readBody conn hooks head (input ++ bytes)
      else
        throw (.userError s!"request body framing refused: {reprStr error}")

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

  These routes write one final response and implement no interim/final exchange and no protocol
  upgrade, so a handler-returned informational status is refused before any response byte is
  written. A 205 response carries no content: its handler body source is never opened, the
  framing is `Content-Length: 0` unless the handler already declared a zero, and any other
  declared length is refused before the head. -/

/-- The handler's declared `Content-Length`, or a loud failure for more than one field or a value
that is not a decimal count. A response carries at most one `Content-Length`, so even two identical
fields are refused rather than folded into one. -/
private def declaredContentLength? (headers : Array Http.Header) :
    LeanIn.Task.EAsync IO.Error (Option Nat) := do
  let values := headers.filterMap fun header =>
    if header.nameEq "content-length" then some header.value else none
  if values.size > 1 then
    throw (.userError
      s!"the response carries {values.size} Content-Length fields; a response must carry at most one")
  match values[0]? with
  | none => pure none
  | some text =>
      match text.trimAscii.toString.toNat? with
      | some length => pure (some length)
      | none =>
          throw (.userError
            s!"the response declares an invalid Content-Length: {reprStr text}")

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
205 response is written bodyless and never opens its source; any other response drains its whole
body and the head declares the drained size. On that path a handler-declared `Content-Length` is
accepted only as one decimal field naming exactly the drained byte count; a duplicate,
non-decimal, or unequal value is refused before the head. The head is encoded by the shared H1
encoder and the route writes the connection field itself: a response that leaves the connection
reusable carries none, and one that ends it carries exactly `Connection: close`. Returns whether
the connection remains reusable after the response. -/
private def writeResponseBuffered (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (method : Http.Method) (persist : Bool) (response : Http.Server.Response) :
    LeanIn.Task.EAsync IO.Error Bool := do
  refuseInformational response.status
  if hasHeader response.headers "transfer-encoding" then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  if statusForbidsContent response.status then do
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

/-! ## The executor-local route's streaming response

  The head is written before the body source is opened, and each piece is written as it is
  pulled. The source's `length` selects the framing: an exact length is written (and checked) as
  `Content-Length`, an unknown length is chunked on HTTP/1.1 and close-delimited otherwise. A
  HEAD request and a status that forbids a body write no body bytes and never open the source. -/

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

/-- Write a fixed-length response body, checking every piece against the declared count and the
final count against it exactly. An over-long piece is refused before it is written; a short body
is an error after the declared bytes that were written, so the connection closes without a second
response. -/
private partial def streamFixed (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (reader : Http.BodyReader) (declared written : Nat) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← liftIO reader.next with
  | .piece piece =>
      if written + piece.size > declared then
        throw (.userError
          s!"the response body exceeds its declared Content-Length {declared}: {written + piece.size} bytes were supplied")
      if !piece.isEmpty then
        LeanIn.Runtime.Conn.send conn hooks piece
      streamFixed conn hooks reader declared (written + piece.size)
  | .end =>
      if written != declared then
        throw (.userError
          s!"the response body ended after {written} of {declared} declared bytes")
  | .error detail =>
      throw (.userError
        s!"the response body source failed after {written} of {declared} bytes: {detail}")

/-- Write a chunked response body. Each nonempty piece is its own chunk, and the terminal zero
chunk is written only after the source reports its end; a source error after the head was written
closes the connection without a terminal chunk or a second response. -/
private partial def streamChunked (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (reader : Http.BodyReader) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← liftIO reader.next with
  | .piece piece =>
      if !piece.isEmpty then do
        LeanIn.Runtime.Conn.send conn hooks (chunkSizeLine piece.size)
        LeanIn.Runtime.Conn.send conn hooks piece
        LeanIn.Runtime.Conn.send conn hooks chunkDataEnd
      streamChunked conn hooks reader
  | .end => LeanIn.Runtime.Conn.send conn hooks lastChunk
  | .error detail =>
      throw (.userError
        s!"the response body source failed before the terminal chunk: {detail}")

/-- Write a close-delimited response body: the pieces as they arrive, with the connection's close
as the body's end. A source error closes the connection without a second response. -/
private partial def streamUntilClose (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (reader : Http.BodyReader) : LeanIn.Task.EAsync IO.Error Unit := do
  match ← liftIO reader.next with
  | .piece piece =>
      if !piece.isEmpty then LeanIn.Runtime.Conn.send conn hooks piece
      streamUntilClose conn hooks reader
  | .end => pure ()
  | .error detail =>
      throw (.userError s!"the response body source failed: {detail}")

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

/-- Write one response head-first and stream its body piece by piece. An informational status is
refused before the head, and a 205 response is written bodyless with zero-length framing without
opening its source. The handler's own `Transfer-Encoding` is refused; a declared
`Content-Length` is validated against the source's known length rather than trusted; a status
that forbids `Content-Length` refuses one. The route writes the connection field itself: a
response that leaves the connection reusable carries none, and one that ends it carries exactly
`Connection: close` — because the request or the handler's response asked for the close, because
the response's version is not HTTP/1.1, or because a close-delimited body ends only when the
connection does. Returns whether the connection remains reusable after the response. -/
private def writeResponseStreaming (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (method : Http.Method) (persist : Bool) (response : Http.Server.Response) :
    LeanIn.Task.EAsync IO.Error Bool := do
  refuseInformational response.status
  if hasHeader response.headers "transfer-encoding" then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  let declared ← declaredContentLength? response.headers
  let (framing, framingHeader?) ←
    if statusForbidsContent response.status then do
      checkNoContentLength? declared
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
      let header ← makeHeader name value
      headers := headers.push header
  | none => pure ()
  -- The connection's semantics are the route's, not the handler's: every handler-supplied
  -- Connection field is removed, and a connection that ends carries exactly one `Connection:
  -- close`. A response that leaves the connection reusable carries no Connection field at all.
  headers := headers.filter fun header => !header.nameEq "connection"
  if !keepAlive then
    headers := headers.push (← makeHeader "Connection" "close")
  match Http.H1.encodeResponseHead response.status headers response.version "" with
  | .error error =>
      throw (.userError s!"cannot encode the response head: {reprStr error}")
  | .ok head =>
      LeanIn.Runtime.Conn.send conn hooks head
  match framing with
  | .noBody => pure ()
  | .fixed length =>
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← liftIO source.openReader
          streamFixed conn hooks reader length 0
  | .chunked =>
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← liftIO source.openReader
          streamChunked conn hooks reader
  | .closeDelimited =>
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← liftIO source.openReader
          streamUntilClose conn hooks reader
  pure keepAlive

/-! ## The executor-local route's live request body

  The cursor drives the shared incremental decoder directly and never holds the body as one
  array. When the decoder needs more bytes, the cursor re-enters the caller-owned loop with
  `Runtime.runOn` on the same loop and executor that serve the connection, so the handler's pull
  parks on that loop and resumes on its owning thread. A nested `withCarrierLoop` is not used:
  the runtime refuses it, and the connection already has the one loop it needs. -/

/-- A live cursor over one request body: the incremental decoder, the bytes the connection has
delivered but the decoder has not consumed, and the bytes the decoder returned beyond the
completed body. -/
private structure RequestCursor (cap : Nat) where
  /-- The serving loop and executor the cursor re-enters for more bytes. -/
  context : ServerContext cap
  /-- The connection the body is read from. -/
  conn : LeanIn.Runtime.Conn
  /-- The connection's hooks. -/
  hooks : LeanIn.Runtime.Hooks
  /-- The decoder's continuation state. -/
  state : IO.Ref Http.Wire.RequestBody.State
  /-- Bytes delivered by the connection and not yet handed to the decoder. -/
  pending : IO.Ref ByteArray
  /-- Whether the body has ended. -/
  finished : IO.Ref Bool
  /-- The first failure this cursor reported, so later pulls report the same one. -/
  failure : IO.Ref (Option String)
  /-- The bytes beyond the completed body, belonging to the next request on the connection. The
  connection route parses them as that request's head only after the body has completed. -/
  rest : IO.Ref ByteArray

/-- A cursor at the start of a request body whose first input is the head's remainder. -/
private def RequestCursor.new {cap : Nat} (context : ServerContext cap)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (state : Http.Wire.RequestBody.State) (pending : ByteArray) :
    IO (RequestCursor cap) := do
  let state ← IO.mkRef state
  let pending ← IO.mkRef pending
  let finished ← IO.mkRef false
  let failure ← IO.mkRef (none : Option String)
  let rest ← IO.mkRef ByteArray.empty
  pure { context, conn, hooks, state, pending, finished, failure, rest }

/-- Finish the body with its final bytes and the input beyond it. -/
private def RequestCursor.finishWith (cursor : RequestCursor cap)
    (bytes rest : ByteArray) : IO Http.BodyRead := do
  cursor.rest.set rest
  cursor.finished.set true
  if bytes.isEmpty then pure .end else pure (.piece bytes)

/-- Report one failure, and remember it so a later pull reports the same detail. -/
private def RequestCursor.fail (cursor : RequestCursor cap) (detail : String) :
    IO Http.BodyRead := do
  cursor.failure.set (some detail)
  pure (.error detail)

/-- The next observation from the request body. The decoder's data and completion outcomes are
returned to the handler; a connection that needs more bytes is read with a nested
`Runtime.runOn` on the serving loop; end of input is completed through `RequestBody.endOfInput`
only when the framing is complete, and a malformed or truncated body is a typed error. -/
private partial def RequestCursor.next (cursor : RequestCursor cap) : IO Http.BodyRead := do
  if ← cursor.finished.get then
    pure .end
  else
    match ← cursor.failure.get with
    | some detail => pure (.error detail)
    | none =>
        let input ← cursor.pending.get
        cursor.pending.set ByteArray.empty
        let state ← cursor.state.get
        match Http.Wire.RequestBody.step limits state input with
        | .data bytes nextState =>
            cursor.state.set nextState
            pure (.piece bytes)
        | .completed bytes _trailers rest =>
            cursor.finishWith bytes rest
        | .error error =>
            cursor.fail s!"request body framing refused: {reprStr error}"
        | .needMore nextState =>
            cursor.state.set nextState
            match ← LeanIn.Runtime.runOn cursor.context.loop cursor.context.executor
                (LeanIn.Runtime.Conn.recv cursor.conn cursor.hooks (65536 : UInt64)) with
            | .error error =>
                cursor.fail
                  s!"the connection failed while reading the request body: {error}"
            | .ok none =>
                match Http.Wire.RequestBody.endOfInput nextState with
                | .completed bytes _trailers rest => cursor.finishWith bytes rest
                | .error error =>
                    cursor.fail s!"request body framing refused: {reprStr error}"
                | _ =>
                    cursor.fail
                      "the request body decoder did not complete at end of input"
            | .ok (some bytes) =>
                cursor.pending.set bytes
                cursor.next

/-! ## Connection handling -/

/-- Pull the request body cursor to its completion after the response, so the bytes beyond the
body are the next request's rather than this one's. `none` means the body did not complete: its
framing failed or the peer truncated it, so the connection cannot be reused. -/
private partial def drainRequestBody {cap : Nat} (cursor : RequestCursor cap) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match ← liftIO cursor.next with
  | .piece _ => drainRequestBody cursor
  | .end => pure (some (← liftIO cursor.rest.get))
  | .error _ => pure none

/-- Serve one accepted connection on the shared-scheduled route: read one request, invoke the
handler, write the response after draining its body, and reuse the connection for the next
request when the route's policy leaves it reusable. The buffered body read returns the bytes
beyond the completed body, which are the next request's head. -/
private partial def handleConnectionBuffered {cap : Nat} (context : ServerContext cap)
    (hooks : LeanIn.Runtime.Hooks)
    (handler : SharedHandler (ServerContext cap))
    (conn : LeanIn.Runtime.Conn) (pending : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← readHead? conn hooks pending with
  | none => pure ()
  | some (head, afterHead) => do
      match framingRefusal? head with
      | some status => do
          let _ ← writeResponseBuffered conn hooks head.method false
            (refusalResponse head status)
          pure ()
      | none => do
          let (body, rest) ← readBody conn hooks head afterHead
          let reader ← readerOver body
          let response ← handler context { head := head, body := reader }
          let reusable ←
            writeResponseBuffered conn hooks head.method (reusableConnection head response)
              response
          if reusable then
            handleConnectionBuffered context hooks handler conn rest
          else pure ()

/-- Serve one accepted connection on the executor-local route: read one request head, hand the
handler a live body cursor, and write its response head-first while streaming the body source
piece by piece. The request body's framing is validated before the handler runs, so a
contradictory request never reaches it. After the handler returns, the body cursor is drained to
its completion before the response's connection field is decided, so buffered body bytes are
never parsed as the next request and a body that does not complete is answered with a close. -/
private partial def handleConnectionStreaming {cap : Nat} (context : ServerContext cap)
    (hooks : LeanIn.Runtime.Hooks)
    (handler : Http.Server.Handler (ServerContext cap))
    (conn : LeanIn.Runtime.Conn) (pending : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← readHead? conn hooks pending with
  | none => pure ()
  | some (head, afterHead) => do
      match framingRefusal? head with
      | some status => do
          let _ ← writeResponseStreaming conn hooks head.method false
            (refusalResponse head status)
          pure ()
      | none => do
          let decoder ←
            match Http.H1.requestBodyDecoder head with
            | .ok state => pure state
            | .error error =>
                throw (.userError s!"request body framing refused: {reprStr error}")
          let cursor ← liftIO (RequestCursor.new context conn hooks decoder afterHead)
          let reader : Http.BodyReader := { next := cursor.next }
          let response ← liftIO (handler context { head := head, body := reader })
          -- The body must complete before the response's connection field is decided: a
          -- response that leaves the connection reusable carries no close field, so a body that
          -- turns out incomplete has to be answered with a close instead.
          match ← drainRequestBody cursor with
          | some rest => do
              let reusable ←
                writeResponseStreaming conn hooks head.method
                  (reusableConnection head response) response
              if reusable then
                handleConnectionStreaming context hooks handler conn rest
              else pure ()
          | none => do
              let _ ← writeResponseStreaming conn hooks head.method false response
              pure ()

/-- Accept until the executor is stopping, starting each accepted connection through
`launch` and draining the bodies already started before returning. The poll interval is the
cost of having no select over accept and stop; it does not delay an already accepted
connection beyond one tick. -/
private partial def acceptLoop {cap : Nat} (context : ServerContext cap)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (listener : LeanIn.Runtime.Listener) (interval : Std.Time.Millisecond.Offset)
    (launch : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error
      (LeanIn.Task.Task (Except IO.Error Unit)))
    (registry : LeanIn.Task.Registry (Except IO.Error Unit)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  if ← liftIO context.executor.isStopping then
    (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Registry.drain registry) :
      LeanIn.Task.EAsync IO.Error Unit)
  else
    match ← liftIO (LeanIn.Runtime.Listener.tryAccept listener) with
    | some client =>
        let handle ← launch client
        liftIO (LeanIn.Task.Registry.add registry handle)
        acceptLoop context hooks clock listener interval launch registry
    | none =>
        (LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.sleep clock interval) :
          LeanIn.Task.EAsync IO.Error Unit)
        acceptLoop context hooks clock listener interval launch registry

def serve {cap : Nat} (context : ServerContext cap) (listener : LeanIn.Runtime.Listener)
    (handler : Http.Server.Handler (ServerContext cap)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks : LeanIn.Runtime.Hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let body := fun client =>
    handleConnectionStreaming context hooks handler client ByteArray.empty
  let launch : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error
      (LeanIn.Task.Task (Except IO.Error Unit)) :=
    fun client => LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Async.spawn (LeanIn.Runtime.Conn.serveBody body client))
  let registry : LeanIn.Task.Registry (Except IO.Error Unit) ←
    liftIO LeanIn.Task.Registry.new
  acceptLoop context hooks clock listener (Std.Time.Millisecond.Offset.ofNat 10)
    launch registry

def serveShared {cap : Nat} (context : ServerContext cap)
    (listener : LeanIn.Runtime.Listener) (handler : SharedHandler (ServerContext cap)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks : LeanIn.Runtime.Hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let body := fun client =>
    handleConnectionBuffered context hooks handler client ByteArray.empty
  let launch : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error
      (LeanIn.Task.Task (Except IO.Error Unit)) :=
    fun client => liftIO
      (LeanIn.Runtime.spawnShared context.executor
        (LeanIn.Runtime.Conn.serveBody body client))
  let registry : LeanIn.Task.Registry (Except IO.Error Unit) ←
    liftIO LeanIn.Task.Registry.new
  acceptLoop context hooks clock listener (Std.Time.Millisecond.Offset.ofNat 10)
    launch registry

end HttpServerLeanin

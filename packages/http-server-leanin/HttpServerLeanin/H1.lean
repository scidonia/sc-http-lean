/-
  The package-local HTTP/1.1 compatibility driver.

  The compatibility routes use a package-local port of the pinned v0.9.2 request codec and
  body reader: they parse request lines and field lines, read a request body incrementally, and
  write responses over the caller-owned LeanIn connection. The protocol decisions are the pinned
  compatibility policy, not the shared core routes' one-final-response policy. A request is
  dispatched as soon as its head parses and its body is streamed to the handler; the body's
  framing fields are interpreted by the pinned `chunked?`/`contentLength?` rule, so a
  `Content-Length` and a `Transfer-Encoding` that disagree are dispatched rather than refused;
  a fixed `Content-Length` over `Limits.maxBody` is refused with `413` before the handler runs; a
  chunked body is bounded as it is read; `maxHeaders` bounds the head's field lines and no head
  or trailer byte or further count cap is imposed; the per-connection message count decides
  keep-alive; and the continue answer is either the driver's automatic `100` or the
  application's, never both.

  `Limits` is package-local on purpose. Its four fields and defaults are those of the pinned
  v0.9.2 `H1.Limits`; the shared `RequestLimits` is not a substitute, because it has no message
  cap and no continue switch, and its body bound has a different default. No type from
  `LeanIn.Http` is re-exported here.

  Adapted from the LeanIn `v0.10.1` release (`ec6b1f40`), Apache-2.0, copyright 2026 Scidonia
  Limited: the request-line and field-line codec and the framing helpers follow
  `LeanIn/Http/Core.lean` (blob `3f9930715bad460ef9406da8eb90542e14ed259f`), and the body reader,
  response writer and exchange driver follow `LeanIn/Http/Server.lean` (blob
  `f9a87c3c2feaafc1c124e3d18b9f93c32fa30f0d`), adapted to this package's own runtime rather than
  copied verbatim. Those source blobs are byte-identical in `v0.9.2`. `docs/THIRD_PARTY.md` records
  the mapping and the changes.
-/
import LeanIn.Async
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Runtime.VM
import LeanIn.Task.Error

namespace HttpServerLeanin.H1

open LeanIn.Runtime

/-! ## The route's bounds and policy -/

/-- The bounds one compatibility route applies to a connection: the most field lines a head may
carry, the most messages a connection may serve, the most request-body bytes a message may carry,
and whether the driver or the application answers `Expect: 100-continue`. -/
structure Limits where
  /-- The most field lines one request head may carry. The pinned parser counts field lines only;
  it imposes no head-byte cap. -/
  maxHeaders : Nat := 100
  /-- The most messages one connection may serve before keep-alive is dropped. -/
  maxMessages : Nat := 100
  /-- The most request-body bytes one message may deliver. A fixed `Content-Length` over this
  bound is refused before the handler runs; a chunked body is refused as it crosses the bound. -/
  maxBody : Nat := 1048576
  /-- Whether the driver writes `100 Continue` itself. A server with an application continue
  callback turns this off and sends the interim response through the writer instead. -/
  autoContinue : Bool := true
deriving Repr, BEq, DecidableEq

/-- Who answers `Expect: 100-continue`. -/
inductive ContinuePolicy where
  /-- The driver answers an expecting request itself, when `Limits.autoContinue` allows it. -/
  | automatic
  /-- The handler answers through its writer; the driver writes no interim response. -/
  | application
deriving Inhabited, Repr, BEq, DecidableEq

/-- Why a head parse was refused, passed to `Config.headRefusal?` before the driver writes its
refusal response. -/
inductive HeadRefusal where
  /-- The request line or a field line is not a valid HTTP/1 head. -/
  | malformed
  /-- The head carries more field lines than `Limits.maxHeaders`. -/
  | headersTooLarge
  /-- The head declares more body than `Limits.maxBody`. -/
  | bodyTooLarge
deriving Inhabited, Repr, BEq, DecidableEq

/-- One connection's drive configuration. -/
structure Config where
  /-- The protocol bounds. -/
  limits : Limits := {}
  /-- The longest a single connection read may wait for bytes or EOF. -/
  stallTimeout : Std.Time.Millisecond.Offset := 12000
  /-- Who answers `Expect: 100-continue`. -/
  continuePolicy : ContinuePolicy := .automatic
  /-- Optional parse-refusal hook: invoked once on the connection lane when a head parse fails
  and before the driver writes its `400`/`431`/`413` refusal response. `none` preserves the
  existing refusal path exactly. -/
  headRefusal? : Option (HeadRefusal → IO Unit) := none

/-- A response head as this driver writes it: the status code, the reason phrase exactly as the
route supplies it, and the fields in order. -/
structure ResponseHead where
  /-- The status code, 100 through 999. -/
  status : Nat := 200
  /-- The reason phrase written after the status code. -/
  reason : String := "OK"
  /-- The field lines, in write order. A name is matched case-insensitively where this driver
  inspects it. -/
  headers : Array (String × String) := #[]
deriving Inhabited

/-- Whether a status may not carry a body (RFC 9110 §6.4.1), as the pinned compatibility writer
applies it. A `205` is not in this set: the compatibility route streams its body. -/
def bodyForbidden (status : Nat) : Bool :=
  status < 200 || status == 204 || status == 304

/-- The interim response for `Expect: 100-continue`. -/
def continueBytes : ByteArray := "HTTP/1.1 100 Continue\r\n\r\n".toUTF8

/-- The failure a body read raises when the request exceeds `Limits.maxBody`. The driver maps it
to `413 Payload Too Large` when no response has started. -/
def bodyTooLarge : IO.Error := .userError "Http: request body exceeds maxBody"

/-- Whether a handler's failure is the body-limit error. -/
def isBodyTooLarge (error : IO.Error) : Bool := error.toString == bodyTooLarge.toString

/-! ## The request codec

  A port of the pinned v0.9.2 `LeanIn.Http.H1` request parse: one request line, field lines, and
  a terminating blank line, with the target and every field name/value kept as a `Slice` into the
  read buffer. A line ends at LF, with an optional preceding CR. The request line is
  `<method> SP <target> SP HTTP/1.<0|1>`; a field line must carry a colon; field values have OWS
  trimmed. `Limits.maxHeaders` counts field lines; there is no byte cap. -/

/-- A half-open range of indices into a `ByteArray` — a view, not a copy. -/
structure Slice where
  start : Nat
  stop : Nat
deriving Inhabited, Repr, BEq, DecidableEq

namespace Slice

/-- The slice's length. -/
@[inline] def size (s : Slice) : Nat := s.stop - s.start

/-- The slice's bytes, copied out. -/
@[inline] def toByteArray (buf : ByteArray) (s : Slice) : ByteArray := buf.extract s.start s.stop

/-- The slice as a `String`, `none` if not valid UTF-8. -/
def toString? (buf : ByteArray) (s : Slice) : Option String :=
  String.fromUTF8? (toByteArray buf s)

/-- Case-insensitive ASCII byte equality (field names are case-insensitive). -/
def eqBytesCI (buf : ByteArray) (sl : Slice) (bs : ByteArray) : Bool :=
  sl.size == bs.size && Id.run do
    let mut ok := true
    for i in [0:sl.size] do
      let c := buf.get! (sl.start + i)
      let l := if c ≥ 0x41 && c ≤ 0x5A then c + 0x20 else c
      let d := bs.get! i
      let e := if d ≥ 0x41 && d ≤ 0x5A then d + 0x20 else d
      ok := ok && l == e
    return ok

end Slice

/-- The request methods the pinned parser dispatches on, plus `other`. -/
inductive Method where
  | get | head | post | put | delete | options | patch | trace | connect | other
deriving Inhabited, Repr, BEq, DecidableEq

/-- The HTTP versions the pinned parser accepts. -/
inductive Version where
  | v10 | v11
deriving Inhabited, Repr, BEq, DecidableEq

/-- A parsed request head. The target and every field name/value are views into `buf`, which
rides along so the head is self-contained. -/
structure RequestHead where
  buf : ByteArray := .empty
  method : Method := .get
  /-- The method token exactly as sent, a view into `buf`. -/
  methodToken : Slice := default
  version : Version := .v11
  target : Slice := default
  headers : Array (Slice × Slice) := #[]
deriving Inhabited

namespace RequestHead

/-- The request target as a `String`, `none` if not valid UTF-8. -/
def targetString? (h : RequestHead) : Option String := Slice.toString? h.buf h.target

/-- The request target as a `String` (empty if not valid UTF-8). -/
def targetString (h : RequestHead) : String := (h.targetString?).getD ""

/-- The method token exactly as sent, `none` if it is not valid UTF-8. -/
def methodTokenString? (h : RequestHead) : Option String :=
  Slice.toString? h.buf h.methodToken

/-- The method token exactly as sent (empty if it is not valid UTF-8). -/
def methodTokenString (h : RequestHead) : String := (h.methodTokenString?).getD ""

/-- The value view of the first field whose name matches `name` (ASCII case-insensitive). -/
def headerSlice? (h : RequestHead) (name : ByteArray) : Option Slice :=
  h.headers.findSome? fun (n, v) => if Slice.eqBytesCI h.buf n name then some v else none

/-- The value of the first field matching `name` as a `String`. -/
def headerValue? (h : RequestHead) (name : ByteArray) : Option String :=
  (h.headerSlice? name).bind (fun v => Slice.toString? h.buf v)

end RequestHead

/-- Why a head parse did not complete. -/
inductive HeadError where
  | badRequest
  | headersTooLarge
  | bodyTooLarge
deriving Inhabited, Repr, BEq

/-- Where the body decoder is in a chunked request body. -/
inductive ChunkState where
  /-- Waiting for a chunk-size line (hex, optionally followed by extensions). -/
  | sizeLine
  /-- Inside a chunk with this many bytes still to come. -/
  | data (remaining : Nat)
  /-- The two bytes after a chunk's data. -/
  | dataCRLF
  /-- After the zero-size chunk: trailer lines until the terminating blank line. -/
  | trailers
  /-- Terminated. -/
  | done
deriving Inhabited, Repr, BEq, DecidableEq

/-- The result of trying to parse a head from a buffer at a position. -/
inductive HeadResult where
  | incomplete
  | ok (head : RequestHead) (rest : Nat)
  | failed (err : HeadError)
deriving Inhabited

/-- Index of the first `\n` at or after `start`. -/
def findLF (buf : ByteArray) (start : Nat) : Option Nat := Id.run do
  let n := buf.size
  let mut i := start
  while i < n do
    if buf.get! i == 0x0A then return some i
    i := i + 1
  return none

/-- The method for the bytes `[start, stop)`: dispatch on the first byte, no chain. -/
def methodOf (buf : ByteArray) (start stop : Nat) : Option Method :=
  let len := stop - start
  let b (i : Nat) : UInt8 := if i < len then buf.get! (start + i) else 0
  if len == 0 then none
  else match b 0 with
  | 0x47 => if len == 3 && b 1 == 0x45 && b 2 == 0x54 then some .get else some .other
  | 0x48 => if len == 4 && b 1 == 0x45 && b 2 == 0x41 && b 3 == 0x44 then some .head else some .other
  | 0x50 => if len == 4 && b 1 == 0x4F && b 2 == 0x53 && b 3 == 0x54 then some .post
            else if len == 3 && b 1 == 0x55 && b 2 == 0x54 then some .put
            else if len == 5 && b 1 == 0x41 && b 2 == 0x54 && b 3 == 0x43 && b 4 == 0x48 then some .patch
            else some .other
  | 0x44 => if len == 6 && b 1 == 0x45 && b 2 == 0x4C && b 3 == 0x45 && b 4 == 0x54 && b 5 == 0x45 then some .delete else some .other
  | 0x4F => if len == 7 && b 1 == 0x50 && b 2 == 0x54 && b 3 == 0x49 && b 4 == 0x4F && b 5 == 0x4E && b 6 == 0x53 then some .options else some .other
  | 0x54 => if len == 5 && b 1 == 0x52 && b 2 == 0x41 && b 3 == 0x43 && b 4 == 0x45 then some .trace else some .other
  | 0x43 => if len == 7 && b 1 == 0x4F && b 2 == 0x4E && b 3 == 0x4E && b 4 == 0x45 && b 5 == 0x43 && b 6 == 0x54 then some .connect else some .other
  | _ => some .other

/-- Trim leading/trailing spaces and tabs (OWS) from `[start, stop)`. -/
def trimOWS (buf : ByteArray) (start stop : Nat) : Slice := Id.run do
  let n := buf.size
  let isSp (c : UInt8) : Bool := c == 0x20 || c == 0x09
  let mut i := start
  while i < stop && i < n && isSp (buf.get! i) do i := i + 1
  let mut j := stop
  while start < j && isSp (buf.get! (j - 1)) do j := j - 1
  return { start := i, stop := j }

/-- Parse the request line `METHOD SP target SP HTTP/<major>.<minor>` from `[start, stop)`. -/
def parseRequestLine (buf : ByteArray) (start stop : Nat) :
    Option (Method × Slice × Slice × Version) := Id.run do
  let mut i := start
  while i < stop && buf.get! i != 0x20 do i := i + 1
  if i >= stop then return none
  let mStop := i
  i := i + 1
  let tStart := i
  while i < stop && buf.get! i != 0x20 do i := i + 1
  if i >= stop then return none
  let tStop := i
  i := i + 1
  let vStart := i
  if stop - vStart < 8 then return none
  if buf.get! vStart != 0x48 || buf.get! (vStart+1) != 0x54 || buf.get! (vStart+2) != 0x54
     || buf.get! (vStart+3) != 0x50 || buf.get! (vStart+4) != 0x2F || buf.get! (vStart+5) != 0x31
     || buf.get! (vStart+6) != 0x2E then return none
  let vb := buf.get! (vStart + 7)
  if vb != 0x31 && vb != 0x30 then return none
  let v := if vb == 0x31 then Version.v11 else Version.v10
  match methodOf buf start mStop with
  | some m => return some (m, { start := start, stop := mStop }, { start := tStart, stop := tStop }, v)
  | none => return none

/-- The result of scanning the field lines. -/
inductive HeadersResult where
  | incomplete
  | ok (headers : Array (Slice × Slice)) (rest : Nat)
  | failed (err : HeadError)
deriving Inhabited

/-- Parse the field lines and the terminating blank line from `pos`. A line starting with a
colon-less token is `badRequest`; the count bound refuses the line that would exceed it. -/
partial def parseHeaders (buf : ByteArray) (pos count limit : Nat)
    (acc : Array (Slice × Slice)) : HeadersResult :=
  match findLF buf pos with
  | none => .incomplete
  | some nl =>
    let lineStop := if nl > pos && buf.get! (nl - 1) == 0x0D then nl - 1 else nl
    let next := nl + 1
    if lineStop == pos then
      .ok acc next                                             -- blank line: head complete
    else if count ≥ limit then .failed .headersTooLarge
    else Id.run do
      let mut i := pos
      while i < lineStop && buf.get! i != 0x3A do i := i + 1
      if i >= lineStop then return .failed .badRequest
      let name := { start := pos, stop := i }
      let value := trimOWS buf (i + 1) lineStop
      return parseHeaders buf next (count + 1) limit (acc.push (name, value))

/-- Parse a whole request head from `buf` starting at `pos`. A line ends at LF, with an optional
preceding CR; there is no byte cap, and only the field-line count is bounded. -/
def parseHead (buf : ByteArray) (pos : Nat) (limits : Limits) : HeadResult :=
  match findLF buf pos with
  | none => .incomplete
  | some nl =>
    let lineStop := if nl > pos && buf.get! (nl - 1) == 0x0D then nl - 1 else nl
    let afterLine := nl + 1
    match parseRequestLine buf pos lineStop with
    | none => .failed .badRequest
    | some (method, methodToken, target, version) =>
      match parseHeaders buf afterLine 0 limits.maxHeaders #[] with
      | .incomplete => .incomplete
      | .failed e => .failed e
      | .ok headers bodyStart => .ok { buf, method, methodToken, version, target, headers } bodyStart

/-- Hex value of one ASCII digit, `none` if it is not one. -/
def hexDigit (c : UInt8) : Option Nat :=
  if c ≥ 0x30 && c ≤ 0x39 then some (c - 0x30).toNat
  else if c ≥ 0x61 && c ≤ 0x66 then some ((c - 0x61).toNat + 10)
  else if c ≥ 0x41 && c ≤ 0x46 then some ((c - 0x41).toNat + 10)
  else none

/-- Parse a chunk-size line `[start, stop)`: hex digits, then optional chunk extensions (`;…`) or
OWS. -/
def chunkSize? (buf : ByteArray) (start stop : Nat) : Option Nat := Id.run do
  let mut acc := 0
  let mut any := false
  for i in [start:stop] do
    let c := buf.get! i
    if c == 0x3B then break                                     -- chunk extension: ignore the rest
    match hexDigit c with
    | some d => acc := acc * 16 + d; any := true
    | none => if c == 0x20 || c == 0x09 then break else return none
  return if any then some acc else none

/-- The `Content-Length` count the pinned compatibility rule reads: the first `Content-Length`
field whose value is a nonempty run of ASCII decimal digits. A field whose value is not such a
run contributes no count, and the search continues. -/
def contentLength? (buf : ByteArray) (headers : Array (Slice × Slice)) : Option Nat :=
  let clName := "content-length".toUTF8
  headers.findSome? fun (n, v) =>
    if Slice.eqBytesCI buf n clName then
      Id.run do
        let mut acc := 0
        let mut any := false
        for i in [v.start:v.stop] do
          let c := buf.get! i
          if c ≥ 0x30 && c ≤ 0x39 then
            acc := acc * 10 + (c - 0x30).toNat
            any := true
          else return none
        return if any then some acc else none
    else none

/-- Whether the body is read as chunked: the final nonempty coding of the first
`Transfer-Encoding` field is `chunked`. -/
def chunked? (head : RequestHead) : Bool :=
  match head.headerValue? "transfer-encoding".toUTF8 with
  | none => false
  | some v =>
    let toks := v.splitOn "," |>.map (fun t => t.trimAscii.toString.toLower)
      |>.filter (fun t => !t.isEmpty)
    toks.getLast? == some "chunked"

/-- Whether the request asks for the connection to be closed (HTTP/1.0 defaults to close). -/
def wantsClose (buf : ByteArray) (head : RequestHead) : Bool :=
  let connName := "connection".toUTF8
  let conn := head.headers.findSome? fun (n, v) =>
    if Slice.eqBytesCI buf n connName then some v else none
  match conn with
  | some v => if Slice.eqBytesCI buf v "close".toUTF8 then true
              else if Slice.eqBytesCI buf v "keep-alive".toUTF8 then false
              else head.version == Version.v10
  | none => head.version == Version.v10

/-- Whether the request asks the server to send `100 Continue` before its body. -/
def expectsContinue (head : RequestHead) : Bool :=
  match head.headerValue? "expect".toUTF8 with
  | none => false
  | some v => (v.splitOn ",").any fun t => t.trimAscii.toString.toLower == "100-continue"

/-! ## The handler's view of a request body and a response -/

/-- A request body as the handler sees it: `recv n` returns at most `n` bytes, then `none` at the
end. The reader enforces `Limits.maxBody` itself, so the body cannot grow past the configured
ceiling. A transport failure, a stall, or the peer closing mid-body aborts in the handler's
effect: the handler's `try` cannot see it, so such a peer ends the connection rather than
looking like an EOF or an application error. -/
structure BodyReader where
  /-- Read at most `n` bytes, then `none` at the end of the body. -/
  recv : Nat → VM (Option ByteArray)
  /-- Whether the whole body has been consumed. An unread body closes the connection instead of
  being parsed as the next request. -/
  drained : VM Bool
  /-- Bytes after the body: the next request on the connection. -/
  leftover : VM ByteArray
  /-- The peer's address, when the shim can read it. -/
  peer : Option Std.Net.SocketAddress

/-- A response body as the handler writes it. `start` sends the head and fixes the framing: a
declared `Content-Length`, else chunked on HTTP/1.1, else close-delimited. A transport failure in
any send aborts rather than raising: there is no peer left to answer. -/
structure ResponseWriter where
  /-- Send an interim `100 Continue` (used when the driver's own answer is off). -/
  sendContinue : VM Unit
  /-- Send the response head and fix the framing. -/
  start : ResponseHead → VM Unit
  /-- Write one body piece through the framing `start` fixed. -/
  write : ByteArray → VM Unit
  /-- Finish the body: the terminal chunk for a chunked body, nothing otherwise. -/
  finish : VM Unit
  /-- Whether the response was started and finished, and whether it is chunked. -/
  status : VM (Bool × Bool × Bool)

/-- A streaming request handler: the parsed head, the body reader, and the response writer. -/
abbrev StreamHandler := RequestHead → BodyReader → ResponseWriter → VM Unit

/-- A streaming request handler that also receives the per-request ambient `Task.Local`. -/
abbrev LocalStreamHandler :=
  RequestHead → LeanIn.Task.Local → BodyReader → ResponseWriter → VM Unit

/-- Write one buffered response through the writer: declare the body's length unless the head
already carries one, then write the body and finish. -/
def respond (writer : ResponseWriter) (head : ResponseHead) (body : ByteArray) : VM Unit := do
  let head :=
    if head.headers.any fun (name, _) => name.toLower == "content-length" then head
    else { head with headers := head.headers.push ("Content-Length", toString body.size) }
  writer.start head
  writer.write body
  writer.finish

/-! ## `VM` and connection bridges -/

/-- Read a reference from within a `VM` leaf's `IO` action. -/
private def ioRefGet {σ : Type} (ref : IO.Ref σ) : IO σ := BaseIO.toIO ref.get

/-- Write a reference from within a `VM` leaf's `IO` action. -/
private def ioRefSet {σ : Type} (ref : IO.Ref σ) (value : σ) : IO Unit :=
  BaseIO.toIO (ref.set value)

/-- One raw body read inside a `VM` leaf, aborting on a stall, a close, or a transport failure. -/
private def readBodyChunkIo (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) (phase : String)
    (onBytes : ByteArray → IO Unit) (onFail : IO.Error → IO Unit) : IO Unit :=
  let resume : Option (Except IO.Error (Option ByteArray)) → IO Unit := fun result =>
    match result with
    | none => onFail (.userError s!"Http: the peer stalled {phase}")
    | some (.ok none) => onFail (.userError s!"Http: the peer closed {phase}")
    | some (.ok (some bytes)) => onBytes bytes
    | some (.error error) => onFail error
  if clock.swept then
    LeanIn.Runtime.Io.recvStallRaw conn stall 65536 resume
  else
    LeanIn.Runtime.Io.recvTimeoutRaw conn clock.schedule stall 65536 resume

/-! ## The request body reader

  A port of the pinned v0.9.2 streaming decoder. A `Content-Length` body delivers exactly its
  declared count; a chunked body delivers chunk data as it arrives, consumes the two bytes after
  each chunk and every trailer line without validating or counting them, and ends at the
  terminal blank line. The route's body ceiling is enforced on delivered body bytes, so exactly
  `maxBody` is accepted and the first octet over it refuses the read. -/

/-- The decoder's running state. -/
structure BodyState where
  /-- Bytes not yet decoded; `pos` is how far the decoder has read. -/
  buf : ByteArray := .empty
  pos : Nat := 0
  /-- Fixed-length bytes still expected, when the body is `Content-Length` framed. -/
  remaining : Option Nat := none
  /-- The chunk decoder's state, when the body is chunked. -/
  chunk : Option ChunkState := none
  /-- The body has ended. -/
  done : Bool := true
  /-- Bytes after the body's end: a pipelined next request, handed back to the machine. -/
  leftover : ByteArray := .empty
  /-- Body bytes already handed to the handler. -/
  seen : Nat := 0
  /-- The most body bytes this reader will hand over. -/
  limit : Nat := 1048576
  /-- A declared `Content-Length` already over the limit: fail on the first read. -/
  tooLarge : Bool := false
deriving Inhabited

/-- The writer's running state. -/
private structure WriterState where
  started : Bool := false
  finished : Bool := false
  chunked : Option Bool := none
  status : Option Nat := none
deriving Inhabited

/-- The private per-request state cell: the body decoder and the response writer share one
reference for one request. -/
private structure RequestState where
  body : BodyState
  writer : WriterState
deriving Inhabited

/-- Read the request's private state in one `VM` leaf. -/
private def getRequestState (cell : IO.Ref RequestState) : VM RequestState :=
  monadLift (ioRefGet cell)

/-- Replace the writer half of the request's state without disturbing the body half. -/
private def setWriterState (cell : IO.Ref RequestState) (writer : WriterState) : IO Unit := do
  let st ← ioRefGet cell
  ioRefSet cell { st with writer }

/-- The outcome of one body-read leaf: a delivered piece or the end of the body, a framing or
body-limit error raised in the handler's effect, or a transport failure for the abort channel. -/
private inductive BodyRecvResult where
  | ok (data : Option ByteArray)
  | raise (error : IO.Error)
  | abort (error : IO.Error)

/-- Commit the decoder's final state once, preserving the writer half, and report the outcome. -/
private def finishBodyRecv (cell : IO.Ref RequestState) (body : BodyState)
    (finish : BodyRecvResult → IO Unit) (result : BodyRecvResult) : IO Unit := do
  let st ← ioRefGet cell
  ioRefSet cell { st with body }
  finish result

/-- Decode one body piece from a local state in a single `IO` leaf callback: advance the state,
perform a raw read inside the same callback only when the buffer runs out, and commit the state
once at the read's outcome. -/
private partial def bodyDecodeIo (cell : IO.Ref RequestState)
    (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) (n : Nat)
    (finish : BodyRecvResult → IO Unit) (s : BodyState) : IO Unit := do
  if s.tooLarge then
    finishBodyRecv cell s finish (.raise bodyTooLarge)
  else if s.done then
    finishBodyRecv cell { s with leftover := s.buf.extract s.pos s.buf.size } finish (.ok none)
  else if s.pos >= s.buf.size then
    readBodyChunkIo conn clock stall "while sending a request body"
      (fun bytes => bodyDecodeIo cell conn clock stall n finish { s with buf := s.buf ++ bytes })
      (fun error => finishBodyRecv cell s finish (.abort error))
  else if let some rem := s.remaining then
    let avail := s.buf.size - s.pos
    let k := min (min n rem) avail
    let data := s.buf.extract s.pos (s.pos + k)
    let rem' := rem - k
    let done := rem' == 0
    let leftover := if done then s.buf.extract (s.pos + k) s.buf.size else .empty
    if s.seen + k > s.limit then
      finishBodyRecv cell s finish (.raise bodyTooLarge)
    else
      finishBodyRecv cell
        { s with pos := s.pos + k, remaining := some rem', done, leftover, seen := s.seen + k }
        finish (.ok (some data))
  else match s.chunk with
  | some .sizeLine =>
    match findLF s.buf s.pos with
    | none =>
      readBodyChunkIo conn clock stall "in a chunk-size line"
        (fun bytes => bodyDecodeIo cell conn clock stall n finish { s with buf := s.buf ++ bytes })
        (fun error => finishBodyRecv cell s finish (.abort error))
    | some nl =>
      let lineStop := if nl > s.pos && s.buf.get! (nl - 1) == 0x0D then nl - 1 else nl
      match chunkSize? s.buf s.pos lineStop with
      | none => finishBodyRecv cell s finish (.raise (.userError "Http: malformed chunk size"))
      | some 0 =>
        bodyDecodeIo cell conn clock stall n finish
          { s with pos := nl + 1, chunk := some .trailers }
      | some sz =>
        bodyDecodeIo cell conn clock stall n finish
          { s with pos := nl + 1, chunk := some (.data sz) }
  | some (.data rem) =>
    let avail := s.buf.size - s.pos
    if avail == 0 then
      readBodyChunkIo conn clock stall "in a chunk"
        (fun bytes => bodyDecodeIo cell conn clock stall n finish { s with buf := s.buf ++ bytes })
        (fun error => finishBodyRecv cell s finish (.abort error))
    else
      let k := min (min n rem) avail
      let data := s.buf.extract s.pos (s.pos + k)
      let rem' := rem - k
      if s.seen + k > s.limit then
        finishBodyRecv cell s finish (.raise bodyTooLarge)
      else
        let next := if rem' == 0 then
            { s with pos := s.pos + k, chunk := some .dataCRLF, seen := s.seen + k }
          else
            { s with pos := s.pos + k, chunk := some (.data rem'), seen := s.seen + k }
        finishBodyRecv cell next finish (.ok (some data))
  | some .dataCRLF =>
    if s.buf.size - s.pos < 2 then
      readBodyChunkIo conn clock stall "after a chunk"
        (fun bytes => bodyDecodeIo cell conn clock stall n finish { s with buf := s.buf ++ bytes })
        (fun error => finishBodyRecv cell s finish (.abort error))
    else
      bodyDecodeIo cell conn clock stall n finish
        { s with pos := s.pos + 2, chunk := some .sizeLine }
  | some .trailers =>
    match findLF s.buf s.pos with
    | none =>
      readBodyChunkIo conn clock stall "in trailers"
        (fun bytes => bodyDecodeIo cell conn clock stall n finish { s with buf := s.buf ++ bytes })
        (fun error => finishBodyRecv cell s finish (.abort error))
    | some nl =>
      let lineStop := if nl > s.pos && s.buf.get! (nl - 1) == 0x0D then nl - 1 else nl
      if lineStop == s.pos then
        finishBodyRecv cell
          { s with pos := nl + 1, chunk := some .done, done := true,
                   leftover := s.buf.extract (nl + 1) s.buf.size }
          finish (.ok none)
      else
        bodyDecodeIo cell conn clock stall n finish { s with pos := nl + 1 }
  | some .done =>
    finishBodyRecv cell
      { s with done := true, leftover := s.buf.extract s.pos s.buf.size } finish (.ok none)
  | none =>
    finishBodyRecv cell s finish (.raise (.userError "Http: body framing lost"))

/-- `recv` over the private body state in one `IO` leaf callback: read the state once, decode,
perform any raw read inside the same callback, and commit the state once. -/
private partial def bodyRecvIo (cell : IO.Ref RequestState)
    (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) (n : Nat)
    (finish : BodyRecvResult → IO Unit) : IO Unit := do
  let st ← ioRefGet cell
  bodyDecodeIo cell conn clock stall n finish st.body

/-- Read the next body piece in one `VM` leaf: decode from the private state, update it once,
and perform any needed raw read inside the same leaf callback. -/
private def recvBody (cell : IO.Ref RequestState) (conn : LeanIn.Runtime.Conn)
    (clock : LeanIn.Runtime.Clock) (stall : Std.Time.Millisecond.Offset)
    (n : Nat) : VM (Option ByteArray) := do
  let action : VM (Except IO.Error (Option ByteArray)) :=
    VM.abortOnFailure fun kok kab =>
      bodyRecvIo cell conn clock stall n fun
        | .ok data => kok (.ok data)
        | .raise error => kok (.error error)
        | .abort error => kab error
  let decision ← action
  match decision with
  | .ok data => pure data
  | .error error => throw error

/-- The body reader for a request: a bodyless request with no bytes already buffered behind the
head gets a pure reader (`recv` returns `none`, the body is drained, and no bytes are left over)
without touching the state cell; any other request decodes from the shared state cell. -/
private def bodyReaderFor (cell : IO.Ref RequestState) (initial : ByteArray)
    (chunked : Bool) (cl : Nat) (conn : LeanIn.Runtime.Conn)
    (clock : LeanIn.Runtime.Clock) (stall : Std.Time.Millisecond.Offset)
    (peer : Option Std.Net.SocketAddress) : BodyReader :=
  if !chunked && cl == 0 && initial.isEmpty then
    { recv := fun _ => pure none
      drained := pure true
      leftover := pure ByteArray.empty
      peer }
  else
    { recv := fun n => recvBody cell conn clock stall n
      drained := (do
        let st ← getRequestState cell
        pure st.body.done)
      leftover := (do
        let st ← getRequestState cell
        pure st.body.leftover)
      peer }

/-! ## The response writer

  The framing is chosen once at `start` and every operation stays in the handler's effect. The
  head is encoded by the package-local port of the pinned v0.9.2 encoder, which interpolates the
  supplied status, reason, and fields verbatim; `encodeHead` records the raw-header
  compatibility risk this preserves. -/

/-- A byte count as lowercase hexadecimal digits, most significant first. -/
private def hexOf (n : Nat) : String := String.ofList (Nat.toDigits 16 n)

/-- Encode one response head as HTTP/1.1: the status line, one `name: value` line per field, and
the terminating blank line.

This is the pinned v0.9.2 encoder, and it interpolates the status code, the reason phrase, and
every field name and value into the head verbatim. A route that supplies a crafted reason phrase
or field value can therefore add head lines or a second head on the wire. That is the legacy
compatibility behavior, preserved for wire parity; this port does not harden it and must not be
described as doing so. -/
private def encodeHead (head : ResponseHead) : ByteArray :=
  let fields := String.join (head.headers.toList.map fun (name, value) => s!"{name}: {value}\r\n")
  (s!"HTTP/1.1 {head.status} {head.reason}\r\n" ++ fields ++ "\r\n").toUTF8

/-- Build the writer for one response over the connection. `bodyAllowed` is false for a `HEAD`
request; a status that forbids a body suppresses the body bytes while the head is still framed.
Every operation reads and updates the request's private state and performs its raw send in at
most one `VM` leaf; a transport failure aborts while a validation error raises. -/
private def responseWriter (cell : IO.Ref RequestState) (conn : LeanIn.Runtime.Conn)
    (version : Version) (bodyAllowed : Bool) : ResponseWriter :=
  { sendContinue :=
      VM.abortOnFailure fun kok kab =>
        LeanIn.Runtime.Io.sendAllRaw conn #[continueBytes] fun
          | .ok _ => kok ()
          | .error error => kab error
    start := fun head => do
      let declared := head.headers.any fun (name, _) => name.toLower == "content-length"
      let closeAsked := head.headers.any fun (name, value) =>
        name.toLower == "connection" &&
          (value.splitOn ",").any fun token =>
            token.trimAscii.toString.toLower == "close"
      let allowed := bodyAllowed && !bodyForbidden head.status
      let chunked := allowed && !declared && version == Version.v11
      let head := { head with headers := head.headers.filter fun (name, _) =>
        name.toLower != "transfer-encoding" }
      let head := if chunked then
          { head with headers := head.headers.push ("Transfer-Encoding", "chunked") }
        else head
      let head := if closeAsked then
          { head with headers := head.headers.push ("Connection", "close") }
        else head
      let bytes := encodeHead head
      let next : WriterState := { started := true, finished := false, chunked := some chunked,
                                   status := some head.status }
      VM.abortOnFailure fun kok kab =>
        LeanIn.Runtime.Io.sendAllRaw conn #[bytes] fun
          | .ok _ => do
              setWriterState cell next
              kok ()
          | .error error => kab error
    write := fun bytes => do
      let action : VM (Except IO.Error Unit) :=
        VM.abortOnFailure fun kok kab => do
          let st ← ioRefGet cell
          let current := st.writer
          let allowed := bodyAllowed && match current.status with
            | some status => !bodyForbidden status
            | none => true
          if !allowed then kok (.ok ())
          else if !current.started then
            kok (.error (.userError "Http: a response body was written before its head"))
          else if current.finished then
            kok (.error (.userError "Http: a response body was written after finish"))
          else if current.chunked == some true then
            LeanIn.Runtime.Io.sendAllRaw conn
              #[s!"{hexOf bytes.size}\r\n".toUTF8, bytes, "\r\n".toUTF8] fun
              | .ok _ => kok (.ok ())
              | .error error => kab error
          else
            LeanIn.Runtime.Io.sendRaw conn bytes fun
              | .ok _ => kok (.ok ())
              | .error error => kab error
      let decision ← action
      match decision with
      | .ok () => pure ()
      | .error error => throw error
    finish :=
      VM.abortOnFailure fun kok kab => do
        let st ← ioRefGet cell
        let current := st.writer
        let allowed := bodyAllowed && match current.status with
          | some status => !bodyForbidden status
          | none => true
        if !allowed then
          setWriterState cell { current with finished := true }
          kok ()
        else if !current.started then
          kok ()
        else if current.finished then
          kok ()
        else if current.chunked == some true then
          LeanIn.Runtime.Io.sendAllRaw conn #["0\r\n\r\n".toUTF8] fun
            | .ok _ => do
                setWriterState cell { current with finished := true }
                kok ()
            | .error error => kab error
        else do
          setWriterState cell { current with finished := true }
          kok ()
    status := do
      let st ← getRequestState cell
      let current := st.writer
      return (current.started, current.finished, current.chunked.getD false)
  }

/-! ## One request's exchange -/

/-- Run one request's handler session and report what the connection needs to decide reuse: the
body was drained, the bytes after it, and whether the response was started and finished. The
body's framing is the pinned interpretation (chunked, a fixed `Content-Length` count, or none),
with no eager framing refusal. A fixed declared length over `Limits.maxBody` is refused with `413`
before the handler runs; a handler failure is answered with `413` or `500` when no response has
started and then re-raised; a handler that answered nothing is given the driver's `500`. A
transport abort is carried as the abort value, so nothing here can turn it into a response. -/
private def exchange (config : Config) (clock : LeanIn.Runtime.Clock)
    (conn : LeanIn.Runtime.Conn) (handler : LocalStreamHandler)
    (head : RequestHead) (localCtx : LeanIn.Task.Local) (initial : ByteArray) :
    VM (Bool × ByteArray × Bool × Bool) := do
  let chunked := chunked? head
  let cl := if chunked then 0 else (contentLength? head.buf head.headers).getD 0
  let bodyState : BodyState :=
    { buf := initial
      remaining := if chunked then none else some cl
      chunk := if chunked then some .sizeLine else none
      done := !chunked && cl == 0
      limit := config.limits.maxBody
      tooLarge := !chunked && cl > config.limits.maxBody }
  let setup : IO (IO.Ref RequestState × Option Std.Net.SocketAddress) := do
    let cell ← IO.mkRef ({ body := bodyState, writer := ({} : WriterState) } : RequestState)
    let peer ← LeanIn.Runtime.peerAddr conn
    return (cell, peer)
  let (cell, peer) ←
    (monadLift setup : VM (IO.Ref RequestState × Option Std.Net.SocketAddress))
  let reader : BodyReader := bodyReaderFor cell initial chunked cl conn clock
    config.stallTimeout peer
  let writer : ResponseWriter := responseWriter cell conn head.version (head.method != .head)
  if !chunked && cl > config.limits.maxBody then
    -- The head is the only place the driver learns the size before the handler writes; rejecting
    -- here means the 413 is not sent after a handler has already begun its response.
    respond writer { status := 413, reason := "Payload Too Large" } ByteArray.empty
    let st ← getRequestState cell
    return (false, ByteArray.empty, st.writer.started, st.writer.finished)
  else
    try
      handler head localCtx reader writer
      let st ← getRequestState cell
      let drained := st.body.done
      let left := st.body.leftover
      if !st.writer.started then
        respond writer { status := 500, reason := "Internal Server Error" } ByteArray.empty
        let st' ← getRequestState cell
        return (drained, left, st'.writer.started, st'.writer.finished)
      else
        return (drained, left, st.writer.started, st.writer.finished)
    catch error =>
      let st ← getRequestState cell
      if !st.writer.started then
        (try
          if isBodyTooLarge error then
            respond writer { status := 413, reason := "Payload Too Large" } ByteArray.empty
          else
            respond writer { status := 500, reason := "Internal Server Error" } ByteArray.empty
         catch _ => pure ())
      throw error

/-! ## Connection handling -/

/-- Run one `IO` action into a raw completion cell, resolving it with the value or the caught
`IO.Error`. -/
private def startIOCell {α : Type} (cell : LeanIn.Runtime.RawCell (Except IO.Error α))
    (action : IO α) : IO Unit := do
  try
    let value ← action
    LeanIn.Runtime.RawCell.resolve cell (.ok value)
  catch error =>
    LeanIn.Runtime.RawCell.resolve cell (.error error)

/-- Lift one `IO` action into the compiled machine through one raw completion cell: the action
runs on the current step and the machine awaits the cell, so a raw `IO.Error` becomes the machine's
typed failure without a guarded await. -/
private async def liftIOCell (u : Unit) (α : Type) (action : IO α) : α := do
  let _unused := u
  let cell : LeanIn.Runtime.RawCell (Except IO.Error α) :=
    await (LeanIn.Runtime.RawCell.new)
  startIOCell cell action
  let outcome : Except IO.Error α :=
    await (LeanIn.Runtime.RawCell.await cell)
  match outcome with
  | .error error => throw error
  | .ok value => return value

/-- Map the raw-send refusal texts back to the `Io.Conn.send` texts these former `Io.send` sites
carried, leaving every other error unchanged. -/
private def compatSendError (error : IO.Error) : IO.Error :=
  match error with
  | .userError message =>
      if message == "Io.sendRaw: the registration-ticket space is exhausted" then
        .userError "Io.Conn.send: the registration-ticket space is exhausted"
      else if message == "Io.sendRaw: the loop refused a write submission" then
        .userError "Io.Conn.send: the loop refused a write submission"
      else error
  | other => other

/-- A read bounded by the connection's stall deadline, awaited on the compiled machine: `none`
when the deadline expired, `some none` at end of stream, and `some bytes` otherwise. The swept clock
uses the raw stall read; a scheduled clock arms `clock.schedule` once for the deadline race. -/
private async def recvTimedMachine (conn : LeanIn.Runtime.Conn)
    (clock : LeanIn.Runtime.Clock) (stall : Std.Time.Millisecond.Offset) :
    Option (Option ByteArray) := do
  if clock.swept then
    let result : Option (Except IO.Error (Option ByteArray)) :=
      await (LeanIn.Runtime.Io.recvStallRaw conn stall 65536)
    match result with
    | none => return none
    | some (.ok bytes) => return some bytes
    | some (.error error) => throw error
  else
    let result : Option (Except IO.Error (Option ByteArray)) :=
      await (LeanIn.Runtime.Io.recvTimeoutRaw conn clock.schedule stall 65536)
    match result with
    | none => return none
    | some (.ok bytes) => return some bytes
    | some (.error error) => throw error

/-- Close the connection's handle and report a refusal or the given failure. The close is awaited
as an in-step operation; a refused close keeps its typed text, and a given failure is raised with
the cleanup-close refusal appended when the loop refused the close. -/
private async def closeThenMachine (conn : LeanIn.Runtime.Conn)
    (error? : Option IO.Error) : Unit := do
  let accepted : Bool := await (LeanIn.Runtime.Io.closeRaw conn)
  if accepted && error?.isNone then
    return ()
  else
    let failure : IO.Error :=
      match error?, accepted with
      | none, _ =>
          .userError "Io.closeRaw: the loop refused the connection's close submission"
      | some error, true => error
      | some error, false =>
          .userError s!"{error}; and the shim refused the cleanup close"
    throw failure

/-- Write the driver's own refusal head — the status, an empty body, and a close — then close the
connection. A refused send is reported with the close. -/
private async def refuseMachine (conn : LeanIn.Runtime.Conn)
    (status : Nat) (reason : String) : Unit := do
  let head : ByteArray :=
    s!"HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8
  let sent : Except IO.Error Unit :=
    await (LeanIn.Runtime.Io.sendRaw conn head)
  match sent with
  | .ok () =>
      await (closeThenMachine.run conn none)
      return ()
  | .error error =>
      await (closeThenMachine.run conn (some (compatSendError error)))
      return ()

/-- Resolve one parsed head's per-request local through the optional application hook. -/
private async def resolveLocal
    (localFor? : Option (RequestHead → IO (Option LeanIn.Task.Local)))
    (head : RequestHead) : LeanIn.Task.Local := do
  match localFor? with
  | none => return {}
  | some localFor =>
      let value? : Option LeanIn.Task.Local :=
        await (liftIOCell.run () (Option LeanIn.Task.Local) (localFor head))
      match value? with
      | some value => return value
      | none => return {}

/-- Serve one accepted connection: parse one request head, dispatch its handler as soon as the
head is complete, and reuse the connection for the next request when the body was drained, the
response was finished, the peer did not ask to close, and the message count has not reached
`maxMessages`. A head the pinned codec refuses is answered with `431` or `400` and a close. The
body's framing fields are read by the pinned interpretation, which dispatches rather than
refusing a request whose `Content-Length` and `Transfer-Encoding` fields disagree; only a fixed
declared length over `maxBody` is refused before dispatch. The loop is a compiled machine: the
connection is the constant step parameter, the remaining arguments are threaded across `recurse`. -/
private async def serveConnFrom (conn : LeanIn.Runtime.Conn)
    (config : Config) (clock : LeanIn.Runtime.Clock)
    (localFor? : Option (RequestHead → IO (Option LeanIn.Task.Local)))
    (handler : LocalStreamHandler) (buf : ByteArray)
    (messageCount : Nat) : Unit := do
  match parseHead buf 0 config.limits with
  | .incomplete =>
      let read : Option (Option ByteArray) :=
        await (recvTimedMachine.run conn clock config.stallTimeout)
      match read with
      | none =>
          await (closeThenMachine.run conn none)
          return ()
      | some none =>
          if buf.isEmpty then
            await (closeThenMachine.run conn none)
            return ()
          else
            recurse
      | some (some bytes) =>
          let buf := buf ++ bytes
          recurse
  | .failed error =>
      let refusal : HeadRefusal :=
        match error with
        | .headersTooLarge => .headersTooLarge
        | .bodyTooLarge => .bodyTooLarge
        | .badRequest => .malformed
      let status : Nat :=
        match error with
        | .headersTooLarge => 431
        | .bodyTooLarge => 413
        | .badRequest => 400
      let reason : String :=
        match error with
        | .headersTooLarge => "Request Header Fields Too Large"
        | .bodyTooLarge => "Payload Too Large"
        | .badRequest => "Bad Request"
      match config.headRefusal? with
      | some hook => await (liftIOCell.run () Unit (hook refusal))
      | none => pure ()
      await (refuseMachine.run conn status reason)
      return ()
  | .ok head bodyStart =>
      let reqHead : RequestHead := head
      let initial : ByteArray := buf.extract bodyStart buf.size
      let count : Nat := messageCount + 1
      let keepAlive : Bool := !wantsClose buf reqHead && count < config.limits.maxMessages
      let chunked : Bool := chunked? reqHead
      let cl : Nat := if chunked then 0 else (contentLength? reqHead.buf reqHead.headers).getD 0
      let hasBody : Bool := chunked || decide (cl > 0)
      let autoContinue : Bool := match config.continuePolicy with
        | .automatic => config.limits.autoContinue
        | .application => false
      if autoContinue && hasBody && expectsContinue reqHead then
        let sent : Except IO.Error Unit :=
          await (LeanIn.Runtime.Io.sendRaw conn continueBytes)
        match sent with
        | .ok () => pure ()
        | .error error =>
            await (closeThenMachine.run conn (some (compatSendError error)))
      let localCtx : LeanIn.Task.Local :=
        await (resolveLocal.run localFor? reqHead)
      let outcome : Outcome (Bool × ByteArray × Bool × Bool) :=
        await (LeanIn.Runtime.VM.runAsync (LeanIn.Runtime.VM.requestScope
          (exchange config clock conn handler reqHead localCtx initial)))
      match outcome with
      | .ok (drained, left, _started, finished) =>
          if drained && finished && keepAlive then
            let buf := left
            let messageCount := count
            recurse
          else
            await (closeThenMachine.run conn none)
            return ()
      | .error error =>
          await (closeThenMachine.run conn (some error))
          return ()
      | .aborted reason =>
          await (closeThenMachine.run conn (some reason))
          return ()

/-- Serve a streaming handler on one connection the route admitted. The connection is closed
when the handler's exchange leaves it unusable, at end of stream, on a stall, or at the message
cap. The route supplies the connection and owns its lifetime; this function owns the loop. -/
def serveConn (config : Config) (clock : LeanIn.Runtime.Clock)
    (conn : LeanIn.Runtime.Conn) (handler : StreamHandler) :
    LeanIn.Task.EAsync IO.Error Unit :=
  serveConnFrom conn config clock none
    (fun head _local reader writer => handler head reader writer) ByteArray.empty 0

/-- Serve a local-carrying streaming handler on one connection: for each parsed head, read
`localFor` once on the connection lane and pass the resulting `Task.Local` (or `{}` when it
returns `none`) to the handler. The connection machine and parsing policy are the same as
`serveConn`. -/
def serveConnWithLocal (config : Config) (clock : LeanIn.Runtime.Clock)
    (conn : LeanIn.Runtime.Conn) (localFor : RequestHead → IO (Option LeanIn.Task.Local))
    (handler : LocalStreamHandler) : LeanIn.Task.EAsync IO.Error Unit :=
  serveConnFrom conn config clock (some localFor) handler ByteArray.empty 0

end HttpServerLeanin.H1

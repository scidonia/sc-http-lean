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
  copied verbatim. Those source blobs are byte-identical in `v0.9.2`. `THIRD_PARTY.md` records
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

/-- One connection's drive configuration. -/
structure Config where
  /-- The protocol bounds. -/
  limits : Limits := {}
  /-- The longest a single connection read may wait for bytes or EOF. -/
  stallTimeout : Std.Time.Millisecond.Offset := 12000
  /-- Who answers `Expect: 100-continue`. -/
  continuePolicy : ContinuePolicy := .automatic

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

private def vmGet {σ : Type} (ref : IO.Ref σ) : VM σ := monadLift (BaseIO.toIO ref.get)

private def vmSet {σ : Type} (ref : IO.Ref σ) (value : σ) : VM Unit :=
  monadLift (BaseIO.toIO (ref.set value))

/-- Send one buffer as a `VM` step; a transport failure aborts. -/
private def sendVm (conn : LeanIn.Runtime.Conn) (bytes : ByteArray) : VM Unit :=
  VM.abortOnFailure fun kok fail =>
    LeanIn.Runtime.Io.sendRaw conn bytes fun
      | .ok _ => kok ()
      | .error error => fail error

/-- Send several buffers as one `VM` step; a transport failure aborts. -/
private def sendAllVm (conn : LeanIn.Runtime.Conn) (chunks : Array ByteArray) : VM Unit :=
  VM.abortOnFailure fun kok fail =>
    LeanIn.Runtime.Io.sendAllRaw conn chunks fun
      | .ok _ => kok ()
      | .error error => fail error

/-- One raw read for a `VM` body reader, aborting on a stall, a close, or a transport failure. -/
private def readChunkVm (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) (phase : String) : VM ByteArray :=
  VM.abortOnFailure fun kok fail =>
    let resume : Option (Except IO.Error (Option ByteArray)) → IO Unit := fun result =>
      match result with
      | none => fail (.userError s!"Http: the peer stalled {phase}")
      | some (.ok none) => fail (.userError s!"Http: the peer closed {phase}")
      | some (.ok (some bytes)) => kok bytes
      | some (.error error) => fail error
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

/-- `recv` over a body state, in any effect: decode from the buffer and read the socket only when
it runs out. `readChunk` performs one raw read and aborts on stall or close; `fail` raises a
body-limit or framing error in the same effect. -/
private partial def recvSomeWith {m : Type → Type} [Monad m]
    (getState : m BodyState) (setState : BodyState → m Unit)
    (readChunk : String → m ByteArray) (fail : {β : Type} → IO.Error → m β)
    (n : Nat) : m (Option ByteArray) := do
  let s ← getState
  if s.tooLarge then fail bodyTooLarge
  if s.done then
    setState { s with leftover := s.buf.extract s.pos s.buf.size }
    return none
  if s.pos >= s.buf.size then
    let bs ← readChunk "while sending a request body"
    let s ← getState
    setState { s with buf := s.buf ++ bs }
    recvSomeWith getState setState readChunk fail n
  else if let some rem := s.remaining then
    let avail := s.buf.size - s.pos
    let k := min (min n rem) avail
    let data := s.buf.extract s.pos (s.pos + k)
    let rem' := rem - k
    let done := rem' == 0
    let leftover := if done then s.buf.extract (s.pos + k) s.buf.size else .empty
    if s.seen + k > s.limit then fail bodyTooLarge
    setState { s with pos := s.pos + k, remaining := some rem', done, leftover, seen := s.seen + k }
    return some data
  else match s.chunk with
  | some .sizeLine =>
    match findLF s.buf s.pos with
    | none =>
      let bs ← readChunk "in a chunk-size line"
      let s ← getState
      setState { s with buf := s.buf ++ bs }
      recvSomeWith getState setState readChunk fail n
    | some nl =>
      let lineStop := if nl > s.pos && s.buf.get! (nl - 1) == 0x0D then nl - 1 else nl
      match chunkSize? s.buf s.pos lineStop with
      | none => fail (.userError "Http: malformed chunk size")
      | some 0 =>
        setState { s with pos := nl + 1, chunk := some .trailers }
        recvSomeWith getState setState readChunk fail n
      | some sz =>
        setState { s with pos := nl + 1, chunk := some (.data sz) }
        recvSomeWith getState setState readChunk fail n
  | some (.data rem) =>
    let avail := s.buf.size - s.pos
    if avail == 0 then
      let bs ← readChunk "in a chunk"
      let s ← getState
      setState { s with buf := s.buf ++ bs }
      recvSomeWith getState setState readChunk fail n
    else
      let k := min (min n rem) avail
      let data := s.buf.extract s.pos (s.pos + k)
      let rem' := rem - k
      if s.seen + k > s.limit then fail bodyTooLarge
      let st' := if rem' == 0 then { s with pos := s.pos + k, chunk := some .dataCRLF, seen := s.seen + k }
                 else { s with pos := s.pos + k, chunk := some (.data rem'), seen := s.seen + k }
      setState st'
      return some data
  | some .dataCRLF =>
    if s.buf.size - s.pos < 2 then
      let bs ← readChunk "after a chunk"
      let s ← getState
      setState { s with buf := s.buf ++ bs }
      recvSomeWith getState setState readChunk fail n
    else
      setState { s with pos := s.pos + 2, chunk := some .sizeLine }
      recvSomeWith getState setState readChunk fail n
  | some .trailers =>
    match findLF s.buf s.pos with
    | none =>
      let bs ← readChunk "in trailers"
      let s ← getState
      setState { s with buf := s.buf ++ bs }
      recvSomeWith getState setState readChunk fail n
    | some nl =>
      let lineStop := if nl > s.pos && s.buf.get! (nl - 1) == 0x0D then nl - 1 else nl
      if lineStop == s.pos then
        setState { s with pos := nl + 1, chunk := some .done, done := true,
                            leftover := s.buf.extract (nl + 1) s.buf.size }
        return none
      else
        setState { s with pos := nl + 1 }
        recvSomeWith getState setState readChunk fail n
  | some .done =>
    setState { s with done := true, leftover := s.buf.extract s.pos s.buf.size }
    return none
  | none => fail (.userError "Http: body framing lost")

/-- The body reader for a head and the bytes already buffered behind it. -/
private def bodyReaderFor (head : RequestHead) (initial : ByteArray)
    (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) (limit : Nat) : VM BodyReader := do
  let chunked := chunked? head
  let cl := if chunked then 0 else (contentLength? head.buf head.headers).getD 0
  let state ← (monadLift (IO.mkRef ({
      buf := initial
      remaining := if chunked then none else some cl
      chunk := if chunked then some .sizeLine else none
      done := !chunked && cl == 0
      limit
      tooLarge := !chunked && cl > limit } : BodyState)) : VM (IO.Ref BodyState))
  let peer ← (monadLift (LeanIn.Runtime.peerAddr conn) :
    VM (Option Std.Net.SocketAddress))
  return {
    peer
    recv := fun n => recvSomeWith (vmGet state) (vmSet state)
      (fun phase => readChunkVm conn clock stall phase)
      (fun {β : Type} (e : IO.Error) => (throw e : VM β)) n
    drained := (do
      let s ← vmGet state
      return s.done)
    leftover := (do
      let s ← vmGet state
      return s.leftover)
  }

/-! ## The response writer

  The framing is chosen once at `start` and every operation stays in the handler's effect. The
  head is encoded by the package-local port of the pinned v0.9.2 encoder, which interpolates the
  supplied status, reason, and fields verbatim; `encodeHead` records the raw-header
  compatibility risk this preserves. -/

/-- The writer's running state. -/
private structure WriterState where
  started : Bool := false
  finished : Bool := false
  chunked : Option Bool := none
  status : Option Nat := none
deriving Inhabited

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
request; a status that forbids a body suppresses the body bytes while the head is still framed. -/
private def responseWriter (conn : LeanIn.Runtime.Conn) (version : Version)
    (bodyAllowed : Bool) : VM ResponseWriter := do
  let state ← (monadLift (IO.mkRef ({} : WriterState)) : VM (IO.Ref WriterState))
  let readState : VM WriterState := vmGet state
  let writeState (next : WriterState) : VM Unit := vmSet state next
  let sendAll (chunks : Array ByteArray) : VM Unit := sendAllVm conn chunks
  pure {
    sendContinue := sendAll #[continueBytes]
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
      sendAll #[bytes]
      writeState { started := true, finished := false, chunked := some chunked,
                   status := some head.status }
    write := fun bytes => do
      let current ← readState
      let allowed := bodyAllowed && match current.status with
        | some status => !bodyForbidden status
        | none => true
      if !allowed then pure ()
      else if !current.started then
        throw (.userError "Http: a response body was written before its head")
      else if current.finished then
        throw (.userError "Http: a response body was written after finish")
      else if current.chunked == some true then
        sendAll #[s!"{hexOf bytes.size}\r\n".toUTF8, bytes, "\r\n".toUTF8]
      else sendVm conn bytes
    finish := do
      let current ← readState
      let allowed := bodyAllowed && match current.status with
        | some status => !bodyForbidden status
        | none => true
      if !allowed then writeState { current with finished := true }
      else if !current.started then pure ()
      else if current.finished then pure ()
      else if current.chunked == some true then do
        sendAll #["0\r\n\r\n".toUTF8]
        writeState { current with finished := true }
      else writeState { current with finished := true }
    status := do
      let current ← readState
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
    (conn : LeanIn.Runtime.Conn) (handler : StreamHandler)
    (head : RequestHead) (initial : ByteArray) :
    VM (Bool × ByteArray × Bool × Bool) := do
  let chunked := chunked? head
  let cl := if chunked then 0 else (contentLength? head.buf head.headers).getD 0
  let reader ← bodyReaderFor head initial conn clock config.stallTimeout config.limits.maxBody
  let writer ← responseWriter conn head.version (head.method != .head)
  if !chunked && cl > config.limits.maxBody then
    -- The head is the only place the driver learns the size before the handler writes; rejecting
    -- here means the 413 is not sent after a handler has already begun its response.
    respond writer { status := 413, reason := "Payload Too Large" } ByteArray.empty
    let (started, finished, _) ← writer.status
    return (false, ByteArray.empty, started, finished)
  else
    try
      handler head reader writer
      let drained ← reader.drained
      let left ← reader.leftover
      let (started, _, _) ← writer.status
      if !started then
        respond writer { status := 500, reason := "Internal Server Error" } ByteArray.empty
      let (started', finished', _) ← writer.status
      return (drained, left, started', finished')
    catch error =>
      let (started, _, _) ← writer.status
      if !started then
        (try
          if isBodyTooLarge error then
            respond writer { status := 413, reason := "Payload Too Large" } ByteArray.empty
          else
            respond writer { status := 500, reason := "Internal Server Error" } ByteArray.empty
         catch _ => pure ())
      throw error

/-! ## Connection handling -/

/-- The scheduled-branch read for a connection whose stall bound is armed rather than swept: the raw
deadline race awaited on the compiled machine. `none` is the expiry, `some (.ok bytes)` the bytes
read, and `some (.error error)` the read's own failure, delivered on the machine's failure channel. -/
private async def recvTimedScheduled (u : Unit)
    (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) :
    Option (Option ByteArray) := do
  let _unused := u
  let result : Option (Except IO.Error (Option ByteArray)) :=
    await (LeanIn.Runtime.Io.recvTimeoutRaw conn clock.schedule stall 65536)
  match result with
  | none => return none
  | some (.ok bytes) => return some bytes
  | some (.error error) => throw error

/-- A read bounded by the connection's stall deadline: `none` when the deadline expired, `some
none` at end of stream, and the bytes otherwise.

Mapping note: the scheduled branch's hand-written CPS constructor
`⟨fun k ctx => Io.recvTimeoutRaw conn clock.schedule stall 65536 fun result => k … ctx⟩` is replaced
by `recvTimedScheduled`, a compiled machine that awaits the raw operation directly: the compiler
wraps `Io.recvTimeoutRaw conn clock.schedule stall 65536` as the machine's awaitable operation and
supplies the machine continuation as its resume callback, so a stalled deadline maps to `none`,
bytes to `some bytes`, an end of stream to `some none`, and a read failure to the machine's failure
channel. The swept branch keeps the plain `Io.recvStall` operation. -/
private def recvTimed (conn : LeanIn.Runtime.Conn) (clock : LeanIn.Runtime.Clock)
    (stall : Std.Time.Millisecond.Offset) :
    LeanIn.Task.EAsync IO.Error (Option (Option ByteArray)) :=
  if clock.swept then
    LeanIn.Runtime.Io.recvStall conn stall 65536
  else
    recvTimedScheduled () conn clock stall

/-- Close the connection's handle, reporting whether the loop accepted the close.

Mapping note: the hand-written CPS constructor
`⟨fun k ctx => do let accepted ← Io.closeRaw conn; k (.ok accepted) ctx⟩` is replaced by the library
lift `EAsync.ofAsync (Async.ofIO (Io.closeRaw conn))`: the close runs in the caller's `Task.Ctx`
verbatim, its acceptance is the computation's `ok` value, and a `closeRaw` exception propagates out
of the step as before. -/
private def closeAccepted (conn : LeanIn.Runtime.Conn) :
    LeanIn.Task.EAsync IO.Error Bool :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO (LeanIn.Runtime.Io.closeRaw conn))

/-- Close the connection and report a refusal or the given failure.

Mapping note: the composition is the `EAsync` monad over the migrated `closeAccepted`: the refusal
keeps its typed text, and a given failure is raised after the close in both acceptance outcomes with
the cleanup-close refusal appended when the loop refused the close. -/
private def closeThen (conn : LeanIn.Runtime.Conn) (error? : Option IO.Error) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Bool ← closeAccepted conn
  match error? with
  | none =>
      if accepted then pure ()
      else throw (.userError "Io.closeRaw: the loop refused the connection's close submission")
  | some error =>
      throw (if accepted then error
        else .userError s!"{error}; and the shim refused the cleanup close")

/-- The exchange machine for one request: awaits the request-scoped `VM` run and returns its value. -/
private async def runExchangeMachine (u : Unit) (α : Type) (machine : VM α) : α := do
  let _unused := u
  let value : α := await (LeanIn.Runtime.VM.runAsync machine)
  return value

/-- Run one request's `VM` machine under its request scope, reporting the machine's value as the
`EAsync` value.

Mapping note: the hand-written CPS constructor
`⟨fun k ctx => VM.runAsync machine (fun value => k (.ok value) ctx)⟩` is replaced by the compiled
machine `runExchangeMachine`, which awaits `VM.runAsync machine` through the machine's `await`: the
compiler supplies the machine continuation as the VM runner's completion callback, so one request's
VM value is delivered as the `EAsync` value and a raise or abort escaping the VM machine propagates
as the step's failure. -/
private def runExchangeTask {α : Type} (machine : VM α) :
    LeanIn.Task.EAsync IO.Error α :=
  runExchangeMachine () α machine

/-- Write the driver's own refusal head — the status, an empty body, and a close — then close the
connection. A refused send is reported with the close. -/
private def refuse (conn : LeanIn.Runtime.Conn) (status : Nat) (reason : String) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let sent : Bool ←
    (try
      LeanIn.Runtime.Io.send conn
        (s!"HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".toUTF8)
      pure true
     catch error =>
      closeThen conn (some error)
      pure false)
  if sent then closeThen conn none else pure ()

/-- Serve one accepted connection: parse one request head, dispatch its handler as soon as the
head is complete, and reuse the connection for the next request when the body was drained, the
response was finished, the peer did not ask to close, and the message count has not reached
`maxMessages`. A head the pinned codec refuses is answered with `431` or `400` and a close. The
body's framing fields are read by the pinned interpretation, which dispatches rather than
refusing a request whose `Content-Length` and `Transfer-Encoding` fields disagree; only a fixed
declared length over `maxBody` is refused before dispatch. -/
private partial def serveConnFrom (config : Config) (clock : LeanIn.Runtime.Clock)
    (conn : LeanIn.Runtime.Conn) (handler : StreamHandler) (buf : ByteArray)
    (messageCount : Nat) : LeanIn.Task.EAsync IO.Error Unit := do
  match parseHead buf 0 config.limits with
  | .incomplete =>
      match ← recvTimed conn clock config.stallTimeout with
      | none => closeThen conn none
      | some none =>
          if buf.isEmpty then closeThen conn none
          else serveConnFrom config clock conn handler buf messageCount
      | some (some bytes) =>
          serveConnFrom config clock conn handler (buf ++ bytes) messageCount
  | .failed error =>
      let (status, reason) := match error with
        | .headersTooLarge => (431, "Request Header Fields Too Large")
        | .bodyTooLarge => (413, "Payload Too Large")
        | .badRequest => (400, "Bad Request")
      refuse conn status reason
  | .ok head bodyStart =>
      let initial := buf.extract bodyStart buf.size
      let count := messageCount + 1
      let keepAlive := !wantsClose buf head && count < config.limits.maxMessages
      let chunked := chunked? head
      let cl := if chunked then 0 else (contentLength? head.buf head.headers).getD 0
      let hasBody := chunked || decide (cl > 0)
      let autoContinue := match config.continuePolicy with
        | .automatic => config.limits.autoContinue
        | .application => false
      let answeredContinue : Bool ←
        if autoContinue && hasBody && expectsContinue head then
          (try
            LeanIn.Runtime.Io.send conn continueBytes
            pure true
           catch error =>
            closeThen conn (some error)
            pure false)
        else pure true
      if answeredContinue then
        let outcome ←
          runExchangeTask (LeanIn.Runtime.VM.requestScope
            (exchange config clock conn handler head initial))
        match outcome with
        | .ok (drained, left, _started, finished) =>
            if drained && finished && keepAlive then
              serveConnFrom config clock conn handler left count
            else closeThen conn none
        | .error error => closeThen conn (some error)
        | .aborted reason => closeThen conn (some reason)
      else pure ()

/-- Serve a streaming handler on one connection the route admitted. The connection is closed
when the handler's exchange leaves it unusable, at end of stream, on a stall, or at the message
cap. The route supplies the connection and owns its lifetime; this function owns the loop. -/
def serveConn (config : Config) (clock : LeanIn.Runtime.Clock)
    (conn : LeanIn.Runtime.Conn) (handler : StreamHandler) :
    LeanIn.Task.EAsync IO.Error Unit :=
  serveConnFrom config clock conn handler ByteArray.empty 0

end HttpServerLeanin.H1

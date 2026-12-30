import HttpServerLeanin.Context
import HttpServerLeanin.Admission
import HttpServerLeanin.H1
import HttpServerLeanin.Tls
import HttpServerLeanin.Dispatch
import HttpServerLeanin.Upgrade
import Http.H1
import Http.Server
import LeanIn.Runtime.AtomicUInt64
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Runtime.StreamJob
import LeanIn.Runtime.OwnerLaneCell
import LeanIn.Runtime.Time
import LeanIn.Net.Unix
import LeanIn.Task.Slot
import LeanIn.Task.Error
import LeanIn.Task.Registry

namespace HttpServerLeanin

open Http
open HttpServerLeanin.Dispatch


abbrev BufferedHandler (Context : Type) :=
  Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- Deprecated alias of `BufferedHandler`. -/
@[deprecated "use HttpServerLeanin.BufferedHandler" (since := "2026-12-20")]
abbrev SharedHandler (Context : Type) :=
  BufferedHandler Context

/-- A request body on a pinned route: each pull is a `Pinned` computation over the accepted
connection, so the handler issues the read on the connection's own worker lane and waits there for
the peer's bytes. -/
structure PinnedBodyReader where
  /-- The next observation from the request body. -/
  next : LeanIn.Runtime.Pinned Http.BodyRead

/-- A request as a pinned route delivers it to a `PinnedStreamingHandler`: the head as it arrived, and a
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
abbrev PinnedStreamingHandler (Context : Type) :=
  Context → PinnedRequest → LeanIn.Runtime.Pinned Http.Server.Response

/-- Deprecated alias of `PinnedStreamingHandler`. -/
@[deprecated "use HttpServerLeanin.PinnedStreamingHandler" (since := "2026-12-20")]
abbrev PinnedHandler (Context : Type) :=
  PinnedStreamingHandler Context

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

/-- A pinned upgrade-capable handler: like `PinnedStreamingHandler`, but it may hand its connection to a
scoped pinned continuation. -/
abbrev PinnedStreamingUpgradeHandler (Context Channel : Type) :=
  Context → PinnedRequest → LeanIn.Runtime.Pinned (PinnedHandlerResult Channel)

/-- Deprecated alias of `PinnedStreamingUpgradeHandler`. -/
@[deprecated "use HttpServerLeanin.PinnedStreamingUpgradeHandler" (since := "2026-12-20")]
abbrev PinnedUpgradeHandler (Context Channel : Type) :=
  PinnedStreamingUpgradeHandler Context Channel

/-- One response-sink operation carried from the producer to the connection's owner-lane driver.
Each operation carries the completion cell the producer waits on; the driver performs the operation
on the owner lane and settles the cell with its status. -/
private inductive ResponseSinkOp where
  | ready (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | write (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus) (bytes : ByteArray)
  | end (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | waitClosed (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | status (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)

/-- The private state behind one streaming response sink: its capacity-1 producer-to-owner job
queue, the sink's open/closed observation, and the single pending `waitClosed` completion. -/
private structure ResponseSinkImpl where
  job : LeanIn.Runtime.StreamJob ResponseSinkOp
  closed : IO.Ref Bool
  pendingWait : IO.Ref (Option (LeanIn.Task.Slot Http.Server.ResponseSinkStatus))

private structure ResponseSinkSpec where
  ty : Type
  ofImpl : ResponseSinkImpl → ty
  toImpl : ty → ResponseSinkImpl

private def responseSinkSpecImpl : ResponseSinkSpec where
  ty := ResponseSinkImpl
  ofImpl := id
  toImpl := id

private opaque responseSinkSpec : ResponseSinkSpec := responseSinkSpecImpl

/-- A streaming response sink: an opaque runtime token over one committed response's mutable
open/closed state and producer queue. No constructor, field, or eliminator is public; the producer
holds a value and calls `ready`, `write`, `end`, `waitClosed`, and `status`, whose operations run
through the accepting connection's owner-lane driver. -/
def ResponseSink : Type := responseSinkSpec.ty

namespace ResponseSink

private def ofImpl (impl : ResponseSinkImpl) : ResponseSink := responseSinkSpec.ofImpl impl

private def toImpl (sink : ResponseSink) : ResponseSinkImpl := responseSinkSpec.toImpl sink

/-- Submit one sink operation to the owner-lane driver and wait for its completion. A sink already
closed returns `.closed` before queueing. -/
private def submit (sink : ResponseSink) (make : LeanIn.Task.Slot Http.Server.ResponseSinkStatus →
    ResponseSinkOp) : LeanIn.Runtime.Pinned Http.Server.ResponseSinkStatus := do
  let impl := ResponseSink.toImpl sink
  if ← LeanIn.Runtime.Pinned.liftIO impl.closed.get then
    pure .closed
  else do
    let completion ← LeanIn.Runtime.Pinned.liftIO
      (LeanIn.Task.Slot.new : IO (LeanIn.Task.Slot Http.Server.ResponseSinkStatus))
    match ← LeanIn.Runtime.Pinned.awaitTask
        (LeanIn.Runtime.StreamJob.push impl.job (make completion)) with
    | .pushed => LeanIn.Runtime.Pinned.awaitTask (LeanIn.Task.Slot.await completion)
    | .closed => pure .closed
    | .busy => pure .closed
    | .full => pure .closed

/-- Whether the sink can accept a body piece without unbounded buffering: `.ok` when the response
is open and the owner lane has capacity, `.closed` once the response ended, downstream closed or
reset it, or the route stopped. It consumes no capacity. -/
def ready (sink : ResponseSink) : LeanIn.Runtime.Pinned Http.Server.ResponseSinkStatus :=
  submit sink ResponseSinkOp.ready

/-- Write one body piece in order under backpressure: `.ok` after the piece is accepted and
flushed, `.closed` when the sink is closed. An empty piece emits no bytes and returns `.ok` while
open. -/
def write (sink : ResponseSink) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned Http.Server.ResponseSinkStatus :=
  submit sink fun completion => ResponseSinkOp.write completion bytes

/-- Write the plan's declared trailers and terminal framing and close the sink: `.ok` when the
response ended, `.closed` when the sink was already closed. -/
def «end» (sink : ResponseSink) : LeanIn.Runtime.Pinned Http.Server.ResponseSinkStatus :=
  submit sink ResponseSinkOp.end

/-- Wait until the response closes, returning `.closed`; a closed sink returns immediately. The
wait parks the producer without occupying a carrier thread or the owner lane. -/
def waitClosed (sink : ResponseSink) : LeanIn.Runtime.Pinned Http.Server.ResponseSinkStatus :=
  submit sink ResponseSinkOp.waitClosed

/-- The sink's current open/closed observation: `.ok` while open, `.closed` after end,
downstream closure or route stop. -/
def status (sink : ResponseSink) : LeanIn.Runtime.Pinned Http.Server.ResponseSinkStatus :=
  submit sink ResponseSinkOp.status

end ResponseSink

/-- A response plan for one streaming response: the trailers the response declares before its first
body byte, and the producer value that writes the body through the sink. -/
structure PinnedResponsePlan where
  /-- Trailer fields declared with the plan; validated before any response byte is written. -/
  trailers : Array Http.Header := #[]
  /-- The producer that writes the response body through the sink. -/
  produce : ResponseSink → LeanIn.Runtime.Pinned Unit

/-- What a response-plan handler returns for one request: an ordinary finite response written by
the existing response writer, or a streaming head and plan the route commits and flushes before
running its producer. -/
inductive ResponsePlan where
  /-- A finite response, delivered through the existing response writer unchanged. -/
  | finite (response : Http.Server.Response)
  /-- A streaming response: the head committed and flushed before the producer runs, and the plan
  whose producer writes pieces and trailers through the sink. -/
  | streaming (head : Http.Server.StreamingResponseHead) (plan : PinnedResponsePlan)

/-- One observation from a streaming request body cursor: a decoded piece, a chunked trailer
section, the end of the body, or a typed failure detail. -/
inductive PinnedBodyRead where
  /-- Body bytes as the decoder delivered them. -/
  | piece (bytes : ByteArray)
  /-- The chunked trailer section, delivered once before `end`; never empty. -/
  | trailers (trailers : Array Http.Header)
  /-- The body has ended. -/
  | end
  /-- The body or its trailer section failed; the detail says why. -/
  | error (detail : String)
deriving BEq

/-- A live request body cursor on a streaming response-plan route, exposing chunked trailer fields
before the body's end. -/
structure PinnedStreamingBodyReader where
  /-- The next observation from the request body. -/
  next : LeanIn.Runtime.Pinned PinnedBodyRead

/-- A request as a streaming response-plan route delivers it: the parsed head and a live cursor
over the body bytes and any chunked trailer section on the connection's owner lane. -/
structure PinnedStreamingRequest where
  /-- The parsed head. -/
  head : Http.H1.RequestHead
  /-- A live cursor over the request body and its trailers. -/
  body : PinnedStreamingBodyReader

/-- A handler on a streaming response-plan route: the caller's own context and the request, in the
pinned effect, returning either a finite response or a streaming head and producer plan. -/
abbrev PinnedResponsePlanHandler (Context : Type) :=
  Context → PinnedStreamingRequest → LeanIn.Runtime.Pinned ResponsePlan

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

/-- Per-call controls for the pinned routes' connection reads. Default empty preserves the
route's existing read behavior: the route's own live clock, no per-call deadline and no stop arm. -/
structure ReadControls where
  /-- Caller-supplied clock for per-call read deadlines; `none` uses the route's live clock. -/
  clock? : Option LeanIn.Runtime.Clock := none
  /-- Caller-owned stop arm observed by parked reads; `none` arms no stop. -/
  stop? : Option (LeanIn.Task.Task Unit) := none
  /-- Relative bound for each connection read; `none` applies no per-read bound. -/
  readDeadline? : Option Std.Time.Millisecond.Offset := none

/-- Deprecated alias of `ReadControls`. -/
@[deprecated "use HttpServerLeanin.ReadControls" (since := "2026-12-20")]
abbrev PinnedReadControls := ReadControls

/-- Resolve the route's clock and per-call receive controls once from its hooks and the caller's
read controls: an absent clock falls back to the route's live clock, and an absent deadline or stop
leaves that control unarmed. -/
private def resolveReadControls (hooks : LeanIn.Runtime.Hooks)
    (readControls : ReadControls) :
    LeanIn.Runtime.Clock × LeanIn.Runtime.PinnedRecvControls :=
  (readControls.clock?.getD (LeanIn.Runtime.Clock.live hooks),
   { size := 65536, deadline := readControls.readDeadline?, stop := readControls.stop? })

/-- The text of one carrier network error, without re-classifying it. -/
private def netMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- The foreign-safe owner-lane push that routes scheduled items and operation contexts to the
connection's owner-lane route. -/
private def ownerPush (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← (LeanIn.Runtime.PinnedConn.route pc).admissionPush item
    pure ()

/-- Map one completed leaf registration back into the pinned effect. -/
private def pinnedLeafResult {α : Type} (result : LeanIn.Runtime.PinnedConn.LeafResult α) :
    LeanIn.Runtime.Pinned α :=
  match result with
  | .value value => LeanIn.Runtime.Pinned.ret value
  | .error error => LeanIn.Runtime.Pinned.fail error
  | .abort error => LeanIn.Runtime.Pinned.fail error

/-- Lift one synchronous, non-blocking `IO` action into the connection owner's pinned step
through `PinnedConn.liftIO`: no stop registration, `Task.Item`, fresh mutex or condition
variable, commit or await, and a raised `IO.Error` fails the pinned channel. The action must not
block, because it runs inline on the owner carrier; response-source `IO` and long-running
callbacks go through `pinnedBlocking` or `pinnedCallback` instead. -/
private def pinnedLiftIO {α : Type} (_pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
    LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.PinnedConn.liftIO action

/-- Run one caller-supplied callback on the connection's owner lane and resume the pinned step
there. A callback still runs while the route drains after its executor stopped, including the
streaming response teardown finalizer's synchronous owner-lane bookkeeping, so it keeps the leaf
registration: a close that already took registrations delivers the completion in place, where
`PinnedConn.liftIO` would refuse the stopped route before running the callback. Its `IO.Error`
becomes the pinned failure, and the callback must not block the owner carrier. -/
private def pinnedCallback {α : Type} (pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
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

/-- Receive under the route's per-call controls on the connection's owner lane through the
connection's byte seam. A raw connection's seam keeps the reachable outcome and the closed-versus-
stop distinction unchanged; a typed TLS failure on a raw connection is unreachable. -/
private def recvControlledPinned (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except LeanIn.Net.Error (Option (Option ByteArray))) := do
  match ← ConnectionIo.recv (ConnectionIo.raw pc) clock controls with
  | .data bytes => pure (.ok (some (some bytes)))
  | .endOfStream => pure (.ok (some none))
  | .expired => pure (.ok none)
  | .failed (.transport error) => pure (.error error)
  | .failed (.tls failure) =>
      pure (.error (.io s!"TLS failure on a raw connection: {reprStr failure}"))

/-- Send one buffer on the connection's owner lane through the connection's byte seam. A raw
connection's seam delegates to `PinnedConn.sendOnDeliverRoute` and maps a typed transport failure to
the route's `userError` text; an empty payload remains the primitive's explicit no-op. -/
private def pinnedSend (pc : LeanIn.Runtime.PinnedConn) (data : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← ConnectionIo.send (ConnectionIo.raw pc) data with
  | .sent => pure ()
  | .failed (.transport error) => throw (.userError (netMessage error))
  | .failed (.tls failure) => throw (.userError s!"TLS failure on a raw connection: {reprStr failure}")
  | .failedRaw error => throw error

/-- Send several buffers as one write on the connection's owner lane through the connection's byte
seam. A raw connection's seam delegates to `PinnedConn.sendAllOnDeliverRoute` and maps a typed
transport failure to the route's `userError` text. -/
private def pinnedSendAll (pc : LeanIn.Runtime.PinnedConn) (chunks : Array ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← ConnectionIo.sendAll (ConnectionIo.raw pc) chunks with
  | .sent => pure ()
  | .failed (.transport error) => throw (.userError (netMessage error))
  | .failed (.tls failure) => throw (.userError s!"TLS failure on a raw connection: {reprStr failure}")
  | .failedRaw error => throw error

/-- Receive on the connection's owner lane through its byte seam, keeping the failure typed so a
TLS connection's read refusal is reported through the route's `onTlsFailure` outcome. -/
private def connectionRecv (io : ConnectionIo) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except ConnectionFailure (Option (Option ByteArray))) := do
  match ← ConnectionIo.recv io clock controls with
  | .data bytes => pure (.ok (some (some bytes)))
  | .endOfStream => pure (.ok (some none))
  | .expired => pure (.ok none)
  | .failed failure => pure (.error failure)

/-- Send one buffer on the connection's owner lane through its byte seam. -/
private def connectionSend (io : ConnectionIo) (data : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← ConnectionIo.send io data with
  | .sent => pure ()
  | .failed (.transport error) => throw (.userError (netMessage error))
  | .failed (.tls failure) =>
      throw (.userError s!"server TLS write failed: {reprStr failure}")
  | .failedRaw error => throw error

/-- Send several buffers as one write on the connection's owner lane through its byte seam. -/
private def connectionSendAll (io : ConnectionIo) (chunks : Array ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← ConnectionIo.sendAll io chunks with
  | .sent => pure ()
  | .failed (.transport error) => throw (.userError (netMessage error))
  | .failed (.tls failure) =>
      throw (.userError s!"server TLS write failed: {reprStr failure}")
  | .failedRaw error => throw error

/-- Map one raw-primitive error prefix to the connection-operation text the observable route
reports, leaving every other error unchanged. -/
private def mapRawError (rawPrefix mappedPrefix : String) (error : IO.Error) : IO.Error :=
  match error with
  | .userError message =>
      match message.dropPrefix? rawPrefix with
      | some rest => .userError (mappedPrefix ++ rest)
      | none => error
  | other => other

/-- Map `Io.recvRaw:` refusal texts to the `Io.Conn.recv:` texts the route reports. -/
private def mapRecvError (error : IO.Error) : IO.Error :=
  mapRawError "Io.recvRaw:" "Io.Conn.recv:" error

/-- Map `Io.sendAllRaw:` refusal texts to the `Io.Conn.sendAll:` texts the route reports. -/
private def mapSendAllError (error : IO.Error) : IO.Error :=
  mapRawError "Io.sendAllRaw:" "Io.Conn.sendAll:" error

/-- Run one `IO` action into a raw completion cell, resolving it with the value or the caught
`IO.Error`. -/
private def startIOCell {α : Type} (cell : LeanIn.Runtime.RawCell (Except IO.Error α))
    (action : IO α) : IO Unit := do
  try
    let value ← action
    LeanIn.Runtime.RawCell.resolve cell (.ok value)
  catch error =>
    LeanIn.Runtime.RawCell.resolve cell (.error error)

/-- Lift one `IO` action into a compiled machine through one raw completion cell: the action runs
on the current step and the machine awaits the cell, so a raw `IO.Error` becomes the machine's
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

/-- The width of a route's blocking pool, which serves a pinned route's response body source whose
body is not an exact attested eager fixed match: a producer may wait indefinitely between pieces —
a kept-open event stream is the ordinary case — so its `openReader` and every `next` pull run on a
pool thread and the carrier that would otherwise be parked inside the producer stays free for the
next connection. Several unknown-length streams may be waiting on their producers at the same
time, so the width is more than one: one blocked provider must not hold up another streaming body.
The pool is the route's, created with the route; `serveH1CarrierGroupPinnedStreaming` and
`serveH1CarrierGroupPinnedStreamingUpgrade` shut it down after the group call returns, and
`serveH1CarrierGroupPinnedDispatch` closes it in its teardown report's `closeBlockingPool` step;
`shutdownAndWait` waits for every pool worker to exit and drain its queue, so a job that never
returns makes this wait unbounded. The three pinned routes (`serveH1CarrierGroupPinnedStreaming`,
`serveH1CarrierGroupPinnedStreamingUpgrade`, and `serveH1CarrierGroupPinnedDispatch`) route every
response source's `openReader`/`next` work through the pool when the source is generic, mismatched,
unknown-length, chunked, or close-delimited — the mailbox selection does the same — while an exact
eager fixed response is sent as one `PinnedConn.sendAllOnDeliverRoute` head-and-body batch on the
owner lane without opening a reader or touching the pool; a HEAD or no-body response writes the
head alone and never opens its source. -/
private def streamingPoolWidth : Nat := 4

/-- Build one response header, or report loudly on a name or value this wire cannot carry. -/
private def makeHeaderValue (name value : String) : Except IO.Error Http.Header :=
  match Http.Header.of? name value with
  | .ok header => .ok header
  | .error error =>
      .error (.userError s!"invalid response header {name}: {reprStr error}")

/-! ## Reading the request head -/

/-- What one head read observed: a clean end of the connection between requests, a head over the
route's configured head-byte or field-count bound, a head the parser refused, or a parsed head
with the bytes after it. -/
private inductive HeadRead where
  /-- The peer closed between requests without starting another request. -/
  | endOfConnection
  /-- No complete head fits the configured head-byte cap, or the head carries more field lines
  than the configured cap. The route answers 431 and closes before dispatching. -/
  | limit
  /-- The head bytes are not a request head this server accepts. A route that answers refusals
  writes a fixed 400 and closes when the peer is still readable; the others throw the error. -/
  | malformed (error : Http.H1.Error)
  /-- A parsed head and the bytes after it, for the body reader. -/
  | ok (head : Http.H1.RequestHead) (rest : ByteArray)

/-- Read one request head from `input`, receiving more bytes while the head is incomplete through
a manual `Io.recvRaw` callback. Bytes after the head are returned for the body reader.
`.endOfConnection` is a clean end of the connection between requests; a head over the configured
bounds is reported as `.limit`; every other malformed head is a loud failure. Receive errors are
mapped to the connection-operation texts, and a raw throw in the callback goes to `rawFailure`
rather than becoming a typed head error. -/
private partial def readHeadIO (conn : LeanIn.Runtime.Conn) (requestLimits : RequestLimits)
    (input : ByteArray) (done : Except IO.Error HeadRead → IO Unit)
    (rawFailure : IO.Error → IO Unit) : IO Unit := do
  match Http.H1.parseRequestHead requestLimits.wire input with
  | .ok (head, rest) => done (.ok (.ok head rest))
  | .error error =>
      match error with
      | .headTooLarge _ => done (.ok .limit)
      | .tooManyHeaderFields _ => done (.ok .limit)
      | .headIncomplete =>
          LeanIn.Runtime.Io.recvRaw conn 65536 (fun received => do
            try
              match received with
              | .error recvError => done (.error (mapRecvError recvError))
              | .ok none =>
                  if input.isEmpty then
                    done (.ok .endOfConnection)
                  else
                    done (.error (.userError
                      "the peer closed before a complete request head arrived"))
              | .ok (some bytes) =>
                  readHeadIO conn requestLimits (input ++ bytes) done rawFailure
            catch error =>
              rawFailure error)
      | _ => done (.error (.userError s!"malformed request head: {reprStr error}"))

/-! ## Route-level request framing

  A parsed head is not yet a message whose body this route can read: the framing fields are
  validated before the handler is invoked and before any body byte is consumed. `serveH1CarrierGroupPinnedStreaming`,
  `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedDispatch` (both selections), and `serveH1SinglePinnedBuffered` all reject the same invalid
  framing before dispatch. The shared framing verdict reports every refusal as one wire error, so
  the route maps that verdict to the status the client observes and closes the connection in every
  case. A request the client got wrong — a malformed or duplicated `Content-Length`, a
  `Content-Length` together with `Transfer-Encoding`, a transfer-coding list that does not end in
  `chunked`, or a `chunked` coding
  before the final one — is answered with 400. A final `chunked` preceded by a coding this server does
  not decode is answered with 501.

  `Transfer-Encoding` is defined only for HTTP/1.1. The shared framing verdict reads the framing
  fields alone, so a request that names another version and carries the field is refused here. -/

/-- One request head's framing verdict, transfer-coding presence, and connection-close fact,
computed once from the head's fields and reused for every route decision about the request. -/
private structure RequestHeadScan where
  /-- The request line version. -/
  version : Http.Version
  /-- The single framing verdict for the head's field lines. -/
  framing : Except Http.Wire.WireError Http.Wire.RequestFraming
  /-- Whether any field names `Transfer-Encoding`, matched case-insensitively. -/
  hasTransferEncoding : Bool
  /-- Whether a `Connection` field names the `close` option, matched case-insensitively. -/
  clientRequestsClose : Bool

/-- Read one request head's framing, transfer-coding presence, and client close request once. -/
private def requestHeadScan (head : Http.H1.RequestHead) : RequestHeadScan :=
  let (hasTransferEncoding, clientRequestsClose) := Id.run do
    let mut hasTransferEncoding := false
    let mut clientRequestsClose := false
    for header in head.headers do
      if header.name.length == 17 && header.nameEq "transfer-encoding" then
        hasTransferEncoding := true
      else if header.name.length == 10 && header.nameEq "connection" then
        if (header.value.splitOn ",").any (fun option =>
            option.trimAscii.toString.toLower == "close") then
          clientRequestsClose := true
    return (hasTransferEncoding, clientRequestsClose)
  { version := head.version
    framing := Http.H1.requestBodyFraming head
    hasTransferEncoding := hasTransferEncoding
    clientRequestsClose := clientRequestsClose }

/-- The status a route answers when the request's framing fields are not one it can process, or
`none` when they are. The final transfer coding decides whether the body's framing is one this
server can be asked to read: a list that does not end in `chunked` is a request the client framed
wrongly (400), as is a `chunked` coding placed before the final one. A final `chunked` preceded by
a coding this server does not decode is a capability it does not implement (501). -/
private def RequestHeadScan.refusal? (scan : RequestHeadScan) : Option Http.Status :=
  if scan.hasTransferEncoding && scan.version != Version.http11 then
    some { code := 400 }
  else
    match scan.framing with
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

/-- The body length the head declares before any body byte is read. A chunked body's decoded
length is not known in advance, and a body with no framing declares none. -/
private def RequestHeadScan.declaredBodyLength? (scan : RequestHeadScan) : Option Nat :=
  match scan.framing with
  | .ok (.fixed length) => some length
  | _ => none

/-- Whether the configured request-body cap refuses this head's declared fixed length before the
handler is invoked. A chunked or absent framing cannot be decided from the head alone. -/
private def RequestHeadScan.fixedBodyOverLimit (scan : RequestHeadScan)
    (requestLimits : RequestLimits) : Bool :=
  match requestLimits.maxBodyBytes, scan.declaredBodyLength? with
  | some maxBytes, some length => length > maxBytes
  | _, _ => false

/-- A decoder positioned at the start of this head's request body. -/
private def RequestHeadScan.decoder? (scan : RequestHeadScan) :
    Except Http.Wire.WireError Http.Wire.RequestBody.State :=
  match scan.framing with
  | .ok framing => .ok (Http.Wire.RequestBody.initial framing)
  | .error error => .error error

/-- Whether the head's validated framing carries no request entity bytes. -/
private def RequestHeadScan.bodyless (scan : RequestHeadScan) : Bool :=
  match scan.framing with
  | .ok Http.Wire.RequestFraming.none => true
  | .ok (.fixed 0) => true
  | _ => false

/-- The final response a route writes for a request it refuses before reading its body: the
request's own version, the refusal status, no body, and a close. -/
private def refusalResponse (head : Http.H1.RequestHead) (status : Http.Status) :
    Http.Server.Response :=
  { version := head.version, status := status, headers := #[], body := none }

/-- Whether the request head's `Expect` field lists the `100-continue` token, using the same
comma-split, ASCII-trim, lowercased token test as `HttpServerLeanin.H1.expectsContinue` over this
package's `Http.H1.RequestHead`. -/
private def expectsContinueHead (head : Http.H1.RequestHead) : Bool :=
  match head.header? "expect" with
  | none => false
  | some value =>
      (value.splitOn ",").any fun token =>
        token.trimAscii.toString.toLower == "100-continue"

/-- The final response a route writes for a request head over its configured head-byte or
field-count bound before any request is parsed: 431 Request Header Fields Too Large, no body, and
a close. The route writes the connection field itself. -/
private def headLimitRefusal : Http.Server.Response :=
  { version := Version.http11, status := { code := 431 }, headers := #[], body := none }

/-- The final response a route writes for a malformed request head: a fixed HTTP/1.1 400 with no
body and a close. No request byte is reflected; the route writes the connection field itself. -/
private def malformedHeadRefusal : Http.Server.Response :=
  { version := Version.http11, status := { code := 400 }, headers := #[], body := none }

/-! ## The buffered route's request and response bodies

  The caller-owned route keeps the whole request body in memory and drains the handler's whole
  response body before writing. These helpers are that route's; `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, and
  `serveH1CarrierGroupPinnedDispatch`'s inline selection stream both bodies instead, while `serveH1CarrierGroupPinnedDispatch`'s mailbox
  selection buffers the request body before dispatch and still streams the response. -/

/-- The refusal a decoded request-body piece would carry past its configured byte cap, naming the
cap; `none` when the piece fits. Exactly the cap is accepted; the first octet over it is refused. -/
private def checkBodyLimit? (requestLimits : RequestLimits) (received : Nat)
    (bytes : ByteArray) : Option IO.Error :=
  match requestLimits.maxBodyBytes with
  | some maxBytes =>
      if received + bytes.size > maxBytes then
        some (.userError
          s!"the request body exceeds the configured limit of {maxBytes} bytes")
      else none
  | none => none

/-- The decoded request-body octets admitted from one piece under the configured body cap: the
whole piece when it fits, or the remaining capacity prefix when it crosses the cap. -/
private def bufferedAdmittedBytes (requestLimits : RequestLimits) (received : Nat)
    (bytes : ByteArray) : Nat :=
  match requestLimits.maxBodyBytes with
  | none => bytes.size
  | some maxBytes => min bytes.size (maxBytes - received)

/-- The terminal telemetry outcome for a buffered-route head/body/connection error, read from the
route's existing error texts. Inert routes never call this. -/
private def serverBufferedFailureOutcome (error : IO.Error) : Http.Telemetry.Outcome :=
  match error with
  | .userError message =>
      if message.contains "exceeds the configured limit" then
        .failure .bodyTooLarge
      else if message.contains "malformed request head" ||
          message.contains "body framing refused" ||
          message.contains "did not complete at end of input" ||
          message.contains "peer closed before a complete request head" then
        .failure .parse
      else if message.contains "expired" || message.contains "deadline" then
        .failure .deadline
      else if message.contains "stopped" || message.contains "cancelled" then
        .failure .cancelled
      else if message.contains "response" then
        .failure .handler
      else
        .failure .transport
  | _ => .failure .transport

/-- The buffered route's completed body read: the body and the bytes after it, or a chunked
trailer section over the configured field cap, which the route refuses before dispatch. A
malformed or truncated body stays a loud failure. -/
private inductive BufferedBody where
  /-- The completed body and the bytes after it, for the next request on the connection. -/
  | ok (body : ByteArray) (rest : ByteArray)
  /-- The chunked trailer section carried more field lines than the configured field cap. -/
  | trailerLimit

/-- Drive the incremental request-body decoder over `input`, receiving more bytes while the
framing is incomplete through a manual `Io.recvRaw` callback and accumulating the decoded pieces.
Every decoded piece is checked against the configured body cap before it is retained; the bytes
beyond the completed body are returned, and a trailer section over the field cap is reported as
`.trailerLimit`. Receive errors are mapped to the connection-operation texts, and a raw throw in
the callback goes to `rawFailure` rather than becoming a typed body error. -/
private partial def readBodyPiecesIO (conn : LeanIn.Runtime.Conn)
    (requestLimits : RequestLimits) (state : Http.Wire.RequestBody.State)
    (input : ByteArray) (pieces : Array ByteArray) (received : Nat)
    (done : Except IO.Error BufferedBody → IO Unit)
    (rawFailure : IO.Error → IO Unit)
    (telemetry? : Option ServerLifecycleState := none) : IO Unit := do
  match Http.Wire.RequestBody.step requestLimits.wire state input with
  | .data bytes next =>
      match telemetry? with
      | none => pure ()
      | some lifecycle =>
          lifecycle.addRequestBytes (bufferedAdmittedBytes requestLimits received bytes)
      match checkBodyLimit? requestLimits received bytes with
      | some error => done (.error error)
      | none =>
          readBodyPiecesIO conn requestLimits next ByteArray.empty
            (pieces.push bytes) (received + bytes.size) done rawFailure telemetry?
  | .completed bytes _trailers rest =>
      match telemetry? with
      | none => pure ()
      | some lifecycle =>
          lifecycle.addRequestBytes (bufferedAdmittedBytes requestLimits received bytes)
      match checkBodyLimit? requestLimits received bytes with
      | some error => done (.error error)
      | none =>
          done (.ok (.ok (Http.Wire.concatBytes (pieces.push bytes)) rest))
  | .needMore next =>
      LeanIn.Runtime.Io.recvRaw conn 65536 (fun receivedBytes => do
        try
          match receivedBytes with
          | .error recvError => done (.error (mapRecvError recvError))
          | .ok none =>
              match Http.Wire.RequestBody.endOfInput next with
              | .completed bytes _trailers rest =>
                  match telemetry? with
                  | none => pure ()
                  | some lifecycle =>
                      lifecycle.addRequestBytes
                        (bufferedAdmittedBytes requestLimits received bytes)
                  match checkBodyLimit? requestLimits received bytes with
                  | some error => done (.error error)
                  | none =>
                      done (.ok (.ok (Http.Wire.concatBytes (pieces.push bytes)) rest))
              | .error error =>
                  done (.error (.userError
                    s!"request body framing refused: {reprStr error}"))
              | _ =>
                  done (.error (.userError
                    "the request body decoder did not complete at end of input"))
          | .ok (some bytes) =>
              readBodyPiecesIO conn requestLimits next bytes pieces received done rawFailure
                telemetry?
        catch error =>
          rawFailure error)
  | .error (.tooManyHeaderFields _) => done (.ok .trailerLimit)
  | .error error =>
      done (.error (.userError s!"request body framing refused: {reprStr error}"))

/-- A request body reader over already-received bytes: one piece, then the end. -/
private def readerOverIO (bytes : ByteArray) : IO Http.BodyReader := do
  let consumed ← IO.mkRef false
  pure {
    next := do
      let already ← consumed.modifyGet fun done => (done, true)
      if already || bytes.isEmpty then pure .end
      else pure (.piece bytes)
  }

/-- The constant request body reader for a head whose framing carries no entity bytes: its first
pull is the end. -/
private def emptyBodyReader : Http.BodyReader :=
  { next := pure .end }

/-- Pull a response body reader to its end, concatenating its pieces in delivery order. A reader
that reports an error fails the route rather than yielding a partial body. -/
private partial def drainSourceReader (reader : Http.BodyReader) (acc : ByteArray) : IO ByteArray := do
  match ← reader.next with
  | .piece piece => drainSourceReader reader (acc ++ piece)
  | .end => pure acc
  | .error detail =>
      throw (.userError s!"the response body source failed: {detail}")

/-- Pull an exact-length response body until exactly `remaining` more bytes have arrived, without a
terminal pull when the count is reached. A reader that ends first returns the bytes it supplied;
a piece that crosses the declared count continues to the end so the whole delivery is kept. -/
private partial def readExactSourceReader (reader : Http.BodyReader) (remaining : Nat)
    (acc : ByteArray) : IO ByteArray := do
  if remaining == 0 then pure acc
  else
    match ← reader.next with
    | .piece piece =>
        if piece.size <= remaining then
          readExactSourceReader reader (remaining - piece.size) (acc ++ piece)
        else
          drainSourceReader reader (acc ++ piece)
    | .end => pure acc
    | .error detail =>
        throw (.userError s!"the response body source failed: {detail}")

/-- The exact fixed bytes a response source attests and declares, when the attestation and the
declared length agree; any other source takes the streaming path. -/
private def eagerFixedBytes? (source : Http.BodySource) : Option ByteArray :=
  match source.eagerBytes?, source.length with
  | some bytes, some length => if length == bytes.size then some bytes else none
  | _, _ => none

/-- Read one response body source inside a single plain IO action: an exact eager fixed match
returns its attested bytes without opening a reader; otherwise a known positive length stops once
the declared count is delivered, while an unknown or zero length drains to its end. A raw
`IO.Error` from the source is caught into the returned error value. -/
private def readBodySourceIO (source : Http.BodySource) : IO (Except IO.Error ByteArray) := do
  match eagerFixedBytes? source with
  | some bytes => pure (.ok bytes)
  | none =>
      try
        let bytes ←
          match source.length with
          | some length =>
              if length > 0 then do
                let reader ← source.openReader
                readExactSourceReader reader length ByteArray.empty
              else do
                let reader ← source.openReader
                drainSourceReader reader ByteArray.empty
          | none => do
              let reader ← source.openReader
              drainSourceReader reader ByteArray.empty
        pure (.ok bytes)
      catch error =>
        pure (.error error)

/-- The response plan one request exchange resolves: whether the connection stays reusable, the
bytes pending for the next request when it does, and the final response chunks to write. -/
private structure PreparedResponse where
  /-- Whether the connection remains reusable after the response. -/
  persist : Bool
  /-- The bytes after the request that are the next request's pending input. -/
  rest : ByteArray
  /-- The response chunks written in one raw send. -/
  chunks : Array ByteArray
  /-- The response status reported for the terminal lifecycle. -/
  status : Http.Status
  /-- Response body payload octets carried in the chunks, excluding the head and framing. -/
  bodyBytes : Nat

/-- What one request exchange resolves to: the connection ended cleanly between requests, or one
final response is ready to write. -/
private inductive ExchangeOutcome where
  /-- The peer ended the connection between requests; nothing is written. -/
  | finished
  /-- One final response is ready; write its chunks and apply the reuse policy, completing the
  request's telemetry lifecycle once the send succeeds. -/
  | respond (prepared : PreparedResponse) (lifecycle? : Option ServerLifecycleState := none)

/-! ## The final-response status policy

  These final-response writers emit one response and do not implement interim responses or
  protocol handover. The explicit `serveH1CarrierGroupPinnedStreamingUpgrade` handover branch is handled separately; an
  informational status returned as an ordinary response is refused before any response byte is
  written. A 205 response carries no content: its handler body source is never opened, the
  framing is `Content-Length: 0` unless the handler already declared a zero, and any other
  declared length is refused before the head. -/

/-- One response head's field facts, computed once from one read of the handler's headers: the
transfer-coding presence, the declared `Content-Length` verdict, the connection-close request, and
the headers with the route-owned `Connection` fields already removed. -/
private structure ResponseHeadScan where
  /-- Whether any field names `Transfer-Encoding`, matched case-insensitively. -/
  hasTransferEncoding : Bool
  /-- The handler's declared `Content-Length`, or the duplicate or non-decimal refusal. -/
  declaredLength : Except IO.Error (Option Nat)
  /-- Whether a `Connection` field names the `close` option, matched case-insensitively. -/
  connectionClose : Bool
  /-- The handler's headers without any `Connection` field. -/
  headers : Array Http.Header

/-- Read one response head's header fields once. -/
private def scanResponseHeaders (headers : Array Http.Header) : ResponseHeadScan :=
  Id.run do
    let mut hasTransferEncoding := false
    let mut contentLengths : Array String := #[]
    let mut connectionClose := false
    let mut kept : Array Http.Header := #[]
    for header in headers do
      if header.name.length == 17 && header.nameEq "transfer-encoding" then
        hasTransferEncoding := true
        kept := kept.push header
      else if header.name.length == 14 && header.nameEq "content-length" then
        contentLengths := contentLengths.push header.value
        kept := kept.push header
      else if header.name.length == 10 && header.nameEq "connection" then
        if (header.value.splitOn ",").any (fun option =>
            option.trimAscii.toString.toLower == "close") then
          connectionClose := true
      else
        kept := kept.push header
    let declaredLength : Except IO.Error (Option Nat) :=
      if contentLengths.size > 1 then
        .error (.userError
          s!"the response carries {contentLengths.size} Content-Length fields; a response must carry at most one")
      else
        match contentLengths[0]? with
        | none => .ok none
        | some text =>
            match text.trimAscii.toString.toNat? with
            | some length => .ok (some length)
            | none =>
                .error (.userError
                  s!"the response declares an invalid Content-Length: {reprStr text}")
    return { hasTransferEncoding := hasTransferEncoding
             declaredLength := declaredLength
             connectionClose := connectionClose
             headers := kept }

/-- Build the response headers for one buffered response: the framed header first when supplied,
then one `Connection: close` field when the connection is not reusable. -/
private def responseHeadersWith (scan : ResponseHeadScan)
    (framingHeader? : Option (String × String)) (persist : Bool) :
    Except IO.Error (Array Http.Header) :=
  match framingHeader? with
  | some (name, value) =>
      match makeHeaderValue name value with
      | .error error => .error error
      | .ok header =>
          let headers := scan.headers.push header
          if persist then .ok headers
          else
            match makeHeaderValue "Connection" "close" with
            | .ok closeHeader => .ok (headers.push closeHeader)
            | .error error => .error error
  | none =>
      if persist then .ok scan.headers
      else
        match makeHeaderValue "Connection" "close" with
        | .ok closeHeader => .ok (scan.headers.push closeHeader)
        | .error error => .error error

/-- Whether the route may reuse this connection after the current exchange. Persistence here is
HTTP/1.1 on both sides: an HTTP/1.0 request, or a handler response that names any version other
than HTTP/1.1, ends the connection, and either side may ask to close. -/
private def reusableConnection (requestScan : RequestHeadScan)
    (responseVersion : Version) (responseScan : ResponseHeadScan) : Bool :=
  requestScan.version == Version.http11
    && responseVersion == Version.http11
    && !requestScan.clientRequestsClose
    && !responseScan.connectionClose


/-- Whether the status carries no content whatever the handler's body source holds (205). -/
private def statusForbidsContent (status : Http.Status) : Bool :=
  status.code == 205

/-- The refusal a 205 response's declared length carries when it is nonzero; `none` when no length
or exactly zero is declared. -/
private def checkNoContentLength? (declared : Option Nat) : Option IO.Error :=
  match declared with
  | some length =>
      if length == 0 then none
      else
        some (.userError
          s!"a 205 response must not declare Content-Length {length}; it carries no content")
  | none => none

/-- The zero-length framing header a 205 response needs when the handler declared no length. -/
private def noContentFramingHeader (declared : Option Nat) :
    Option (String × String) :=
  match declared with
  | some _ => none
  | none => some ("Content-Length", "0")

/-- Encode one response head and choose its chunks: the head alone, or the head and body when the
method and status admit body bytes. -/
private def finishResponseChunks (method : Http.Method) (persist : Bool)
    (responseScan : ResponseHeadScan) (response : Http.Server.Response)
    (framingHeader? : Option (String × String)) (body : ByteArray) :
    Except IO.Error PreparedResponse :=
  match responseHeadersWith responseScan framingHeader? persist with
  | .error error => .error error
  | .ok headers =>
      match Http.H1.encodeResponseHead response.status headers response.version "" with
      | .error error =>
          .error (.userError s!"cannot encode the response head: {reprStr error}")
      | .ok head =>
          let bodySent := body.size > 0 && method != .head && !response.status.isNoBody
          let chunks :=
            if bodySent then
              #[head, body]
            else #[head]
          .ok { persist := persist, rest := ByteArray.empty, chunks := chunks
                status := response.status
                bodyBytes := if bodySent then body.size else 0 }

/-- Validate a handler's declared length against the drained body and encode the response. A
declared `Content-Length` must equal the drained byte count; an absent one is added. -/
private def finishPreparedResponse (method : Http.Method) (persist : Bool)
    (responseScan : ResponseHeadScan) (response : Http.Server.Response)
    (declared : Option Nat) (body : ByteArray) : Except IO.Error PreparedResponse :=
  match declared with
  | some length =>
      if length != body.size then
        .error (.userError
          s!"the response declares Content-Length {length}, but its body supplies {body.size} bytes")
      else
        finishResponseChunks method persist responseScan response none body
  | none =>
      finishResponseChunks method persist responseScan response
        (some ("Content-Length", toString body.size)) body

/-- Prepare one final response for the buffered route without writing it. A handler's own
`Transfer-Encoding` is refused before the head, and an informational status is refused before
anything is written. A 204 response is written bodyless and never opens its source: because it
carries no content, any supplied `Content-Length` is refused before the head rather than framing
one. A 205 response is written bodyless with zero-length framing and never opens its source; any
other response drains its whole body and the head declares the drained size. On that path a
handler-declared `Content-Length` is accepted only as one decimal field naming exactly the drained
byte count; a duplicate, non-decimal, or unequal value is refused before the head. The head is
encoded by the shared H1 encoder and the route writes the connection field itself: a response that
leaves the connection reusable carries none, and one that ends it carries exactly `Connection:
close`. -/
private def prepareResponseBuffered (method : Http.Method)
    (reuseRequest? : Option RequestHeadScan) (response : Http.Server.Response) :
    IO (Except IO.Error PreparedResponse) := do
  if response.status.isInformational then
    pure (.error (.userError
      s!"the response status {response.status.code} is informational; this route writes one final response"))
  else
    let responseScan := scanResponseHeaders response.headers
    if responseScan.hasTransferEncoding then
      pure (.error (.userError
        "the response carries Transfer-Encoding, which this route does not write"))
    else
      let persist :=
        match reuseRequest? with
        | none => false
        | some requestScan => reusableConnection requestScan response.version responseScan
      if response.status.code == 204 then
        match responseScan.declaredLength with
        | .error error => pure (.error error)
        | .ok declared =>
            match declared with
            | some length =>
                pure (.error (.userError
                  s!"a 204 response must not declare Content-Length {length}; it carries no content"))
            | none =>
                pure (finishResponseChunks method persist responseScan response none ByteArray.empty)
      else if statusForbidsContent response.status then
        match responseScan.declaredLength with
        | .error error => pure (.error error)
        | .ok declared =>
            match checkNoContentLength? declared with
            | some error => pure (.error error)
            | none =>
                pure (finishResponseChunks method persist responseScan response
                  (noContentFramingHeader declared) ByteArray.empty)
      else
        match responseScan.declaredLength with
        | .error error => pure (.error error)
        | .ok declared =>
            match response.body with
            | none =>
                pure (finishPreparedResponse method persist responseScan response declared
                  ByteArray.empty)
            | some source =>
                match ← readBodySourceIO source with
                | .error error => pure (.error error)
                | .ok body =>
                    pure (finishPreparedResponse method persist responseScan response declared body)

/-! ## The response body framing

  For a generic, mismatched, unknown-length or gated source the head is written before the body
  source is opened, and each piece is written as it is pulled. An exact attested eager fixed
  response (`BodySource.eagerBytes?` equals its declared `length`) instead sends the encoded head
  and its attested bytes in one owner-lane `PinnedConn.sendAllOnDeliverRoute` batch without
  opening a reader or running any pull on the blocking pool; a HEAD request and a status that
  forbids a body write no
  body bytes and never open the source. The source's `length` selects the framing: an exact
  length is written (and checked) as `Content-Length`, an unknown length is chunked on HTTP/1.1
  and close-delimited otherwise.

  Every pull on the non-eager path, known-length or not, is the source's `IO` work, so the pinned
  route runs it on its blocking pool: a producer that waits between pieces must not park the
  connection's owner lane, which keeps a gated event stream from holding the carrier. The chunk
  framing written here and every socket send stay the owner's. -/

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

/-- The per-connection runtime state of the shared route: the connection's cancellation token and
the shared push every per-request handler context routes through. -/
private structure ConnectionState where
  /-- The connection's cancellation token. -/
  cancel : LeanIn.Task.Cancel
  /-- The shared push the per-request handler context routes through. -/
  push : LeanIn.Task.Item → BaseIO Unit

/-- Build the per-connection runtime state once: one cancellation token and the shared push. -/
private def newConnectionState (push : LeanIn.Task.Item → BaseIO Unit) : IO ConnectionState := do
  let cancel ← LeanIn.Task.Cancel.new
  pure { cancel := cancel, push := push }

/-- One request's settlement slot: its completion cell and whether the exchange is still pending.
The pending flag is the single-terminal arbitration between a typed result and a raw failure. -/
private structure ExchangeSlot where
  /-- The request's completion cell. -/
  cell : LeanIn.Runtime.RawCell (Except IO.Error ExchangeOutcome)
  /-- Whether the exchange has not yet been settled. -/
  pending : IO.Ref Bool

/-- Settle one request slot with a normal outcome: atomically claim pending; a result arriving
after the exchange was already settled is dropped, as the awaited-operation guard drops it after
a failure. -/
private def settleExchange (slot : ExchangeSlot)
    (outcome : Except IO.Error ExchangeOutcome) : IO Unit := do
  let wasPending ← slot.pending.modifyGet fun pending => (pending, false)
  if wasPending then
    LeanIn.Runtime.RawCell.resolve slot.cell outcome
  else
    pure ()

/-- Settle one request slot from a raw throw: atomically claim pending; while pending, set the
connection's cancellation token and resolve the request cell with the error (contained to the
connection); after settlement, do not resolve any cell, do not set cancel, and rethrow the error
unchanged. -/
private def failExchange (slot : ExchangeSlot) (state : ConnectionState)
    (error : IO.Error) : IO Unit := do
  let wasPending ← slot.pending.modifyGet fun pending => (pending, false)
  if wasPending then
    LeanIn.Task.Cancel.set state.cancel
    LeanIn.Runtime.RawCell.resolve slot.cell (.error error)
  else
    throw error

/-- Build the per-request handler context: the connection's cancellation token and shared push
with every pushed item wrapped so a raw throw arbitrates on this request's slot. -/
private def exchangeCtx (state : ConnectionState) (slot : ExchangeSlot) : LeanIn.Task.Ctx :=
  let wrapItem (it : LeanIn.Task.Item) : LeanIn.Task.Item :=
    { it with act := fun i => do
        try
          it.act i
        catch error =>
          failExchange slot state error }
  let route (it : LeanIn.Task.Item) : BaseIO Unit := state.push (wrapItem it)
  let unbound := LeanIn.Task.Ctx.unbound state.cancel state.push
  { unbound with
    resume := route
    routeAt := fun _ it => route it
    resumeShared := route }

/-- Complete one request's telemetry lifecycle from plain IO; inert keeps this a no-op. -/
private def completeServerLifecycleIO? (telemetry? : Option ServerLifecycleState)
    (outcome : Http.Telemetry.Outcome) : IO Unit :=
  match telemetry? with
  | none => pure ()
  | some state => state.complete outcome

/-- Settle one request slot from a prepared-response result, completing the request's telemetry
lifecycle on a preparation failure. -/
private def exchangeRespond (slot : ExchangeSlot)
    (result : Except IO.Error PreparedResponse)
    (lifecycle? : Option ServerLifecycleState := none) : IO Unit := do
  match result with
  | .error error =>
      completeServerLifecycleIO? lifecycle? (serverBufferedFailureOutcome error)
      settleExchange slot (.error error)
  | .ok prepared => settleExchange slot (.ok (.respond prepared lifecycle?))

/-- Invoke the caller's buffered handler on the current worker lane and settle the request slot
from its outcome: a handler failure or response preparation error settles the cell error; a
response settles the cell with the prepared response and the request's rest bytes. Raw throws in
the step and in its completion arbitrate on the request's slot through `failExchange`. -/
private def invokeBufferedHandler {Context : Type} (context : Context)
    (handler : BufferedHandler Context) (state : ConnectionState)
    (slot : ExchangeSlot)
    (head : Http.H1.RequestHead) (reader : Http.BodyReader) (rest : ByteArray)
    (requestScan : RequestHeadScan)
    (lifecycle? : Option ServerLifecycleState := none) : IO Unit := do
  let request : Http.Server.Request := { head := head, body := reader }
  let baseComputation : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
    handler context request
  let computation : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
    match lifecycle? with
    | some state =>
        match state.local? with
        | some localCtx => LeanIn.Task.Async.withLocal localCtx baseComputation
        | none => baseComputation
    | none => baseComputation
  try
    computation.step (fun outcome _ctx => do
      try
        match outcome with
        | .error error =>
            completeServerLifecycleIO? lifecycle? (.failure .handler)
            settleExchange slot (.error error)
        | .ok response =>
            match ← prepareResponseBuffered head.method (some requestScan) response with
            | .error error =>
                completeServerLifecycleIO? lifecycle? (.failure .handler)
                settleExchange slot (.error error)
            | .ok prepared =>
                settleExchange slot
                  (.ok (.respond { prepared with rest := rest } lifecycle?))
      catch error =>
        completeServerLifecycleIO? lifecycle? (.failure .handler)
        failExchange slot state error) (exchangeCtx state slot)
  catch error =>
    completeServerLifecycleIO? lifecycle? (.failure .handler)
    failExchange slot state error

/-- Handle one head read result: end of connection settles `.finished`; a limit, framing
refusal, over-cap fixed body or trailer limit prepares the route's refusal without invoking the
handler; a request head reaches the bodyless or body-bearing handler path. Typed outcomes settle
the slot through `settleExchange`; raw throws use `failExchange`. -/
private def handleHeadResult {Context : Type} (conn : LeanIn.Runtime.Conn)
    (context : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (state : ConnectionState)
    (slot : ExchangeSlot)
    (headResult : Except IO.Error HeadRead)
    (telemetry? : Option ServerTelemetryRuntime := none) : IO Unit := do
  match headResult with
  | .error error =>
      match telemetry? with
      | none => settleExchange slot (.error error)
      | some runtime => do
          let lifecycle ← runtime.startRequest fun id =>
            { requestId := id, parseRefusal := true }
          lifecycle.complete (serverBufferedFailureOutcome error)
          settleExchange slot (.error error)
  | .ok .endOfConnection => settleExchange slot (.ok .finished)
  | .ok (.malformed error) =>
      let lifecycle? ←
        match telemetry? with
        | none => pure none
        | some runtime =>
            some <$> runtime.startRequest fun id =>
              { requestId := id, parseRefusal := true }
      completeServerLifecycleIO? lifecycle? (.failure .parse)
      settleExchange slot (.error (.userError s!"malformed request head: {reprStr error}"))
  | .ok .limit =>
      let lifecycle? ←
        match telemetry? with
        | none => pure none
        | some runtime =>
            some <$> runtime.startRequest fun id =>
              { requestId := id, parseRefusal := true }
      let prepared ← prepareResponseBuffered .get none headLimitRefusal
      exchangeRespond slot prepared lifecycle?
  | .ok (HeadRead.ok head afterHead) =>
      let lifecycle? ←
        match telemetry? with
        | none => pure none
        | some runtime =>
            some <$> runtime.startRequest fun id =>
              { requestId := id
                parseRefusal := false
                method := some head.method
                routeTemplate := runtime.config.routeTemplate head
                headers := serverStartHeaders head }
      let requestScan := requestHeadScan head
      match requestScan.refusal? with
      | some status =>
          let prepared ← prepareResponseBuffered head.method none
            (refusalResponse head status)
          exchangeRespond slot prepared lifecycle?
      | none =>
          if requestScan.fixedBodyOverLimit requestLimits then
            let prepared ← prepareResponseBuffered head.method none
              (refusalResponse head { code := 413 })
            exchangeRespond slot prepared lifecycle?
          else if requestScan.bodyless then
            invokeBufferedHandler context handler state slot head emptyBodyReader afterHead
              requestScan lifecycle?
          else
            match requestScan.decoder? with
            | .error error =>
                completeServerLifecycleIO? lifecycle? (.failure .parse)
                settleExchange slot
                  (.error (.userError s!"request body framing refused: {reprStr error}"))
            | .ok decoder =>
                readBodyPiecesIO conn requestLimits decoder afterHead #[] 0
                  (fun bodyResult => do
                    try
                      match bodyResult with
                      | .error error =>
                          completeServerLifecycleIO? lifecycle?
                            (serverBufferedFailureOutcome error)
                          settleExchange slot (.error error)
                      | .ok .trailerLimit =>
                          let prepared ← prepareResponseBuffered head.method none
                            (refusalResponse head { code := 431 })
                          exchangeRespond slot prepared lifecycle?
                      | .ok (.ok body rest) =>
                          let reader ← readerOverIO body
                          invokeBufferedHandler context handler state slot head reader rest
                            requestScan lifecycle?
                    catch error =>
                      completeServerLifecycleIO? lifecycle?
                        (serverBufferedFailureOutcome error)
                      failExchange slot state error)
                  (fun error => do
                    completeServerLifecycleIO? lifecycle?
                      (serverBufferedFailureOutcome error)
                    failExchange slot state error)
                  lifecycle?

/-- Start one request exchange into `cell`: create the per-request pending slot, read the head
from `pending`, and route all typed outcomes through `settleExchange` and raw throws through
`failExchange`. -/
private def startExchange {Context : Type} (conn : LeanIn.Runtime.Conn)
    (context : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (state : ConnectionState)
    (cell : LeanIn.Runtime.RawCell (Except IO.Error ExchangeOutcome))
    (pending : ByteArray)
    (telemetry? : Option ServerTelemetryRuntime := none) : IO Unit := do
  let pendingRef ← IO.mkRef true
  let slot : ExchangeSlot := { cell := cell, pending := pendingRef }
  try
    readHeadIO conn requestLimits pending
      (fun headResult => do
        try
          handleHeadResult conn context handler requestLimits state slot headResult telemetry?
        catch error =>
          failExchange slot state error)
      (fun error => failExchange slot state error)
  catch error =>
    failExchange slot state error

/-- Serve one accepted connection on the caller-owned route: read one request, invoke the
handler, write the response after draining its body, and reuse the connection for the next
request when the route's policy leaves it reusable. The buffered body read returns the bytes
beyond the completed body, which are the next request's head. The loop is a compiled machine: the
connection is the constant step parameter, `pending` is the threaded loop state, each request runs
through one raw completion cell and its own pending exchange slot, and the response is written as
one raw send leaf before a reusable exchange rebinds `pending` and recurses. -/
private async def handleConnectionBuffered (conn : LeanIn.Runtime.Conn) (Context : Type)
    (context : Context)
    (handler : BufferedHandler Context) (requestLimits : RequestLimits)
    (state : ConnectionState) (pending : ByteArray)
    (telemetry? : Option ServerTelemetryRuntime) : Unit := do
  let cell : LeanIn.Runtime.RawCell (Except IO.Error ExchangeOutcome) :=
    await (LeanIn.Runtime.RawCell.new)
  startExchange conn context handler requestLimits state cell pending telemetry?
  let outcome : Except IO.Error ExchangeOutcome :=
    await (LeanIn.Runtime.RawCell.await cell)
  match outcome with
  | .error error => throw error
  | .ok .finished => return ()
  | .ok (.respond preparedValue lifecycle?) =>
      let prepared : PreparedResponse := preparedValue
      let sent : Except IO.Error Unit :=
        await (LeanIn.Runtime.Io.sendAllRaw conn prepared.chunks)
      match sent with
      | .error error =>
          completeServerLifecycleIO? lifecycle? (.failure .transport)
          throw (mapSendAllError error)
      | .ok () =>
          match lifecycle? with
          | none => pure ()
          | some lifecycle => do
              lifecycle.addResponseBytes prepared.bodyBytes
              lifecycle.complete (.response prepared.status)
          if prepared.persist then
            let pending := prepared.rest
            recurse
          else
            return ()

/-! ## The upgrade handover channel

  A continuation that takes over an accepted connection reaches it only through this channel. The
  representation — the accepted `PinnedConn` — stays private to the route that accepted it: an
  opaque spec keeps a public eliminator off the type, so no caller can assemble a channel from
  parts it supplied, inspect one, or reach the connection except through the channel's operations.
  Only the pinned handover site below builds a channel, over the connection it is serving. -/

/-- The representation of an upgrade channel: the owner-lane byte seam the continuation owns,
either the accepted raw connection or the per-connection TLS session carrying it. Every channel
operation is a pinned effect on that connection's owner lane; after a handover no raw TCP
operation is reachable through the channel. -/
private structure UpgradeChannelImpl where
  /-- The accepted connection's byte seam the continuation owns. -/
  io : ConnectionIo
  /-- The clock the route applies to each connection read. -/
  clock : LeanIn.Runtime.Clock
  /-- The route's per-call controls for connection reads. -/
  controls : LeanIn.Runtime.PinnedRecvControls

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
continuation holds it and issues every connection operation through `recv`, `recvWith?` and
`send`. -/
def UpgradeChannel (cap : Nat) : Type := (UpgradeChannel.spec cap).ty

namespace UpgradeChannel

/-- Build the channel over the byte seam this route is serving, for its continuation. Private:
only the handover site in this module constructs one. -/
private def ofIo {cap : Nat} (io : ConnectionIo)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls) :
    UpgradeChannel cap :=
  (UpgradeChannel.spec cap).ofImpl ⟨io, clock, controls⟩

/-- The representation behind a channel, for this module's operations. -/
private def toImpl {cap : Nat} (channel : UpgradeChannel cap) : UpgradeChannelImpl :=
  (UpgradeChannel.spec cap).toImpl channel

/-- Receive up to `size` bytes on the connection under the route's read controls, a pinned
operation on its owner lane. `none` is the peer's end of stream, which is not a failure. Data and
end of stream keep their shape and each read failure throws a named user error. -/
def recv {cap : Nat} (channel : UpgradeChannel cap) (size : UInt64 := 65536) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  let impl := UpgradeChannel.toImpl channel
  match ← ConnectionIo.recv impl.io impl.clock { impl.controls with size := size } with
  | .data bytes => pure (some bytes)
  | .endOfStream => pure none
  | .expired =>
      throw (.userError "UpgradeChannel.recv: the receive expired")
  | .failed (.transport .deadline) =>
      throw (.userError "UpgradeChannel.recv: the receive expired")
  | .failed (.transport .cancelled) =>
      throw (.userError "UpgradeChannel.recv: the receive was stopped")
  | .failed (.transport .closed) =>
      throw (.userError "UpgradeChannel.recv: the connection is closed")
  | .failed (.transport (.io message)) => throw (.userError message)
  | .failed (.transport error) => throw (.userError (netMessage error))
  | .failed (.tls failure) =>
      throw (.userError s!"server TLS read failed: {reprStr failure}")

/-- Receive up to the per-call controls' size on the connection under the caller's controls, a
pinned operation on its owner lane. The typed outcome is returned unchanged: `.ok (some (some
bytes))` is data, `.ok (some none)` is clean end of stream, `.ok none` is a per-call deadline, and
each error is the transport's typed failure. -/
def recvWith? {cap : Nat} (channel : UpgradeChannel cap)
    (controls : LeanIn.Runtime.PinnedRecvControls := {}) :
    LeanIn.Runtime.Pinned (Except LeanIn.Net.Error (Option (Option ByteArray))) := do
  let impl := UpgradeChannel.toImpl channel
  match ← ConnectionIo.recv impl.io impl.clock controls with
  | .data bytes => pure (.ok (some (some bytes)))
  | .endOfStream => pure (.ok (some none))
  | .expired => pure (.ok none)
  | .failed (.transport error) => pure (.error error)
  | .failed (.tls failure) =>
      pure (.error (.io s!"server TLS read failed: {reprStr failure}"))

/-- Send one buffer on the connection directly on its owner lane through
`PinnedConn.sendOnDeliverRoute`. -/
def send {cap : Nat} (channel : UpgradeChannel cap) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match ← ConnectionIo.send (UpgradeChannel.toImpl channel).io bytes with
  | .sent => pure ()
  | .failed (.transport error) => throw (.userError (netMessage error))
  | .failed (.tls failure) =>
      throw (.userError s!"server TLS write failed: {reprStr failure}")
  | .failedRaw error => throw error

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

  `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, and `serveH1CarrierGroupPinnedDispatch` run on LeanIn's pinned group-carrier entrypoint:
  the caller supplies the executor the group starts its carriers on, its own handler context, and
  the address the group binds, and LeanIn starts one dedicated worker per carrier. Each accepted
  connection is delivered as a `PinnedConn` body, so the route's reads, writes and handler dispatch
  stay on the loop that accepted the connection. The package starts no loop, executor, or listener
  of its own: the group does, and the routes never receive a `ServerContext` or a caller-loop pool.

  A pinned body cannot lift `IO` directly (`Pinned` has no `MonadLift IO`), and the accepted
  connection is not a `Conn`. The published direct operations are used instead: the pinned
  streaming, upgrade and dispatch paths read with `PinnedConn.recvWithPinned`, write with
  `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, and run synchronous
  non-blocking owner-lane bookkeeping through `PinnedConn.liftIO` with no leaf registration, stop
  commit or await; a live request-body cursor keeps its mutable state in one unpublished
  `OwnerLaneCell` accessed only on the owner lane. Blocking response-source work still submits to
  the route's blocking pool through a leaf, and a caller callback that must still run while the
  route drains after its executor stopped keeps a callback leaf. The buffered pinned group route
  uses the same direct `PinnedConn.recvWithPinned`, owner-lane sends, `PinnedConn.liftIO`,
  per-connection `OwnerLaneCell` and owner-lane handler-slot synchronization: a handler that
  settles during its first step needs no mutex, condition variable, await leaf or stop
  registration, while a suspended handler parks on a bounded owner-lane await fallback until its
  outcome returns to the owner lane. Each route resolves its read controls once from its hooks
  and the caller's optional `ReadControls`: by default the route uses its own live clock with no
  per-call deadline and no stop arm, which takes LeanIn's lightweight no-mutex/no-condvar/no-timer
  receive path; an explicit deadline or stop arm keeps the clock-driven scheduled/swept outcomes.
  The pinned routes' handlers are `PinnedStreamingHandler` and
  `PinnedStreamingUpgradeHandler`, and the dispatched route adds `DispatchHandler`, whose request body is
  live on the owner lane, and `MailboxHandler`, whose request body the route buffered before the
  offer. The pinned handlers' request-body pulls and their own work are pinned computations on the
  same owner lane: there is no IO handler thread and no body handover queue.

  The request body stays lazy on the pinned routes' inline path (the mailbox selection buffers it
  before the offer): a bodyless request takes the `.empty afterHead` cursor, whose next observation
  is `.end` without a cursor allocation or owner-lane bookkeeping, while a bodyful request has a
  live cursor whose `PinnedRequest.body.next` decodes the bytes already available and calls
  `PinnedConn.recvWithPinned` with the route's clock and per-call controls only when the decoder
  needs more, so the peer's bytes are read by the handler's own pull rather than ahead of it. On
  the inline path, after the handler returns, the route drains the remainder of a live cursor on
  the owner lane before deciding reuse, so the next request starts at the decoder's exact rest
  bytes and a body-cap or trailer-field crossing is still observed and suppresses the response;
  the bodyless cursor reuses its rest bytes without a drain. A body that fails or is truncated
  hands the handler the received prefix followed by the typed error. Response framing, chunking
  and every socket write stay on the owner lane. An exact attested eager fixed response sends its
  encoded head and attested bytes in one `PinnedConn.sendAllOnDeliverRoute` batch without opening
  a reader or using the blocking pool; a generic, mismatched, unknown-length, chunked or
  close-delimited response source runs its `openReader`/`next` work on the route's blocking pool
  through `BlockingPool.submitContinuation`, whose outcome commits to the connection's owner lane
  through the route's close registration; the carrier stays free for sibling connections. -/

/-- A `partial` definition needs an inhabitant for its nonterminating fallback, and the pinned
effect is opaque to `Nonempty` synthesis. A failed pinned computation inhabits every pinned type;
the fallback is reached only when the recursion it guards does not terminate, which these
definitions' transitions never do for a conforming peer. -/
private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

/-- Run one blocking `IO` action on the route's blocking pool and resume the pinned step on the
connection's owner lane through the connection route. This is where response body source `IO`
work runs when the response is not an exact attested eager fixed match: a generic, mismatched,
unknown-length, chunked or close-delimited source's `openReader` and every `next` pull submit one
continuation to the pool and the carrier that would otherwise be parked inside the producer stays
free for the next connection. The route body runs on the connection's owner lane and registers the
close settlement there; the blocking-pool job runs `action` off that lane and commits its result
through the route's owner-lane close registration, so the pinned continuation resumes on the
connection's owner lane. A gated event stream is the ordinary case, and a finite non-eager body
takes the same route so no producer's blocking IO ever occupies the connection's owner lane. An
exact eager fixed response never enters this helper; a HEAD or no-body response never opens its
source. -/
private def pinnedBlocking {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (pool : LeanIn.Runtime.BlockingPool) (action : IO α) : LeanIn.Runtime.Pinned α := do
  -- A stopped route reports the closed settlement error before any close registration or pool
  -- submission, so no registration is left on a route whose owner already stopped.
  pinnedLiftIO pc (pure ())
  let route := LeanIn.Runtime.PinnedConn.route pc
  let outcome ← route.run fun _pc' =>
    (⟨fun k ctx => do
      let closedItem : LeanIn.Task.Item :=
        LeanIn.Task.Item.ofDeferred ctx fun ctx' => k (.error route.closedError) ctx'
      match ← route.onStopItem closedItem with
      | none => k (.error route.closedError) ctx
      | some stopId =>
          let deliver : Except IO.Error α → BaseIO Unit := fun result => do
            let item : LeanIn.Task.Item :=
              LeanIn.Task.Item.ofDeferred ctx fun ctx' => k result ctx'
            let _ ← route.commitStopOwner stopId item
            pure ()
          try
            pool.submitContinuation action deliver
          catch error =>
            deliver (.error error)
      ⟩ : LeanIn.Task.EAsync IO.Error α)
  match outcome with
  | .ok value => pure value
  | .error error => throw error

/-- Read one request head on the accepted connection's owner lane. The semantics are the
buffered route's: a clean end between requests, a head over the configured head-byte or
field-count bound, a head the parser refused, or a parsed head with the bytes after it. Each
receive uses the route's clock and per-call controls directly through `PinnedConn.recvWithPinned`. -/
private partial def readHeadPinned (io : ConnectionIo)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits) (input : ByteArray) :
    LeanIn.Runtime.Pinned HeadRead := do
  match Http.H1.parseRequestHead requestLimits.wire input with
  | .ok (head, rest) => pure (.ok head rest)
  | .error error =>
      match error with
      | .headTooLarge _ => pure .limit
      | .tooManyHeaderFields _ => pure .limit
      | .headIncomplete =>
          match ← connectionRecv io clock controls with
          | .ok (some (some bytes)) =>
              readHeadPinned io clock controls requestLimits (input ++ bytes)
          | .ok (some none) =>
              if input.isEmpty then pure .endOfConnection
              else throw (.userError "the peer closed before a complete request head arrived")
          | .ok none =>
              throw (.userError "the request head read expired")
          | .error (.transport .deadline) =>
              throw (.userError "the request head read expired")
          | .error (.transport .cancelled) =>
              throw (.userError "the request head read was stopped")
          | .error (.transport .closed) =>
              throw (.userError "the connection is closed")
          | .error (.transport (.io message)) =>
              throw (.userError message)
          | .error (.transport error) =>
              throw (.userError (netMessage error))
          | .error (.tls failure) =>
              throw (.userError s!"server TLS read failed: {reprStr failure}")
      | _ => pure (.malformed error)

/-- The cap error the handler's reader reports after the admitted octets. -/
private def bodyCapDetail (maxBytes : Nat) : String :=
  s!"the request body exceeds the configured limit of {maxBytes} bytes"

/-- The mutable state of one live request body: the incremental decoder, the bytes the connection
has delivered but the decoder has not consumed, the bytes beyond the completed body, and the caps
and observations the route reports after the handler returns. All fields are read and written
only on the connection's owner lane, inside one unpublished `OwnerLaneCell`: no field is marked
multi-threaded and no access crosses threads. -/
private structure PinnedBodyState where
  /-- The decoder's continuation state. -/
  decoder : Http.Wire.RequestBody.State
  /-- Bytes delivered by the connection and not yet handed to the decoder. -/
  pending : ByteArray
  /-- Whether the body has ended. -/
  finished : Bool
  /-- The first failure this cursor reported, so later pulls report the same one. -/
  failure : Option String
  /-- The bytes beyond the completed body, belonging to the next request on the connection. -/
  rest : ByteArray
  /-- The decoded entity octets already exposed to the handler. -/
  received : Nat
  /-- Whether the body crossed its configured byte cap. The route closes the connection without
  writing the handler's response for such a failure. -/
  overflowed : Bool
  /-- Whether the chunked trailer section crossed the configured field cap. The route suppresses
  the handler's response for that failure, as it does for a body-cap overflow. -/
  trailerLimited : Bool
  /-- The chunked trailer section parsed with the body's completion, still unexposed to the
  streaming response-plan request reader. -/
  pendingTrailers : Option (Array Http.Header) := none
  /-- The terminal telemetry outcome for a body read/decoding failure, when the route records
  telemetry. -/
  failureOutcome? : Option Http.Telemetry.Outcome := none

private def PinnedBodyState.empty : PinnedBodyState where
  decoder := {}
  pending := ByteArray.empty
  finished := false
  failure := none
  rest := ByteArray.empty
  received := 0
  overflowed := false
  trailerLimited := false

private instance : Nonempty PinnedBodyState :=
  ⟨PinnedBodyState.empty⟩

/-- Admit decoded request-entity octets under the configured body cap. Octets up to the cap are
returned for exposure; the first octet over it is refused, and the overflow is recorded so the
route can suppress the handler's response. A piece that crosses the cap yields its admitted
prefix, which the caller exposes before the refusal is reported on the next pull. -/
private def PinnedBodyState.admit (state : PinnedBodyState) (maxBodyBytes : Option Nat)
    (bytes : ByteArray) : PinnedBodyState × ByteArray × Option Nat :=
  match maxBodyBytes with
  | none => (state, bytes, none)
  | some maxBytes =>
      if state.received + bytes.size <= maxBytes then
        ({ state with received := state.received + bytes.size }, bytes, none)
      else
        ({ state with overflowed := true },
         bytes.extract 0 (maxBytes - state.received), some maxBytes)

/-- Finish the body with its final bytes, its chunked trailer section, and the input beyond it. -/
private def PinnedBodyState.finishWith (state : PinnedBodyState) (bytes rest : ByteArray)
    (trailers : Array Http.Header := #[]) : PinnedBodyState × Http.BodyRead :=
  let state := { state with rest := rest, finished := true }
  let state := if trailers.isEmpty then state else { state with pendingTrailers := some trailers }
  (state, if bytes.isEmpty then .end else .piece bytes)

/-- Report a body that crossed its configured cap: expose the admitted prefix, if any, and report
the refusal on the next pull. -/
private def PinnedBodyState.overflowRead (state : PinnedBodyState) (piece : ByteArray)
    (maxBytes : Nat) : PinnedBodyState × Http.BodyRead :=
  let detail := bodyCapDetail maxBytes
  ({ state with failure := some detail, failureOutcome? := some (.failure .bodyTooLarge) },
   if piece.isEmpty then .error detail else .piece piece)

/-- A live request body on the accepted connection's owner lane. Its mutable state lives in one
unpublished `OwnerLaneCell`, touched only by the owner-lane steps that hold this cursor. -/
private structure PinnedBodyCursor where
  /-- The connection byte seam the body is read through. -/
  io : ConnectionIo
  /-- The clock the route applies to each connection read. -/
  clock : LeanIn.Runtime.Clock
  /-- The route's per-call controls for connection reads. -/
  readControls : LeanIn.Runtime.PinnedRecvControls
  /-- The wire bounds the decoder applies: the head-line and trailer-field caps. -/
  limits : Http.Wire.Limits
  /-- The decoded request-entity byte cap, or `none` for an unbounded body. -/
  maxBodyBytes : Option Nat
  /-- The body's mutable decoder, pending bytes, completion, caps and observations. -/
  cell : LeanIn.Runtime.OwnerLaneCell PinnedBodyState
  /-- The per-request lifecycle state when telemetry is active; `none` is inert. -/
  telemetry? : Option ServerLifecycleState := none

/-- The accepted pinned connection behind this cursor's byte seam. -/
private def PinnedBodyCursor.owner (cursor : PinnedBodyCursor) : LeanIn.Runtime.PinnedConn :=
  ConnectionIo.owner cursor.io

/-- A cursor at the start of a request body whose first input is the head's remainder. -/
private def PinnedBodyCursor.new (io : ConnectionIo)
    (clock : LeanIn.Runtime.Clock) (readControls : LeanIn.Runtime.PinnedRecvControls)
    (limits : Http.Wire.Limits)
    (maxBodyBytes : Option Nat) (state : Http.Wire.RequestBody.State) (pending : ByteArray)
    (telemetry? : Option ServerLifecycleState := none) :
    IO PinnedBodyCursor := do
  let cell ← LeanIn.Runtime.OwnerLaneCell.new
    ({ decoder := state, pending := pending, finished := false, failure := none,
       rest := ByteArray.empty, received := 0, overflowed := false,
       trailerLimited := false, pendingTrailers := none } : PinnedBodyState)
  pure { io := io, clock := clock, readControls := readControls, limits := limits
         maxBodyBytes := maxBodyBytes, cell := cell, telemetry? := telemetry? }

/-- Take the chunked trailer section once for a streaming request reader. -/
private def PinnedBodyCursor.takeTrailers (cursor : PinnedBodyCursor) :
    IO (Option (Array Http.Header)) := do
  let state ← cursor.cell.get
  match state.pendingTrailers with
  | some trailers =>
      cursor.cell.set { state with pendingTrailers := none }
      pure (some trailers)
  | none => pure none

/-- Read the route's body-cap overflow and trailer-field observations, and destroy the cursor's
unpublished owner-lane cell now that the body is drained and no cursor operation follows. The cell
is destroyed on its owner lane rather than left to a cross-thread finalizer. -/
private def PinnedBodyCursor.stateFlags (cursor : PinnedBodyCursor) :
    IO (Bool × Bool × Option Http.Telemetry.Outcome) := do
  let state ← cursor.cell.get
  cursor.cell.destroy
  pure (state.overflowed, state.trailerLimited, state.failureOutcome?)

/-- Destroy the cursor's unpublished owner-lane cell on its owner lane. Idempotent. -/
private def PinnedBodyCursor.destroy (cursor : PinnedBodyCursor) : IO Unit :=
  cursor.cell.destroy

/-- The bytes beyond the completed body, read from the cursor's cell. -/
private def PinnedBodyCursor.restBytes (cursor : PinnedBodyCursor) : IO ByteArray := do
  pure (← cursor.cell.get).rest

/-- What one decoder transition asks the cursor to do next. -/
private inductive PinnedBodyStep where
  /-- The pull is answered without reading the connection. -/
  | answer (read : Http.BodyRead)
  /-- The decoder needs more bytes, from the state it continued in. -/
  | needMore (state : Http.Wire.RequestBody.State)

/-- One pull's decoder transition over the bytes already available, recording the caps and the
terminal outcome in the cursor. This runs as one owner-lane `IO` action behind
`PinnedConn.liftIO`. `feed` supplies bytes delivered since the previous `needMore` in the same
step, avoiding a separate pending-byte update. -/
private def PinnedBodyCursor.stepAction (cursor : PinnedBodyCursor)
    (feed : Option ByteArray := none) : IO PinnedBodyStep := do
  let current ← cursor.cell.get
  let state := match feed with
    | some bytes => { current with pending := bytes }
    | none => current
  if state.finished then pure (.answer .end)
  else
    match state.failure with
    | some detail => pure (.answer (.error detail))
    | none =>
        let input := state.pending
        let cleared := { state with pending := ByteArray.empty }
        match Http.Wire.RequestBody.step cursor.limits cleared.decoder input with
        | .data bytes nextState =>
            let decoded := { cleared with decoder := nextState }
            let (admitted, piece, overflow?) :=
              decoded.admit cursor.maxBodyBytes bytes
            match overflow? with
            | some maxBytes =>
                let (failed, read) := admitted.overflowRead piece maxBytes
                cursor.cell.set failed
                pure (.answer read)
            | none =>
                cursor.cell.set admitted
                pure (.answer (.piece piece))
        | .completed bytes trailers rest =>
            let (admitted, piece, overflow?) :=
              cleared.admit cursor.maxBodyBytes bytes
            match overflow? with
            | some maxBytes =>
                let (failed, read) := admitted.overflowRead piece maxBytes
                cursor.cell.set failed
                pure (.answer read)
            | none =>
                let (done, read) := admitted.finishWith bytes rest trailers
                cursor.cell.set done
                pure (.answer read)
        | .error (.tooManyHeaderFields _) =>
            let detail :=
              "the request trailer section exceeds the configured field limit"
            cursor.cell.set { cleared with trailerLimited := true, failure := some detail, failureOutcome? := some (.failure .refused) }
            pure (.answer (.error detail))
        | .error error =>
            let detail := s!"request body framing refused: {reprStr error}"
            cursor.cell.set { cleared with failure := some detail, failureOutcome? := some (.failure .parse) }
            pure (.answer (.error detail))
        | .needMore nextState =>
            cursor.cell.set { cleared with decoder := nextState }
            pure (.needMore nextState)

/-- Complete the body at end of input from the decoder's continued state, through
`RequestBody.endOfInput`, recording the completion or failure in the cursor. -/
private def PinnedBodyCursor.endOfInputAction (cursor : PinnedBodyCursor)
    (nextState : Http.Wire.RequestBody.State) : IO Http.BodyRead := do
  let state ← cursor.cell.get
  match Http.Wire.RequestBody.endOfInput nextState with
  | .completed bytes trailers rest =>
      let (admitted, piece, overflow?) := state.admit cursor.maxBodyBytes bytes
      match overflow? with
      | some maxBytes =>
          let (done, read) := admitted.overflowRead piece maxBytes
          cursor.cell.set done
          pure read
      | none =>
          let (done, read) := admitted.finishWith bytes rest trailers
          cursor.cell.set done
          pure read
  | .error error =>
      let detail := s!"request body framing refused: {reprStr error}"
      cursor.cell.set { state with failure := some detail, failureOutcome? := some (.failure .parse) }
      pure (.error detail)
  | _ =>
      let detail := "the request body decoder did not complete at end of input"
      cursor.cell.set { state with failure := some detail, failureOutcome? := some (.failure .parse) }
      pure (.error detail)

/-- Report one terminal body-read failure in the cursor and return it to the handler. -/
private def PinnedBodyCursor.failAction (cursor : PinnedBodyCursor) (detail : String)
    (outcome : Http.Telemetry.Outcome := .failure .transport) :
    IO Http.BodyRead := do
  let state ← cursor.cell.get
  cursor.cell.set { state with failure := some detail, failureOutcome? := some outcome }
  pure (.error detail)

/-- The next observation from the live request body, on the accepted connection's owner lane. The
decoder's data and completion outcomes are returned to the handler; when the decoder needs more
bytes, this pull reads the connection directly with `PinnedConn.recvWithPinned` under the
cursor's route clock and per-call controls and continues. End of input is completed through
`RequestBody.endOfInput` only when the framing is complete, and a malformed or truncated body is a
typed error. -/
private partial def PinnedBodyCursor.receiveNext (cursor : PinnedBodyCursor)
    (nextState : Http.Wire.RequestBody.State) : LeanIn.Runtime.Pinned Http.BodyRead := do
  match ← connectionRecv cursor.io cursor.clock cursor.readControls with
  | .ok (some (some bytes)) =>
      match ← pinnedLiftIO cursor.owner (cursor.stepAction (some bytes)) with
      | .answer read => pure read
      | .needMore nextState' => cursor.receiveNext nextState'
  | .ok (some none) =>
      pinnedLiftIO cursor.owner (cursor.endOfInputAction nextState)
  | .ok none =>
      pinnedLiftIO cursor.owner
        (cursor.failAction "the request body read expired" (.failure .deadline))
  | .error (.transport .deadline) =>
      pinnedLiftIO cursor.owner
        (cursor.failAction "the request body read expired" (.failure .deadline))
  | .error (.transport .cancelled) =>
      pinnedLiftIO cursor.owner
        (cursor.failAction "the request body read was stopped" (.failure .cancelled))
  | .error (.transport .closed) =>
      pinnedLiftIO cursor.owner
        (cursor.failAction "the request body read found the connection closed")
  | .error (.transport (.io message)) =>
      pinnedLiftIO cursor.owner
        (cursor.failAction s!"the connection failed while reading the request body: {message}")
  | .error (.transport error) =>
      pinnedLiftIO cursor.owner
        (cursor.failAction s!"the connection failed while reading the request body: {netMessage error}")
  | .error (.tls failure) =>
      pinnedLiftIO cursor.owner
        (cursor.failAction s!"the server TLS session refused the request body read: {reprStr failure}")

/-- The next observation from the live request body: decode from the bytes already available
before reading the connection, and continue the receive loop only when the decoder needs more. -/
private partial def PinnedBodyCursor.next (cursor : PinnedBodyCursor) :
    LeanIn.Runtime.Pinned Http.BodyRead := do
  let read ←
    match ← pinnedLiftIO cursor.owner cursor.stepAction with
    | .answer read => pure read
    | .needMore nextState => cursor.receiveNext nextState
  match read, cursor.telemetry? with
  | .piece bytes, some state =>
      pinnedLiftIO cursor.owner (state.addRequestBytes bytes.size)
      pure read
  | _, _ => pure read

/-- The request body as a pinned route hands it to a handler: no live cursor for a bodyless
request, so its next observation is `.end` without touching the connection or any per-cursor
cell, and the live cursor for a request that carries a body. -/
private inductive RequestCursor where
  /-- A bodyless request; the bytes after its head are the next request's input. -/
  | empty (rest : ByteArray)
  /-- A request with a body decoded on the connection's owner lane. -/
  | live (cursor : PinnedBodyCursor)

/-- The next observation from a request body: a bodyless request has ended without IO, and a
bodyful request reports from its live cursor. -/
private def RequestCursor.next : RequestCursor → LeanIn.Runtime.Pinned Http.BodyRead
  | .empty _ => pure .end
  | .live cursor => cursor.next

/-- The next observation from a streaming response-plan request body: chunked trailer fields are
exposed once after the final body piece and before `end`. -/
private partial def PinnedBodyCursor.nextStreaming (cursor : PinnedBodyCursor) :
    LeanIn.Runtime.Pinned PinnedBodyRead := do
  match ← cursor.next with
  | .piece bytes => pure (.piece bytes)
  | .end =>
      match ← pinnedLiftIO cursor.owner cursor.takeTrailers with
      | some trailers => pure (.trailers trailers)
      | none => pure .end
  | .error detail => pure (.error detail)

/-- The next observation from a streaming response-plan request body: a bodyless request has ended
without IO, and a bodyful request reports pieces, its chunked trailer section, then `end`. -/
private def RequestCursor.nextStreaming : RequestCursor → LeanIn.Runtime.Pinned PinnedBodyRead
  | .empty _ => pure .end
  | .live cursor => cursor.nextStreaming

/-- Release a live request cursor's owner-lane cell without replacing an existing failure. A
normal completion destroys the cell while it reads the cursor's final flags; this cleanup covers a
request that ends early, falling back to a callback leaf when the owner route already stopped so
an unpublished cell is still destroyed on its owner lane. -/
private def RequestCursor.release (pc : LeanIn.Runtime.PinnedConn) (cursor : RequestCursor) :
    LeanIn.Runtime.Pinned Unit :=
  match cursor with
  | .empty _ => pure ()
  | .live liveCursor => do
      let lifted : Bool ←
        try
          LeanIn.Runtime.PinnedConn.liftIO liveCursor.destroy
          pure true
        catch _error => pure false
      if lifted then
        pure ()
      else
        try
          let _ ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc fun resume => do
            let outcome : Except IO.Error Unit ←
              try
                liveCursor.destroy
                pure (.ok ())
              catch error =>
                pure (.error error)
            resume (match outcome with
              | .ok value => .value value
              | .error error => .error error)
          pure ()
        catch _error => pure ()

/-- Pull the request body cursor to its completion after the response, so the bytes beyond the
body are the next request's rather than this one's. `none` means the body did not complete: its
framing failed or the peer truncated it, so the connection cannot be reused. -/
private partial def drainRequestBodyPinned (cursor : PinnedBodyCursor) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  match ← cursor.next with
  | .piece _ => drainRequestBodyPinned cursor
  | .end => pure (some (← pinnedLiftIO cursor.owner cursor.restBytes))
  | .error _ => pure none

/-- Pull the request body cursor to its completion while retaining every delivered piece,
returning the buffered body and the bytes beyond it, or `none` when the body failed, was
truncated, or crossed its cap. The cursor's own completion path is the one used, so the body cap
and trailer-field limit are observed identically. -/
private partial def bufferRequestBodyPinned (cursor : PinnedBodyCursor) (acc : ByteArray) :
    LeanIn.Runtime.Pinned (Option (ByteArray × ByteArray)) := do
  match ← cursor.next with
  | .piece piece => bufferRequestBodyPinned cursor (acc ++ piece)
  | .end => pure (some (acc, ← pinnedLiftIO cursor.owner cursor.restBytes))
  | .error _ => pure none

/-- Pull a request body to its completion and retain every delivered piece: a bodyless request
has an empty body and its bytes after the head are the next request's input, while a bodyful
request drains through its live cursor. -/
private def RequestCursor.buffer :
    RequestCursor → LeanIn.Runtime.Pinned (Option (ByteArray × ByteArray))
  | .empty rest => pure (some (ByteArray.empty, rest))
  | .live cursor => bufferRequestBodyPinned cursor ByteArray.empty

/-- The terminal telemetry outcome a body read failure recorded in a live cursor, or
`.failure .transport` when none was recorded; used when a buffered body cannot be delivered. -/
private def RequestCursor.failureOutcome (cursor : RequestCursor) : IO Http.Telemetry.Outcome :=
  match cursor with
  | .empty _ => pure (.failure .transport)
  | .live cursor => do
      let state ← cursor.cell.get
      if state.overflowed then
        pure (.failure .bodyTooLarge)
      else if state.trailerLimited then
        pure (.failure .refused)
      else pure (state.failureOutcome?.getD (.failure .transport))

/-- The telemetry failure outcome for a request/finish error raised on the pinned route. Inert
routes never call this. -/
private def serverErrorOutcome (error : IO.Error) : Http.Telemetry.Outcome :=
  match error with
  | .userError message =>
      if message.contains "malformed request head" ||
          message.contains "body framing refused" then
        .failure .parse
      else if message.contains "expired" || message.contains "deadline" then
        .failure .deadline
      else if message.contains "stopped" || message.contains "cancelled" then
        .failure .cancelled
      else if message.contains "response" || message.contains "handover head" then
        .failure .handler
      else if message.contains "closed" || message.contains "connection" ||
          message.contains "TLS" then
        .failure .transport
      else
        .failure .transport
  | _ => .failure .transport

/-- The telemetry failure outcome for an incomplete or refused head read. -/
private def serverHeadReadOutcome (error : IO.Error) : Http.Telemetry.Outcome :=
  match error with
  | .userError message =>
      if message.contains "peer closed before a complete request head" then
        .failure .parse
      else if message.contains "expired" || message.contains "deadline" then
        .failure .deadline
      else if message.contains "stopped" || message.contains "cancelled" then
        .failure .cancelled
      else if message.contains "connection is closed" then
        .failure .transport
      else
        .failure .parse
  | _ => .failure .transport

/-- Count response payload octets actually sent for this request; inert keeps this a no-op. -/
private def recordResponseBytes (telemetry? : Option ServerLifecycleState) (count : Nat) :
    LeanIn.Runtime.Pinned Unit :=
  match telemetry? with
  | none => pure ()
  | some state =>
      if count == 0 then pure ()
      else LeanIn.Runtime.Pinned.liftIO (state.addResponseBytes count)

/-- Emit this request's terminal telemetry outcome once; inert keeps this a no-op. -/
private def completeServerLifecycle? (telemetry? : Option ServerLifecycleState)
    (outcome : Http.Telemetry.Outcome) : LeanIn.Runtime.Pinned Unit :=
  match telemetry? with
  | none => pure ()
  | some state => LeanIn.Runtime.Pinned.liftIO (state.complete outcome)

/-- Run one head-refusal response write and complete its lifecycle, or leave the exact inert
write path untouched and complete nothing when telemetry is absent. -/
private def completeAfterRefusalWrite (telemetry? : Option ServerLifecycleState)
    (outcome : Http.Telemetry.Outcome)
    (write : LeanIn.Runtime.Pinned Unit) : LeanIn.Runtime.Pinned Unit :=
  match telemetry? with
  | none => write
  | some state => do
      try
        write
        LeanIn.Runtime.Pinned.liftIO (state.complete outcome)
      catch error =>
        LeanIn.Runtime.Pinned.liftIO (state.complete (serverErrorOutcome error))
        throw error

/-- Run a post-start head-phase action and, when telemetry is active, complete its lifecycle once
with `serverErrorOutcome error` before rethrowing any failure. The inert `none` path runs the
action unchanged with no wrapper. -/
private def completeLifecycleOnError {α : Type}
    (telemetry? : Option ServerLifecycleState)
    (action : LeanIn.Runtime.Pinned α) : LeanIn.Runtime.Pinned α :=
  match telemetry? with
  | none => action
  | some _ => do
      try
        action
      catch error => do
        completeServerLifecycle? telemetry? (serverErrorOutcome error)
        throw error

/-- Write a fixed-length response body on the pinned connection, checking every piece against the
declared count and the final count against it exactly. Every pull is the source's `IO` work, so it
runs on the route's blocking pool; only the count check and the sends are the owner's. -/
private partial def streamFixedPinned (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (reader : Http.BodyReader) (declared written : Nat)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned Unit := do
  match ← pinnedBlocking (ConnectionIo.owner io) pool reader.next with
  | .piece piece =>
      if written + piece.size > declared then
        throw (.userError
          s!"the response body exceeds its declared Content-Length {declared}: {written + piece.size} bytes were supplied")
      if !piece.isEmpty then do
        connectionSend io piece
        recordResponseBytes telemetry? piece.size
      streamFixedPinned io pool reader declared (written + piece.size) telemetry?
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
private partial def streamChunkedPinned (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (reader : Http.BodyReader)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned Unit := do
  match ← pinnedBlocking (ConnectionIo.owner io) pool reader.next with
  | .piece piece =>
      if !piece.isEmpty then do
        connectionSend io (chunkSizeLine piece.size)
        connectionSend io piece
        recordResponseBytes telemetry? piece.size
        connectionSend io chunkDataEnd
      streamChunkedPinned io pool reader telemetry?
  | .end => connectionSend io lastChunk
  | .error detail =>
      throw (.userError
        s!"the response body source failed before the terminal chunk: {detail}")

/-- Write a close-delimited response body on the pinned connection: the pieces as they arrive,
with the connection's close as the body's end. Every pull is the source's `IO` work, so it runs on
the route's blocking pool; only the sends are the owner's. -/
private partial def streamUntilClosePinned (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (reader : Http.BodyReader)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned Unit := do
  match ← pinnedBlocking (ConnectionIo.owner io) pool reader.next with
  | .piece piece =>
      if !piece.isEmpty then do
        connectionSend io piece
        recordResponseBytes telemetry? piece.size
      streamUntilClosePinned io pool reader telemetry?
  | .end => pure ()
  | .error detail =>
      throw (.userError s!"the response body source failed: {detail}")

/-- Write one response on the pinned connection. The status, framing, connection-field and length
policies are the buffered writer's; the difference is the transport: the head and pieces are the
connection's owner-lane sends, and a non-eager source's `openReader`/`next` work runs on the
route's blocking pool. An exact attested eager fixed response (`eagerBytes?` matching its declared
length) sends the encoded head and attested bytes in one `PinnedConn.sendAllOnDeliverRoute`
batch on the owner lane without opening a reader or touching the pool; a generic, mismatched,
chunked or close-delimited source writes the head first through `PinnedConn.sendOnDeliverRoute`
and then streams from the blocking pool. -/
private def writeResponsePinned (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (method : Http.Method)
    (reuseRequest? : Option RequestHeadScan) (response : Http.Server.Response)
    (telemetry? : Option ServerLifecycleState := none)
    (outcome? : Option Http.Telemetry.Outcome := none) :
    LeanIn.Runtime.Pinned Bool := do
  let pc := ConnectionIo.owner io
  if response.status.isInformational then
    throw (.userError
      s!"the response status {response.status.code} is informational; this route writes one final response")
  let responseScan := scanResponseHeaders response.headers
  if responseScan.hasTransferEncoding then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  let declared ←
    match responseScan.declaredLength with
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
  let persist :=
    match reuseRequest? with
    | none => false
    | some requestScan => reusableConnection requestScan response.version responseScan
  let keepAlive :=
    match framing with
    | .closeDelimited => false
    | _ => persist
  let mut headers := responseScan.headers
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
  if !keepAlive then do
    let closeHeader ←
      match makeHeaderValue "Connection" "close" with
      | .ok header => pure header
      | .error error => throw error
    headers := headers.push closeHeader
  let head ←
    match Http.H1.encodeResponseHead response.status headers response.version "" with
    | .error error =>
        throw (.userError s!"cannot encode the response head: {reprStr error}")
    | .ok head => pure head
  match framing with
  | .noBody => connectionSend io head
  | .fixed length =>
      match response.body with
      | none => connectionSend io head
      | some source =>
          match eagerFixedBytes? source with
          | some bytes => do
              if bytes.size == length then do
                connectionSendAll io #[head, bytes]
                recordResponseBytes telemetry? bytes.size
              else do
                connectionSend io head
                let reader ← pinnedBlocking pc pool source.openReader
                streamFixedPinned io pool reader length 0 telemetry?
          | none => do
              connectionSend io head
              let reader ← pinnedBlocking pc pool source.openReader
              streamFixedPinned io pool reader length 0 telemetry?
  | .chunked =>
      connectionSend io head
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← pinnedBlocking pc pool source.openReader
          streamChunkedPinned io pool reader telemetry?
  | .closeDelimited =>
      connectionSend io head
      match response.body with
      | none => pure ()
      | some source =>
          let reader ← pinnedBlocking pc pool source.openReader
          streamUntilClosePinned io pool reader telemetry?
  completeServerLifecycle? telemetry?
    (outcome?.getD (.response response.status))
  pure keepAlive

/-- Finish one ordinary response on the pinned connection: for a bodyless request use the cursor's
retained rest bytes without draining, for a live request drain the body so the bytes beyond it are
the next request's, suppress the handler's response when the body crossed its cap or its trailer
section crossed the field cap, and write the response with the route's reuse policy. Returns the
next request's already-read bytes when the connection stays in HTTP dispatch. -/
private def finishResponsePinned (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (_clock : LeanIn.Runtime.Clock)
    (_controls : LeanIn.Runtime.PinnedRecvControls)
    (head : Http.H1.RequestHead) (requestScan : RequestHeadScan) (_afterHead : ByteArray)
    (cursor : RequestCursor) (response : Http.Server.Response)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  let pc := ConnectionIo.owner io
  match cursor with
  | .empty rest => do
      let reusable ←
        writeResponsePinned io pool head.method (some requestScan) response telemetry?
      if reusable then pure (some rest) else pure none
  | .live cursor => do
      -- The body must complete before the response's connection field is decided: a response that
      -- leaves the connection reusable carries no close field, so a body that turns out incomplete
      -- has to be answered with a close instead.
      let rest? ← drainRequestBodyPinned cursor
      let (overflowed, trailerLimited, bodyFailure?) ← pinnedLiftIO pc cursor.stateFlags
      if overflowed then
        -- The body crossed its configured byte cap. The handler's response must not be written, and
        -- the connection ends here.
        completeServerLifecycle? telemetry? (.failure .bodyTooLarge)
        pure none
      else if trailerLimited then
        -- The chunked trailer section crossed the configured field cap. No trailer field is exposed,
        -- the handler's response is suppressed, and the connection ends here without a numeric
        -- status.
        completeServerLifecycle? telemetry? (.failure .refused)
        pure none
      else
        match rest? with
        | some rest => do
            let reusable ←
              writeResponsePinned io pool head.method (some requestScan) response telemetry?
            if reusable then pure (some rest) else pure none
        | none => do
            let _ ← writeResponsePinned io pool head.method none response telemetry?
              (bodyFailure?.getD (.failure .parse))
            pure none

/-! ## Streaming response plans

  A streaming response plan commits and flushes its head on the connection's owner lane, then runs
  its producer as a child of that owner lane. The producer submits each sink operation to a
  capacity-1 `StreamJob`; the owner-lane driver services the job, a retained `Submitted` read wait
  started over `PinnedConn.recvAsync`, a retained `Submitted` job wait started over
  `StreamJob.awaitOwner`, and producer completion in one `selectOwner` loop, canceling and draining
  the retained waits before return. The capacity-1 queue is the per-stream
  backpressure: at most one piece is in flight, and an idle or gated producer holds no blocking
  pool thread. Downstream peer close or reset closes the sink, cancels the producer and ends the
  connection without a terminal chunk; normal completion ends the declared framing and keeps the
  connection reusable when the request framing, method and response version allow it. -/

/-- Whether a field is forbidden in an HTTP/1.1 trailer section: connection-specific fields,
framing fields, and fields that describe the message target. -/
private def streamingTrailerForbidden (name : String) : Bool :=
  let lower := name.toLower
  lower == "connection" || lower == "keep-alive" || lower == "proxy-connection"
    || lower == "transfer-encoding" || lower == "upgrade" || lower == "te"
    || lower == "content-length" || lower == "trailer" || lower == "host"

/-- Validate the plan's response trailers before any response byte: every field must re-validate
at the point it leaves and must not be forbidden in a trailer section. -/
private def validateStreamingTrailers (trailers : Array Http.Header) :
    Except IO.Error Unit := do
  for trailer in trailers do
    match trailer.validate with
    | .error error =>
        throw (.userError
          s!"invalid response trailer field {trailer.name}: {reprStr error}")
    | .ok () => pure ()
    if streamingTrailerForbidden trailer.name then
      throw (.userError
        s!"the response trailer field {trailer.name} is not permitted in a trailer section")
  pure ()

/-- The raw one-character-per-octet carrier bytes of a validated field value, matching the H1
head encoder's carrier spelling rather than UTF-8-re-encoding obs-text. -/
private def carrierOctets (carrier : String) : ByteArray :=
  ByteArray.mk (carrier.toList.map fun c => UInt8.ofNat c.toNat).toArray

/-- Encode the terminal chunk together with the chunked trailer section: `0\r\n`, each trailer
field line, and the final empty line. -/
private def encodeChunkedTerminal (trailers : Array Http.Header) : ByteArray :=
  if trailers.isEmpty then lastChunk
  else Id.run do
    let mut pieces : Array ByteArray := #[String.toUTF8 "0\r\n"]
    for header in trailers do
      pieces := pieces.push (String.toUTF8 header.name)
      pieces := pieces.push (String.toUTF8 ": ")
      pieces := pieces.push (carrierOctets header.value)
      pieces := pieces.push (String.toUTF8 "\r\n")
    pieces := pieces.push (String.toUTF8 "\r\n")
    Http.Wire.concatBytes pieces

/-- One validated streaming response head and the framing the driver writes its body with. -/
private structure PreparedStreamingHead where
  /-- The body framing chosen from the declared length, method, status and version. -/
  framing : ResponseFraming
  /-- The declared `Content-Length`, when the head carries one. -/
  declared : Option Nat
  /-- Whether the connection remains reusable after a complete response. -/
  keepAlive : Bool
  /-- The encoded response head bytes to commit and flush before the producer runs. -/
  headBytes : ByteArray

/-- Validate one streaming response head and its plan trailers against the route's status,
field, length and framing policy, and encode the head. Informational statuses, handler
`Transfer-Encoding`, duplicate or invalid lengths, 204 or nonzero-205 lengths, non-chunked
trailers and forbidden trailer fields are all refused before any response byte is written. A
HEAD request, a bodyless status, and 205 never run the producer, and non-empty trailers on them
are refused here because they require chunked framing. -/
private def prepareStreamingHead (method : Http.Method)
    (reuseRequest? : Option RequestHeadScan)
    (head : Http.Server.StreamingResponseHead)
    (plan : PinnedResponsePlan) :
    Except IO.Error PreparedStreamingHead := do
  if head.status.isInformational then
    throw (.userError
      s!"the response status {head.status.code} is informational; this route writes one final response")
  let responseScan := scanResponseHeaders head.headers
  if responseScan.hasTransferEncoding then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  let declared ←
    match responseScan.declaredLength with
    | .ok value => pure value
    | .error error => throw error
  validateStreamingTrailers plan.trailers
  let (framing, framingHeader?) ← do
    if statusForbidsContent head.status then
      match declared with
      | some length =>
          if length == 0 then pure ()
          else
            throw (.userError
              s!"a 205 response must not declare Content-Length {length}; it carries no content")
      | none => pure ()
      pure (ResponseFraming.noBody, noContentFramingHeader declared)
    else do
      let headOnly := method == .head || head.status.isNoBody
      let forbidsContentLength := head.status.code == 204
      if forbidsContentLength && declared.isSome then
        throw (.userError
          s!"the response status {head.status.code} must not carry Content-Length")
      if headOnly then
        pure (ResponseFraming.noBody, none)
      else
        match declared with
        | some length => pure (ResponseFraming.fixed length, none)
        | none =>
            if head.version == Http.Version.http11 then
              pure (ResponseFraming.chunked, some ("Transfer-Encoding", "chunked"))
            else
              pure (ResponseFraming.closeDelimited, none)
  if !plan.trailers.isEmpty then
    match framing with
    | .chunked => pure ()
    | _ =>
        throw (.userError
          "the response plan declares trailers, which require chunked response framing")
  let persist :=
    match reuseRequest? with
    | none => false
    | some requestScan => reusableConnection requestScan head.version responseScan
  let keepAlive :=
    match framing with
    | .closeDelimited => false
    | _ => persist
  let mut headers := responseScan.headers
  match framingHeader? with
  | some (name, value) =>
      let header ←
        match makeHeaderValue name value with
        | .ok header => pure header
        | .error error => throw error
      headers := headers.push header
  | none => pure ()
  if !keepAlive then
    let closeHeader ←
      match makeHeaderValue "Connection" "close" with
      | .ok header => pure header
      | .error error => throw error
    headers := headers.push closeHeader
  let headBytes ←
    match Http.H1.encodeResponseHead head.status headers head.version "" with
    | .error error =>
        throw (.userError s!"cannot encode the response head: {reprStr error}")
    | .ok headBytes => pure headBytes
  pure { framing := framing, declared := declared, keepAlive := keepAlive
         headBytes := headBytes }

/-- What one submitted read wait reports to its owner-lane select arm: readable bytes, the peer's
close or reset, the intentional stop or owner close, or an open-connection failure. -/
private inductive StreamingReadArm where
  | readable (bytes : ByteArray)
  | peerClose
  | peerReset
  | stopped
  | closed
  | failed (error : IO.Error)

/-- The raw receive outcome one submitted read slot retains, with a synchronous step throw captured
on the outer `Except IO.Error` channel. -/
private abbrev StreamingReadOutcome :=
  Except IO.Error (Except LeanIn.Net.Error (Option ByteArray))

/-- One retained submitted read wait: its operation stays in flight across losing select arms and
its first-wins result stays in the slot until a winning read arm consumes it or teardown drains it. -/
private abbrev StreamingReadSlot := LeanIn.Runtime.Submitted StreamingReadOutcome

/-- What one submitted job-wait reports to its owner-lane select arm: the job's owner readiness or
the wait's own failure. -/
private inductive StreamingJobArm where
  | ready (ready : LeanIn.Runtime.StreamJob.OwnerReady)
  | failed (error : IO.Error)

/-- The job-wait outcome one submitted slot retains, with a synchronous step throw captured on the
outer `Except IO.Error` channel. -/
private abbrev StreamingJobOutcome := Except IO.Error LeanIn.Runtime.StreamJob.OwnerReady

/-- One retained submitted stream-job wait; its result stays in the slot across losing select arms
until a winning job arm consumes it or teardown drains it. -/
private abbrev StreamingJobSlot := LeanIn.Runtime.Submitted StreamingJobOutcome

/-- One retained next-request read wait owned by the streaming driver: a raw connection keeps its
submitted `recvAsync` slot, while a TLS connection keeps the spawned read child and the join cell
its result is delivered through. -/
private inductive StreamingReadHandle where
  | raw (slot : StreamingReadSlot)
  | tls (child : LeanIn.Runtime.PinnedTask Unit)
        (cell : LeanIn.Task.Join StreamingReadOutcome)

/-- Which arm of the streaming owner-lane select became ready. -/
private inductive StreamingDriverSelection where
  | read (arm : StreamingReadArm)
  | job (arm : StreamingJobArm)
  | producer (result : Except IO.Error Unit)

/-- The byte seam behind one streaming response driver. The raw arm delegates every operation to
the connection's existing `PinnedConn` calls (`send`, `sendAll`, `state`, and a submitted
`recvAsync` read slot cancelled and drained on teardown); the TLS arm writes plaintext through
`ConnectionIo.send`/`sendAll`, reads plaintext through a spawned pinned child calling
`ConnectionIo.recv` whose result is selected from a join cell, and cancels and joins that child on
teardown. Both arms keep keep-alive next-request reads, peer close, stop and deadline through the
same driver. -/
private structure StreamingConnection where
  /-- The connection byte seam used by finite plans and request-body reads. -/
  io : ConnectionIo
  /-- The accepted connection whose owner lane runs the driver. -/
  pc : LeanIn.Runtime.PinnedConn
  /-- Send one buffer on the owner lane. -/
  sendBuffer : ByteArray → LeanIn.Runtime.Pinned Unit
  /-- Send several buffers as one write on the owner lane. -/
  sendChunks : Array ByteArray → LeanIn.Runtime.Pinned Unit
  /-- Start one next-request read wait of at most `size` bytes. -/
  startReadWait : Nat → LeanIn.Runtime.Pinned StreamingReadHandle
  /-- Whether a failed write should be classified as downstream-closed rather than a typed
  failure: on raw connections the connection state alone, on TLS also a peer close already
  observed by the pending read child. -/
  downstreamClosed : LeanIn.Runtime.Pinned Bool
  /-- The per-connection slot teardown saves a genuine typed TLS failure into when it consumes
  the pump's recorded failure before cancelling a pending read child, so the wrapper still reports
  it once even after the child's cancellation failure is cleared. Absent for raw connections. -/
  teardownFailureRef : Option (IO.Ref (Option ServerTlsFailure)) := none

/-- The runtime state one streaming response driver keeps for its sink and producer. -/
private structure StreamingDriverRuntime where
  /-- The capacity-1 producer-to-owner job queue. -/
  job : LeanIn.Runtime.StreamJob ResponseSinkOp
  /-- Whether the response sink is closed, by end, downstream closure or route stop. -/
  closed : IO.Ref Bool
  /-- The single pending `waitClosed` completion, resolved when the sink closes. -/
  pendingWait : IO.Ref (Option (LeanIn.Task.Slot Http.Server.ResponseSinkStatus))
  /-- The strict owner wake registration attached to this response. -/
  registration : LeanIn.Runtime.WakeRegistration
  /-- The completion cell the producer child resolves on every return or failure. -/
  doneJoin : LeanIn.Task.Join (Except IO.Error Unit)
  /-- The spawned producer child handle, stored once it is spawned. -/
  childRef : IO.Ref (Option (LeanIn.Runtime.PinnedTask Unit))
  /-- The owner-lane-bound connection captured once for this response, whose bound context supplies
  the owner capability teardown cancels and drains submitted waits through after the route stops. -/
  ownerPc : LeanIn.Runtime.PinnedConn
  /-- The retained next-request read wait, cleared when the read arm wins or teardown drains it. -/
  readSlotRef : IO.Ref (Option StreamingReadHandle)
  /-- The retained submitted stream-job wait, cleared when the job arm wins or teardown drains it. -/
  jobSlotRef : IO.Ref (Option StreamingJobSlot)
  /-- The per-request lifecycle state when telemetry is active; `none` is inert. -/
  telemetry? : Option ServerLifecycleState := none

/-- Close the sink in owner-lane state and resolve any pending `waitClosed` completion with
`.closed`. Idempotent: a later close finds no pending waiter and leaves the closed observation. -/
private def markSinkClosedIO (rt : StreamingDriverRuntime) : IO Unit := do
  rt.closed.set true
  match ← rt.pendingWait.get with
  | some completion =>
      rt.pendingWait.set none
      let _ ← LeanIn.Task.Slot.complete completion .closed
      pure ()
  | none => pure ()

/-- Complete one sink operation's completion cell with its status. -/
private def completeSinkOp (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
    (status : Http.Server.ResponseSinkStatus) : LeanIn.Runtime.Pinned Unit :=
  LeanIn.Runtime.Pinned.liftIO do
    let _ ← LeanIn.Task.Slot.complete completion status
    pure ()

/-- Release the capacity-1 job permit once the owner has finished one taken operation. -/
private def settleSinkJob (job : LeanIn.Runtime.StreamJob ResponseSinkOp) :
    LeanIn.Runtime.Pinned Unit :=
  LeanIn.Runtime.Pinned.liftIO do
    let _ ← LeanIn.Runtime.StreamJob.settle job 1
    pure ()

/-- What a streaming send attempt observed: the bytes were accepted, the downstream connection is
already closed or reset, or the transport failed while the connection was still open. -/
private inductive StreamSendResult where
  | sent
  | downstreamClosed
  | failed (error : IO.Error)

/-- Run one owner-lane send and classify a failure by the connection's closed/peer-close/reset
state, so a peer that closed while a piece raced the send closes the sink rather than surfacing a
spurious write error, while an open-connection transport failure keeps its typed error. -/
private def streamingSend (conn : StreamingConnection)
    (send : LeanIn.Runtime.Pinned Unit) :
    LeanIn.Runtime.Pinned StreamSendResult := do
  try
    send
    pure .sent
  catch error =>
    if ← conn.downstreamClosed then
      pure .downstreamClosed
    else
      pure (.failed error)

/-- One owner-lane sink-driver step: keep driving the response with this written byte count, or
end the connection because downstream closed during a send. -/
private inductive SinkStep where
  | continue (written : Nat)
  | endConnection

/-- Perform one sink operation on the owner lane: `ready` and `status` report the sink state,
`write` writes one piece under the framing, `end` writes the terminal framing and trailers, and
`waitClosed` records its completion for the next closure event. -/
private def performSinkOp (conn : StreamingConnection) (rt : StreamingDriverRuntime)
    (prepared : PreparedStreamingHead) (trailers : Array Http.Header)
    (written : Nat) (op : ResponseSinkOp) :
    LeanIn.Runtime.Pinned SinkStep := do
  match op with
  | .ready completion =>
      let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
      completeSinkOp completion (if closed then .closed else .ok)
      settleSinkJob rt.job
      pure (.continue written)
  | .status completion =>
      let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
      completeSinkOp completion (if closed then .closed else .ok)
      settleSinkJob rt.job
      pure (.continue written)
  | .waitClosed completion =>
      let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
      if closed then
        completeSinkOp completion .closed
        settleSinkJob rt.job
        pure (.continue written)
      else
        LeanIn.Runtime.Pinned.liftIO do
          match ← rt.pendingWait.get with
          | some old =>
              let _ ← LeanIn.Task.Slot.complete old .closed
              pure ()
          | none => pure ()
          rt.pendingWait.set (some completion)
        settleSinkJob rt.job
        pure (.continue written)
  | .write completion bytes =>
      let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
      if closed then
        completeSinkOp completion .closed
        settleSinkJob rt.job
        pure (.continue written)
      else if bytes.isEmpty then
        completeSinkOp completion .ok
        settleSinkJob rt.job
        pure (.continue written)
      else
        match prepared.framing with
        | .fixed length =>
            if written + bytes.size > length then
              LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
              completeSinkOp completion .closed
              settleSinkJob rt.job
              throw (.userError
                s!"the response body exceeds its declared Content-Length {length}: {written + bytes.size} bytes were supplied")
            else
              let result ← streamingSend conn
                (conn.sendBuffer bytes)
              match result with
              | .sent =>
                  recordResponseBytes rt.telemetry? bytes.size
                  completeSinkOp completion .ok
                  settleSinkJob rt.job
                  pure (.continue (written + bytes.size))
              | .downstreamClosed =>
                  LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                  completeSinkOp completion .closed
                  settleSinkJob rt.job
                  pure .endConnection
              | .failed error =>
                  LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                  completeSinkOp completion .closed
                  settleSinkJob rt.job
                  throw error
        | .chunked =>
            let result ← streamingSend conn
              (conn.sendChunks
                #[chunkSizeLine bytes.size, bytes, chunkDataEnd])
            match result with
            | .sent =>
                recordResponseBytes rt.telemetry? bytes.size
                completeSinkOp completion .ok
                settleSinkJob rt.job
                pure (.continue (written + bytes.size))
            | .downstreamClosed =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .closed
                settleSinkJob rt.job
                pure .endConnection
            | .failed error =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .closed
                settleSinkJob rt.job
                throw error
        | .closeDelimited =>
            let result ← streamingSend conn
              (conn.sendBuffer bytes)
            match result with
            | .sent =>
                recordResponseBytes rt.telemetry? bytes.size
                completeSinkOp completion .ok
                settleSinkJob rt.job
                pure (.continue (written + bytes.size))
            | .downstreamClosed =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .closed
                settleSinkJob rt.job
                pure .endConnection
            | .failed error =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .closed
                settleSinkJob rt.job
                throw error
        | .noBody =>
            -- A bodyless response never runs its producer; refusing here guards that policy.
            LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
            completeSinkOp completion .closed
            settleSinkJob rt.job
            throw (.userError
              "the response body has no body framing; the producer must not write body bytes")
  | .end completion =>
      let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
      if closed then
        completeSinkOp completion .closed
        settleSinkJob rt.job
        pure (.continue written)
      else
        match prepared.framing with
        | .fixed length =>
            if written != length then
              LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
              completeSinkOp completion .closed
              settleSinkJob rt.job
              throw (.userError
                s!"the response body ended after {written} of {length} declared bytes")
            else
              LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
              completeSinkOp completion .ok
              settleSinkJob rt.job
              pure (.continue written)
        | .chunked =>
            let result ← streamingSend conn
              (conn.sendBuffer (encodeChunkedTerminal trailers))
            match result with
            | .sent =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .ok
                settleSinkJob rt.job
                pure (.continue written)
            | .downstreamClosed =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .closed
                settleSinkJob rt.job
                pure .endConnection
            | .failed error =>
                LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
                completeSinkOp completion .closed
                settleSinkJob rt.job
                throw error
        | _ =>
            LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
            completeSinkOp completion .ok
            settleSinkJob rt.job
            pure (.continue written)

/-- End a response whose producer returned normally without calling `end`, writing the declared
terminal framing and trailers and marking the sink closed. A fixed length that under-supplied its
declared count is refused with the existing writer's exact error before any terminal byte. -/
private def autoEndStreamingResponse (conn : StreamingConnection)
    (rt : StreamingDriverRuntime) (prepared : PreparedStreamingHead)
    (trailers : Array Http.Header) (written : Nat) :
    LeanIn.Runtime.Pinned SinkStep := do
  let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
  if closed then pure (.continue written)
  else
    match prepared.framing with
    | .fixed length =>
        if written != length then
          LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
          throw (.userError
            s!"the response body ended after {written} of {length} declared bytes")
        else
          LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
          pure (.continue written)
    | .chunked =>
        let result ← streamingSend conn
          (conn.sendBuffer (encodeChunkedTerminal trailers))
        match result with
        | .sent =>
            LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
            pure (.continue written)
        | .downstreamClosed =>
            LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
            pure .endConnection
        | .failed error =>
            LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
            throw error
    | _ =>
        LeanIn.Runtime.Pinned.liftIO (markSinkClosedIO rt)
        pure (.continue written)

/-- Whether a transport error message names a peer reset. -/
private def streamingIsResetMessage (message : String) : Bool :=
  (message.splitOn "ECONNRESET").length > 1 ||
  (message.splitOn "connection reset").length > 1 ||
  (message.splitOn "Connection reset").length > 1

/-- One submitted read operation: start `PinnedConn.recvAsync`, capturing a synchronous throw of
its step on the outer `Except IO.Error` channel so the select arm maps it to a failure instead of an
uncontained carrier throw. -/
private def streamingReadOp (pc : LeanIn.Runtime.PinnedConn) (size : Nat) :
    LeanIn.Task.Async StreamingReadOutcome :=
  ⟨fun k ctx => do
    let delivered ← IO.mkRef false
    let deliver (outcome : StreamingReadOutcome) (ctx' : LeanIn.Task.Ctx) : IO Unit := do
      delivered.set true
      k outcome ctx'
    try
      (LeanIn.Runtime.PinnedConn.recvAsync pc (UInt64.ofNat size)).step
        (fun outcome ctx' => deliver (.ok outcome) ctx') ctx
    catch error =>
      if ← delivered.get then throw error else deliver (.error error) ctx⟩

/-- Map one submitted receive outcome to the streaming read arm observed on the owner lane. -/
private def streamingReadArmOf (outcome : StreamingReadOutcome) : StreamingReadArm :=
  match outcome with
  | .error error => .failed error
  | .ok result =>
      match result with
      | .ok (some bytes) => .readable bytes
      | .ok none => .peerClose
      | .error .cancelled => .stopped
      | .error .closed => .closed
      | .error (.io message) =>
          if streamingIsResetMessage message then .peerReset
          else .failed (.userError message)
      | .error error => .failed (.userError (netMessage error))

/-- Submit one retained owner-lane read wait and return its slot. The read runs once and its
first-wins result stays in the slot across losing select arms. -/
private def startStreamingRead (pc : LeanIn.Runtime.PinnedConn) (size : Nat) :
    LeanIn.Runtime.Pinned StreamingReadSlot := do
  match ← LeanIn.Runtime.Pinned.awaitTask
      (LeanIn.Runtime.Submitted.start (streamingReadOp pc size)) with
  | .ok slot => pure slot
  | .error refusal =>
      throw (.userError
        s!"the streaming response read wait could not be started: {reprStr refusal}")

/-- One submitted job-wait operation: await the job's owner readiness, capturing a synchronous
step throw on the outer `Except IO.Error` channel so the select arm maps it to a failure. -/
private def streamingJobOp (job : LeanIn.Runtime.StreamJob ResponseSinkOp) :
    LeanIn.Task.Async StreamingJobOutcome :=
  ⟨fun k ctx => do
    let delivered ← IO.mkRef false
    let deliver (outcome : StreamingJobOutcome) (ctx' : LeanIn.Task.Ctx) : IO Unit := do
      delivered.set true
      k outcome ctx'
    try
      (LeanIn.Runtime.StreamJob.awaitOwner job).step
        (fun ready ctx' => deliver (.ok ready) ctx') ctx
    catch error =>
      if ← delivered.get then throw error else deliver (.error error) ctx⟩

/-- Submit one retained owner-lane stream-job wait and return its slot. -/
private def startStreamingJobWait (pc : LeanIn.Runtime.PinnedConn)
    (job : LeanIn.Runtime.StreamJob ResponseSinkOp) :
    LeanIn.Runtime.Pinned StreamingJobSlot := do
  match ← LeanIn.Runtime.Pinned.awaitTask
      (LeanIn.Runtime.Submitted.start (streamingJobOp job)) with
  | .ok slot => pure slot
  | .error refusal =>
      throw (.userError
        s!"the streaming response job wait could not be started: {reprStr refusal}")

/-- Cancel and drain one retained submitted wait on the connection's owner lane through the public
leaf registration, so teardown still settles the slot after the owner route stops admitting work.
The bound owner-lane context supplies the owner-stop capability and owner-wake table
`Submitted.cancelAndDrain` validates against; the fresh cancel token names this one firing. -/
private def cancelAndDrainSubmitted {α : Type} (ownerPc : LeanIn.Runtime.PinnedConn)
    (slot : LeanIn.Runtime.Submitted α) (value : α) :
    LeanIn.Runtime.Pinned Unit := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) ownerPc fun resume => do
    let token ← LeanIn.Task.Cancel.new
    let ctx := (LeanIn.Runtime.PinnedConn.route ownerPc).opCtx token (ownerPush ownerPc)
    let delivered ← IO.mkRef false
    let finish (outcome : LeanIn.Runtime.PinnedConn.LeafResult Unit) : IO Unit := do
      delivered.set true
      resume outcome
    try
      (LeanIn.Runtime.Submitted.cancelAndDrain slot value).step
        (fun outcome _ctx' => do
          match outcome with
          | .ok () => finish (.value ())
          | .error refusal =>
              finish (.error (.userError
                s!"the streaming response wait could not be cancelled and drained: {reprStr refusal}")))
        ctx
    catch error =>
      if ← delivered.get then throw error else resume (.error error)
  match result with
  | .value () => pure ()
  | .error error => throw error
  | .abort error => throw error

/-- Map one TLS byte-seam receive outcome to the raw receive outcome shape the streaming read arm
maps from: plaintext data is a readable chunk, clean end is peer close, `expired` is the raw
per-read deadline error, stopped/closed transport outcomes keep their existing stopped/closed
messages, and a typed TLS or transport failure keeps its message for the seam's one-time report. -/
private def streamingTlsReadOutcome (read : ConnectionRead) : StreamingReadOutcome :=
  match read with
  | .data bytes => .ok (.ok (some bytes))
  | .endOfStream => .ok (.ok none)
  | .expired => .ok (.error .deadline)
  | .failed (.transport .cancelled) => .ok (.error .cancelled)
  | .failed (.transport .closed) => .ok (.error .closed)
  | .failed (.transport (.io message)) => .ok (.error (.io message))
  | .failed (.transport error) => .ok (.error error)
  | .failed (.tls failure) =>
      .error (.userError s!"server TLS read failed: {reprStr failure}")

/-- Whether a TLS receive outcome already observed the peer's end of stream, close or reset, so a
racing failed write is classified as downstream closure rather than a spurious transport error. -/
private def streamingTlsReadObservedPeerClose (outcome : StreamingReadOutcome) : Bool :=
  match outcome with
  | .ok (.ok none) => true
  | .ok (.error .closed) => true
  | .ok (.error (.io message)) => streamingIsResetMessage message
  | _ => false

/-- The spawned TLS next-request read child: receive plaintext through `ConnectionIo.recv` under
the route's read controls, bound the raw ciphertext read to the requested size, record an observed
peer close for write classification, and resolve the driver's join cell with the outcome. -/
private def streamingTlsReadChild (io : ConnectionIo) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (peerClosed : IO.Ref Bool)
    (pc : LeanIn.Runtime.PinnedConn) (size : Nat)
    (cell : LeanIn.Task.Join StreamingReadOutcome) : LeanIn.Runtime.Pinned Unit := do
  let outcome : StreamingReadOutcome ←
    try
      let readControls : LeanIn.Runtime.PinnedRecvControls :=
        { controls with size := UInt64.ofNat size }
      pure (streamingTlsReadOutcome (← ConnectionIo.recv io clock readControls))
    catch error => pure (.error error)
  if streamingTlsReadObservedPeerClose outcome then
    -- Mark the observed peer close before publishing the read result; the marker is best-effort
    -- once the owner route has stopped draining (the child is being torn down anyway).
    LeanIn.Runtime.Pinned.handle
      (LeanIn.Runtime.Pinned.liftIO (peerClosed.set true))
      (fun _ => pure ())
  LeanIn.Runtime.Pinned.liftIO
    (LeanIn.Task.Join.resolveFirst cell (ownerPush pc) outcome)

/-- Cancel the spawned TLS read child on its owner and join it before returning. A cancellation or
closed-route settlement of the child is the teardown outcome; the exception is swallowed so the
driver's remaining owner-lane cleanup runs. -/
private def cancelJoinStreamingReadChild (child : LeanIn.Runtime.PinnedTask Unit) :
    LeanIn.Runtime.Pinned Unit :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned Unit from do
      LeanIn.Runtime.Pinned.cancel child LeanIn.Runtime.Pinned.cancelledError
      let _ ← LeanIn.Runtime.Pinned.await child
      pure ())
    (fun _ => pure ())

/-- The raw connection arm of the streaming byte seam: every operation keeps the exact existing
`PinnedConn` call (`send`, `sendAll`, `state`, and a submitted `recvAsync` read slot). -/
private def streamingConnectionRaw (pc : LeanIn.Runtime.PinnedConn) : StreamingConnection :=
  { io := ConnectionIo.raw pc
    pc := pc
    sendBuffer := fun data => LeanIn.Runtime.PinnedConn.send pc data
    sendChunks := fun chunks => LeanIn.Runtime.PinnedConn.sendAll pc chunks
    startReadWait := fun size => do
      let slot ← startStreamingRead pc size
      pure (.raw slot)
    downstreamClosed := do
      let state ← LeanIn.Runtime.PinnedConn.state pc
      pure (state.closed || state.peerClosed || state.peerReset)
    teardownFailureRef := none }

/-- The TLS arm of the streaming byte seam: plaintext writes through `ConnectionIo.send`/
`sendAll`, next-request reads through a spawned pinned child whose result is selected from a join
cell, and write-failure classification also honoring a peer close the read child already observed. -/
private def streamingConnectionTls (io : ConnectionIo) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (teardownFailureRef : Option (IO.Ref (Option ServerTlsFailure)) := none) :
    LeanIn.Runtime.Pinned StreamingConnection := do
  let pc := ConnectionIo.owner io
  let peerClosed ← LeanIn.Runtime.Pinned.liftIO (IO.mkRef false)
  pure
    { io := io
      pc := pc
      sendBuffer := fun data => connectionSend io data
      sendChunks := fun chunks => connectionSendAll io chunks
      startReadWait := fun size => do
        let cell ← LeanIn.Runtime.Pinned.liftIO
          (LeanIn.Task.Join.new : IO (LeanIn.Task.Join StreamingReadOutcome))
        let child ← LeanIn.Runtime.Pinned.spawn
          (streamingTlsReadChild io clock controls peerClosed pc size cell)
        pure (.tls child cell)
      downstreamClosed := do
        if ← LeanIn.Runtime.Pinned.liftIO peerClosed.get then
          pure true
        else
          let state ← LeanIn.Runtime.PinnedConn.state pc
          pure (state.closed || state.peerClosed || state.peerReset)
      teardownFailureRef := teardownFailureRef }

/-- The select arm for one retained next-request read: a raw read uses its submitted slot, a TLS
read uses the spawned child's join cell. -/
private def streamingReadArmFor (handle : StreamingReadHandle) :
    LeanIn.Runtime.SelectArm StreamingDriverSelection :=
  match handle with
  | .raw slot =>
      LeanIn.Runtime.SelectArm.submitted slot
        (fun outcome => StreamingDriverSelection.read (streamingReadArmOf outcome))
  | .tls _ cell =>
      LeanIn.Runtime.SelectArm.cell cell
        (fun outcome => StreamingDriverSelection.read (streamingReadArmOf outcome))

/-- Whether the retained next-request input still needs a read: an empty input or a partial head
needs more, while a parseable complete head — or any complete malformed or over-limit head the
request loop will refuse — must not consume further reads that a following request's body or
keep-alive exchange needs. -/
private def streamingNeedsMoreInput (requestLimits : RequestLimits) (retained : ByteArray) :
    Bool :=
  if retained.size >= requestLimits.maxHeadBytes then false
  else
    match Http.H1.parseRequestHead requestLimits.wire retained with
    | .error .headIncomplete => true
    | _ => false

/-- Retain readable bytes while the response is open, bounded by the route's `maxHeadBytes`: each
new read is sized to fit the remaining bound, and no read is started once the retained input
already carries a complete next request head or fills the bound. -/
private def nextStreamingReadSize (requestLimits : RequestLimits) (retained : ByteArray) :
    Option Nat :=
  if !streamingNeedsMoreInput requestLimits retained then none
  else
    let remaining := requestLimits.maxHeadBytes - retained.size
    some (if remaining < 65536 then remaining else 65536)

/-- The streaming response owner-lane driver: retain submitted job and read waits as select arms,
select on them and producer completion, perform each job operation on the owner lane, retain
readable bytes, and end the connection on peer close or reset. On the raw seam the read wait is a
submitted `recvAsync` slot; on the TLS seam it is a spawned `ConnectionIo.recv` child selected
from its join cell. Producer completion ends the response with the plan's trailers when the
producer left it open; a reusable connection then waits for the pending read's next-request bytes
or closure before returning them to the HTTP request loop. -/
private partial def streamingDriverLoop (conn : StreamingConnection)
    (rt : StreamingDriverRuntime) (prepared : PreparedStreamingHead)
    (trailers : Array Http.Header) (retained : ByteArray)
    (requestLimits : RequestLimits) (written : Nat) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  let pc := conn.pc
  let readSlot? ← LeanIn.Runtime.Pinned.liftIO rt.readSlotRef.get
  let pendingRead ←
    match readSlot? with
    | some handle => pure (some handle)
    | none =>
        match nextStreamingReadSize requestLimits retained with
        | some size =>
            let handle ← conn.startReadWait size
            LeanIn.Runtime.Pinned.liftIO (rt.readSlotRef.set (some handle))
            pure (some handle)
        | none => pure none
  let jobSlot? ← LeanIn.Runtime.Pinned.liftIO rt.jobSlotRef.get
  let pendingJob ←
    match jobSlot? with
    | some slot => pure (some slot)
    | none =>
        let closed ← LeanIn.Runtime.Pinned.liftIO rt.closed.get
        if closed then pure none
        else
          let slot ← startStreamingJobWait pc rt.job
          LeanIn.Runtime.Pinned.liftIO (rt.jobSlotRef.set (some slot))
          pure (some slot)
  let readArm? : Option (LeanIn.Runtime.SelectArm StreamingDriverSelection) :=
    match pendingRead with
    | some handle => some (streamingReadArmFor handle)
    | none => none
  let jobArm? : Option (LeanIn.Runtime.SelectArm StreamingDriverSelection) :=
    match pendingJob with
    | some slot =>
        some (LeanIn.Runtime.SelectArm.submitted slot fun outcome =>
          StreamingDriverSelection.job
            (match outcome with
              | .ok ready => .ready ready
              | .error error => .failed error))
    | none => none
  let arms : List (LeanIn.Runtime.SelectArm StreamingDriverSelection) :=
    (match readArm? with | some arm => [arm] | none => []) ++
    (match jobArm? with | some arm => [arm] | none => []) ++
    [LeanIn.Runtime.SelectArm.cell rt.doneJoin StreamingDriverSelection.producer]
  match arms with
  | [] => pure none
  | primary :: rest =>
      match ← LeanIn.Runtime.Pinned.awaitTask
          (LeanIn.Runtime.selectOwner primary rest) with
      | .error refusal =>
          throw (.userError
            s!"the streaming response select was refused: {reprStr refusal}")
      | .ok selection =>
          match selection with
          | .read arm =>
              match pendingRead with
              | none =>
                  throw (.userError
                    "the streaming response read arm won without a pending read wait")
              | some _handle =>
                  pinnedLiftIO pc (rt.readSlotRef.set none)
                  match arm with
                  | .readable bytes =>
                      streamingDriverLoop conn rt prepared trailers (retained ++ bytes)
                        requestLimits written
                  | .peerClose => pure none
                  | .peerReset => pure none
                  | .stopped => throw (.userError LeanIn.Runtime.pinnedClosedMessage)
                  | .closed => throw (.userError LeanIn.Runtime.pinnedClosedMessage)
                  | .failed error => throw error
          | .job arm =>
              match pendingJob with
              | none =>
                  throw (.userError
                    "the streaming response owner wait arm won without a pending job wait")
              | some _slot =>
                  pinnedLiftIO pc (rt.jobSlotRef.set none)
                  match arm with
                  | .failed error => throw error
                  | .ready ready =>
                      match ready with
                      | .work =>
                          let batch ← LeanIn.Runtime.Pinned.liftIO
                            (LeanIn.Runtime.StreamJob.takeBatch rt.job 1)
                          match batch with
                          | .batch items =>
                              match items with
                              | [] =>
                                  streamingDriverLoop conn rt prepared trailers retained
                                    requestLimits written
                              | op :: extra =>
                                  let step ← performSinkOp conn rt prepared trailers written op
                                  if !extra.isEmpty then
                                    LeanIn.Runtime.Pinned.liftIO do
                                      let _ ← LeanIn.Runtime.StreamJob.settle rt.job extra.length
                                      pure ()
                                  match step with
                                  | .continue written' =>
                                      streamingDriverLoop conn rt prepared trailers retained
                                        requestLimits written'
                                  | .endConnection => pure none
                          | .empty =>
                              streamingDriverLoop conn rt prepared trailers retained
                                requestLimits written
                          | .closed => pure none
                      | .sealed => pure none
                      | .closed => pure none
                      | .busy =>
                          throw (.userError
                            "the streaming response owner wait found an existing waiter")
          | .producer result =>
              match result with
              | .error error => throw error
              | .ok () =>
                  match ← autoEndStreamingResponse conn rt prepared trailers written with
                  | .endConnection => pure none
                  | .continue _ =>
                      if !prepared.keepAlive then pure none
                      else
                        match pendingRead with
                        | none => pure (some retained)
                        | some handle =>
                            match ← LeanIn.Runtime.Pinned.awaitTask
                                (LeanIn.Runtime.selectOwner
                                  (streamingReadArmFor handle) []) with
                            | .error refusal =>
                                throw (.userError
                                  s!"the streaming response read could not be resumed: {reprStr refusal}")
                            | .ok (.read arm) =>
                                pinnedLiftIO pc (rt.readSlotRef.set none)
                                match arm with
                                | .readable bytes => pure (some (retained ++ bytes))
                                | .peerClose => pure none
                                | .peerReset => pure none
                                | .stopped => throw (.userError LeanIn.Runtime.pinnedClosedMessage)
                                | .closed => throw (.userError LeanIn.Runtime.pinnedClosedMessage)
                                | .failed error => throw error
                            | .ok _ =>
                                throw (.userError
                                  "the streaming response read select returned an unexpected arm")

/-- The producer child: run the plan's producer under one error capture, resolve the driver's
producer-completion cell once, and return. The driver performs all connection I/O; the producer
only submits sink operations and awaits their completion. -/
private def streamingProducerChild (pc : LeanIn.Runtime.PinnedConn)
    (plan : PinnedResponsePlan) (sink : ResponseSink)
    (doneJoin : LeanIn.Task.Join (Except IO.Error Unit)) :
    LeanIn.Runtime.Pinned Unit := do
  let result : Except IO.Error Unit ←
    try
      plan.produce sink
      pure (.ok ())
    catch error =>
      pure (.error error)
  LeanIn.Runtime.Pinned.liftIO
    (LeanIn.Task.Join.resolveFirst doneJoin (ownerPush pc) result)

/-- The streaming response teardown finalizer, registered through `Pinned.finally`: close the
sink and resolve any waiting `waitClosed`, cancel and drain the retained read wait (the raw arm's
submitted slot, or the TLS arm's spawned child cancelled and joined), cancel the job queue and
drain the retained submitted job wait, cancel the producer child if it is not finished, cancel the
job queue idempotently, and close the owner wake registration. Its synchronous owner-lane
bookkeeping runs through `PinnedConn.awaitLeaf` because `Pinned.liftIO` and
`PinnedConn.liftIO` refuse once `env.routeLive` is false, while `awaitLeaf` is the public owner-lane
`IO` escape; raw submitted waits cancel and drain through the same leaf registration against the
bound owner-lane connection, because `Pinned.awaitTask` refuses a stopped route. The finalizer's
first step runs inline on the registered owner lane during stop drain under upstream #315. -/
private def teardownStreamingDriver (conn : StreamingConnection)
    (rt : StreamingDriverRuntime) : LeanIn.Runtime.Pinned Unit := do
  let pc := conn.pc
  pinnedCallback pc (markSinkClosedIO rt)
  let saveTeardownFailure (failure? : Option ServerTlsFailure) :
      LeanIn.Runtime.Pinned Unit := do
    match conn.teardownFailureRef, failure? with
    | some failureRef, some failure =>
        pinnedCallback pc do
          match ← failureRef.get with
          | some _ => pure ()
          | none => failureRef.set (some failure)
    | _, _ => pure ()
  match ← pinnedCallback pc rt.readSlotRef.get with
  | some handle =>
      pinnedCallback pc (rt.readSlotRef.set none)
      match handle with
      | .raw slot =>
          cancelAndDrainSubmitted rt.ownerPc slot (.ok (.error .cancelled))
      | .tls child cell =>
          let cellResolved? ← pinnedCallback pc (LeanIn.Task.Join.value? cell)
          match cellResolved? with
          | some _ =>
              -- The read child already delivered an outcome (data, peer close or a genuine
              -- failure); cancel/join it without consuming the pump's recorded failure.
              cancelJoinStreamingReadChild child
          | none =>
              -- The read child is still pending and only cancellation can end it. Consume any
              -- failure already recorded before cancellation as genuine, then discard the
              -- cancellation-shaped `.transport .closed`/`.transport .cancelled` failure that
              -- cancelling the pending receive may record, while preserving any other genuine
              -- failure recorded while the child settles.
              let before? ← LeanIn.Runtime.Pinned.handle
                (ConnectionIo.takeFailure? conn.io) (fun _ => pure none)
              saveTeardownFailure before?
              cancelJoinStreamingReadChild child
              let after? ← LeanIn.Runtime.Pinned.handle
                (ConnectionIo.takeFailure? conn.io) (fun _ => pure none)
              match after? with
              | some (.transport .closed) => pure ()
              | some (.transport .cancelled) => pure ()
              | some failure => saveTeardownFailure (some failure)
              | none => pure ()
  | none => pure ()
  match ← pinnedCallback pc rt.jobSlotRef.get with
  | some slot =>
      pinnedCallback pc (rt.jobSlotRef.set none)
      pinnedCallback pc (LeanIn.Runtime.StreamJob.cancel rt.job)
      cancelAndDrainSubmitted rt.ownerPc slot (.ok .closed)
  | none => pure ()
  let done? ← pinnedCallback pc rt.doneJoin.value?
  if done?.isNone then
    match ← pinnedCallback pc rt.childRef.get with
    | some child =>
        LeanIn.Runtime.Pinned.handle
          (LeanIn.Runtime.Pinned.cancel child
            (.userError "the streaming response route closed before the producer finished"))
          (fun _ => pure ())
    | none => pure ()
  pinnedCallback pc (LeanIn.Runtime.StreamJob.cancel rt.job)
  pinnedCallback pc (LeanIn.Runtime.WakeRegistration.close rt.registration)

/-- Finish one streaming response plan: drain the request body first so the connection policy and
byte-cap/trailer-cap suppression match the existing writer, validate and commit the head, then run
the producer under the owner-lane driver. Head-only responses commit the head alone and never run
the producer. -/
private def finishStreamingPinned (conn : StreamingConnection)
    (requestLimits : RequestLimits) (head : Http.H1.RequestHead)
    (requestScan : RequestHeadScan) (cursor : RequestCursor)
    (streamHead : Http.Server.StreamingResponseHead) (plan : PinnedResponsePlan)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned (Option ByteArray) := do
  let pc := conn.pc
  let (rest?, overflowed, trailerLimited) ←
    match cursor with
    | .empty rest => pure (some rest, false, false)
    | .live bodyCursor =>
        let rest? ← drainRequestBodyPinned bodyCursor
        let (overflowed, trailerLimited, _failure?) ← pinnedLiftIO pc bodyCursor.stateFlags
        pure (rest?, overflowed, trailerLimited)
  if overflowed then
    completeServerLifecycle? telemetry? (.failure .bodyTooLarge)
    pure none
  else if trailerLimited then
    completeServerLifecycle? telemetry? (.failure .refused)
    pure none
  else
    let reuseRequest? := if rest?.isSome then some requestScan else none
    let prepared ←
      match prepareStreamingHead head.method reuseRequest? streamHead plan with
      | .ok prepared => pure prepared
      | .error error => throw error
    -- Commit and flush the head on the owner lane before the producer can run.
    conn.sendBuffer prepared.headBytes
    let headOnly := head.method == .head || streamHead.status.isNoBody
      || statusForbidsContent streamHead.status
    if headOnly then
      completeServerLifecycle? telemetry? (.response streamHead.status)
      if prepared.keepAlive then pure rest? else pure none
    else do
      -- Bind the fired owner-lane context once while the route is live, so teardown can cancel
      -- and drain submitted waits through the public leaf registration after the route stops.
      let ownerPc ←
        match ← (LeanIn.Runtime.PinnedConn.route pc).run fun boundPc =>
            (⟨fun k ctx => k (.ok boundPc) ctx⟩ :
              LeanIn.Task.EAsync IO.Error LeanIn.Runtime.PinnedConn) with
        | .ok boundPc => pure boundPc
        | .error error => throw error
      let registration ←
        match ← LeanIn.Runtime.PinnedConn.attachWake pc with
        | .attached registration => pure registration
        | .refused reason =>
            throw (.userError
              s!"the streaming response could not attach the connection wake route: {reprStr reason}")
      let doneJoin ← LeanIn.Runtime.Pinned.liftIO
        (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except IO.Error Unit)))
      let job ← LeanIn.Runtime.Pinned.liftIO (LeanIn.Runtime.StreamJob.new 1)
      let attachError? ← LeanIn.Runtime.Pinned.liftIO do
        try
          LeanIn.Runtime.StreamJob.attachOwner job
            (LeanIn.Runtime.WakeRegistration.target registration)
          pure (none : Option IO.Error)
        catch error => pure (some error)
      match attachError? with
      | some error =>
          LeanIn.Runtime.Pinned.liftIO
            (LeanIn.Runtime.WakeRegistration.close registration)
          throw error
      | none =>
          let closed ← LeanIn.Runtime.Pinned.liftIO (IO.mkRef false)
          let pendingWait ← LeanIn.Runtime.Pinned.liftIO
            (IO.mkRef (none : Option (LeanIn.Task.Slot Http.Server.ResponseSinkStatus)))
          let childRef ← LeanIn.Runtime.Pinned.liftIO
            (IO.mkRef (none : Option (LeanIn.Runtime.PinnedTask Unit)))
          let readSlotRef ← LeanIn.Runtime.Pinned.liftIO
            (IO.mkRef (none : Option StreamingReadHandle))
          let jobSlotRef ← LeanIn.Runtime.Pinned.liftIO
            (IO.mkRef (none : Option StreamingJobSlot))
          let sink := ResponseSink.ofImpl
            { job := job, closed := closed, pendingWait := pendingWait }
          let rt : StreamingDriverRuntime :=
            { job := job, closed := closed, pendingWait := pendingWait
              registration := registration, doneJoin := doneJoin, childRef := childRef
              ownerPc := ownerPc, readSlotRef := readSlotRef, jobSlotRef := jobSlotRef
              telemetry? := telemetry? }
          let retained := rest?.getD ByteArray.empty
          let driver : LeanIn.Runtime.Pinned (Option ByteArray) := do
            let child ← LeanIn.Runtime.Pinned.spawn
              (streamingProducerChild pc plan sink doneJoin)
            LeanIn.Runtime.Pinned.liftIO (childRef.set (some child))
            streamingDriverLoop conn rt prepared plan.trailers retained requestLimits 0
          let result? ← LeanIn.Runtime.Pinned.finally driver (teardownStreamingDriver conn rt)
          completeServerLifecycle? telemetry? (.response streamHead.status)
          pure result?

/-- Finish one response plan: a finite plan delegates to the existing response writer unchanged
over the connection's byte seam, while a streaming plan commits the head and drives its producer
through the owner-lane sink over the raw or TLS arm of the streaming byte seam. -/
private def finishPlanPinned (io : ConnectionIo) (tlsStreaming : Bool)
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (requestLimits : RequestLimits)
    (head : Http.H1.RequestHead) (requestScan : RequestHeadScan) (afterHead : ByteArray)
    (cursor : RequestCursor) (plan : ResponsePlan)
    (telemetry? : Option ServerLifecycleState := none)
    (teardownFailureRef : Option (IO.Ref (Option ServerTlsFailure)) := none) :
    LeanIn.Runtime.Pinned (Option ByteArray) :=
  match plan with
  | .finite response =>
      finishResponsePinned io pool clock controls head requestScan afterHead
        cursor response telemetry?
  | .streaming streamHead streamPlan => do
      let conn ←
        if tlsStreaming then
          streamingConnectionTls io clock controls teardownFailureRef
        else
          pure (streamingConnectionRaw (ConnectionIo.owner io))
      finishStreamingPinned conn requestLimits head requestScan cursor streamHead streamPlan
        telemetry?

/-- Write a handover's response head through the connection's byte seam, and nothing else. A raw
connection keeps the existing `PinnedConn.send` call; a TLS connection writes the committed head
through its session. -/
private def writeHandoverHeadIo (io : ConnectionIo) (response : Http.Server.Response) :
    LeanIn.Runtime.Pinned Unit := do
  match Http.H1.encodeResponseHead response.status response.headers response.version "" with
  | .error error =>
      throw (.userError s!"cannot encode the handover head: {reprStr error}")
  | .ok head => ConnectionIo.sendHandoverHead io head

/-- Run one valid handover on the pinned connection's byte seam: validate the request's framing
and the handler's response head, write only the handler's head, and run the pinned continuation
over the same connection. A refused handover is delivered to `onRefusal` as its typed value before
any response byte; the connection then closes without a response and the route keeps serving. The
continuation receives the bytes read past the request head, never a drained HTTP body. -/
private def handOverPinned {cap : Nat} (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (onRefusal : HandoverRefusal → IO Unit)
    (framing : Http.Wire.RequestFraming)
    (afterHead : ByteArray) (handover : PinnedHandover (UpgradeChannel cap))
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned Unit := do
  match handoverRefusal? framing handover.response with
  | some refusal => do
      completeServerLifecycle? telemetry? (.failure .refused)
      pinnedBlocking (ConnectionIo.owner io) pool (onRefusal refusal)
  | none => do
      writeHandoverHeadIo io handover.response
      completeServerLifecycle? telemetry? (.response { code := 101 })
      handover.continuation afterHead (UpgradeChannel.ofIo io clock controls)

/-- Finish one result of a pinned upgrade handler: an ordinary response follows the ordinary
response policy, while a handover writes its head and runs its pinned continuation. A connection a
handover took over parses no further HTTP request. -/
private def finishUpgradePinned {cap : Nat} (io : ConnectionIo)
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (onRefusal : HandoverRefusal → IO Unit)
    (head : Http.H1.RequestHead) (requestScan : RequestHeadScan)
    (afterHead : ByteArray) (cursor : RequestCursor)
    (result : PinnedHandlerResult (UpgradeChannel cap))
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned (Option ByteArray) :=
  match result with
  | .response response =>
      finishResponsePinned io pool clock controls head requestScan afterHead
        cursor response telemetry?
  | .handover handover =>
      match requestScan.framing with
      | .error error => do
          completeServerLifecycle? telemetry? (.failure .parse)
          throw (.userError s!"request body framing refused: {reprStr error}")
      | .ok framing => do
          handOverPinned io pool clock controls onRefusal framing afterHead handover telemetry?
          pure none

/-- How a connection body treats the request head and its failures. An ordinary pinned route
throws a malformed-head error and lets per-connection failures fail the route; a streaming-sink
route answers a malformed head with the fixed 400, and the group sink route contains head-phase
and handler/finish failures to the connection and reports them to its optional callback. -/
private structure SinkHeadPolicy where
  /-- Answer a malformed request head with the fixed bounded 400 refusal instead of throwing. -/
  answerMalformed : Bool := false
  /-- Contain per-connection failures (head read and refusal writes, then handler and finish) to
  this connection. -/
  containFailures : Bool := false
  /-- Report each contained per-connection failure once on the owner lane. A callback throw is not
  caught and fails the connection body, matching the single sink route's callback precedence. -/
  onContainedFailure : Option (IO.Error → IO Unit) := none
  /-- The route's `Expect: 100-continue` policy: `none` leaves the route's behavior unchanged,
  `some true` sends the automatic `100 Continue` interim before dispatch, and `some false`
  refuses an expecting bodyful request with the final `417` before dispatch. The decision is made
  after admission's `400`, `501`, `431` and `413` refusals, and only for a bodyful request whose
  `Expect` field lists the `100-continue` token; a bodyless request, an unknown token, or no
  `Expect` is unchanged. -/
  autoContinue? : Option Bool := none

/-- One connection's parsed head ready for dispatch, or a head phase that finished the connection. -/
private inductive HeadPhaseOutcome where
  /-- The head phase ended the connection: a clean end, a limit or framing refusal, or an
  answered malformed head. -/
  | done
  /-- A parsed head, its framing scan, the bytes after it, the live or empty body cursor, and
  the per-request telemetry lifecycle state when telemetry is active. -/
  | dispatch (head : Http.H1.RequestHead) (requestScan : RequestHeadScan)
      (afterHead : ByteArray) (cursor : RequestCursor)
      (lifecycle? : Option ServerLifecycleState := none)

/-- Run one connection's head phase: read one request head, write any head-based refusal, and
build the body cursor. A malformed head is answered with the fixed 400 under the policy's
`answerMalformed` and otherwise thrown with its exact text. -/
private def handleConnectionHeadPinned
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (io : ConnectionIo) (pending : ByteArray) (policy : SinkHeadPolicy)
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned HeadPhaseOutcome := do
  let pc := ConnectionIo.owner io
  let headRead : Except IO.Error HeadRead ←
    match telemetry? with
    | none => pure (.ok (← readHeadPinned io clock controls requestLimits pending))
    | some runtime =>
        try
          pure (.ok (← readHeadPinned io clock controls requestLimits pending))
        catch error =>
          let state ← pinnedLiftIO pc
            (runtime.startRequest fun id =>
              { requestId := id, parseRefusal := true })
          pinnedLiftIO pc (state.complete (serverHeadReadOutcome error))
          pure (.error error)
  match headRead with
  | .error error => throw error
  | .ok headRead =>
    match headRead with
    | .endOfConnection => pure .done
    | .limit => do
        let lifecycle? ←
          match telemetry? with
          | none => pure none
          | some runtime =>
              some <$> pinnedLiftIO pc
                (runtime.startRequest fun id =>
                  { requestId := id, parseRefusal := true })
        completeAfterRefusalWrite lifecycle? (.response { code := 431 }) do
          let _ ← writeResponsePinned io pool .get none headLimitRefusal
          pure ()
        pure .done
    | .malformed error =>
        let lifecycle? ←
          match telemetry? with
          | none => pure none
          | some runtime =>
              some <$> pinnedLiftIO pc
                (runtime.startRequest fun id =>
                  { requestId := id, parseRefusal := true })
        if policy.answerMalformed then do
          completeAfterRefusalWrite lifecycle? (.response { code := 400 }) do
            let _ ← writeResponsePinned io pool .get none malformedHeadRefusal
            pure ()
          pure .done
        else do
          completeServerLifecycle? lifecycle? (.failure .parse)
          throw (.userError s!"malformed request head: {reprStr error}")
    | .ok head afterHead => do
        let lifecycle? ←
          match telemetry? with
          | none => pure none
          | some runtime =>
              some <$> pinnedLiftIO pc
                (runtime.startRequest fun id =>
                  { requestId := id
                    parseRefusal := false
                    method := some head.method
                    routeTemplate := runtime.config.routeTemplate head
                    headers := serverStartHeaders head })
        completeLifecycleOnError lifecycle? do
          let requestScan := requestHeadScan head
          match requestScan.refusal? with
          | some status => do
              completeAfterRefusalWrite lifecycle? (.response status) do
                let _ ← writeResponsePinned io pool head.method none
                  (refusalResponse head status)
                pure ()
              pure .done
          | none => do
              if requestScan.fixedBodyOverLimit requestLimits then do
                -- A declared fixed length beyond the body cap is refused with 413 and a close
                -- before the body is read and before the handler runs.
                completeAfterRefusalWrite lifecycle? (.response { code := 413 }) do
                  let _ ← writeResponsePinned io pool head.method none
                    (refusalResponse head { code := 413 })
                  pure ()
                pure .done
              else do
                let expecting : Bool := !requestScan.bodyless && expectsContinueHead head
                if expecting && (policy.autoContinue? == some false) then do
                  -- A refusing policy answers the expecting bodyful request with the final 417
                  -- before any body read, cursor allocation, or handler dispatch.
                  completeAfterRefusalWrite lifecycle? (.response { code := 417 }) do
                    let _ ← writeResponsePinned io pool head.method none
                      (refusalResponse head { code := 417 })
                    pure ()
                  pure .done
                else do
                  if expecting && (policy.autoContinue? == some true) then
                    connectionSend io HttpServerLeanin.H1.continueBytes
                  let cursor ←
                    if requestScan.bodyless then
                      pure (RequestCursor.empty afterHead)
                    else do
                      let decoder ←
                        match requestScan.decoder? with
                        | .ok state => pure state
                        | .error error =>
                            completeServerLifecycle? lifecycle? (.failure .parse)
                            throw (.userError s!"request body framing refused: {reprStr error}")
                      let live ← pinnedLiftIO pc
                        (PinnedBodyCursor.new io clock controls requestLimits.wire
                          requestLimits.maxBodyBytes decoder afterHead lifecycle?)
                      pure (RequestCursor.live live)
                  pure (.dispatch head requestScan afterHead cursor lifecycle?)

/-- Serve one accepted connection on a pinned route: read one request head, hand the route's
`handle` a request cursor on the connection's owner lane, and let `finish` write the result. A
bodyless request has the `.empty afterHead` cursor, whose next observation is `.end` with no
cursor allocation or owner-lane bookkeeping; a request with a body has the live cursor. `finish`
returns the next request's already-read bytes when the connection stays in HTTP dispatch, and
`none` when this connection is finished. The request body's framing is validated before the
handler runs, so a contradictory request never reaches it. A handler that raises writes no
response byte and ends the connection, which is the handler-error behavior of
`serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, and
`serveH1CarrierGroupPinnedDispatch`'s inline selection. -/
private partial def handleConnectionPinned {Result : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (handle : Http.H1.RequestHead → RequestCursor → LeanIn.Runtime.Pinned Result)
    (finish : Http.H1.RequestHead → RequestHeadScan → ByteArray → RequestCursor → Result →
      Option ServerLifecycleState → LeanIn.Runtime.Pinned (Option ByteArray))
    (requestLimits : RequestLimits)
    (io : ConnectionIo) (pending : ByteArray)
    (policy : SinkHeadPolicy := {})
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned Unit := do
  let pc := ConnectionIo.owner io
  let phase ←
    if policy.containFailures then
      try
        handleConnectionHeadPinned pool clock controls requestLimits io pending policy telemetry?
      catch error => do
        match policy.onContainedFailure with
        | some notify => do
            let _ ← pinnedCallback pc (notify error)
            pure ()
        | none => pure ()
        pure .done
    else
      handleConnectionHeadPinned pool clock controls requestLimits io pending policy telemetry?
  match phase with
  | .done => pure ()
  | .dispatch head requestScan afterHead cursor lifecycle? => do
      let dispatch : LeanIn.Runtime.Pinned (Option ByteArray) := do
        let request : LeanIn.Runtime.Pinned (Option ByteArray) := do
          let result ←
            try
              handle head cursor
            catch error => do
              cursor.release pc
              completeServerLifecycle? lifecycle? (.failure .handler)
              throw error
          try
            finish head requestScan afterHead cursor result lifecycle?
          catch error => do
            cursor.release pc
            completeServerLifecycle? lifecycle? (serverErrorOutcome error)
            throw error
        match lifecycle? with
        | some state =>
            match state.local? with
            | some localCtx => LeanIn.Runtime.Pinned.withLocal localCtx request
            | none => request
        | none => request
      let finished ←
        if policy.containFailures then
          try
            dispatch
          catch error => do
            match policy.onContainedFailure with
            | some notify => do
                let _ ← pinnedCallback pc (notify error)
                pure ()
            | none => pure ()
            pure none
        else
          dispatch
      match finished with
      | some rest =>
          handleConnectionPinned pool clock controls handle finish requestLimits io rest policy
            telemetry?
      | none => pure ()

/-- Run a pinned route on LeanIn's group-carrier entrypoint with the route's per-call read
controls: create the route's hooks and blocking pool, resolve the clock and receive controls once
from those hooks, start the group, and shut the pool down once the group returns. LeanIn stops
accepting after the first handler error and reports it as a typed error in the inner
`Except`; it makes no promise whether bodies already accepted finish or are cancelled before the
group result returns. Each pinned connection closes on its own owner when its body or handover
returns, with no foreign close or cancel. The route then waits for the pool: `shutdownAndWait`
waits for every worker, unbounded if a job never returns. A failing group start also shuts the
pool down before the failure leaves the route. -/
private def servePinnedWithControls {cap : Nat} (executor : LeanIn.Runtime.Executor cap) (p : Nat)
    (address : Std.Net.SocketAddress) (count? : Option Nat) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (readControls : ReadControls)
    (body : LeanIn.Runtime.BlockingPool → LeanIn.Runtime.Clock →
      LeanIn.Runtime.PinnedRecvControls → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  let (clock, recvControls) := resolveReadControls hooks readControls
  try
    let result ← LeanIn.Runtime.serveGroupCarriers executor hooks p address
      count? forceHandoff announce (body pool clock recvControls)
    pool.shutdownAndWait
    pure result
  catch error => do
    pool.shutdownAndWait
    throw error

/-- Run a pinned route on LeanIn's group-carrier entrypoint with the default read controls: the
route's own live clock, no per-call read deadline and no stop arm. -/
def serveGroupCarriersPinned {cap : Nat} (executor : LeanIn.Runtime.Executor cap) (p : Nat)
    (address : Std.Net.SocketAddress) (count? : Option Nat) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (body : LeanIn.Runtime.BlockingPool → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  servePinnedWithControls executor p address count? forceHandoff announce {}
    (fun pool _clock _controls pc => body pool pc)

/-- Deprecated alias of `serveGroupCarriersPinned`. -/
@[deprecated "use HttpServerLeanin.serveGroupCarriersPinned" (since := "2026-12-20")]
def servePinned {cap : Nat} (executor : LeanIn.Runtime.Executor cap) (p : Nat)
    (address : Std.Net.SocketAddress) (count? : Option Nat) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (body : LeanIn.Runtime.BlockingPool → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveGroupCarriersPinned executor p address count? forceHandoff announce body

/-- Serve ordinary HTTP responses on LeanIn's pinned group-carrier route. The group binds
`address` on `p` carriers of `executor`, and every accepted connection is a `PinnedConn` body
whose request reads, handler execution and response writes stay on the loop that accepted it. The
package starts no loop, executor, or listener: the group does. `handlerContext` is the caller's
own value for the handler; the route does not take or pass `ServerContext`, so the caller-loop
pool is not exposed while the pinned Context work is blocked. `count?` bounds the group's accepts
and `forceHandoff` selects its single-acceptor fallback, both LeanIn startup controls; `announce`
reports the bound address and the listener route that bound it. The handler is a
`PinnedStreamingHandler Context` invoked once per parsed request, whose body pulls are the accepted
connection's owner-lane operations and whose optional response body source the route streams.
`readControls` supplies the route clock, stop arm and per-read deadline for the route's request
head and body reads; its default uses the route's own live clock, no per-call deadline and no stop
arm. -/
def serveH1CarrierGroupPinnedStreaming {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : PinnedStreamingHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  servePinnedWithControls executor p address count? forceHandoff announce readControls
    (fun pool clock recvControls pc =>
      handleConnectionPinned pool clock recvControls
        (fun head cursor => handler handlerContext { head := head, body := { next := cursor.next } })
        (fun head requestScan afterHead cursor response lifecycle? =>
          finishResponsePinned (ConnectionIo.raw pc) pool clock recvControls head requestScan
            afterHead cursor response lifecycle?)
        requestLimits
        (ConnectionIo.raw pc) ByteArray.empty {} runtime?)

/-- Map one byte-seam failure to the typed `ServerTlsFailure` reported through a TLS route's
`onTlsFailure` callback. -/
private def tlsConnectionFailure (failure : ConnectionFailure) : ServerTlsFailure :=
  match failure with
  | .tls failure => failure
  | .transport error => .transport error

/-- Serve one H1 connection loop over an already-handshaken TLS byte seam on the accepted
connection's owner lane: run the H1 connection loop, send the write-half shutdown on normal
completion, and return the typed failure the seam recorded, if any. A non-TLS error (handler or
route failure) propagates. -/
private def runTlsH1Selected {Result : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (recvControls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (handle : Http.H1.RequestHead → RequestCursor → LeanIn.Runtime.Pinned Result)
    (finish : Http.H1.RequestHead → RequestHeadScan → ByteArray → RequestCursor → Result →
      Option ServerLifecycleState → LeanIn.Runtime.Pinned (Option ByteArray))
    (io : ConnectionIo) (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned (Option ServerTlsFailure) := do
  try
    let _ ← handleConnectionPinned pool clock recvControls handle finish
      requestLimits io ByteArray.empty {} telemetry?
    match ← ConnectionIo.shutdown io with
    | .ok () => ConnectionIo.takeFailure? io
    | .error failure =>
        let recorded? ← ConnectionIo.takeFailure? io
        pure (some (recorded?.getD (tlsConnectionFailure failure)))
  catch error =>
    let recorded? ← ConnectionIo.takeFailure? io
    match recorded? with
    | some failure => pure (some failure)
    | none => throw error

/-- Serve H1 over an already-handshaken TLS byte seam on the accepted connection's owner lane:
run the H1 connection loop, send the write-half shutdown on normal completion, and return the
typed failure the seam recorded, if any. A non-TLS error (handler or route failure) propagates. -/
private def serveTlsH1Selected {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (recvControls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (handlerContext : Context) (handler : PinnedStreamingHandler Context)
    (io : ConnectionIo) (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned (Option ServerTlsFailure) :=
  runTlsH1Selected pool clock recvControls requestLimits
    (fun head cursor =>
      handler handlerContext
        { head := head, body := { next := cursor.next } })
    (fun head requestScan afterHead cursor response lifecycle? =>
      finishResponsePinned io pool clock recvControls head requestScan afterHead cursor response
        lifecycle?)
    io telemetry?

/-- Serve one accepted TLS connection's H1-or-upgrade exchange on the accepted connection's owner
lane: create the per-connection `Tls.Server.Session` through the byte seam, run the handshake under
the context's deadline and the route's controls, map the selected ALPN protocol to H1, run the
route's already-handshaken `run` body, free the session on every path, and report one typed failure
through `onTlsFailure` when the connection had one. A failure is contained to this connection: the
pinned body returns normally, so the route keeps accepting and sibling connections continue. -/
private def serveTlsH1ConnectionWith
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (recvControls : LeanIn.Runtime.PinnedRecvControls)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (pc : LeanIn.Runtime.PinnedConn)
    (run : ConnectionIo → LeanIn.Runtime.Pinned (Option ServerTlsFailure)) :
    LeanIn.Runtime.Pinned Unit := do
  match ← ConnectionIo.acceptTls tlsContext pc clock recvControls with
  | .error failure =>
      pinnedBlocking pc pool (onTlsFailure failure)
  | .ok io =>
      let outcome : Except IO.Error (Option ServerTlsFailure) ←
        try
          match ← ConnectionIo.handshake io clock recvControls
              (ServerTlsContext.handshakeDeadline? tlsContext) with
          | .error failure => pure (.ok (some failure))
          | .ok () =>
              let selected ← ConnectionIo.selectedAlpn io
              let protocolOk :=
                match selected with
                | some "http/1.1" => true
                | none => ServerTlsContext.alpnPolicy tlsContext == .allowNone
                | some _ => false
              if !protocolOk then
                pure (.ok (some (.unsupportedAlpn selected)))
              else
                pure (.ok (← run io))
        catch error =>
          pure (.error error)
      ConnectionIo.free io
      match outcome with
      | .ok none => pure ()
      | .ok (some failure) => pinnedBlocking pc pool (onTlsFailure failure)
      | .error error => throw error

/-- Serve one accepted TLS connection's H1 exchange on the accepted connection's owner lane: create
the per-connection `Tls.Server.Session` through the byte seam, run the handshake under the
context's deadline and the route's controls, map the selected ALPN protocol to H1, serve the H1
request/response/streaming loop, send the write-half shutdown on normal completion, free the
session on every path, and report one typed failure through `onTlsFailure` when the connection had
one. -/
private def serveTlsH1Connection {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (recvControls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handlerContext : Context) (handler : PinnedStreamingHandler Context)
    (pc : LeanIn.Runtime.PinnedConn) (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned Unit :=
  serveTlsH1ConnectionWith pool clock recvControls tlsContext onTlsFailure pc
    (fun io => serveTlsH1Selected pool clock recvControls requestLimits handlerContext handler io
      telemetry?)

namespace TlsInternal

/-- Internal: serve the H1 upgrade connection loop over an already-handshaken TLS byte seam on the
accepted connection's owner lane: dispatches the upgrade handler, writes a committed 101 head
through the seam, runs the continuation over a TLS-backed `UpgradeChannel`, sends the write-half
shutdown on normal completion, and returns the typed failure the seam recorded, if any. -/
def serveTlsH1UpgradeSelected {cap : Nat} {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (recvControls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (handlerContext : Context)
    (handler : PinnedStreamingUpgradeHandler Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (io : ConnectionIo) (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned (Option ServerTlsFailure) :=
  runTlsH1Selected pool clock recvControls requestLimits
    (fun head cursor =>
      handler handlerContext
        { head := head, body := { next := cursor.next } })
    (fun head requestScan afterHead cursor result lifecycle? =>
      finishUpgradePinned io pool clock recvControls onRefusal head requestScan afterHead cursor
        result lifecycle?)
    io telemetry?

end TlsInternal

/-- Serve one accepted TLS connection's H1-or-upgrade exchange on the accepted connection's owner
lane: run the handshake and ALPN check, serve the upgrade-capable H1 loop, and report the typed
failure once through `onTlsFailure`. -/
private def serveTlsH1UpgradeConnection {cap : Nat} {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (recvControls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handlerContext : Context)
    (handler : PinnedStreamingUpgradeHandler Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (pc : LeanIn.Runtime.PinnedConn) (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned Unit :=
  serveTlsH1ConnectionWith pool clock recvControls tlsContext onTlsFailure pc
    (fun io => TlsInternal.serveTlsH1UpgradeSelected pool clock recvControls requestLimits
      handlerContext handler onRefusal io telemetry?)

/-- Serve HTTP/1 over server-side TLS on LeanIn's pinned group-carrier route. `tlsContext` is the
validated shared server context; before any bind the route refuses a released context and a
configured ALPN list that cannot be served by this H1-only listener (`alpn` must be exactly
`#["http/1.1"]`, or empty under `.allowNone`) with `.refused .setup none`, without mutating the
context. Each accepted connection creates its own `Tls.Server.Session` on that connection's owner
lane, runs the handshake under `handshakeDeadline?` and `readControls`, maps selected `http/1.1`
(or no protocol under `.allowNone`) to H1, and serves the same request, refusal, limit, keep-alive
and streaming-response semantics as `serveH1CarrierGroupPinnedStreaming` over the TLS byte seam.
Normal completion sends the TLS write-half shutdown and drains `close_notify` before the pinned
body returns; a peer `close_notify` is a clean end, while a read refusal or a transport end without
`close_notify` is reported as typed `ServerTlsFailure.read`. Every per-connection handshake, ALPN,
read, write and transport failure is reported once through the required `onTlsFailure` on that
connection's owner lane, frees the session, closes only that connection, and leaves the route and
its siblings serving. -/
def serveTlsH1CarrierGroupPinnedStreaming {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handler : PinnedStreamingHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)) := do
  if ← ServerTlsContext.isReleased tlsContext then
    pure (.error (.refused .setup none))
  else
    let alpn := ServerTlsContext.alpn tlsContext
    let policy := ServerTlsContext.alpnPolicy tlsContext
    let compatible := alpn == #["http/1.1"] || (alpn.isEmpty && policy == .allowNone)
    if !compatible then
      pure (.error (.refused .setup none))
    else do
      let runtime? ← ServerTelemetryRuntime.new telemetry?
      let result ← servePinnedWithControls executor p address count? forceHandoff announce
        readControls
        (fun pool clock recvControls pc =>
          serveTlsH1Connection pool clock recvControls requestLimits tlsContext onTlsFailure
            handlerContext handler pc runtime?)
      pure (.ok result)

/-- Serve HTTP/1 with upgrade handover over server-side TLS on LeanIn's pinned group-carrier route.
Before any bind the route refuses a released context and a configured ALPN list that cannot be
served by this H1-only listener (`alpn` must be exactly `#["http/1.1"]`, or empty under
`.allowNone`) with `.refused .setup none`, without mutating the context. Each accepted connection
creates its own `Tls.Server.Session` on that connection's owner lane, runs the handshake under
`handshakeDeadline?` and `readControls`, maps selected `http/1.1` (or no protocol under
`.allowNone`) to H1, and serves the same request, refusal, limit, keep-alive and upgrade handover
semantics as `serveH1CarrierGroupPinnedStreamingUpgrade` over the TLS byte seam. A committed
handover writes its 101 head through the TLS session and runs its continuation with a TLS-backed
`UpgradeChannel`: the channel exposes only plaintext on the connection's owner lane and reaches no
raw TCP operation after the handover. A refused handover is delivered to `onRefusal` and closes
only that connection. Normal completion sends the TLS write-half shutdown and drains
`close_notify` before the pinned body returns; a peer `close_notify` is a clean end, while a read
refusal or a transport end without `close_notify` reports typed `ServerTlsFailure.read` once
through the required `onTlsFailure`, frees the session, and leaves the route and its siblings
serving. -/
def serveTlsH1CarrierGroupPinnedStreamingUpgrade {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handler : PinnedStreamingUpgradeHandler Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)) := do
  if ← ServerTlsContext.isReleased tlsContext then
    pure (.error (.refused .setup none))
  else
    let alpn := ServerTlsContext.alpn tlsContext
    let policy := ServerTlsContext.alpnPolicy tlsContext
    let compatible := alpn == #["http/1.1"] || (alpn.isEmpty && policy == .allowNone)
    if !compatible then
      pure (.error (.refused .setup none))
    else do
      let runtime? ← ServerTelemetryRuntime.new telemetry?
      let result ← servePinnedWithControls executor p address count? forceHandoff announce
        readControls
        (fun pool clock recvControls pc =>
          serveTlsH1UpgradeConnection pool clock recvControls requestLimits tlsContext
            onTlsFailure handlerContext handler onRefusal pc runtime?)
      pure (.ok result)

/-- Deprecated alias of `serveH1CarrierGroupPinnedStreaming`. -/
@[deprecated "use HttpServerLeanin.serveH1CarrierGroupPinnedStreaming" (since := "2026-12-20")]
def serve {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : PinnedStreamingHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH1CarrierGroupPinnedStreaming executor handlerContext p address handler requestLimits
    count? forceHandoff announce readControls

/-- Serve HTTP/1 response plans on LeanIn's pinned group-carrier route. The parameters, request
limits, refusals, connection reuse policy, keep-alive/close and finite-plan behavior are
`serveH1CarrierGroupPinnedStreaming`'s; the handler receives a `PinnedStreamingRequest`, whose body
cursor also exposes a chunked request trailer section before `end`, and returns a `ResponsePlan`.
A `.finite` plan is written exactly as `serveH1CarrierGroupPinnedStreaming` writes its response,
while a `.streaming` plan commits and flushes its head on the connection's owner lane, then runs
its producer against an opaque `ResponseSink` whose `ready`, `write`, `end`, `waitClosed` and
`status` operations are serviced by the connection's owner-lane driver through a capacity-1
`StreamJob`, a retained `Submitted` read wait started over `PinnedConn.recvAsync`, and a retained
`Submitted` job wait started over `StreamJob.awaitOwner`, raced with producer completion in
`selectOwner` and canceled/drained before return.
The streaming path never uses the route's blocking pool: a gated stream holds no pool worker.
Response trailers are validated before any response byte and written after the chunked terminal
chunk; peer close or reset closes the sink, cancels the producer and ends the connection without a
terminal chunk.

Per-connection failures are contained to that connection while its siblings and the accept group
keep serving, so a count-bounded route returns `.ok ()`. A malformed request head is answered with
the fixed bounded HTTP/1.1 `400` response (`Content-Length: 0`, `Connection: close`) and closes the
connection; a truncated head or peer close, a head-read timeout, a closed connection during head
read, a pre-head handler or response-plan failure, and a post-head streaming producer failure close
only that connection, with zero response bytes before commitment and no terminal chunk after
commitment. Each such contained failure is reported once to the additive trailing optional
`onBodyFailure : IO.Error → IO Unit` (default `fun _ => pure ()`) on the connection's owner lane;
the default no-op is silent, an answered malformed-head `400` refusal is not reported, and a
failure raised by the callback itself is not contained and remains group-fatal. Listener,
startup, accept and executor-stop failures are also group-fatal and surface as the route's
error.

`Expect: 100-continue` is answered by the additive trailing optional
`autoContinue : Bool := true`. When it is `true` (the default), a bodyful request whose `Expect`
field lists the `100-continue` token (comma-split, trimmed, ASCII case-insensitive, the
`HttpServerLeanin.H1.expectsContinue` rule) is sent exactly `HttpServerLeanin.H1.continueBytes` on
the connection before the handler runs or its body cursor is built. When it is `false`, such a
request is answered before any body read, cursor allocation, or handler invocation with the final
`417` refusal (`Content-Length: 0`, one `Connection: close`, empty reason phrase) and the
connection closes, with no report to `onBodyFailure`. Admission runs first and unchanged, so a
`400`, `501`, `431` or `413` refusal is written and closed with no `100`; a bodyless request, an
unknown `Expect` token, or no `Expect` leaves the route's behavior unchanged with no `100` and no
`417`, and a bodyless request carrying `Expect` is not refused. No interim is written after a
final response head. -/
def serveH1CarrierGroupPinnedStreamingSink {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : PinnedResponsePlanHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  servePinnedWithControls executor p address count? forceHandoff announce readControls
    (fun pool clock recvControls pc =>
      handleConnectionPinned pool clock recvControls
        (fun head cursor => handler handlerContext
          { head := head, body := { next := cursor.nextStreaming } })
        (fun head requestScan afterHead cursor plan lifecycle? =>
          finishPlanPinned (ConnectionIo.raw pc) false pool clock recvControls requestLimits head
            requestScan afterHead cursor plan lifecycle?)
        requestLimits
        (ConnectionIo.raw pc) ByteArray.empty
        { answerMalformed := true, containFailures := true
          onContainedFailure := some onBodyFailure
          autoContinue? := some autoContinue }
        runtime?)

namespace H1Internal

/-- Internal: the H1 routes' blocking-pool width, exposed so a route combining H1 with another
protocol can create the H1-owned pool alongside its own. -/
def streamingSinkPoolWidth : Nat := streamingPoolWidth

/-- Internal: run one already-accepted raw H1 streaming-sink connection over a caller-owned byte
seam with a pending head prefix. The connection runs `handleConnectionPinned` with the
streaming-sink policy (`answerMalformed := true`, `containFailures := true`,
`onContainedFailure := some onBodyFailure`, `autoContinue? := some autoContinue`), and
`finishPlanPinned` for each response plan over the raw arm of the streaming byte seam, under the
given `requestLimits`, telemetry runtime and `pending` bytes read before dispatch. When
`onAccepted?` is some, the accepted loop id is observed once on the owner lane before the head is
read; a throwing callback or `onBodyFailure` is not contained, matching the single sink route. A
TLS H1 sink connection uses `serveStreamingSinkConnectionTls` instead, which reports typed seam
failures once for `onTlsFailure` and sends the TLS write-half shutdown. -/
def serveStreamingSinkConnection {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (context : Context) (handler : PinnedResponsePlanHandler Context)
    (onBodyFailure : IO.Error → IO Unit)
    (io : ConnectionIo) (pending : ByteArray)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned Unit := do
  let pc := ConnectionIo.owner io
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      pinnedCallback pc (observe loop?)
  handleConnectionPinned pool clock controls
    (fun head cursor => handler context
      { head := head, body := { next := cursor.nextStreaming } })
    (fun head requestScan afterHead cursor plan lifecycle? =>
      finishPlanPinned io false pool clock controls requestLimits head requestScan afterHead
        cursor plan lifecycle?)
    requestLimits io pending
    { answerMalformed := true, containFailures := true
      onContainedFailure := some onBodyFailure
      autoContinue? := some autoContinue }
    telemetry?

/-- Internal: run one already-accepted H1 streaming-sink connection over an established TLS
`ConnectionIo` seam with a pending head prefix. The TLS H1 streaming-sink guarantee is: the
response head is committed and flushed through the TLS seam before the producer runs; every body
piece and the terminal chunk/trailers are encrypted through the seam under pull-on-write
backpressure, with no blocking-pool pinning (next-request reads run in a spawned owner-lane child
whose `ConnectionIo.recv` result is selected from a join cell, and the child is cancelled and
joined during teardown, replacing the raw arm's submitted `Submitted` slot cancellation); a peer
`close_notify` ends the connection cleanly and closes the sink (`waitClosed`/pending writes observe
`.closed`); a reusable connection retains the next request's plaintext prefix; handler, body and
head failures are contained connection-locally and reported once to `onBodyFailure`; a typed TLS
transport failure recorded by the seam is returned once for the route to report through
`onTlsFailure` instead; a malformed head is still answered by the bounded `400` refusal without a
report; finite plans use the same `ConnectionIo`; and this branch supports streaming-sink plans
only, with no HTTP upgrade handover. Normal completion and contained failures send the TLS
write-half shutdown through `ConnectionIo.shutdown` and drain any typed failure with
`takeFailure?`; a typed failure skips the shutdown and is returned directly. The caller frees the
session on every path. -/
def serveStreamingSinkConnectionTls {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (context : Context) (handler : PinnedResponsePlanHandler Context)
    (onBodyFailure : IO.Error → IO Unit)
    (io : ConnectionIo) (pending : ByteArray)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Runtime.Pinned (Option ServerTlsFailure) := do
  let pc := ConnectionIo.owner io
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      pinnedCallback pc (observe loop?)
  let teardownFailureRef ← pinnedLiftIO pc
    (IO.mkRef (none : Option ServerTlsFailure))
  let recordedFailure? : LeanIn.Runtime.Pinned (Option ServerTlsFailure) := do
    match ← pinnedLiftIO pc teardownFailureRef.get with
    | some failure => pure (some failure)
    | none => ConnectionIo.takeFailure? io
  let finishShutdown : LeanIn.Runtime.Pinned (Option ServerTlsFailure) := do
    match ← ConnectionIo.shutdown io with
    | .ok () => recordedFailure?
    | .error failure =>
        let recorded? ← recordedFailure?
        pure (some (recorded?.getD (tlsConnectionFailure failure)))
  let outcome : Option ServerTlsFailure ←
    try
      handleConnectionPinned pool clock controls
        (fun head cursor => handler context
          { head := head, body := { next := cursor.nextStreaming } })
        (fun head requestScan afterHead cursor plan lifecycle? =>
          finishPlanPinned io true pool clock controls requestLimits head requestScan afterHead
            cursor plan lifecycle? (teardownFailureRef := some teardownFailureRef))
        requestLimits io pending
        { answerMalformed := true, containFailures := false
          autoContinue? := some autoContinue }
        telemetry?
      pure none
    catch error =>
      match ← recordedFailure? with
      | some failure => pure (some failure)
      | none =>
          pinnedCallback pc (onBodyFailure error)
          pure none
  match outcome with
  | some failure => pure (some failure)
  | none => finishShutdown

end H1Internal

/-- Serve upgrade-capable results on LeanIn's pinned group-carrier route. An ordinary response is
written exactly as `serveH1CarrierGroupPinnedStreaming` writes it: an exact attested eager fixed
response sends its head and body in one owner-lane `PinnedConn.sendAllOnDeliverRoute` batch
without opening the reader, while a generic, mismatched, unknown-length, chunked or
close-delimited response source runs its `openReader`/`next` work on the route's blocking pool;
every framing decision and socket send stays on the connection's owner lane. A handover writes its 101 head and runs its pinned
continuation over the same accepted connection,
which then parses no further HTTP request. A handover the route refuses is delivered to
`onRefusal` as its typed `HandoverRefusal` before any response byte; only that connection then
closes without a response, and the route keeps serving. `onRefusal` is required, so a refusal is
never dropped. This is the only route that executes a handover: `serveH1CarrierGroupPinnedDispatch`, `serveH1SinglePinnedBuffered`,
`StdHandler`, and `Compat` keep their own response policies and no upgrade path. The handler is a
`PinnedStreamingUpgradeHandler Context (UpgradeChannel cap)` invoked once per parsed request. The group
binds `address` on `p` carriers of `executor`; `handlerContext` is the caller's own value, never
`ServerContext`, and `count?`, `forceHandoff` and `announce` are the same LeanIn startup controls
`serveH1CarrierGroupPinnedStreaming` exposes. `readControls` supplies the same per-call read controls as `serveH1CarrierGroupPinnedStreaming`, and the
accepted `UpgradeChannel` carries the route's resolved clock and controls. -/
def serveH1CarrierGroupPinnedStreamingUpgrade {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (handler : PinnedStreamingUpgradeHandler Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  servePinnedWithControls executor p address count? forceHandoff announce readControls
    (fun pool clock recvControls pc =>
      handleConnectionPinned pool clock recvControls
        (fun head cursor => handler handlerContext { head := head, body := { next := cursor.next } })
        (fun head requestScan afterHead cursor result lifecycle? =>
          finishUpgradePinned (ConnectionIo.raw pc) pool clock recvControls onRefusal head
            requestScan afterHead cursor result lifecycle?)
        requestLimits
        (ConnectionIo.raw pc) ByteArray.empty {} runtime?)

/-- Deprecated alias of `serveH1CarrierGroupPinnedStreamingUpgrade`. -/
@[deprecated "use HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade" (since := "2026-12-20")]
def serveUpgrade {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (handler : PinnedStreamingUpgradeHandler Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH1CarrierGroupPinnedStreamingUpgrade executor handlerContext p address handler onRefusal
    requestLimits count? forceHandoff announce readControls

/-- The per-connection body of `serveH1SinglePinnedBuffered`: builds the per-connection runtime state through one
raw setup cell, runs the compiled buffered connection loop machine, contains a loop failure by
reporting it once to `onBodyFailure` through `liftIOCell`, and lets a failure raised by the
callback itself propagate to the enclosing fail channel. -/
private async def serveSharedConnectionMachine
    (client : LeanIn.Runtime.Conn) (Context : Type) (context : Context)
    (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (telemetry? : Option ServerTelemetryRuntime) : Unit := do
  let state : ConnectionState :=
    await (liftIOCell.run () ConnectionState (newConnectionState push))
  try
    let _completed : Unit :=
      await (handleConnectionBuffered.run client Context context handler requestLimits
        state ByteArray.empty telemetry?)
    return ()
  catch error =>
    -- The connection already holds its refusal (or got nothing) and `Conn.serveBody`
    -- closes it; reporting here contains the failure to that connection.
    let _reported : Unit :=
      await (liftIOCell.run () Unit (onBodyFailure error))
    return ()

/-- Serve on the caller-owned loop with the caller's `ServerContext`. The route binds `address` on
`context.loop`, announces the bound address and the listener route through `announce`, and on
LeanIn's single-owner direct route schedules each admitted connection's compiled body on worker
0's pinned lane from the body callback; the body returns after scheduling and the route drains its
per-connection slot until the body delivers its terminal completion. The accepted `Conn` and its
completion stay on the calling thread's worker-0 lane. A qualifying accepted connection is a
direct view whose raw receive and send leaves take the owner-only direct slot table when the
worker-0 step runs on the loop owner thread, and every other shape falls back to the unchanged
general path. `count? = some n` stops accepting after `n` admissions; the unbounded form keeps
accepting until an accept failure or a route-terminal failure stops it. The call returns with its
serving result. The caller creates and owns the loop and executor with `Runtime.withCarrierLoop`
and calls this route on that owning thread; the package starts no loop, executor, or carrier, and
this route binds no listener other than its own.

The handler is a `BufferedHandler (ServerContext cap)`: it reads the complete request body before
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
behavior, and it differs from LeanIn's bare single-owner route, whose body terminal failure
records the route's terminal error and stops accepting. The route's compatibility containment is
what lets it continue after a contained connection failure; the callback's own error reaches the
route terminal through the body's failure channel.
Mapping note: the per-connection body is the compiled `serveSharedConnectionMachine`, which sets
up the per-connection cancellation and push state once, runs the compiled
`handleConnectionBuffered` loop machine as a machine call through a `try`/`catch`, and reports a
contained connection failure to `onBodyFailure`. The `Runtime.serveSingleOwner` body schedules
the compiled machine on worker 0's pinned lane with public
`Runtime.Spawn.spawnCallerLane` and returns after scheduling; a wrapper forwards the machine's
typed completion and failure to the route's `CompletionOf`, and a raw throw before that terminal
becomes the body's failure while a throw after it rethrows unchanged. When the accept launch runs
on the loop owner thread, the body receives the route's direct-view `Conn`, so the worker-0
machine step runs on that owner thread and qualifying raw leaves take the owner-only direct
table; otherwise the body receives the general `Conn` and falls back unchanged. Each request runs
through one raw completion cell and one per-request pending exchange slot whose plain IO head/body
callbacks use manual `Io.recvRaw` leaves, the handler is stepped directly on a fresh per-request
task context routed through the shared push with a slot-bound raw-throw wrapper, the response is
prepared in plain IO and written with one `Io.sendAllRaw` leaf, and the loop's `recurse` rebinds
the pending bytes for a reusable connection. A first raw throw while the exchange is pending
settles that request's cell error and is contained to the connection; a raw throw after
settlement rethrows unchanged as the route's error. A handler failure still reaches
`onBodyFailure` and is contained to that connection, and a failure raised by the callback itself
propagates as the route's error. -/
def serveH1SinglePinnedBuffered {cap : Nat} (context : ServerContext cap)
    (address : Std.Net.SocketAddress) (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (handler : BufferedHandler (ServerContext cap))
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit)
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except IO.Error Unit) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let push := LeanIn.Runtime.sharedPush context.executor
  let body : LeanIn.Runtime.Conn → LeanIn.Async.CompletionOf IO.Error Unit → IO Unit :=
    fun client completion => do
      let running : LeanIn.Task.Async Unit :=
        ⟨fun k ctx => do
          let delivered ← IO.mkRef (false : Bool)
          let machine :=
            serveSharedConnectionMachine client (ServerContext cap) context handler requestLimits
              onBodyFailure push runtime?
          let finish (outcome : Except IO.Error Unit) (ctx' : LeanIn.Task.Ctx) : IO Unit := do
            delivered.set true
            match outcome with
            | .ok () => completion.done ()
            | .error error => completion.fail error
            k () ctx'
          try
            machine.step finish ctx
          catch error =>
            if ← delivered.get then
              throw error
            else do
              delivered.set true
              completion.fail error
              k () ctx⟩
      let _ ← LeanIn.Runtime.Spawn.spawnCallerLane context.executor running
      pure ()
  LeanIn.Runtime.serveSingleOwner context.loop context.executor hooks address count? announce body

/-- Deprecated alias of `serveH1SinglePinnedBuffered`. -/
@[deprecated "use HttpServerLeanin.serveH1SinglePinnedBuffered" (since := "2026-12-20")]
def serveShared {cap : Nat} (context : ServerContext cap)
    (address : Std.Net.SocketAddress) (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (handler : BufferedHandler (ServerContext cap))
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit) :
    IO (Except IO.Error Unit) :=
  serveH1SinglePinnedBuffered context address count? announce handler requestLimits
    onBodyFailure

/-! ### The carrier-group queued-buffered route's shared state and helpers

  The route keeps `p` workers = `p` carriers = `p` acceptors, one acceptor on each carrier, all joined
  to one group-bound listener. Each acceptor runs on its carrier's home lane, reads the fresh
  connection's accepted loop id there before any move, chooses a target carrier for each admitted
  connection, rehomes the fresh connection to that target loop before any I/O, and runs the existing
  buffered connection machine on the target owner lane through a targeted home-lane wake. The target
  owner lane's completion is delivered back to the accepting lane through the same targeted wake, with
  the owner-stop/pinned-owner route as the refused-delivery fallback. -/

/-- The group's admission state: the finite reservation left (if any) and how many accepted connections
were refused. One lock guards both. -/
private structure QueuedGroupAdmissionState where
  remaining : Option Nat
  refusals : Nat := 0

private inductive QueuedGroupAdmitResult where
  | admitted (exhausted : Bool)
  | refused

/-- The group's startup hand-off: one bind on worker `0`, joins on every sibling, a join barrier, one
arming step and an arming barrier that releases every acceptor only when the group is whole. -/
private structure QueuedGroupStartState where
  config : Option (Except IO.Error (Std.Net.SocketAddress × LeanIn.Runtime.Listener)) := none
  attempts : Nat := 0
  bindError : Option IO.Error := none
  armed : Option (Except IO.Error Unit) := none

private structure QueuedGroupStart where
  state : Std.Mutex QueuedGroupStartState
  cv : Std.Condvar

private def QueuedGroupStart.new : IO QueuedGroupStart :=
  return ⟨← Std.Mutex.new {}, ← Std.Condvar.new⟩

private def QueuedGroupStart.publish (s : QueuedGroupStart)
    (r : Except IO.Error (Std.Net.SocketAddress × LeanIn.Runtime.Listener)) : IO Unit := do
  s.state.atomically do
    set { (← get) with config := some r }
    s.cv.notifyAll

private def QueuedGroupStart.waitConfig (s : QueuedGroupStart) :
    IO (Except IO.Error (Std.Net.SocketAddress × LeanIn.Runtime.Listener)) :=
  s.state.atomicallyOnce s.cv
    (pred := do return (← get).config.isSome)
    (k := do
      match (← get).config with
      | some r => return r
      | none => throw (IO.userError "queued group startup woke without a configuration"))

private def QueuedGroupStart.attempt (s : QueuedGroupStart) (err : Option IO.Error) : IO Unit := do
  s.state.atomically do
    let st ← get
    let firstError := match st.bindError with
      | some e => some e
      | none   => err
    set { st with attempts := st.attempts + 1, bindError := firstError }
    s.cv.notifyAll

private def QueuedGroupStart.waitBound (s : QueuedGroupStart) (p : Nat) : IO (Option IO.Error) :=
  s.state.atomicallyOnce s.cv
    (pred := do
      let st ← get
      return st.attempts >= p || st.armed.isSome)
    (k := do return (← get).bindError)

private def QueuedGroupStart.publishArmed (s : QueuedGroupStart)
    (r : Except IO.Error Unit) : IO Unit := do
  s.state.atomically do
    set { (← get) with armed := some r }
    s.cv.notifyAll

private def QueuedGroupStart.waitArmed (s : QueuedGroupStart) : IO (Except IO.Error Unit) :=
  s.state.atomicallyOnce s.cv
    (pred := do return (← get).armed.isSome)
    (k := do
      match (← get).armed with
      | some r => return r
      | none => throw (IO.userError "queued group startup woke without an arming result"))

/-- The shared state coordinating the route's `p` acceptor roots. -/
private structure QueuedGroupState (cap : Nat) where
  executor : LeanIn.Runtime.Executor cap
  p : Nat
  carriers : LeanIn.Runtime.Carriers cap
  hooks : LeanIn.Runtime.Hooks
  start : QueuedGroupStart
  admission : Std.Mutex QueuedGroupAdmissionState
  ordinal : Std.Mutex Nat
  members : Std.Mutex (List (Nat × LeanIn.Runtime.Listener))
  terminalError : Std.Mutex (Option IO.Error)
  abortError : Std.Mutex (Option IO.Error)
  closeError : Std.Mutex (Option IO.Error)
  startupFailed : Std.Mutex Bool
  exitClosed : Std.Mutex (List Nat)
  finishedAcceptors : Std.Mutex (List Nat)
  remainingAcceptors : Std.Mutex Nat
  doneCv : Std.Condvar

private def QueuedGroupState.new {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (p : Nat) (carriers : LeanIn.Runtime.Carriers cap) (hooks : LeanIn.Runtime.Hooks)
    (count? : Option Nat) : IO (QueuedGroupState cap) := do
  pure {
    executor := executor, p := p, carriers := carriers, hooks := hooks
    start := ← QueuedGroupStart.new
    admission := ← Std.Mutex.new { remaining := count?, refusals := 0 }
    ordinal := ← Std.Mutex.new (0 : Nat)
    members := ← Std.Mutex.new ([] : List (Nat × LeanIn.Runtime.Listener))
    terminalError := ← Std.Mutex.new (none : Option IO.Error)
    abortError := ← Std.Mutex.new (none : Option IO.Error)
    closeError := ← Std.Mutex.new (none : Option IO.Error)
    startupFailed := ← Std.Mutex.new (false : Bool)
    exitClosed := ← Std.Mutex.new ([] : List Nat)
    finishedAcceptors := ← Std.Mutex.new ([] : List Nat)
    remainingAcceptors := ← Std.Mutex.new p
    doneCv := ← Std.Condvar.new }

private def QueuedGroupState.recordTerminal {cap : Nat} (state : QueuedGroupState cap)
    (error : IO.Error) : IO Unit :=
  state.terminalError.atomically do
    if (← get).isNone then set (some error)

private def QueuedGroupState.terminalError? {cap : Nat} (state : QueuedGroupState cap) :
    IO (Option IO.Error) :=
  state.terminalError.atomically do return (← get)

private def QueuedGroupState.recordAbort {cap : Nat} (state : QueuedGroupState cap)
    (error : IO.Error) : IO Unit :=
  state.abortError.atomically do
    if (← get).isNone then set (some error)

private def QueuedGroupState.abortError? {cap : Nat} (state : QueuedGroupState cap) :
    IO (Option IO.Error) :=
  state.abortError.atomically do return (← get)

private def QueuedGroupState.recordClose {cap : Nat} (state : QueuedGroupState cap)
    (error : IO.Error) : IO Unit :=
  state.closeError.atomically do
    if (← get).isNone then set (some error)

private def QueuedGroupState.closeError? {cap : Nat} (state : QueuedGroupState cap) :
    IO (Option IO.Error) :=
  state.closeError.atomically do return (← get)

private def QueuedGroupState.recordStartupFailed {cap : Nat}
    (state : QueuedGroupState cap) : IO Unit :=
  state.startupFailed.atomically do set true

private def QueuedGroupState.startupFailed? {cap : Nat}
    (state : QueuedGroupState cap) : IO Bool :=
  state.startupFailed.atomically do return (← get)

private def QueuedGroupState.addListener {cap : Nat} (state : QueuedGroupState cap)
    (worker : Nat) (l : LeanIn.Runtime.Listener) : IO Unit :=
  state.members.atomically do
    modify fun members => (worker, l) :: members

private def QueuedGroupState.membersSnapshot {cap : Nat}
    (state : QueuedGroupState cap) : IO (List (Nat × LeanIn.Runtime.Listener)) :=
  state.members.atomically do return (← get)

private def QueuedGroupState.nextOrdinal {cap : Nat} (state : QueuedGroupState cap) : IO Nat :=
  state.ordinal.atomically do
    let n ← get
    set (n + 1)
    return n

private def QueuedGroupState.isExhausted {cap : Nat} (state : QueuedGroupState cap) : IO Bool :=
  state.admission.atomically do
    match (← get).remaining with
    | some 0 => return true
    | _ => return false

private def QueuedGroupState.admit {cap : Nat} (state : QueuedGroupState cap) :
    IO QueuedGroupAdmitResult :=
  state.admission.atomically do
    let st ← get
    match st.remaining with
    | some 0 =>
        set { st with refusals := st.refusals + 1 }
        return .refused
    | none => return .admitted false
    | some n =>
        let n' := n - 1
        set { st with remaining := some n' }
        return .admitted (n' == 0)

/-- Close every registered listener, best effort, for a startup rollback. -/
private def QueuedGroupState.closeAllListeners {cap : Nat}
    (state : QueuedGroupState cap) : IO Unit := do
  let ls ← state.membersSnapshot
  for (_, l) in ls do
    try LeanIn.Runtime.Listener.close l catch _ => pure ()

/-- Close every registered listener on carrier exit, recording which workers' listeners this teardown
already closed so the acceptor's own close does not double-close them. -/
private def QueuedGroupState.closeAllListenersOnExit {cap : Nat}
    (state : QueuedGroupState cap) : IO Unit := do
  let ls ← state.membersSnapshot
  for (worker, l) in ls do
    state.exitClosed.atomically do
      modify fun ws => if ws.contains worker then ws else worker :: ws
    try LeanIn.Runtime.Listener.close l catch _ => pure ()

/-- The refused-delivery fallback for a worker's targeted push: register the item under that worker's
owner-stop capability and commit it to that owner lane, falling back to the owner-only pinned push when the
close has already taken the registration. -/
private def queuedGroupPinnedFallback {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (worker : Nat) (item : LeanIn.Task.Item) : BaseIO Unit := do
  let cap := LeanIn.Sched.Executor.ownerStop executor
    (LeanIn.Sched.Executor.workerId executor worker)
  match ← LeanIn.Sched.Executor.OwnerStop.register cap item with
  | some id =>
      let _ ← LeanIn.Sched.Executor.OwnerStop.commit cap id item
      pure ()
  | none =>
      LeanIn.Sched.Executor.pushPinnedOwnerRaw executor worker (LeanIn.Task.Item.sendable item).val

/-- The targeted home-lane push for one worker, with the owner-stop/pinned-owner route as the refused
delivery fallback. -/
private def queuedGroupHomePush {cap : Nat} (state : QueuedGroupState cap)
    (worker : Nat) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    match ← LeanIn.Sched.Executor.tryPushHomeRaw state.executor worker
        (LeanIn.Task.Item.sendable item).val with
    | .accepted => pure ()
    | .refused => queuedGroupPinnedFallback state.executor worker item

/-- Stop every member's accept side, recording the first refused stop. The aborting carrier's own listener
takes the owner verb; a sibling takes the foreign verb through its home lane, falling back to the owner
stop/pinned owner route when that lane refuses. -/
private def QueuedGroupState.abortAccepts {cap : Nat} (state : QueuedGroupState cap)
    (callerWorker? : Option Nat) : IO Unit := do
  let ls ← state.membersSnapshot
  for (worker, l) in ls do
    try
      let owns := match callerWorker? with
        | some w => w == worker
        | none => false
      if owns then
        LeanIn.Runtime.Listener.abortAccept l
      else if ← LeanIn.Sched.Executor.isStopping state.executor then
        LeanIn.Runtime.Listener.abortAccept l
      else
        LeanIn.Runtime.Listener.abortAcceptForeign l
          (queuedGroupHomePush state worker)
    catch error =>
      state.recordAbort error

/-- Complete one worker's acceptor exactly once: the acceptor program's normal retirement and the carrier
exit hook share this per-worker mark, so a task left parked on a closed home lane cannot double-decrement or
leave the route waiting. -/
private def QueuedGroupState.acceptorFinishedOnce {cap : Nat} (state : QueuedGroupState cap)
    (worker : Nat) : IO Unit := do
  let first ← state.finishedAcceptors.atomically do
    let finished ← get
    if finished.contains worker then
      return false
    set (worker :: finished)
    return true
  if first then
    state.remainingAcceptors.atomically do
      let n ← get
      let n' := if n > 0 then n - 1 else 0
      set n'
      if n' == 0 then state.doneCv.notifyAll

/-- The carrier-exit teardown hook: stop accepting, abort every listener, close every listener and complete
this worker's acceptor exactly once so the route proceeds even when the parked accept continuation cannot
resume on the exiting carrier's closed home lane. -/
private def QueuedGroupState.carrierExitTeardown {cap : Nat}
    (state : QueuedGroupState cap) (worker : Nat) : IO Unit := do
  state.abortAccepts (some worker)
  state.closeAllListenersOnExit
  state.acceptorFinishedOnce worker

private def QueuedGroupState.waitAcceptorsDone {cap : Nat} (state : QueuedGroupState cap) : IO Unit :=
  state.remainingAcceptors.atomicallyOnce state.doneCv
    (pred := do return (← get) == 0)
    (k := pure ())

private def queuedGroupCloseRefusal {cap : Nat} (_state : QueuedGroupState cap)
    (conn : LeanIn.Runtime.Conn) (failure : IO.Error) : IO IO.Error := do
  try
    LeanIn.Runtime.Io.close conn
    pure failure
  catch closeError =>
    pure (.userError s!"{failure}; closing the connection also failed: {closeError}")

private def queuedGroupCloseListener {cap : Nat} (state : QueuedGroupState cap)
    (worker : Nat) (l : LeanIn.Runtime.Listener) : IO Unit := do
  let alreadyClosed ← state.exitClosed.atomically do return (← get).contains worker
  unless alreadyClosed do
    try
      LeanIn.Runtime.Listener.close l
    catch error =>
      state.recordClose error

/-- Bind on worker `0` and join on every sibling through the public group-listener APIs, preserving the
one-bind/join-barrier/arm-barrier startup and rolling back a partial group on any failure. -/
private def queuedGroupAcquire {cap : Nat} (state : QueuedGroupState cap)
    (worker p : Nat) (addr : Std.Net.SocketAddress) (forceHandoff : Bool) :
    IO (Except IO.Error (LeanIn.Runtime.Listener × Option Std.Net.SocketAddress)) := do
  if worker == 0 then
    let mut bound? : Option LeanIn.Runtime.Listener := none
    let mut attempted := false
    let mut published := false
    try
      let l ← LeanIn.Runtime.startGroupListener addr forceHandoff 0
      bound? := some l
      let boundAddr ← LeanIn.Runtime.Listener.sockName l
      state.addListener 0 l
      state.start.attempt none
      attempted := true
      state.start.publish (.ok (boundAddr, l))
      published := true
      match ← state.start.waitBound p with
      | some joinError =>
          state.abortAccepts (some 0)
          state.closeAllListeners
          state.start.publishArmed (.error joinError)
          pure (.error joinError)
      | none =>
          let route ← LeanIn.Runtime.Listener.routeOf l
          let armed : Except IO.Error Unit ←
            if route == .handoff then
              try
                LeanIn.Runtime.Io.Listener.armAccept l
                pure (.ok ())
              catch armError => pure (.error armError)
            else pure (.ok ())
          match armed with
          | .ok () =>
              state.start.publishArmed (.ok ())
              pure (.ok (l, some boundAddr))
          | .error armError =>
              state.abortAccepts (some 0)
              state.closeAllListeners
              state.start.publishArmed (.error armError)
              pure (.error armError)
    catch bindError =>
      if !attempted then
        attempted := true
        state.start.attempt (some bindError)
      unless published do
        state.start.publish (.error bindError)
      state.start.publishArmed (.error bindError)
      state.abortAccepts (some 0)
      state.closeAllListeners
      match bound? with
      | some l => (try LeanIn.Runtime.Listener.close l catch _ => pure ())
      | none => pure ()
      pure (.error bindError)
  else
    match ← state.start.waitConfig with
    | .error e => pure (.error e)
    | .ok (_, source) =>
        let mut joined? : Option LeanIn.Runtime.Listener := none
        try
          let l ← LeanIn.Runtime.Listener.joinGroup source worker
          joined? := some l
          state.addListener worker l
          state.start.attempt none
          match ← state.start.waitBound p with
          | some e =>
              match joined? with
              | some l => (try LeanIn.Runtime.Listener.close l catch _ => pure ())
              | none => pure ()
              pure (.error e)
          | none =>
              match ← state.start.waitArmed with
              | .error e =>
                  match joined? with
                  | some l => (try LeanIn.Runtime.Listener.close l catch _ => pure ())
                  | none => pure ()
                  pure (.error e)
              | .ok () => pure (.ok (l, none))
        catch joinError =>
          state.start.attempt (some joinError)
          let _ ← state.start.waitBound p
          match joined? with
          | some l => (try LeanIn.Runtime.Listener.close l catch _ => pure ())
          | none => pure ()
          pure (.error joinError)

/-- Await every admitted body's completion handle to its terminal and report the first error in list
order. Every handle is awaited even after a failure. -/
private def queuedGroupDrainHandles
    (handles : List (LeanIn.Task.Task (Except IO.Error Unit))) :
    LeanIn.Task.EAsync IO.Error (Option IO.Error) :=
  handles.foldlM (fun first handle => do
    let outcome ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.await handle)
    match outcome with
    | .ok () => pure first
    | .error bodyError => pure (if first.isNone then some bodyError else first))
    (none : Option IO.Error)

/-- Finish one target-lane body exactly once: a failing body records the group's first terminal error and
stops every acceptor before the connection close (the group failure report's order), then the connection is
closed and any close failure becomes the body outcome, matching `Conn.serve`. -/
private def queuedGroupFinishConnection {cap : Nat} (state : QueuedGroupState cap)
    (callerWorker : Nat) (conn : LeanIn.Runtime.Conn)
    (outcome : Except IO.Error Unit) : IO (Except IO.Error Unit) := do
  let preFailed := match outcome with
    | .error _ => true
    | .ok () => false
  match outcome with
  | .error error =>
      state.recordTerminal error
      state.abortAccepts (some callerWorker)
  | .ok () => pure ()
  let finalOutcome : Except IO.Error Unit ←
    try
      LeanIn.Runtime.Io.close conn
      pure outcome
    catch closeError => pure (.error closeError)
  match finalOutcome with
  | .error error =>
      if !preFailed then
        state.recordTerminal error
        state.abortAccepts (some callerWorker)
  | .ok () => pure ()
  pure finalOutcome

/-- The target-owner-lane body task: forward the cached accepting-loop observation, install the delivery
route on the direct view when one qualifies (with the general fallback otherwise), drive the existing
buffered connection machine inline, close the connection once, and settle the accepting acceptor's
completion handle through the targeted home-lane push. -/
private def queuedGroupTargetBodyTask {cap : Nat} {Context : Type}
    (state : QueuedGroupState cap) (targetWorker : Nat)
    (moved : LeanIn.Runtime.Conn)
    (acceptedLoop : Except IO.Error (Option Nat))
    (cell : LeanIn.Task.Join (Except IO.Error Unit))
    (completionPush bodyPush : LeanIn.Task.Item → BaseIO Unit)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let delivered ← IO.mkRef (false : Bool)
    let settle (outcome : Except IO.Error Unit) (ctx' : LeanIn.Task.Ctx) : IO Unit := do
      delivered.set true
      let finalOutcome ← queuedGroupFinishConnection state targetWorker moved outcome
      let _ ← LeanIn.Task.Join.resolveFirst? cell completionPush finalOutcome
      k () ctx'
    let observed : Except IO.Error Unit ←
      match acceptedLoop, onAccepted? with
      | .error error, _ => pure (.error error)
      | .ok _, none => pure (.ok ())
      | .ok loop?, some observe =>
          try
            observe loop?
            pure (.ok ())
          catch error => pure (.error error)
    match observed with
    | .error error => settle (.error error) ctx
    | .ok () =>
        let plan := LeanIn.Runtime.Io.directViewPlan moved (fun error => throw error)
        let planned : Except IO.Error (Option LeanIn.Runtime.Conn) ←
          try pure (.ok (← plan.run)) catch error => pure (.error error)
        match planned with
        | .error error => settle (.error error) ctx
        | .ok view? =>
            let published : Except IO.Error Unit ←
              try
                LeanIn.Runtime.Conn.setDelivery moved bodyPush bodyPush
                pure (.ok ())
              catch error => pure (.error error)
            match published with
            | .error error => settle (.error error) ctx
            | .ok () =>
                let conn : LeanIn.Runtime.Conn :=
                  match view? with
                  | some direct => direct
                  | none => moved
                let bodyCtx : LeanIn.Task.Ctx :=
                  { ctx with resumeShared := bodyPush, routeAt := fun _ => bodyPush }
                let machine :=
                  serveSharedConnectionMachine conn Context handlerContext handler requestLimits
                    onBodyFailure bodyPush telemetry?
                let finish (outcome : Except IO.Error Unit) (ctx' : LeanIn.Task.Ctx) : IO Unit :=
                  settle outcome ctx'
                try
                  machine.step finish bodyCtx
                catch error =>
                  if ← delivered.get then
                    throw error
                  else
                    settle (.error error) ctx⟩

/-- Rehome one admitted fresh connection to its chosen target carrier and launch its body task on that
target's owner lane. -/
private def queuedGroupLaunch {cap : Nat} {Context : Type}
    (state : QueuedGroupState cap) (worker : Nat)
    (conn : LeanIn.Runtime.Conn)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.EAsync IO.Error
      (Except IO.Error (LeanIn.Task.Task (Except IO.Error Unit))) := do
  let n ← monadLift (state.nextOrdinal)
  let p := state.p
  let targetWorker : Nat :=
    if p == 1 then worker
    else (worker + 1 + n % (p - 1)) % p
  let acceptedLoop : Except IO.Error (Option Nat) ←
    match onAccepted? with
    | none => pure (.ok none)
    | some _ =>
        monadLift (show IO (Except IO.Error (Option Nat)) from
          try pure (.ok (← LeanIn.Runtime.Conn.acceptedLoopId? conn))
          catch error => pure (.error error))
  let movedResult : Except IO.Error LeanIn.Runtime.Conn ←
    if p == 1 then
      pure (.ok conn)
    else
      match state.carriers.loopFor? targetWorker with
      | none =>
          pure (.error (.userError
            s!"serveH1CarrierGroupQueuedBuffered: no carrier loop found for target worker {targetWorker}"))
      | some targetLoop =>
          try pure (.ok (← LeanIn.Runtime.Conn.rehome conn targetLoop))
          catch rehomeError => pure (.error rehomeError)
  match movedResult with
  | .error error =>
      let failure ← monadLift (queuedGroupCloseRefusal state conn error)
      monadLift (state.recordTerminal failure)
      monadLift (state.abortAccepts (some worker))
      pure (.error failure)
  | .ok moved =>
      let cell ← monadLift (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except IO.Error Unit)))
      let cancel ← monadLift (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
      let completionPush := queuedGroupHomePush state worker
      let bodyPush := queuedGroupHomePush state targetWorker
      let task :=
        queuedGroupTargetBodyTask state targetWorker moved acceptedLoop cell completionPush bodyPush
          handlerContext handler requestLimits onBodyFailure onAccepted? telemetry?
      let spawned : Except IO.Error (LeanIn.Task.Task Unit) ←
        monadLift (show IO (Except IO.Error (LeanIn.Task.Task Unit)) from
          try
            match ← LeanIn.Runtime.Spawn.spawnOn state.executor targetWorker task with
            | .ok handle => pure (.ok handle)
            | .error reason =>
                pure (.error (.userError
                  s!"serveH1CarrierGroupQueuedBuffered: target worker {targetWorker} refused the body launch: {reprStr reason}"))
          catch error => pure (.error error))
      match spawned with
      | .ok _ =>
          pure (.ok (⟨cell, cancel⟩ : LeanIn.Task.Task (Except IO.Error Unit)))
      | .error launchError =>
          let failure ← monadLift (queuedGroupCloseRefusal state moved launchError)
          monadLift (state.recordTerminal failure)
          monadLift (state.abortAccepts (some worker))
          pure (.error failure)

/-- One acceptor's accept loop: accept on its own listener, admit against the shared count, launch the
chosen placement, and end when the group is exhausted or stopped, keeping every admitted handle for the
caller's drain. -/
private partial def queuedGroupAcceptLoop {cap : Nat} {Context : Type}
    (state : QueuedGroupState cap) (worker : Nat)
    (listener : LeanIn.Runtime.Listener)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (handles : List (LeanIn.Task.Task (Except IO.Error Unit)))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.EAsync IO.Error (List (LeanIn.Task.Task (Except IO.Error Unit))) := do
  let exhausted ← monadLift (state.isExhausted)
  if exhausted then
    monadLift (state.abortAccepts (some worker))
    pure handles
  else
    let accepted : Except IO.Error LeanIn.Runtime.Conn ←
      try pure (.ok (← LeanIn.Runtime.Listener.accept listener state.hooks))
      catch acceptError => pure (.error acceptError)
    match accepted with
    | .error acceptError =>
        let stopped ← monadLift (show IO Bool from
          try LeanIn.Runtime.Io.Listener.acceptWasStopped listener catch _ => pure false)
        if stopped then
          monadLift (state.abortAccepts (some worker))
          pure handles
        else
          monadLift (state.recordTerminal acceptError)
          monadLift (state.abortAccepts (some worker))
          pure handles
    | .ok conn =>
        let admitted ← monadLift state.admit
        match admitted with
        | .refused =>
            let closeFailure? ← monadLift (show IO (Option IO.Error) from
              try
                LeanIn.Runtime.Io.close conn
                pure none
              catch error => pure (some error))
            match closeFailure? with
            | some error => monadLift (state.recordTerminal error)
            | none => pure ()
            monadLift (state.abortAccepts (some worker))
            pure handles
        | .admitted exhaustedNow =>
            let launched ← queuedGroupLaunch state worker conn handlerContext handler
              requestLimits onBodyFailure onAccepted? telemetry?
            match launched with
            | .error _ => pure handles
            | .ok handle =>
                let handles' := handle :: handles
                if exhaustedNow then
                  monadLift (state.abortAccepts (some worker))
                  pure handles'
                else
                  queuedGroupAcceptLoop state worker listener handlerContext handler
                    requestLimits onBodyFailure onAccepted? handles' telemetry?

/-- One acceptor root on its carrier home lane: acquire the group listener, announce once on worker `0`,
serve, close the listener, drain admitted bodies and complete this worker's acceptor once. No owner-poll
session is opened here: refused foreign deliveries use the owner-stop/pinned-owner route, and a live session
would hold worker `0`'s stop drain open while the acceptor is parked on accept. -/
private def queuedGroupAcceptorProgram {cap : Nat} {Context : Type}
    (state : QueuedGroupState cap) (worker : Nat)
    (address : Std.Net.SocketAddress) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let acquired ← monadLift (queuedGroupAcquire state worker state.p address forceHandoff)
  match acquired with
  | .error error =>
      monadLift (state.recordTerminal error)
      monadLift state.recordStartupFailed
      monadLift (state.acceptorFinishedOnce worker)
      pure ()
  | .ok (listener, boundAddr?) =>
      let announceFailure? ← monadLift (show IO (Option IO.Error) from
        if worker == 0 then
          match boundAddr? with
          | some boundAddr =>
              try
                let route ← LeanIn.Runtime.Listener.routeOf listener
                announce boundAddr route
                pure none
              catch error => pure (some error)
          | none => pure none
        else pure none)
      match announceFailure? with
      | some error =>
          monadLift (state.recordTerminal error)
          monadLift state.recordStartupFailed
          monadLift (state.abortAccepts (some worker))
          monadLift (queuedGroupCloseListener state worker listener)
          monadLift (state.acceptorFinishedOnce worker)
          pure ()
      | none =>
          let handles ← queuedGroupAcceptLoop state worker listener
            handlerContext handler requestLimits onBodyFailure onAccepted? [] telemetry?
          monadLift (queuedGroupCloseListener state worker listener)
          let bodyError? ← queuedGroupDrainHandles handles
          match bodyError? with
          | some bodyError => monadLift (state.recordTerminal bodyError)
          | none => pure ()
          monadLift (state.acceptorFinishedOnce worker)
          pure ()

/-- Serve buffered HTTP/1 on LeanIn's carrier-group route with queued connection placement.
Protocol is `h1`, topology is `carrier-group` with `p` workers = `p` carriers = `p` acceptors:
one acceptor runs on each worker/carrier, and the acceptors share one group-bound listener and
port. Placement is `queued` with rehome: for `p > 1` each accepted fresh connection is rehomed
through public `Conn.rehome` to a target carrier's loop chosen round-robin from the other carriers,
and its buffered body and handler run inline on that target carrier's owner lane with a
per-connection delivery route installed (`Conn.setDelivery`, direct view when qualified and the
general fallback otherwise); `p = 1` runs the body on its own carrier's owner lane without rehome.
The handler contract is
`buffered` over `BufferedHandler Context`: the complete request body is read before dispatch, and
the response body is drained before the head declares its size. `handlerContext` is the caller's
own value for the handler. The route applies `serveH1SinglePinnedBuffered`'s buffered request and response
semantics: refusals are framed as `serveH1SinglePinnedBuffered` frames them, keep-alive reuses a connection when
its policy allows, and each exchange produces at most one final response. `requestLimits`,
`count?`, `forceHandoff` and `announce` carry their `serveH1SinglePinnedBuffered` and LeanIn group-route meanings.

A failure while serving one admitted connection is contained to that connection: the connection
closes, `onBodyFailure` receives the error once, and the route keeps serving while its result stays
`.ok ()`. A failure raised by `onBodyFailure` itself fails that connection's body and propagates as
the route's result error; startup, accept and close failures surface in the route result as well.
When `onAccepted?` is `some observe`, the accepting carrier reads public `Conn.acceptedLoopId?` once
before any rehome and passes that accepting-loop value to `observe` on the target body lane before
serving; `none` performs no observation call. `p = 1` is one worker = one carrier = one acceptor, the
same route's single-acceptor instance. -/
def serveH1CarrierGroupQueuedBuffered {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  if p == 0 then
    throw (.userError LeanIn.Runtime.serveGroupZeroCarriersMessage)
  if p > executor.workerCount then
    throw (.userError (LeanIn.Runtime.serveGroupCarriersExceedWorkersMessage p executor.workerCount))
  let hooks ← LeanIn.Runtime.Hooks.new
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let stateRef ← IO.mkRef (none : Option (QueuedGroupState cap))
  let earlyExits ← Std.Mutex.new ([] : List Nat)
  let carriers ← LeanIn.Runtime.startCarriersFromOnExit executor 0 p (fun worker => do
    match ← stateRef.get with
    | some state => state.carrierExitTeardown worker
    | none =>
        earlyExits.atomically do
          modify fun ws => if ws.contains worker then ws else worker :: ws)
  let state ← QueuedGroupState.new executor p carriers hooks count?
  stateRef.set (some state)
  let early ← earlyExits.atomically do return (← get)
  for worker in early do
    state.acceptorFinishedOnce worker
  let mut spawnFailure? : Option IO.Error := none
  let mut spawnedWorkers : List Nat := []
  for worker in List.range p do
    if spawnFailure?.isNone then
      let program : LeanIn.Task.Async Unit :=
        ⟨fun k ctx =>
          (queuedGroupAcceptorProgram state worker address forceHandoff announce handlerContext
            handler requestLimits onBodyFailure onAccepted? runtime?).step
            (fun _ ctx' => k () ctx') ctx⟩
      let spawned : Except IO.Error Unit ←
        try
          match ← LeanIn.Runtime.Spawn.spawnOn executor worker program with
          | .ok _ => pure (.ok ())
          | .error reason =>
              pure (.error (.userError
                s!"serveH1CarrierGroupQueuedBuffered: worker {worker} refused the acceptor launch: {reprStr reason}"))
        catch error => pure (.error error)
      match spawned with
      | .ok () => spawnedWorkers := worker :: spawnedWorkers
      | .error error => spawnFailure? := some error
  match spawnFailure? with
  | some error =>
      state.recordTerminal error
      state.recordStartupFailed
      state.start.publish (.error error)
      state.start.publishArmed (.error error)
      state.start.attempt (some error)
      for worker in List.range p do
        unless spawnedWorkers.contains worker do
          state.acceptorFinishedOnce worker
  | none => pure ()
  state.waitAcceptorsDone
  let stop? ←
    try
      LeanIn.Runtime.Carriers.stop carriers
      pure none
    catch error => pure (some error)
  let join? ←
    try
      LeanIn.Runtime.Carriers.join carriers
      pure none
    catch error => pure (some error)
  let stopCleanupError? : Option IO.Error :=
    match stop?, join? with
    | some stopError, some joinError =>
        some (.userError s!"{stopError}; joining the carriers also failed: {joinError}")
    | some stopError, none => some stopError
    | none, some joinError => some joinError
    | none, none => none
  let terminal? ← state.terminalError?
  let abort? ← state.abortError?
  let close? ← state.closeError?
  let recorded? : Option IO.Error :=
    match terminal?, abort? with
    | some terminalError, some abortError =>
        some (.userError s!"{terminalError}; stopping the listeners also failed: {abortError}")
    | some terminalError, none => some terminalError
    | none, some abortError => some abortError
    | none, none => none
  let servingError? : Option IO.Error :=
    match recorded?, close? with
    | some servingError, some closeError =>
        some (.userError s!"{servingError}; the listener close also failed: {closeError}")
    | some servingError, none => some servingError
    | none, some closeError => some closeError
    | none, none => none
  let outcome? : Option IO.Error :=
    match servingError?, stopCleanupError? with
    | some error, some cleanupError =>
        some (.userError s!"{error}; stopping the carriers also failed: {cleanupError}")
    | some error, none => some error
    | none, some cleanupError => some cleanupError
    | none, none => none
  match outcome? with
  | some error => pure (carriers, .error error)
  | none => pure (carriers, .ok ())

/-- Deprecated alias of `serveH1CarrierGroupQueuedBuffered`. -/
@[deprecated "use HttpServerLeanin.serveH1CarrierGroupQueuedBuffered" (since := "2026-12-20")]
def serveSharedGroup {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH1CarrierGroupQueuedBuffered executor handlerContext p address handler requestLimits
    count? forceHandoff announce onBodyFailure onAccepted?

/-! ## The single-acceptor queued buffered route

  `serveH1SingleQueuedBuffered` serves buffered HTTP/1 with one dedicated acceptor on the
  caller-owned loop and `n` queued pool workers on the caller's executor. The acceptor is not one
  of the `n` pool workers: the caller's loop owner drives the accept loop and must remain free to
  service the loop while a pool worker runs a handler. Each accepted fresh connection is observed
  for its accepting loop id on the acceptor thread before any move, rehomed to a chosen pool
  carrier loop, and its body runs inline on that target carrier's owner lane with the delivery
  route published on its home lane; completion and refusal deliveries target the acceptor
  executor's worker-0 lane and fall back to its owner-poll session. The buffered request and
  response semantics are `serveH1SinglePinnedBuffered`'s own
  `serveSharedConnectionMachine`/`handleConnectionBuffered` machine. -/

/-- The refusal for a route request with no queued pool worker. -/
private def singleQueuedZeroWorkersMessage : String :=
  "serveSingleQueuedBuffered: at least one queued pool worker is required; pass n >= 1"

/-- The refusal for a route request whose queued pool exceeds the executor's workers. -/
private def singleQueuedExceedWorkersMessage (n workers : Nat) : String :=
  s!"serveSingleQueuedBuffered: {n} queued pool workers exceed the executor's {workers} workers; pass n at most the executor's worker count or use an executor with {n} workers"

/-- The refusal for a route request from a thread that owns no carrier loop. -/
private def singleQueuedNoCarrierLoopMessage : String :=
  "serveSingleQueuedBuffered: the calling thread owns no carrier loop; call this route on the loop's owner thread inside Runtime.withCarrierLoop"

/-- The refusal for a route request whose supplied loop belongs to another thread. -/
private def singleQueuedLoopOwnerMessage (owner here : Nat) : String :=
  s!"serveSingleQueuedBuffered: the supplied carrier loop belongs to carrier thread {owner}, not the calling thread {here}; call this route on the loop's owner thread"

/-- The refusal for a route request whose supplied loop has no owner. -/
private def singleQueuedLoopUnownedMessage : String :=
  "serveSingleQueuedBuffered: the supplied carrier loop has no owning carrier thread; call this route on the loop's owner thread inside Runtime.withCarrierLoop"

/-- Join ordered cleanup contexts with `"; "`. -/
private def joinSingleQueuedCleanupContexts : List String → String
  | [] => ""
  | [entry] => entry
  | entry :: rest => entry ++ "; " ++ joinSingleQueuedCleanupContexts rest

/-- Aggregate ordered `(label, Option IO.Error)` cleanup entries: none when all are none, one
present error returned unchanged, and multiple present errors combined in the given order as
`label: error; label: error; ...`. -/
private def combineSingleQueuedErrors (entries : List (String × Option IO.Error)) :
    Option IO.Error :=
  let labelled : List String := entries.filterMap fun (label, failure?) =>
    match failure? with
    | some failure => some s!"{label}: {failure}"
    | none => none
  match entries.filterMap fun (_, failure?) => failure? with
  | [] => none
  | [failure] => some failure
  | _ => some (.userError (joinSingleQueuedCleanupContexts labelled))

/-- The route's shared serving state: the pool executor and started carriers, the bound listener,
the targeted push that wakes the acceptor executor's worker-0 lane, the route-level round-robin
ordinal, the first recorded terminal failure, and the first refused accept abort. -/
private structure SingleQueuedServingState (cap : Nat) where
  /-- The caller's pool executor. -/
  executor : LeanIn.Runtime.Executor cap
  /-- The listener this route bound and accepts on. -/
  listener : LeanIn.Runtime.Listener
  /-- The started pool carriers whose loops receive rehomed connections. -/
  carriers : LeanIn.Runtime.Carriers cap
  /-- The number of queued pool workers `n` the route serves on. -/
  poolWorkers : Nat
  /-- The targeted acceptor-lane push, the wake for a parked accept and body completion. -/
  acceptPush : LeanIn.Task.Item → BaseIO Unit
  /-- The shared round-robin target-worker ordinal. -/
  ordinal : Std.Mutex Nat
  /-- The first accept, launch or body terminal failure, when one was recorded. -/
  terminalError : Std.Mutex (Option IO.Error)
  /-- The first refused accept abort, when one was observed. -/
  abortError : Std.Mutex (Option IO.Error)

/-- Create the serving state for one bound listener and its started pool carriers. -/
private def SingleQueuedServingState.new {cap : Nat}
    (executor : LeanIn.Runtime.Executor cap) (listener : LeanIn.Runtime.Listener)
    (carriers : LeanIn.Runtime.Carriers cap) (poolWorkers : Nat)
    (acceptPush : LeanIn.Task.Item → BaseIO Unit) :
    IO (SingleQueuedServingState cap) := do
  let ordinal ← Std.Mutex.new (0 : Nat)
  let terminalError ← Std.Mutex.new (none : Option IO.Error)
  let abortError ← Std.Mutex.new (none : Option IO.Error)
  pure { executor := executor, listener := listener, carriers := carriers,
         poolWorkers := poolWorkers, acceptPush := acceptPush, ordinal := ordinal,
         terminalError := terminalError, abortError := abortError }

/-- Take the next admitted connection's round-robin ordinal. -/
private def SingleQueuedServingState.nextOrdinal {cap : Nat}
    (state : SingleQueuedServingState cap) : IO Nat :=
  state.ordinal.atomically do
    let n ← get
    set (n + 1)
    return n

/-- Record the first terminal failure only; a later failure never replaces it. -/
private def SingleQueuedServingState.recordTerminal {cap : Nat}
    (state : SingleQueuedServingState cap) (error : IO.Error) : IO Unit :=
  state.terminalError.atomically do
    let current ← get
    if current.isNone then
      set (some error)

/-- Read the first recorded terminal failure. -/
private def SingleQueuedServingState.terminalError? {cap : Nat}
    (state : SingleQueuedServingState cap) : IO (Option IO.Error) :=
  state.terminalError.atomically do return (← get)

/-- Record the first refused accept abort only. -/
private def SingleQueuedServingState.recordAbort {cap : Nat}
    (state : SingleQueuedServingState cap) (error : IO.Error) : IO Unit :=
  state.abortError.atomically do
    let current ← get
    if current.isNone then
      set (some error)

/-- Read the first refused accept abort. -/
private def SingleQueuedServingState.abortError? {cap : Nat}
    (state : SingleQueuedServingState cap) : IO (Option IO.Error) :=
  state.abortError.atomically do return (← get)

/-- The refused-delivery fallback for a pool worker's targeted push: register the item under that
worker's owner-stop capability and commit it to that owner lane, falling back to the pinned-owner
push when the close has already taken the registration. -/
private def singleQueuedPinnedFallback {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (worker : Nat) (item : LeanIn.Task.Item) : BaseIO Unit := do
  let stopCap := LeanIn.Sched.Executor.ownerStop executor
    (LeanIn.Sched.Executor.workerId executor worker)
  match ← LeanIn.Sched.Executor.OwnerStop.register stopCap item with
  | some id =>
      let _ ← LeanIn.Sched.Executor.OwnerStop.commit stopCap id item
      pure ()
  | none =>
      LeanIn.Sched.Executor.pushPinnedOwnerRaw executor worker (LeanIn.Task.Item.sendable item).val

/-- The targeted home-lane push for one pool worker, with the owner-stop/pinned-owner route as the
refused-delivery fallback. -/
private def singleQueuedHomePush {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (worker : Nat) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    match ← LeanIn.Sched.Executor.tryPushHomeRaw executor worker
        (LeanIn.Task.Item.sendable item).val with
    | .accepted => pure ()
    | .refused => singleQueuedPinnedFallback executor worker item

/-- Rehome a fresh connection to its target carrier loop, retrying the pre-admission refusal while
the carrier is still binding and registering its loop. A refusal before admission leaves the
original connection intact. -/
private partial def singleQueuedRehome (conn : LeanIn.Runtime.Conn)
    (targetLoop : LeanIn.Runtime.Io.CarrierLoop) (remaining : Nat) :
    LeanIn.Task.EAsync IO.Error (Except IO.Error LeanIn.Runtime.Conn) := do
  let attempt : Except IO.Error LeanIn.Runtime.Conn ←
    try pure (.ok (← LeanIn.Runtime.Conn.rehome conn targetLoop))
    catch rehomeError => pure (.error rehomeError)
  match attempt with
  | .error error =>
      let notReady := match error with
        | .userError message =>
            message == "Io.rehome: the target carrier loop has no bound owner"
        | _ => false
      if notReady && remaining > 0 then
        monadLift (IO.sleep 0)
        singleQueuedRehome conn targetLoop (remaining - 1)
      else pure (.error error)
  | .ok moved => pure (.ok moved)

/-- Queue a best-effort close pump on one target worker's home lane after a close submission on
its loop: the action runs on that owner thread and applies the queued close with two non-blocking
loop pumps, and a refused push is ignored because the pump is auxiliary and best-effort. -/
private def scheduleSingleQueuedClosePump {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (worker : Nat) : IO Unit := do
  let item := LeanIn.Task.Item.ofAction do
    try
      let _ ← LeanIn.Runtime.npUvRunNowait
      let _ ← LeanIn.Runtime.npUvRunNowait
      pure ()
    catch _ => pure ()
  let _ ← LeanIn.Sched.Executor.tryPushHomeRaw executor worker
    (LeanIn.Task.Item.sendable item).val
  pure ()

/-- The targeted push to the acceptor executor's worker-0 lane: the installed home wake releases a
parked caller loop, and a refused push is offered to that executor's live owner-poll session. -/
private def singleQueuedAcceptorPush (acceptorExecutor : LeanIn.Runtime.Executor 256)
    (session : Nat) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    match ← LeanIn.Sched.Executor.tryPushHomeRaw acceptorExecutor 0
        (LeanIn.Task.Item.sendable item).val with
    | .accepted => pure ()
    | .refused =>
        LeanIn.Sched.Executor.offerOwnerItem acceptorExecutor session
          (LeanIn.Task.Item.sendable item).val

/-- Stop accepting through the listener's abort side when it is still accepting. The abort is
resolved through the targeted acceptor push, and a refusal is recorded rather than thrown so the
failing body still settles its handle. -/
private def SingleQueuedServingState.stopAccepting {cap : Nat}
    (state : SingleQueuedServingState cap) : IO Unit := do
  unless ← LeanIn.Runtime.Io.Listener.acceptWasStopped state.listener do
    try
      LeanIn.Runtime.Listener.abortAcceptForeign state.listener state.acceptPush
    catch error =>
      state.recordAbort error

/-- Close one connection and report a close failure as context after the original refusal. -/
private def singleQueuedCloseFailure (conn : LeanIn.Runtime.Conn)
    (failure : IO.Error) : IO IO.Error := do
  let closeFailure? : Option IO.Error ←
    try
      LeanIn.Runtime.Io.close conn
      pure none
    catch closeError => pure (some closeError)
  match closeFailure? with
  | none => pure failure
  | some closeError =>
      pure (.userError s!"{failure}; closing the accepted connection also failed: {closeError}")

/-- Finish one target-lane body: close the connection once, with a close failure taking precedence
over the body outcome, then record the first terminal failure and stop a parked accept before the
completion resolves. -/
private def singleQueuedFinishConnection {cap : Nat}
    (state : SingleQueuedServingState cap) (conn : LeanIn.Runtime.Conn)
    (outcome : Except IO.Error Unit) : IO (Except IO.Error Unit) := do
  let finalOutcome : Except IO.Error Unit ←
    try
      LeanIn.Runtime.Io.close conn
      pure outcome
    catch closeError => pure (.error closeError)
  match finalOutcome with
  | .error error =>
      state.recordTerminal error
      state.stopAccepting
  | .ok () => pure ()
  pure finalOutcome

/-- Fire every drained owner-poll item in order with its owning worker index, recording the first
firing failure. -/
private partial def singleQueuedFireItems (worker : Nat)
    (items : List LeanIn.Task.Item) (record : IO.Error → IO Unit) : IO Unit := do
  match items with
  | [] => pure ()
  | item :: rest =>
      let failed? : Except IO.Error Unit ←
        try
          item.fireWith worker
          pure (.ok ())
        catch error => pure (.error error)
      match failed? with
      | .ok () => pure ()
      | .error error => record error
      singleQueuedFireItems worker rest record

/-- Retire the acceptor owner-poll session once, firing any item it still holds with the owning
worker index and reporting the first error. -/
private def retireSingleQueuedOwnerPoll (acceptorExecutor : LeanIn.Runtime.Executor 256)
    (session : Nat) (retired : IO.Ref Bool) : IO (Option IO.Error) := do
  let already ← retired.modifyGet fun seen =>
    if seen then (true, true) else (false, true)
  if already then
    pure none
  else
    let drained? : Except IO.Error (List LeanIn.Task.Item) ←
      try
        let drained ← (LeanIn.Sched.Executor.endOwnerPoll acceptorExecutor session :
          BaseIO (List LeanIn.Task.Item))
        pure (.ok drained)
      catch error => pure (.error error)
    match drained? with
    | .error error => pure (some error)
    | .ok items =>
        let firstError ← IO.mkRef (none : Option IO.Error)
        singleQueuedFireItems 0 items fun error => do
          let current ← firstError.get
          if current.isNone then
            firstError.set (some error)
        firstError.get

/-- The target-owner-lane body task: forward the cached accepting-loop observation once, install
the delivery route on the direct view when one qualifies (with the general fallback otherwise),
drive the existing buffered connection machine inline, close the connection once, and settle the
acceptor's completion through the targeted push. -/
private def singleQueuedTargetBodyTask {cap : Nat} {Context : Type}
    (state : SingleQueuedServingState cap) (targetWorker : Nat)
    (moved : LeanIn.Runtime.Conn)
    (acceptedLoop : Except IO.Error (Option Nat))
    (cell : LeanIn.Task.Join (Except IO.Error Unit))
    (completionPush bodyPush : LeanIn.Task.Item → BaseIO Unit)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let delivered ← IO.mkRef (false : Bool)
    let settle (outcome : Except IO.Error Unit) (ctx' : LeanIn.Task.Ctx) : IO Unit := do
      delivered.set true
      let finalOutcome ← singleQueuedFinishConnection state moved outcome
      scheduleSingleQueuedClosePump state.executor targetWorker
      let _ ← LeanIn.Task.Join.resolveFirst? cell completionPush finalOutcome
      k () ctx'
    let observed : Except IO.Error Unit ←
      match acceptedLoop, onAccepted? with
      | .error error, _ => pure (.error error)
      | .ok _, none => pure (.ok ())
      | .ok loop?, some observe =>
          try
            observe loop?
            pure (.ok ())
          catch error => pure (.error error)
    match observed with
    | .error error => settle (.error error) ctx
    | .ok () =>
        let plan := LeanIn.Runtime.Io.directViewPlan moved (fun error => throw error)
        let planned : Except IO.Error (Option LeanIn.Runtime.Conn) ←
          try pure (.ok (← plan.run)) catch error => pure (.error error)
        match planned with
        | .error error => settle (.error error) ctx
        | .ok view? =>
            let published : Except IO.Error Unit ←
              try
                LeanIn.Runtime.Conn.setDelivery moved bodyPush bodyPush
                pure (.ok ())
              catch error => pure (.error error)
            match published with
            | .error error => settle (.error error) ctx
            | .ok () =>
                let conn : LeanIn.Runtime.Conn :=
                  match view? with
                  | some direct => direct
                  | none => moved
                let bodyCtx : LeanIn.Task.Ctx :=
                  { ctx with resumeShared := bodyPush, routeAt := fun _ => bodyPush }
                let machine :=
                  serveSharedConnectionMachine conn Context handlerContext handler requestLimits
                    onBodyFailure bodyPush telemetry?
                let finish (outcome : Except IO.Error Unit) (ctx' : LeanIn.Task.Ctx) : IO Unit :=
                  settle outcome ctx'
                try
                  machine.step finish bodyCtx
                catch error =>
                  if ← delivered.get then
                    throw error
                  else
                    settle (.error error) ctx⟩

/-- Read the fresh connection's accepting loop id once on the acceptor thread, choose the next
round-robin pool worker, rehome the fresh connection to that worker's carrier loop before any
I/O, and launch the buffered body task on that target worker. -/
private def singleQueuedLaunch {cap : Nat} {Context : Type}
    (state : SingleQueuedServingState cap)
    (conn : LeanIn.Runtime.Conn)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.EAsync IO.Error
      (Except IO.Error (LeanIn.Task.Task (Except IO.Error Unit))) := do
  let ordinal ← monadLift (state.nextOrdinal)
  let targetWorker : Nat := ordinal % state.poolWorkers
  let acceptedLoop : Except IO.Error (Option Nat) ←
    match onAccepted? with
    | none => pure (.ok none)
    | some _ =>
        monadLift (show IO (Except IO.Error (Option Nat)) from
          try pure (.ok (← LeanIn.Runtime.Conn.acceptedLoopId? conn))
          catch error => pure (.error error))
  let movedResult : Except IO.Error LeanIn.Runtime.Conn ←
    match state.carriers.loopFor? targetWorker with
    | none =>
        pure (.error (.userError
          s!"serveH1SingleQueuedBuffered: no carrier loop found for target worker {targetWorker}"))
    | some targetLoop =>
        singleQueuedRehome conn targetLoop 100000
  match movedResult with
  | .error error =>
      let failure ← monadLift (singleQueuedCloseFailure conn error)
      monadLift (state.recordTerminal failure)
      pure (.error failure)
  | .ok moved =>
      let cell ← monadLift (LeanIn.Task.Join.new : IO (LeanIn.Task.Join (Except IO.Error Unit)))
      let cancel ← monadLift (LeanIn.Task.Cancel.new : IO LeanIn.Task.Cancel)
      let bodyPush := singleQueuedHomePush state.executor targetWorker
      let task :=
        singleQueuedTargetBodyTask state targetWorker moved acceptedLoop cell state.acceptPush
          bodyPush handlerContext handler requestLimits onBodyFailure onAccepted? telemetry?
      let spawned : Except IO.Error (LeanIn.Task.Task Unit) ←
        monadLift (show IO (Except IO.Error (LeanIn.Task.Task Unit)) from
          try
            match ← LeanIn.Runtime.Spawn.spawnOn state.executor targetWorker task with
            | .ok handle => pure (.ok handle)
            | .error reason =>
                pure (.error (.userError
                  s!"serveH1SingleQueuedBuffered: target worker {targetWorker} refused the body launch: {reprStr reason}"))
          catch error => pure (.error error))
      match spawned with
      | .ok _ =>
          pure (.ok (⟨cell, cancel⟩ : LeanIn.Task.Task (Except IO.Error Unit)))
      | .error launchError =>
          let failure ← monadLift (singleQueuedCloseFailure moved launchError)
          monadLift (scheduleSingleQueuedClosePump state.executor targetWorker)
          monadLift (state.recordTerminal failure)
          pure (.error failure)

/-- Await every admitted queued body handle to its terminal and report the first body error in
list order. Every handle is awaited even after a failure. -/
private def drainSingleQueuedHandles
    (handles : List (LeanIn.Task.Task (Except IO.Error Unit))) :
    LeanIn.Task.EAsync IO.Error (Option IO.Error) :=
  handles.foldlM (fun first handle => do
    let outcome ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.await handle)
    match outcome with
    | .ok () => pure first
    | .error bodyError => pure (if first.isNone then some bodyError else first))
    (none : Option IO.Error)

/-- Close the route's listener at most once. -/
private def closeSingleQueuedListenerOnce (attempted : IO.Ref Bool)
    (listener : LeanIn.Runtime.Listener) : IO Unit := do
  let already ← attempted.modifyGet fun seen => (seen, true)
  unless already do
    LeanIn.Runtime.Listener.close listener

/-- Apply the calling loop's queued submissions twice, preserving both pump failures in order. -/
private def pumpSingleQueuedLoopTwice : IO (Option IO.Error) := do
  let once : IO (Option IO.Error) := do
    try
      let _ ← LeanIn.Runtime.npUvRunNowait
      pure none
    catch error => pure (some error)
  let first ← once
  let second ← once
  pure (combineSingleQueuedErrors [("loop pump 1", first), ("loop pump 2", second)])

/-- Accept queued connections until the count is reached, the accept loop is deliberately stopped,
or an accept or launch failure ends admission. Every admitted handle is kept for the drain. -/
private partial def serveSingleQueuedAcceptLoop {cap : Nat} {Context : Type}
    (hooks : LeanIn.Runtime.Hooks)
    (state : SingleQueuedServingState cap)
    (handlerContext : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (count? : Option Nat) (served : Nat)
    (handles : List (LeanIn.Task.Task (Except IO.Error Unit)))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.EAsync IO.Error (List (LeanIn.Task.Task (Except IO.Error Unit))) := do
  let reached : Bool :=
    match count? with
    | none => false
    | some limit => served >= limit
  if reached then
    pure handles
  else
    let accepted : Except IO.Error LeanIn.Runtime.Conn ←
      try
        pure (.ok (← LeanIn.Runtime.Listener.accept state.listener hooks))
      catch acceptError => pure (.error acceptError)
    match accepted with
    | .error acceptError =>
        let stopped : Bool ←
          monadLift (LeanIn.Runtime.Io.Listener.acceptWasStopped state.listener)
        if stopped then
          pure handles
        else do
          monadLift (state.recordTerminal acceptError)
          pure handles
    | .ok client =>
        let launched ← singleQueuedLaunch state client handlerContext handler requestLimits
          onBodyFailure onAccepted? telemetry?
        match launched with
        | .error _ => pure handles
        | .ok handle =>
            serveSingleQueuedAcceptLoop hooks state handlerContext handler requestLimits
              onBodyFailure onAccepted? count? (served + 1) (handle :: handles) telemetry?

/-- The route's serving program on the acceptor executor: accept, close the listener once,
drain every admitted body, retire the acceptor owner-poll session, and select the result with the
recorded terminal first, a drained body error next, and a listener-close failure appended to a
serving failure or reported alone. -/
private def serveSingleQueuedProgram {cap : Nat} {Context : Type}
    (hooks : LeanIn.Runtime.Hooks) (state : SingleQueuedServingState cap)
    (acceptorExecutor : LeanIn.Runtime.Executor 256) (session : Nat)
    (pollRetired : IO.Ref Bool)
    (closeAttempt : IO.Ref Bool) (handlerContext : Context)
    (handler : BufferedHandler Context) (requestLimits : RequestLimits)
    (count? : Option Nat) (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let handles ← serveSingleQueuedAcceptLoop hooks state handlerContext handler
    requestLimits onBodyFailure onAccepted? count? 0 [] telemetry?
  let closeFailure? : Option IO.Error ←
    monadLift (show IO (Option IO.Error) from
      try
        closeSingleQueuedListenerOnce closeAttempt state.listener
        pure none
      catch closeError => pure (some closeError))
  let bodyError? ← drainSingleQueuedHandles handles
  let pollFailure? ← monadLift (retireSingleQueuedOwnerPoll acceptorExecutor session pollRetired)
  match pollFailure? with
  | some error => monadLift (state.recordTerminal error)
  | none => pure ()
  let terminalError? ← monadLift state.terminalError?
  let abortError? ← monadLift state.abortError?
  let recordedError? : Option IO.Error :=
    match terminalError?, abortError? with
    | some terminalError, some abortError =>
        some (.userError s!"{terminalError}; stopping the listener also failed: {abortError}")
    | some terminalError, none => some terminalError
    | none, some abortError => some abortError
    | none, none => none
  let servingError? : Option IO.Error :=
    match recordedError?, bodyError? with
    | some recordedError, _ => some recordedError
    | none, some bodyError => some bodyError
    | none, none => none
  match servingError?, closeFailure? with
  | some servingError, some closeError =>
      throw (.userError s!"{servingError}; the listener close also failed: {closeError}")
  | some servingError, none => throw servingError
  | none, some closeError => throw closeError
  | none, none => pure ()

/-- Stop and join the route's started pool carriers, attempting the join even when the stop
fails and reporting the first failure. -/
private def stopAndJoinSingleQueuedCarriers {cap : Nat}
    (carriers : LeanIn.Runtime.Carriers cap) : IO (Option IO.Error) := do
  let stopFailure? : Option IO.Error ←
    try
      LeanIn.Runtime.Carriers.stop carriers
      pure none
    catch error => pure (some error)
  let joinFailure? : Option IO.Error ←
    try
      LeanIn.Runtime.Carriers.join carriers
      pure none
    catch error => pure (some error)
  match stopFailure?, joinFailure? with
  | some stopError, some joinError =>
      pure (some (.userError s!"{stopError}; joining the pool carriers also failed: {joinError}"))
  | some stopError, none => pure (some stopError)
  | none, some joinError => pure (some joinError)
  | none, none => pure none

/-- Stop the route's acceptor executor, reporting a failure as a value. -/
private def stopSingleQueuedAcceptor (executor : LeanIn.Runtime.Executor 256) :
    IO (Option IO.Error) := do
  try
    LeanIn.Sched.Executor.stop executor
    pure none
  catch error => pure (some error)

/-- Serve buffered HTTP/1 through one dedicated acceptor on the caller-owned loop and `n` queued
pool workers on the caller's executor. Topology is `single`, placement is `queued`, handler
contract is `buffered` over `BufferedHandler Context`, and protocol is `h1`.

The caller creates and owns `loop` and `executor` with `Runtime.withCarrierLoop` and calls this
route on the loop's owning thread. The route checks the calling thread's loop ownership and the
supplied loop's owner before binding, rejects `n = 0` and `n > Executor.workerCount executor` as
outer `IO.userError`s before binding or starting anything, binds `address` on `loop` with
`Runtime.Listener.bind`, announces the bound address and listener route once, and starts `n`
carriers on workers `0..n-1` of `executor`. The acceptor is a route-owned single-worker executor
whose worker `0` drives the accept program on the caller thread through `Runtime.runOn`; it is not
one of the `n` pool workers. Each accepted fresh connection is assigned round-robin to a pool
worker `w` in `0..n-1`, rehomed to that worker's carrier loop before any I/O, and its body task is
placed on that target worker's owner lane through `Spawn.spawnOn`. The task publishes the
target's home-lane delivery route on the connection, installs a direct view when one qualifies,
and drives the existing buffered connection machine inline; the handler and the buffered machine
therefore run on one of the `n` pool carriers while the caller thread keeps servicing the loop
and accepts. Body completion and refusal deliveries target the acceptor executor's worker-0 lane
through its installed home wake, falling back to its live owner-poll session, and the route
drains admitted bodies and retires that session before teardown.

Request parsing, refusals, keep-alive reuse and response policy are `serveH1SinglePinnedBuffered`'s buffered
semantics, with at most one final response per exchange and no handover. `RequestLimits` applies
to each request, `count?` bounds admissions, and `announce` reports the bound address and route
once before serving. When `onAccepted?` is `some observe`, each accepted connection calls public
`Conn.acceptedLoopId?` once on the acceptor thread before any rehome and invokes `observe` with
that cached value once on its pool body worker before serving; `none` performs no observation
call.

A connection-scoped failure is contained to that connection: the connection closes, the exact
error is reported once to the required `onBodyFailure`, and the route keeps serving with result
`.ok ()`. A failure raised by `onBodyFailure` itself becomes that connection body task's error
and is reported as the route's inner error; a body terminal error also stops accepting on an
unbounded route. A refused launch closes the accepted connection best-effort and records the
failure. The result precedence is: the first recorded accept, launch or body terminal failure
primary; otherwise a drained body error; a listener-close failure is appended to a serving
failure or is the error when serving otherwise succeeded. All attempted rollback/teardown
cleanup failures are preserved in order as context to a serving failure or as the inner error
when serving otherwise succeeded: the startup rollback preserves listener close, loop pump, and
acceptor stop; the driver failure preserves listener close, loop pump, carrier stop/join,
acceptor stop, and acceptor owner-poll retirement; and the final teardown preserves carrier
stop/join then acceptor stop. A bind-failure acceptor stop failure is appended as context to the
bind error. The route closes its listener
once, drains every admitted body
before returning, stops and joins its pool carriers, stops its acceptor executor, and returns
the stopped `Carriers cap` capability with the serving outcome. No `ServerContext` or caller
client pool is exposed: the handler is the caller's generic `Context` and may run on any of the
`n` pool workers. -/
def serveH1SingleQueuedBuffered {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context) (n : Nat)
    (address : Std.Net.SocketAddress) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  if n == 0 then
    throw (IO.userError singleQueuedZeroWorkersMessage)
  let workers := LeanIn.Sched.Executor.workerCount executor
  if n > workers then
    throw (IO.userError (singleQueuedExceedWorkersMessage n workers))
  unless ← LeanIn.Runtime.Io.ownsCarrierLoop do
    throw (IO.userError singleQueuedNoCarrierLoopMessage)
  let here := (← IO.getTID).toNat
  match ← loop.ownerTid? with
  | some owner =>
      if owner != here then
        throw (IO.userError (singleQueuedLoopOwnerMessage owner here))
  | none =>
      throw (IO.userError singleQueuedLoopUnownedMessage)
  let hooks ← LeanIn.Runtime.Hooks.new
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let acceptorExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let listener ←
    try
      LeanIn.Runtime.Listener.bind address
    catch bindError => do
      try
        LeanIn.Sched.Executor.stop acceptorExecutor
      catch stopError =>
        throw (.userError
          s!"{bindError}; stopping the acceptor executor also failed: {stopError}")
      throw bindError
  let closeAttempt ← IO.mkRef (false : Bool)
  let startup : Except IO.Error (LeanIn.Runtime.Carriers cap) ←
    try
      let boundAddress ← LeanIn.Runtime.Listener.sockName listener
      let route ← LeanIn.Runtime.Listener.routeOf listener
      announce boundAddress route
      let carriers ← LeanIn.Runtime.startCarriersFrom executor 0 n
      pure (.ok carriers)
    catch startupError => pure (.error startupError)
  match startup with
  | .error startupError =>
      let closeFailure? : Option IO.Error ←
        try
          closeSingleQueuedListenerOnce closeAttempt listener
          pure none
        catch closeError => pure (some closeError)
      let pumpFailure? ← pumpSingleQueuedLoopTwice
      let stopFailure? : Option IO.Error ←
        try
          LeanIn.Sched.Executor.stop acceptorExecutor
          pure none
        catch stopError => pure (some stopError)
      match combineSingleQueuedErrors
          [("listener close", closeFailure?), ("loop pump", pumpFailure?),
            ("acceptor stop", stopFailure?)] with
      | none => throw startupError
      | some cleanupError =>
          throw (.userError
            s!"{startupError}; the post-bind listener rollback also failed: {cleanupError}")
  | .ok carriers =>
      let session ← BaseIO.toIO (LeanIn.Sched.Executor.beginOwnerPoll acceptorExecutor)
      let acceptorPush := singleQueuedAcceptorPush acceptorExecutor session
      let state ← SingleQueuedServingState.new executor listener carriers n acceptorPush
      let pollRetired ← IO.mkRef (false : Bool)
      let program := serveSingleQueuedProgram hooks state acceptorExecutor session pollRetired
        closeAttempt handlerContext handler requestLimits count? onBodyFailure onAccepted? runtime?
      let servingResult : Except IO.Error (Except IO.Error Unit) ←
        try
          let outcome ← LeanIn.Runtime.runOn loop acceptorExecutor program
          pure (.ok outcome)
        catch driverError => pure (.error driverError)
      match servingResult with
      | .error driverError =>
          let closeFailure? : Option IO.Error ←
            try
              closeSingleQueuedListenerOnce closeAttempt listener
              pure none
            catch closeError => pure (some closeError)
          let pumpFailure? ← pumpSingleQueuedLoopTwice
          let carrierFailure? ← stopAndJoinSingleQueuedCarriers carriers
          let acceptorFailure? ← stopSingleQueuedAcceptor acceptorExecutor
          let pollFailure? ← retireSingleQueuedOwnerPoll acceptorExecutor session pollRetired
          match combineSingleQueuedErrors
              [("listener close", closeFailure?), ("loop pump", pumpFailure?),
                ("carrier stop/join", carrierFailure?), ("acceptor stop", acceptorFailure?),
                ("acceptor owner poll", pollFailure?)] with
          | none => throw driverError
          | some cleanupError =>
              throw (.userError s!"{driverError}; the route teardown also failed: {cleanupError}")
      | .ok outcome =>
          let carrierFailure? ← stopAndJoinSingleQueuedCarriers carriers
          let acceptorFailure? ← stopSingleQueuedAcceptor acceptorExecutor
          let teardownFailure? : Option IO.Error :=
            combineSingleQueuedErrors
              [("carrier stop/join", carrierFailure?), ("acceptor stop", acceptorFailure?)]
          let finalOutcome : Except IO.Error Unit :=
            match outcome, teardownFailure? with
            | .error servingError, some teardownError =>
                .error (.userError
                  s!"{servingError}; the route teardown also failed: {teardownError}")
            | .error servingError, none => .error servingError
            | .ok (), some teardownError => .error teardownError
            | .ok (), none => .ok ()
          pure (carriers, finalOutcome)

/-- Deprecated alias of `serveH1SingleQueuedBuffered`. -/
@[deprecated "use HttpServerLeanin.serveH1SingleQueuedBuffered" (since := "2026-12-20")]
def serveSingleQueuedBuffered {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context) (n : Nat)
    (address : Std.Net.SocketAddress) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH1SingleQueuedBuffered loop executor handlerContext n address handler
    requestLimits count? announce onBodyFailure onAccepted?

/-! ## The single-acceptor pinned streaming H1 route

  `serveH1SinglePinnedStreaming` serves streaming HTTP/1 on the caller's own carrier loop: one
  acceptor drives accepts on the caller loop's worker-0 owner lane, and every accepted connection
  is a `PinnedConn` body whose connection, body, request, handler, framing and send work stay on
  that owner lane, with no queued placement, no carrier group, and no cross-carrier migration. A
  generic, mismatched, unknown-length, chunked or close-delimited response body source's blocking
  `IO` work runs on the route's width-4 blocking pool; an exact attested eager fixed response is
  sent as one owner-lane head-and-body batch without touching that pool. -/

/-- Serve one accepted connection on the single-acceptor pinned streaming route: when
`onAccepted?` is `some observe`, read public `PinnedConn.acceptedLoopId?` once on the owner lane
and pass the result to `observe` before serving; then run the pinned streaming connection machine
over the request-body cursor (lazy `.empty` for a bodyless request, live for a bodyful one) and
finish each response through `finishResponsePinned`, with the caller's `PinnedStreamingHandler`
invoked for each request. A connection-scoped failure is contained:
the exact error is reported once to the required `onBodyFailure` on the owner lane and the body
returns normally, so the connection closes through `PinnedConn.serve`'s close-on-exit lifetime
while the route keeps serving. A throw from `observe` or from `onBodyFailure` itself is not
caught and propagates out of the connection body as the runtime's terminal body failure. -/
private def serveSinglePinnedStreamingConnection {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (context : Context) (handler : PinnedStreamingHandler Context)
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (pc : LeanIn.Runtime.PinnedConn)
    (telemetry? : Option ServerTelemetryRuntime := none) : LeanIn.Runtime.Pinned Unit := do
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      pinnedCallback pc (observe loop?)
  try
    handleConnectionPinned pool clock controls
      (fun head cursor => handler context { head := head, body := { next := cursor.next } })
      (fun head requestScan afterHead cursor response lifecycle? =>
        finishResponsePinned (ConnectionIo.raw pc) pool clock controls head requestScan afterHead
          cursor response lifecycle?)
      requestLimits
      (ConnectionIo.raw pc) ByteArray.empty {} telemetry?
  catch error =>
    pinnedCallback pc (onBodyFailure error)

/-- Serve streaming HTTP/1 on LeanIn's caller-owned pinned serving route. Protocol is `h1`,
topology is `single`, placement is `pinned`, and the handler contract is `streaming` over
`PinnedStreamingHandler Context`, with `n = 1`: one acceptor on the caller-owned `CarrierLoop` and worker
`0` on that same loop and thread.

The caller creates and owns `loop`, `executor` and `handlerContext` — with
`Runtime.withCarrierLoop` on the loop's owning thread — and calls this route there. The route
adopts LeanIn's public `Runtime.servePinned`: the caller loop and executor are checked before any
bind, the listener is bound and announced on that loop, every accepted connection is launched
non-blockingly as a `PinnedConn` body on worker `0`'s owner lane, and the runtime owns typed
pre-start refusals, stop-safe drain, listener close-once and the returned
`Except PinnedServeFailure Unit`. No carrier group, no carriers, no queued placement
(`Runtime.spawnShared`, `Runtime.startCarriersFrom` and `serveGroupCarriers` are not used), no
`ServerContext` and no caller client pool are created or exposed; the route starts no loop and
stops no executor.

`handler` receives the caller's own `handlerContext` and a live `PinnedRequest`: the parsed
request head and a `PinnedBodyReader` whose `next` pulls decoded request body pieces
incrementally on the connection's owner lane, not a buffered body read before dispatch. A
bodyless request takes the lazy `.empty afterHead` cursor, whose next observation is `.end`
without allocating a body cursor or taking an owner-lane bookkeeping leaf; a bodyful request
pulls through the live cursor. An exact attested eager fixed response sends its encoded head and
attested bytes in one owner-lane `PinnedConn.sendAllOnDeliverRoute` batch without opening a reader
or touching the route's blocking pool. A generic, mismatched, unknown-length, chunked or close-delimited
response source streams through the route's owned width-4 blocking pool: `openReader` and each
`next` pull run on the pool while the status and framing policy, head and body-piece sends,
response write ordering and keep-alive decisions stay on the owner lane, as on
`serveH1CarrierGroupPinnedStreaming`'s `PinnedStreamingHandler` contract. Request limits and refusals follow `serveH1CarrierGroupPinnedStreaming`: a request over the head-byte
or field-count cap is refused with `431`, a declared fixed body over the configured body cap is
refused with `413` before dispatch, malformed or duplicate framing is refused with `400`, and an
unsupported final transfer coding is refused with `501`. A chunked body that crosses the
configured body cap or a chunked trailer section that crosses the field-count cap after dispatch
suppresses the handler's response and closes the connection without a numeric status, as on
`serveH1CarrierGroupPinnedStreaming`'s streaming path. Keep-alive reuse and response policy are `serveH1CarrierGroupPinnedStreaming`'s.

`requestLimits` applies the route's request bounds; `count?` bounds accepts on the runtime
listener; `announce` receives the bound address and listener route once; `readControls` supplies
the route clock, stop arm and per-read deadline to the head and body reads (default: the route's
own live clock, no deadline, no stop arm). When `onAccepted?` is `some observe`, each accepted
connection reads public `PinnedConn.acceptedLoopId?` once on its owner lane and passes the result
to `observe`; a throw from `observe` propagates as a body failure and becomes the route's
`.error (.failed ...)`.

Failure containment follows the adapter's pinned routes. A handler failure, response-preparation
or informational `101` refusal, response-source failure, or request-body framing or transport
failure while serving one connection is contained to that connection: it writes no response byte
when it happens before commitment, closes the connection through `PinnedConn.serve`'s
close-on-exit lifetime, reports the exact `IO.Error` once to the required `onBodyFailure` on the
connection's owner lane, returns normally from the connection body, and the route keeps accepting
with result `.ok ()` (for a `count?`-bounded or stopped run). A throw from `onBodyFailure` itself
is not caught: it fails that connection body, so `Runtime.servePinned` stops accepting, drains
already-admitted bodies, and returns `.error (.failed callbackError)` with the callback's error.
Typed refusals (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`) and runtime failures
otherwise pass through unchanged; stop-drain and listener close-once semantics are
`Runtime.servePinned`'s. When an executor stop closes an awaited operation in flight (for example
a blocking-pool response source's `openReader` or `next`), that closed-settlement error is
contained like any other connection-scoped failure: it is reported once to `onBodyFailure`, the
connection closes, and the route still returns `.ok ()` after draining when no other error was
recorded.

After `Runtime.servePinned` returns or throws, the route attempts its blocking pool's
`shutdownAndWait` exactly once, which waits for every pool worker and is unbounded if a response
source job never returns. A pool shutdown failure is never swallowed: a throw from
`Runtime.servePinned` becomes an outer `IO.userError` keeping the original failure primary and
appending the pool shutdown error; a `.ok ()` result becomes `.error (.failed poolError)`; a
`.error (.failed cause)` result becomes `.error (.failed (.userError s!"{cause}; shutting down
the response-source blocking pool also failed: {poolError}"))`; and a `.error (.refused ...)`
result becomes an outer `IO.userError` naming both the refusal and the pool shutdown failure.
With a successful shutdown the runtime's result returns unchanged. -/
def serveH1SinglePinnedStreaming {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : PinnedStreamingHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  let (clock, controls) := resolveReadControls hooks readControls
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit :=
    fun pc =>
      serveSinglePinnedStreamingConnection pool clock controls requestLimits handlerContext
        handler onBodyFailure onAccepted? pc runtime?
  let outcome : Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit) ←
    try
      pure (.ok (← LeanIn.Runtime.servePinned loop executor hooks address count? announce body))
    catch servingError => pure (.error servingError)
  let shutdownFailure? : Option IO.Error ←
    try
      pool.shutdownAndWait
      pure none
    catch shutdownError => pure (some shutdownError)
  match outcome, shutdownFailure? with
  | .error servingError, some poolError =>
      throw (.userError
        s!"{servingError}; shutting down the response-source blocking pool also failed: {poolError}")
  | .error servingError, none => throw servingError
  | .ok (.ok ()), some poolError => pure (.error (.failed poolError))
  | .ok (.error (.failed cause)), some poolError =>
      pure (.error (.failed (.userError
        s!"{cause}; shutting down the response-source blocking pool also failed: {poolError}")))
  | .ok (.error (.refused refusal)), some poolError =>
      throw (.userError
        s!"the pinned serve route was refused ({reprStr refusal}); shutting down the response-source blocking pool also failed: {poolError}")
  | .ok result, none => pure result

/-- Deprecated alias of `serveH1SinglePinnedStreaming`. -/
@[deprecated "use HttpServerLeanin.serveH1SinglePinnedStreaming" (since := "2026-12-20")]
def serveSinglePinnedStreaming {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : PinnedStreamingHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {}) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) :=
  serveH1SinglePinnedStreaming loop executor handlerContext address handler
    requestLimits count? announce onBodyFailure onAccepted? readControls

/-- Serve one admitted connection on a streaming sink route with its chosen handler context:
the `onAccepted?` observation, per-request dispatch to the caller's `PinnedResponsePlanHandler`,
and failures contained to the connection and reported once to `onBodyFailure` are
`serveH1SinglePinnedStreaming`'s. Admission has already succeeded before this runs; the IP route
runs it directly and the Unix route after its credential read and context factory. -/
private def serveAdmittedStreamingSinkConnection {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (context : Context) (handler : PinnedResponsePlanHandler Context)
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (autoContinue : Bool)
    (pc : LeanIn.Runtime.PinnedConn)
    (telemetry? : Option ServerTelemetryRuntime := none) : LeanIn.Runtime.Pinned Unit := do
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      pinnedCallback pc (observe loop?)
  try
    handleConnectionPinned pool clock controls
      (fun head cursor => handler context
        { head := head, body := { next := cursor.nextStreaming } })
      (fun head requestScan afterHead cursor plan lifecycle? =>
        finishPlanPinned (ConnectionIo.raw pc) false pool clock controls requestLimits head
          requestScan afterHead cursor plan lifecycle?)
      requestLimits
      (ConnectionIo.raw pc) ByteArray.empty
      { answerMalformed := true, autoContinue? := some autoContinue }
      telemetry?
  catch error =>
    pinnedCallback pc (onBodyFailure error)

/-- Serve one accepted connection on the single-acceptor streaming sink route: the
`onAccepted?` observation, per-request dispatch to the caller's `PinnedResponsePlanHandler`, and
failures contained to the connection and reported once to `onBodyFailure` are
`serveH1SinglePinnedStreaming`'s. -/
private def serveSinglePinnedStreamingSinkConnection {Context : Type}
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (context : Context) (handler : PinnedResponsePlanHandler Context)
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (autoContinue : Bool)
    (pc : LeanIn.Runtime.PinnedConn)
    (telemetry? : Option ServerTelemetryRuntime := none) : LeanIn.Runtime.Pinned Unit := do
  serveAdmittedStreamingSinkConnection pool clock controls requestLimits context handler
    onBodyFailure onAccepted? autoContinue pc telemetry?

/-- Serve HTTP/1 response plans on LeanIn's caller-owned pinned serving route, with `n = 1`: one
acceptor on the caller-owned `CarrierLoop`, every accepted connection a `PinnedConn` body on
worker 0's owner lane, and `serveH1SinglePinnedStreaming`'s typed refusals, stop-safe drain,
listener close-once and failure containment. The handler receives a `PinnedStreamingRequest`
whose body cursor also exposes chunked request trailers before `end`, and returns a
`ResponsePlan`. A `.finite` plan is written by the existing response writer; a `.streaming` plan
commits and flushes its head before its producer runs against the opaque `ResponseSink`, driven
by the owner-lane `StreamJob` driver with its retained `Submitted` `PinnedConn.recvAsync` read wait,
retained `Submitted` `StreamJob.awaitOwner` job wait, and `selectOwner` loop, canceled/drained before
return, without submitting any streaming work
to the route's width-4 blocking pool. The blocking pool remains for finite `BodySource`
compatibility and is shut down after the route returns or throws exactly as in
`serveH1SinglePinnedStreaming`.

`Expect: 100-continue` is answered by the additive trailing optional
`autoContinue : Bool := true`. When it is `true` (the default), a bodyful request whose `Expect`
field lists the `100-continue` token (comma-split, trimmed, ASCII case-insensitive, the
`HttpServerLeanin.H1.expectsContinue` rule) is sent exactly `HttpServerLeanin.H1.continueBytes` on
the connection before the handler runs or its body cursor is built. When it is `false`, such a
request is answered before any body read, cursor allocation, or handler invocation with the final
`417` refusal (`Content-Length: 0`, one `Connection: close`, empty reason phrase) and the
connection closes, with no report to `onBodyFailure`. Admission runs first and unchanged, so a
`400`, `501`, `431` or `413` refusal is written and closed with no `100`; a bodyless request, an
unknown `Expect` token, or no `Expect` leaves the route's behavior unchanged with no `100` and no
`417`, and a bodyless request carrying `Expect` is not refused. No interim is written after a
final response head. -/
def serveH1SinglePinnedStreamingSink {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : PinnedResponsePlanHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  let (clock, controls) := resolveReadControls hooks readControls
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit :=
    fun pc =>
      serveSinglePinnedStreamingSinkConnection pool clock controls requestLimits
        handlerContext handler onBodyFailure onAccepted? autoContinue pc runtime?
  let outcome : Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit) ←
    try
      pure (.ok (← LeanIn.Runtime.servePinned loop executor hooks address count? announce body))
    catch servingError => pure (.error servingError)
  let shutdownFailure? : Option IO.Error ←
    try
      pool.shutdownAndWait
      pure none
    catch shutdownError => pure (some shutdownError)
  match outcome, shutdownFailure? with
  | .error servingError, some poolError =>
      throw (.userError
        s!"{servingError}; shutting down the response-source blocking pool also failed: {poolError}")
  | .error servingError, none => throw servingError
  | .ok (.ok ()), some poolError => pure (.error (.failed poolError))
  | .ok (.error (.failed cause)), some poolError =>
      pure (.error (.failed (.userError
        s!"{cause}; shutting down the response-source blocking pool also failed: {poolError}")))
  | .ok (.error (.refused refusal)), some poolError =>
      throw (.userError
        s!"the pinned serve route was refused ({reprStr refusal}); shutting down the response-source blocking pool also failed: {poolError}")
  | .ok result, none => pure result

/-- The typed pre-start checks `LeanIn.Net.Unix.servePinnedListener` applies before it announces,
launches a body, or closes a supplied listener, checked before the Unix route binds its own
listener so a refused start announces nothing, runs no body, and leaves no bound path behind. -/
private def unixServePreflightRefusal {cap : Nat}
    (loop : LeanIn.Runtime.Io.CarrierLoop) (executor : LeanIn.Runtime.Executor cap) :
    IO (Option LeanIn.Runtime.PinnedServeRefusal) := do
  let callerTid := (← IO.getTID).toNat
  match ← loop.ownerTid? with
  | none => return some .nonOwner
  | some owner =>
      if owner != callerTid then
        return some .nonOwner
  unless ← LeanIn.Runtime.Io.ownsCarrierLoop do
    return some .unregisteredThread
  if ← LeanIn.Sched.Executor.isStopping executor then
    return some .stoppedLane
  return none

/-- Bind the caller's Unix-domain path listener on the caller-owned loop and serve it through
`LeanIn.Net.Unix.servePinnedListener`. The exact bound path bytes from the listener's `sockName`
are captured for `ConnectionFacts`; each accepted connection reads its peer credentials once on
the owner lane before any head read, context factory, or `onAccepted?`, fails closed through
`onConnectionFailure` on a typed credential error or a throwing factory, and otherwise enters
the shared admitted connection driver with the chosen context. -/
private def serveUnixStreamingSinkListener {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (hooks : LeanIn.Runtime.Hooks)
    (handlerContext : Context)
    (path : ByteArray)
    (handler : PinnedResponsePlanHandler Context)
    (requestLimits : RequestLimits)
    (count? : Option Nat)
    (announce : ByteArray → LeanIn.Runtime.ListenerRoute → IO Unit)
    (pool : LeanIn.Runtime.BlockingPool) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (autoContinue : Bool)
    (connectionContext? : Option (Admission.ConnectionFacts → Context → IO Context))
    (onConnectionFailure : IO.Error → IO Unit)
    (telemetry? : Option ServerTelemetryRuntime)
    (credentialReader? : Option (LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned
      (Except LeanIn.Net.Unix.PeerCredentialsError LeanIn.Net.Unix.PeerCredentials))) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) := do
  match ← unixServePreflightRefusal loop executor with
  | some refusal => pure (.error (.refused refusal))
  | none =>
      let bindComputation : LeanIn.Task.EAsync IO.Error
          (LeanIn.Net.Unix.Listener × ByteArray) := do
        let listener ← LeanIn.Net.Unix.listener.bind path
        let boundPath ← LeanIn.Net.Unix.listener.sockName listener
        pure (listener, boundPath)
      let bound : Except IO.Error (LeanIn.Net.Unix.Listener × ByteArray) ←
        LeanIn.Runtime.runOn loop executor bindComputation
      match bound with
      | .error bindError => throw bindError
      | .ok (listener, boundPath) =>
          let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit := fun pc => do
            let credentialOutcome ←
              match credentialReader? with
              | some reader => reader pc
              | none => LeanIn.Net.Unix.pinnedPeerCredentials pc
            match credentialOutcome with
            | .error credentialError =>
                pinnedCallback pc
                  (onConnectionFailure (Admission.peerCredentialsError credentialError))
            | .ok peerCredentials => do
                let facts : Admission.ConnectionFacts :=
                  { path := boundPath, peerCredentials := peerCredentials }
                let contextOutcome : Except IO.Error Context ←
                  match connectionContext? with
                  | none => pure (.ok handlerContext)
                  | some factory =>
                      try
                        pure (.ok (← pinnedCallback pc (factory facts handlerContext)))
                      catch error => do
                        pinnedCallback pc (onConnectionFailure error)
                        pure (.error error)
                match contextOutcome with
                | .error _ => pure ()
                | .ok context =>
                    serveAdmittedStreamingSinkConnection pool clock controls requestLimits
                      context handler onBodyFailure onAccepted? autoContinue pc telemetry?
          LeanIn.Net.Unix.servePinnedListener loop executor hooks listener count? announce body

/-- Serve HTTP/1 response plans on LeanIn's caller-owned pinned serving route over a filesystem
Unix-domain socket, with `n = 1`: the route binds `path` on the caller-owned `CarrierLoop` and
serves it through `LeanIn.Net.Unix.servePinnedListener`, with one acceptor on worker 0's owner
lane, the same handler/plan, request-limit, refusal, keep-alive, `autoContinue`, streaming-sink,
lifecycle and cancellation semantics as `serveH1SinglePinnedStreamingSink`, and the route's
width-4 blocking pool shut down after the route returns or throws with the same error wrapping.
`announce` receives the exact bound `ByteArray` path and the listener route once; no IP address
or port is queried or fabricated, and `telemetry?` carries no address or port.

At each accepted connection's body entry, on the connection's owner lane and before any head
read, context factory, or `onAccepted?`, the route reads the connection's peer credentials once
— through `credentialReader?` when supplied, otherwise through
`LeanIn.Net.Unix.pinnedPeerCredentials`. A typed credential error is mapped by
`HttpServerLeanin.Admission.peerCredentialsError` and reported once to the required
`onConnectionFailure`; the connection then fails closed: zero response bytes, no head or request
parse, no factory, no `onAccepted?`, no handler, no `onBodyFailure`, and no request or limit
lifecycle, with the connection body returning normally so siblings keep serving. On credential
success it builds `HttpServerLeanin.Admission.ConnectionFacts` from the exact bound path bytes and
the credentials, then, when `connectionContext? = some factory`, runs `factory facts handlerContext`
in `IO` on the connection's owner lane once per connection; a factory throw reports that exact
`IO.Error` once to `onConnectionFailure` and fails closed identically. `connectionContext? = none`
keeps the static `handlerContext` unchanged. A throw from `onConnectionFailure` itself is not
caught: it fails the connection body and surfaces as the route's `.error (.failed callbackError)`
after drain, matching the existing callback-error precedence. -/
def serveH1SinglePinnedStreamingSinkUnix {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (path : ByteArray)
    (handler : PinnedResponsePlanHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none)
    (announce : ByteArray → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (connectionContext? : Option (Admission.ConnectionFacts → Context → IO Context) := none)
    (onConnectionFailure : IO.Error → IO Unit)
    (telemetry? : Option ServerTelemetry := none)
    (credentialReader? : Option (LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned
      (Except LeanIn.Net.Unix.PeerCredentialsError LeanIn.Net.Unix.PeerCredentials)) := none) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  let (clock, controls) := resolveReadControls hooks readControls
  let outcome : Except IO.Error (Except LeanIn.Runtime.PinnedServeFailure Unit) ←
    try
      pure (.ok (← serveUnixStreamingSinkListener loop executor hooks handlerContext path
        handler requestLimits count? announce pool clock controls onBodyFailure onAccepted?
        autoContinue connectionContext? onConnectionFailure runtime? credentialReader?))
    catch servingError => pure (.error servingError)
  let shutdownFailure? : Option IO.Error ←
    try
      pool.shutdownAndWait
      pure none
    catch shutdownError => pure (some shutdownError)
  match outcome, shutdownFailure? with
  | .error servingError, some poolError =>
      throw (.userError
        s!"{servingError}; shutting down the response-source blocking pool also failed: {poolError}")
  | .error servingError, none => throw servingError
  | .ok (.ok ()), some poolError => pure (.error (.failed poolError))
  | .ok (.error (.failed cause)), some poolError =>
      pure (.error (.failed (.userError
        s!"{cause}; shutting down the response-source blocking pool also failed: {poolError}")))
  | .ok (.error (.refused refusal)), some poolError =>
      throw (.userError
        s!"the pinned serve route was refused ({reprStr refusal}); shutting down the response-source blocking pool also failed: {poolError}")
  | .ok result, none => pure result

/-! ## The carrier-group pinned buffered route

  `serveH1CarrierGroupPinnedBuffered` serves buffered HTTP/1 on LeanIn's pinned group-carrier route: each
  accepted connection is a `PinnedConn` body owned by the accepting carrier's owner lane, with no
  queued placement, no shared inject, no cross-carrier migration, and no route-owned blocking
  pool. The buffered request and response semantics are `serveH1SinglePinnedBuffered`'s; the connection loop and its
  head/body/response helpers run directly in `Pinned` on the owner lane, and the handler's `EAsync`
  runs under the connection route's own operation context and owner push. -/

/-- Build the buffered route's handler request from its parsed head and buffered body reader. -/
private def bufferedRequest (head : Http.H1.RequestHead) (body : Http.BodyReader) :
    Http.Server.Request :=
  { head := head, body := body }

/-- The per-connection state of the buffered pinned route, held in one unpublished
`OwnerLaneCell` accessed only on the connection's owner lane: the first post-settlement fatal
handler failure, the current handler request's generation, pending flag, outcome, suspended
handler resume callback and post-settlement deferred items, and the owner worker index used to
fire deferred items. Once the connection ends, the cell is published so its shell finalizer may
release a stored value off the owner thread. -/
private structure BufferedConnectionState where
  /-- The first post-settlement raw handler throw observed on this connection. -/
  fatal : Option IO.Error := none
  /-- The current handler request's generation; an item from an earlier generation is late. -/
  generation : Nat := 0
  /-- Whether the current handler request has not settled yet. -/
  pending : Bool := false
  /-- The settled current handler outcome, when one arrived. -/
  outcome : Option (Except IO.Error Http.Server.Response) := none
  /-- The suspended-handler owner-lane resume callback, once a request parked on one. -/
  resume? : Option (Except IO.Error Http.Server.Response → IO Unit) := none
  /-- Raw items a settled handler scheduled, drained on the owner lane before the response. -/
  deferred : List LeanIn.Task.Item := []
  /-- The connection's owner worker index, read from the handler context. -/
  ownerWorker : Nat := 0
  /-- The owner-lane-bound connection obtained once at connection start through `route.run`, so
  the handler's operation context carries the connection owner's firing identity. -/
  ownerPc? : Option LeanIn.Runtime.PinnedConn := none

private instance : Nonempty BufferedConnectionState :=
  ⟨{ }⟩

/-- Record the first post-settlement fatal handler failure on the connection, never replacing an
earlier one. -/
private def recordBufferedFatal
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState)
    (error : IO.Error) : IO Unit := do
  let state : BufferedConnectionState ← liftM stateCell.get
  match state.fatal with
  | some _ => pure ()
  | none => liftM (stateCell.set { state with fatal := some error })

/-- Fire the post-settlement items a handler scheduled while the connection still owns its owner
lane, in scheduling order, as one owner-lane drain. A cancelled item is skipped, as the owner
lane's own item firing skips steps of a cancelled token. -/
private partial def drainBufferedDeferred
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState) : IO Unit := do
  let state : BufferedConnectionState ← liftM stateCell.get
  match state.deferred with
  | [] => pure ()
  | item :: rest =>
      liftM (stateCell.set { state with deferred := rest })
      if ← LeanIn.Task.Item.cancelled item then
        drainBufferedDeferred stateCell
      else
        item.act state.ownerWorker
        drainBufferedDeferred stateCell

/-- Buffer a complete request body on the connection's owner lane: the buffered route's
incremental decoder over `PinnedConn.recvWithPinned` under the route's clock and per-call
controls, retaining every decoded piece and checking each against the configured body cap before
it is kept. The bytes beyond the completed body are returned for the next request, and a trailer
section over the field cap is `.trailerLimit`, which the route refuses before dispatch. A
malformed or truncated body, an over-cap body, and a receive failure are the route's connection
error. -/
private partial def bufferBodyPinned
    (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (requestLimits : RequestLimits)
    (state : Http.Wire.RequestBody.State)
    (input : ByteArray)
    (pieces : Array ByteArray)
    (received : Nat)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned BufferedBody := do
  match Http.Wire.RequestBody.step requestLimits.wire state input with
  | .data bytes next =>
      match telemetry? with
      | none => pure ()
      | some lifecycle =>
          pinnedLiftIO pc (lifecycle.addRequestBytes
            (bufferedAdmittedBytes requestLimits received bytes))
      match checkBodyLimit? requestLimits received bytes with
      | some error => throw error
      | none =>
          bufferBodyPinned pc clock controls requestLimits next ByteArray.empty
            (pieces.push bytes) (received + bytes.size) telemetry?
  | .completed bytes _trailers rest =>
      match telemetry? with
      | none => pure ()
      | some lifecycle =>
          pinnedLiftIO pc (lifecycle.addRequestBytes
            (bufferedAdmittedBytes requestLimits received bytes))
      match checkBodyLimit? requestLimits received bytes with
      | some error => throw error
      | none => pure (.ok (Http.Wire.concatBytes (pieces.push bytes)) rest)
  | .needMore next =>
      match ← recvControlledPinned pc clock controls with
      | .ok (some (some bytes)) =>
          bufferBodyPinned pc clock controls requestLimits next bytes pieces received telemetry?
      | .ok (some none) =>
          match Http.Wire.RequestBody.endOfInput next with
          | .completed bytes _trailers rest =>
              match telemetry? with
              | none => pure ()
              | some lifecycle =>
                  pinnedLiftIO pc (lifecycle.addRequestBytes
                    (bufferedAdmittedBytes requestLimits received bytes))
              match checkBodyLimit? requestLimits received bytes with
              | some error => throw error
              | none =>
                  pure (.ok (Http.Wire.concatBytes (pieces.push bytes)) rest)
          | .error error =>
              throw (.userError
                s!"request body framing refused: {reprStr error}")
          | _ =>
              throw (.userError
                "the request body decoder did not complete at end of input")
      | .ok none =>
          throw (.userError "the request body read expired")
      | .error .deadline =>
          throw (.userError "the request body read expired")
      | .error .cancelled =>
          throw (.userError "the request body read was stopped")
      | .error .closed =>
          throw (.userError
            "the request body read found the connection closed")
      | .error (.io message) =>
          throw (.userError
            s!"the connection failed while reading the request body: {message}")
      | .error error =>
          throw (.userError
            s!"the connection failed while reading the request body: {netMessage error}")
  | .error (.tooManyHeaderFields _) => pure .trailerLimit
  | .error error =>
      throw (.userError s!"request body framing refused: {reprStr error}")

/-- Bind the connection's owner-lane context once through the connection route's own runner: the
route places one body step on the accepting owner lane and hands that step the `PinnedConn` with
the fired owner-lane context bound into it. The bound connection is captured in the connection's
owner-lane cell and used for the handler's operation context, so the handler observes the route's
owner lane and worker while the direct request loop keeps using its connection value. This runs
once per connection before the request loop, not per request. -/
private def bindBufferedOwnerContext
    (pc : LeanIn.Runtime.PinnedConn)
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState) :
    LeanIn.Runtime.Pinned Unit := do
  let route := LeanIn.Runtime.PinnedConn.route pc
  let outcome : Except IO.Error Unit ←
    route.run fun boundPc =>
      ⟨fun k ctx => do
        let state : BufferedConnectionState ← liftM stateCell.get
        liftM (stateCell.set { state with ownerPc? := some boundPc })
        k (.ok ()) ctx⟩
  match outcome with
  | .ok () => pure ()
  | .error error => throw error

/-- Step one buffered handler on the accepting connection's owner lane under the connection
route's operation context: the handler computation's scheduling routes come from the route's owner
push, and every raw item throw arbitrated on the request's owner-lane slot is contained to the
request by settling its slot with the exact error. A raw throw while the handler is still pending
settles the slot with the exact error and sets the request cancel token. A raw throw raised after
the handler already delivered its outcome — synchronously from the step or from a scheduled wrapped
item — is a post-settlement route-fatal failure: it is recorded in the connection's `fatal` and
never delivered to `onBodyFailure`. A synchronous completion settles the owner-lane slot in the
first step and needs no mutex, condition variable, await leaf or stop registration; an item or
completion delivered on another thread is routed back to the owner lane through the connection's
owner push. A settled handler's scheduled items are deferred to an owner-lane drain so they fire
before the response, preserving their ordering and raw-throw arbitration. -/
private def startBufferedHandlerPinned {Context : Type}
    (pc : LeanIn.Runtime.PinnedConn)
    (context : Context) (handler : BufferedHandler Context)
    (request : Http.Server.Request)
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState)
    (gen : Nat) (ownerTid : UInt64)
    (local? : Option LeanIn.Task.Local := none) :
    IO (Except IO.Error Unit) := do
  let boundState : BufferedConnectionState ← liftM stateCell.get
  let handlerPc : LeanIn.Runtime.PinnedConn := boundState.ownerPc?.getD pc
  let route := LeanIn.Runtime.PinnedConn.route handlerPc
  let basePush := ownerPush handlerPc
  let cancel ← LeanIn.Task.Cancel.new
  let deliverOnOwner (outcome : Except IO.Error Http.Server.Response) : IO Unit := do
    let state : BufferedConnectionState ← liftM stateCell.get
    if state.generation == gen && state.pending then
      match state.resume? with
      | some resume =>
          liftM (stateCell.set
            { state with pending := false, outcome := some outcome, resume? := none })
          resume outcome
      | none =>
          liftM (stateCell.set
            { state with pending := false, outcome := some outcome })
    else
      pure ()
  let settleFailure (error : IO.Error) : IO Unit := do
    let state : BufferedConnectionState ← liftM stateCell.get
    if state.generation == gen && state.pending then
      LeanIn.Task.Cancel.set cancel
      match state.resume? with
      | some resume =>
          liftM (stateCell.set
            { state with
              pending := false,
              outcome := some (.error error),
              resume? := none })
          resume (.error error)
      | none =>
          liftM (stateCell.set
            { state with pending := false, outcome := some (.error error) })
    else
      recordBufferedFatal stateCell error
  let deliver (outcome : Except IO.Error Http.Server.Response) : IO Unit := do
    let tid ← IO.getTID
    if tid == ownerTid then
      deliverOnOwner outcome
    else
      let action : IO Unit := deliverOnOwner outcome
      let item : LeanIn.Task.Item := LeanIn.Task.Item.ofAction action
      liftM (basePush item)
  let wrapItem (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
    { item with act := fun index => do
        try
          item.act index
        catch error =>
          settleFailure error }
  let push (item : LeanIn.Task.Item) : BaseIO Unit := do
    let wrapped := wrapItem item
    let tid ← IO.getTID
    if tid == ownerTid then
      let state ← stateCell.get
      if state.generation == gen && !state.pending then
        stateCell.set { state with deferred := state.deferred ++ [wrapped] }
      else
        basePush wrapped
    else
      basePush wrapped
  let ctx := route.opCtx cancel push
  let ownerWorker := (LeanIn.Task.Ctx.worker? ctx).getD 0
  let state : BufferedConnectionState ← liftM stateCell.get
  liftM (stateCell.set { state with ownerWorker := ownerWorker })
  let baseComputation : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
    handler context request
  let computation : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
    match local? with
    | some localCtx => LeanIn.Task.Async.withLocal localCtx baseComputation
    | none => baseComputation
  try
    computation.step
      (fun outcome _ctx' => do
        deliver outcome)
      ctx
    pure (.ok ())
  catch error =>
    let state : BufferedConnectionState ← liftM stateCell.get
    if state.generation == gen && state.pending then
      LeanIn.Task.Cancel.set cancel
      match state.resume? with
      | some resume =>
          liftM (stateCell.set
            { state with
              pending := false,
              outcome := some (.error error),
              resume? := none })
          resume (.error error)
      | none =>
          liftM (stateCell.set
            { state with pending := false, outcome := some (.error error) })
      pure (.ok ())
    else
      recordBufferedFatal stateCell error
      pure (.error error)

/-- Park one suspended buffered handler on the connection's owner-lane await fallback: the
callback registers the owner-lane resume on the connection's cell and `PinnedConn.awaitLeaf` returns
the handler outcome to the connection's pinned step on the owner lane. This path is taken only
when the handler did not settle during its first step, so a synchronous handler completes through
the owner-lane slot without a leaf registration, mutex or condition variable. -/
private def awaitBufferedHandlerOutcome
    (pc : LeanIn.Runtime.PinnedConn)
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState)
    (gen : Nat) :
    LeanIn.Runtime.Pinned (Except IO.Error Http.Server.Response) := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let state : BufferedConnectionState ← liftM stateCell.get
    if state.generation == gen && state.pending then
      liftM (stateCell.set
        { state with resume? := some (fun outcome => resume (.value outcome)) })
    else
      match state.outcome with
      | some outcome => resume (.value outcome)
      | none =>
          resume (.error (.userError "the buffered handler completion was lost"))
  match result with
  | .value outcome => pure outcome
  | .error error => throw error
  | .abort error => throw error

/-- Invoke one buffered handler directly on the connection's owner lane: bump the connection
slot's handler generation, start the handler through `startBufferedHandlerPinned`, drain any item a
settled handler deferred, and return the handler's outcome. A handler that settled during its
first step is read from the owner-lane slot with no mutex, condition variable, await leaf or stop
registration; a handler that suspended parks on the bounded owner-lane `awaitLeaf` fallback until
its outcome returns to the owner lane. A recorded post-settlement fatal failure is rethrown so the
connection body surfaces it as the group route's exact error instead of reporting it to
`onBodyFailure`. -/
private def invokeBufferedHandlerPinned
    (pc : LeanIn.Runtime.PinnedConn)
    (Context : Type)
    (context : Context)
    (handler : BufferedHandler Context)
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState)
    (ownerTid : UInt64)
    (request : Http.Server.Request)
    (local? : Option LeanIn.Task.Local := none) :
    LeanIn.Runtime.Pinned (Except IO.Error Http.Server.Response) := do
  let gen ← pinnedLiftIO pc do
    let state : BufferedConnectionState ← liftM stateCell.get
    let gen := state.generation + 1
    liftM (stateCell.set { state with
      generation := gen, pending := true, outcome := none, resume? := none })
    pure gen
  let started : Except IO.Error Unit ←
    pinnedLiftIO pc
      (startBufferedHandlerPinned pc context handler request stateCell gen ownerTid local?)
  let (pending, outcomeOpt, fatalAfterStart?) ← pinnedLiftIO pc do
    drainBufferedDeferred stateCell
    let state : BufferedConnectionState ← liftM stateCell.get
    pure (state.pending, state.outcome, state.fatal)
  match started with
  | .error error =>
      match fatalAfterStart? with
      | some fatalError => throw fatalError
      | none => throw error
  | .ok () =>
      match fatalAfterStart? with
      | some fatalError => throw fatalError
      | none =>
          if !pending then
            match outcomeOpt with
            | some outcome => pure outcome
            | none =>
                throw (.userError "the buffered handler completion was lost")
          else
            let outcome ← awaitBufferedHandlerOutcome pc stateCell gen
            let fatalAfter? ← pinnedLiftIO pc do
              drainBufferedDeferred stateCell
              let state : BufferedConnectionState ← liftM stateCell.get
              pure state.fatal
            match fatalAfter? with
            | some fatalError => throw fatalError
            | none => pure outcome

/-- Prepare and write one buffered final response directly on the connection's owner lane: the
shared buffered preparation drains the response body before the head declares its size and runs
through the synchronous owner-lane `liftIO`, and the response chunks go out as one direct
owner-lane `PinnedConn.sendOnDeliverRoute` or `PinnedConn.sendAllOnDeliverRoute` batch. Returns
whether the connection remains reusable. A preparation or send failure is the route's connection
error. -/
private def respondBufferedPinned
    (pc : LeanIn.Runtime.PinnedConn)
    (method : Http.Method)
    (reuseRequest? : Option RequestHeadScan)
    (response : Http.Server.Response)
    (telemetry? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned Bool := do
  let preparedResult : Except IO.Error PreparedResponse :=
    ← pinnedLiftIO pc (prepareResponseBuffered method reuseRequest? response)
  match preparedResult with
  | .error error => throw error
  | .ok prepared =>
      (match prepared.chunks.size with
      | 0 => pure ()
      | 1 => pinnedSend pc prepared.chunks[0]!
      | _ => pinnedSendAll pc prepared.chunks)
      match telemetry? with
      | none => pure ()
      | some state =>
          if prepared.bodyBytes != 0 then
            pinnedLiftIO pc (state.addResponseBytes prepared.bodyBytes)
      pure prepared.persist

/-- Start one request lifecycle on the pinned buffered route's owner lane; inert allocates nothing
and reads no clock. -/
private def startServerLifecyclePinned (pc : LeanIn.Runtime.PinnedConn)
    (runtime? : Option ServerTelemetryRuntime)
    (makeStart : Nat → ServerStart) :
    LeanIn.Runtime.Pinned (Option ServerLifecycleState) :=
  match runtime? with
  | none => pure none
  | some runtime => some <$> pinnedLiftIO pc (runtime.startRequest makeStart)

/-- Prepare, write and complete one buffered response on the pinned route: the terminal outcome is
the response status after the send succeeds, a preparation failure is `.failure .handler`, and a
send failure is `.failure .transport`. -/
private def respondBufferedAndCompletePinned
    (pc : LeanIn.Runtime.PinnedConn)
    (telemetry? : Option ServerLifecycleState)
    (method : Http.Method)
    (reuseRequest? : Option RequestHeadScan)
    (response : Http.Server.Response) :
    LeanIn.Runtime.Pinned Bool := do
  match telemetry? with
  | none => respondBufferedPinned pc method reuseRequest? response none
  | some state =>
      try
        let persist ← respondBufferedPinned pc method reuseRequest? response (some state)
        pinnedLiftIO pc (state.complete (.response response.status))
        pure persist
      catch error =>
        pinnedLiftIO pc (state.complete (serverBufferedFailureOutcome error))
        throw error

/-- Serve one accepted connection on the pinned buffered route directly on the connection's owner
lane: read one request head, apply the buffered refusal policy, buffer a body-bearing request's
complete body before dispatch, step the handler on the accepting owner lane, prepare and drain
the buffered response, write it as one direct owner-lane send batch, and reuse the connection for
the next request when the route's policy leaves it reusable. Each head read and body read goes
through `PinnedConn.recvWithPinned` under the route's clock and per-call controls, bookkeeping
through `PinnedConn.liftIO`, and each response through `PinnedConn.sendOnDeliverRoute` or
`PinnedConn.sendAllOnDeliverRoute`; a reusable exchange recurses with the request's rest bytes. -/
private partial def handleConnectionBufferedPinned
    (pc : LeanIn.Runtime.PinnedConn)
    (Context : Type)
    (context : Context)
    (handler : BufferedHandler Context)
    (requestLimits : RequestLimits)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (stateCell : LeanIn.Runtime.OwnerLaneCell BufferedConnectionState)
    (ownerTid : UInt64)
    (pending : ByteArray)
    (telemetry? : Option ServerTelemetryRuntime := none) : LeanIn.Runtime.Pinned Unit := do
  let headRead : Except IO.Error HeadRead ←
    match telemetry? with
    | none => pure (.ok (← readHeadPinned (ConnectionIo.raw pc) clock controls
        requestLimits pending))
    | some runtime =>
        try
          pure (.ok (← readHeadPinned (ConnectionIo.raw pc) clock controls
            requestLimits pending))
        catch error => do
          let lifecycle ← pinnedLiftIO pc (runtime.startRequest fun id =>
            { requestId := id, parseRefusal := true })
          pinnedLiftIO pc (lifecycle.complete (serverBufferedFailureOutcome error))
          pure (.error error)
  match headRead with
  | .error error => throw error
  | .ok headResult =>
    match headResult with
    | .endOfConnection => pure ()
    | .malformed error =>
        let lifecycle? ←
          match telemetry? with
          | none => pure none
          | some runtime =>
              startServerLifecyclePinned pc (some runtime) fun id =>
                { requestId := id, parseRefusal := true }
        completeServerLifecycle? lifecycle? (.failure .parse)
        throw (.userError s!"malformed request head: {reprStr error}")
    | .limit =>
        let lifecycle? ←
          match telemetry? with
          | none => pure none
          | some runtime =>
              startServerLifecyclePinned pc (some runtime) fun id =>
                { requestId := id, parseRefusal := true }
        let _persist ← respondBufferedAndCompletePinned pc lifecycle? .get none
          headLimitRefusal
        pure ()
    | .ok head afterHead =>
        let headValue : Http.H1.RequestHead := head
        let afterHeadBytes : ByteArray := afterHead
        let lifecycle? ←
          match telemetry? with
          | none => pure none
          | some runtime =>
              startServerLifecyclePinned pc (some runtime) fun id =>
                { requestId := id
                  parseRefusal := false
                  method := some headValue.method
                  routeTemplate := runtime.config.routeTemplate headValue
                  headers := serverStartHeaders headValue }
        let requestScan : RequestHeadScan := requestHeadScan headValue
        match requestScan.refusal? with
        | some status =>
            let refusalStatus : Http.Status := status
            let _persist ←
              respondBufferedAndCompletePinned pc lifecycle? headValue.method none
                (refusalResponse headValue refusalStatus)
            pure ()
        | .none =>
            match requestScan.fixedBodyOverLimit requestLimits with
            | true =>
                let _persist ←
                  respondBufferedAndCompletePinned pc lifecycle? headValue.method none
                    (refusalResponse headValue { code := 413 })
                pure ()
            | false =>
                match requestScan.bodyless with
                | true =>
                    let reader : Http.BodyReader := emptyBodyReader
                    let request : Http.Server.Request := bufferedRequest headValue reader
                    let local? :=
                      match lifecycle? with
                      | none => none
                      | some state => state.local?
                    let handled ←
                      try
                        invokeBufferedHandlerPinned pc Context context handler stateCell
                          ownerTid request local?
                      catch error => do
                        completeServerLifecycle? lifecycle? (.failure .handler)
                        throw error
                    match handled with
                    | .error error =>
                        completeServerLifecycle? lifecycle? (.failure .handler)
                        throw error
                    | .ok response =>
                        let responseValue : Http.Server.Response := response
                        let persist ←
                          respondBufferedAndCompletePinned pc lifecycle? headValue.method
                            (some requestScan) responseValue
                        if persist then
                          handleConnectionBufferedPinned pc Context context handler
                            requestLimits clock controls stateCell ownerTid afterHeadBytes
                            telemetry?
                        else
                          pure ()
                | false =>
                    match requestScan.decoder? with
                    | .error error =>
                        completeServerLifecycle? lifecycle? (.failure .parse)
                        throw (.userError
                          s!"request body framing refused: {reprStr error}")
                    | .ok decoder =>
                        let decoderState : Http.Wire.RequestBody.State := decoder
                        let bodyResult : BufferedBody ←
                          try
                            bufferBodyPinned pc clock controls requestLimits
                              decoderState afterHeadBytes #[] 0 lifecycle?
                          catch error => do
                            completeServerLifecycle? lifecycle?
                              (serverBufferedFailureOutcome error)
                            throw error
                        match bodyResult with
                        | .trailerLimit =>
                            let _persist ←
                              respondBufferedAndCompletePinned pc lifecycle? headValue.method
                                none (refusalResponse headValue { code := 431 })
                            pure ()
                        | .ok body rest =>
                            let bodyBytes : ByteArray := body
                            let restBytes : ByteArray := rest
                            let reader : Http.BodyReader ←
                              pinnedLiftIO pc (readerOverIO bodyBytes)
                            let request : Http.Server.Request :=
                              bufferedRequest headValue reader
                            let local? :=
                              match lifecycle? with
                              | none => none
                              | some state => state.local?
                            let handled ←
                              try
                                invokeBufferedHandlerPinned pc Context context handler stateCell
                                  ownerTid request local?
                              catch error => do
                                completeServerLifecycle? lifecycle? (.failure .handler)
                                throw error
                            match handled with
                            | .error error =>
                                completeServerLifecycle? lifecycle? (.failure .handler)
                                throw error
                            | .ok response =>
                                let responseValue : Http.Server.Response := response
                                let persist ←
                                  respondBufferedAndCompletePinned pc lifecycle? headValue.method
                                    (some requestScan) responseValue
                                if persist then
                                  handleConnectionBufferedPinned pc Context context handler
                                    requestLimits clock controls stateCell ownerTid restBytes
                                    telemetry?
                                else
                                  pure ()

/-- Serve one accepted connection on the pinned buffered route directly on its owner lane:
observe the accepting loop once when asked, run the direct buffered connection loop, and contain
a connection failure by reporting the exact error once to `onBodyFailure` on the owner lane. The
per-connection state lives in one `OwnerLaneCell` created and accessed on the owner lane and
published at connection end; a post-settlement raw handler throw recorded there propagates out
of the connection body as the group route's exact error and is never reported to
`onBodyFailure`; a failure raised by `onBodyFailure` itself propagates the same way. Startup,
accept and close errors surface through the group route. -/
private def servePinnedBufferedConnection {Context : Type}
    (context : Context) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit))
    (telemetry? : Option ServerTelemetryRuntime := none)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      pinnedCallback pc (observe loop?)
  let ownerTid ← pinnedLiftIO pc (do
    let tid ← IO.getTID
    pure tid)
  let stateCell ← pinnedLiftIO pc
    (LeanIn.Runtime.OwnerLaneCell.new ({ } : BufferedConnectionState))
  let _ ← bindBufferedOwnerContext pc stateCell
  let outcome : Except IO.Error Unit ←
    try
      let _ ← handleConnectionBufferedPinned pc Context context handler requestLimits
        clock controls stateCell ownerTid ByteArray.empty telemetry?
      pure (.ok ())
    catch error => pure (.error error)
  let fatalError? ← pinnedLiftIO pc do
    let state : BufferedConnectionState ← liftM stateCell.get
    liftM (stateCell.set { state with
      generation := state.generation + 1,
      pending := false,
      resume? := none })
    pure state.fatal
  pinnedLiftIO pc
    (show IO Unit from liftM (LeanIn.Runtime.OwnerLaneCell.markOnPublish stateCell))
  match fatalError? with
  | some error => throw error
  | .none =>
      match outcome with
      | .ok () => pure ()
      | .error error => pinnedCallback pc (onBodyFailure error)

/-- Serve buffered HTTP/1 on LeanIn's pinned group-carrier route. Protocol is `h1`, topology is
`carrier-group` with `p` workers = `p` carriers = `p` acceptors (one acceptor per worker, all
sharing one group-bound listener and port), placement is `pinned`, and the handler contract is
`buffered` over `BufferedHandler Context`: the complete request body is read before dispatch
and the response body is drained before the head declares its size. The route runs LeanIn's pinned
group route `serveGroupCarriers` over `PinnedConn` bodies — not the shared group route — so every
  accepted connection's body, request parsing, buffered request-body read, handler computation,
  buffered response preparation/drain, and response write stay on the accepting carrier's owner
  lane: no queued placement, no shared inject, no cross-carrier migration, and no route-owned
  blocking pool. Reads use `PinnedConn.recvWithPinned` under the route's clock and per-call
  controls, non-blocking bookkeeping uses `PinnedConn.liftIO`, per-connection state lives in one
  unpublished `OwnerLaneCell`, and each response is written as one direct owner-lane
  `PinnedConn.sendOnDeliverRoute` or `PinnedConn.sendAllOnDeliverRoute` batch. The handler's
  `EAsync` runs on that owner lane under the connection route's own operation context and owner
  push: a handler that completes during its first step settles in the owner-lane slot with no
  per-request mutex, condition variable, await leaf or stop registration, and a suspended handler
  parks on a bounded owner-lane await fallback until its completion returns to the owner lane.
  Unlike `serveH1SinglePinnedBuffered`, this route has no raw `Conn` and no direct-view slot
  table: its connections are `PinnedConn` values. `handlerContext` is the caller's own value for the
  handler, not `ServerContext`.

The buffered request and response semantics are `serveH1SinglePinnedBuffered`'s: the refusal policy answers 431
for a head over its configured head-byte or field-count cap and for a chunked trailer section over
the field cap, 400 for malformed or duplicate request framing, 413 for a declared fixed body over
the configured body cap, and 501 for an unsupported final transfer coding; a refused request never
invokes the handler and closes the connection; keep-alive reuses a connection when both sides
allow it; and each exchange produces at most one final response, with an informational status
refused before any response byte. A failure while serving one admitted connection — a handler
failure, a buffered response-preparation failure, a malformed body, or a transport failure — is
contained to that connection: it writes no response byte when it happens before the response,
closes the connection, reports the exact `IO.Error` once to the required `onBodyFailure`, and the
route keeps serving with its result staying `.ok ()`. A raw handler throw raised after the handler
has already delivered its outcome — synchronously after completion or from a scheduled handler
item — is not contained: it surfaces as the group route's exact `Except.error` without calling
`onBodyFailure`. A failure raised by `onBodyFailure` itself propagates out of the connection body
and becomes the group route's error; startup, accept and close errors surface in the route result
as well.

`count?` bounds the group's accepts and `forceHandoff` selects LeanIn's single-acceptor fallback;
`announce` reports the bound address and the listener route once; `requestLimits` applies the
buffered route's head, field and body caps. When `onAccepted?` is `some observe`, each accepted
connection reads public `PinnedConn.acceptedLoopId?` once on its owner lane and passes the result
to `observe`; `none` performs no observation call and changes no semantics. `p = 1` is one worker =
one carrier = one acceptor, the route's single-acceptor instance. `readControls` supplies the route
clock, stop arm and per-read deadline for connection reads; its default uses the route's own live
clock, no per-call deadline and no stop arm. -/
def serveH1CarrierGroupPinnedBuffered {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let (clock, controls) := resolveReadControls hooks readControls
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit :=
    fun pc =>
      servePinnedBufferedConnection handlerContext handler requestLimits clock controls
        onBodyFailure onAccepted? runtime? pc
  LeanIn.Runtime.serveGroupCarriers executor hooks p address count? forceHandoff announce body

/-- Deprecated alias of `serveH1CarrierGroupPinnedBuffered`. -/
@[deprecated "use HttpServerLeanin.serveH1CarrierGroupPinnedBuffered" (since := "2026-12-20")]
def servePinnedBufferedGroup {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : BufferedHandler Context)
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onBodyFailure : IO.Error → IO Unit)
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH1CarrierGroupPinnedBuffered executor handlerContext p address handler requestLimits
    count? forceHandoff announce onBodyFailure onAccepted? readControls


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

/-! ## The dispatched routes' teardown and per-request state

  Each dispatch selection composes LeanIn's group drain inside `serveGroupCarriersWithReport`
  and its own route-owned handler drain for one ticket per dispatched request. The inline
  selection handles requests on the connection's owner lane through the owner-lane fast path
  below: one unpublished `OwnerLaneCell` per connection, four per-connection atomic words,
  atomic route counters and an atomic `DispatchDrain`, with an optional per-connection slow
  cancellation control allocated only when the route can request cancellation. The mailbox
  selection retains the bounded mailbox path: request state and route counters under their
  base locks, the route drain, and the connection parked on `PinnedConn.awaitLeaf` while the
  offered handler job runs off the owner lane. -/

/-- The mailbox handler's typed result for one request, delivered from the job to the
connection waiting in `PinnedConn.awaitLeaf`. -/
private inductive MailboxResult where
  | served (response : Http.Server.Response)
  | handlerFailed (error : IO.Error)
  | cancelledBeforeStart
  | cancelledRunning
  | refused

/-- One dispatched request's lifecycle stage. -/
private inductive RequestStage where
  | created
  | admitted
  | running
  | writing
  | finished

/-- One response awaiting its owner-lane write: inline response finishes through the request
cursor, mailbox response carries the buffered body's rest bytes. -/
private inductive PendingResponse where
  | inline (cursor : RequestCursor) (response : Http.Server.Response)
  | mailbox (rest : ByteArray) (response : Http.Server.Response)

/-- What claimed a route's teardown, first-wins. -/
private inductive DispatchedTrigger where
  | stopToken
  | inlineFailure (error : IO.Error)
  | naturalReturn

/-- What the teardown thread reported for steps 1–4; the route adds step 5 at group return. -/
private structure TeardownResult where
  stopStatus : StepStatus
  handlers : LeanIn.Runtime.Drain.Report
  drainStatus : StepStatus
  mailboxStatus : StepStatus
  mailboxReport? : Option MailboxCloseReport
  poolStatus : StepStatus

private def emptyDrainReport : LeanIn.Runtime.Drain.Report :=
  { kind := .closed, accepted := 0, settled := 0, cancelRequested := 0, cancelFailures := 0 }

/-- The dedicated cancellation error a running mailbox handler task is settled with. The job
classifies cancellation from the request control, never from this error's text. -/
private def handlerCancellationError : IO.Error :=
  .userError "HttpServerLeanin.serveDispatched: the handler was cancelled"

/-! ## The dispatched mailbox route (bounded mailbox path retained from base)

  The mailbox selection buffers the request body on the owner lane and runs the handler job
  off the connection's lane through the route mailbox, parking the connection on
  `PinnedConn.awaitLeaf`. Its request state, route counts, drain and teardown coordinator keep
  the base lock/register mechanics; the inline selection below uses its own owner-lane path. -/

private structure RequestData where
  stage : RequestStage := .created
  /-- Whether this request belongs to the mailbox selection (a separate handler task handle). -/
  isMailbox : Bool := false
  cancelRequested : Bool := false
  cancelToken? : Option LeanIn.Task.Cancel := none
  ticket? : Option LeanIn.Runtime.Drain.Ticket := none
  ticketSettled : Bool := false
  outcome? : Option HandlerOutcome := none
  mailboxTask? : Option (LeanIn.Task.Task (Except IO.Error Http.Server.Response)) := none
  resume? : Option (LeanIn.Runtime.PinnedConn.LeafResult MailboxResult → IO Unit) := none
  /-- Whether the `awaitLeaf` resume callback has been claimed and delivered once. -/
  resumeClaimed : Bool := false
  /-- A result delivered before the resume callback was registered, delivered on registration. -/
  pendingResult? : Option MailboxResult := none

private structure RequestState where
  lock : Std.BaseMutex
  data : IO.Ref RequestData

private def RequestState.new (cancel? : Option LeanIn.Task.Cancel)
    (isMailbox : Bool) : IO RequestState := do
  let lock ← Std.BaseMutex.new
  let data ← IO.mkRef ({ cancelToken? := cancel?, isMailbox := isMailbox } : RequestData)
  pure { lock := lock, data := data }

private def RequestState.withLock {α : Type} (r : RequestState) (act : IO α) : IO α := do
  r.lock.lock
  try
    act
  finally
    r.lock.unlock

/-- Register the `awaitLeaf` resume callback first-wins: if a result was already delivered before
registration, claim it and return it so the caller invokes the callback once. -/
private def RequestState.registerResume (r : RequestState)
    (resume : LeanIn.Runtime.PinnedConn.LeafResult MailboxResult → IO Unit) :
    IO (Option MailboxResult) :=
  r.withLock do
    let d ← r.data.get
    let d' := { d with resume? := some resume }
    r.data.set d'
    match d.pendingResult?, d.resumeClaimed with
    | some result, false =>
        r.data.set { d' with resumeClaimed := true, pendingResult? := none }
        pure (some result)
    | _, _ => pure none

/-- Deliver one typed mailbox result to the suspended connection at most once, invoking the
resume callback outside the request lock; a result delivered before registration is stored and
delivered when the callback registers. -/
private def RequestState.deliver (r : RequestState) (result : MailboxResult) : IO Unit := do
  let resume? ← r.withLock do
    let d ← r.data.get
    if d.resumeClaimed then
      pure none
    else
      match d.resume? with
      | some resume =>
          r.data.set { d with resumeClaimed := true, pendingResult? := none }
          pure (some resume)
      | none =>
          r.data.set { d with pendingResult? := some result }
          pure none
  match resume? with
  | some resume => resume (.value result)
  | none => pure ()

/-- Transition one admitted request to running first-wins. Returns `false` when the request is
already terminal (cancelled before start) so the caller skips the handler. -/
private def RequestState.tryStart (r : RequestState) : IO Bool :=
  r.withLock do
    let d ← r.data.get
    if d.outcome?.isSome then
      pure false
    else
      match d.stage with
      | .admitted =>
          r.data.set { d with stage := .running }
          pure true
      | _ => pure false

/-- Record the mailbox handler task handle and report whether cancellation was already granted
while running. The request lock orders this against the cancel action, so exactly one side
cancels the handler task. -/
private def RequestState.setMailboxTaskAndCheckCancel (r : RequestState)
    (task : LeanIn.Task.Task (Except IO.Error Http.Server.Response)) : IO Bool :=
  r.withLock do
    let d ← r.data.get
    r.data.set { d with mailboxTask? := some task }
    pure d.cancelRequested

/-- Settle the request's drain ticket first-wins without recording an outcome. Used when the
mailbox job wrapper has already classified the terminal outcome and the connection body finishes
the no-response/close path. -/
private def RequestState.settleTicketOnly (r : RequestState) : IO Unit := do
  let ticket? ← r.withLock do
    let d ← r.data.get
    let ticket? := d.ticket?
    r.data.set { d with ticket? := none,
                        ticketSettled := d.ticketSettled || ticket?.isSome }
    pure ticket?
  match ticket? with
  | some ticket =>
      let _ ← LeanIn.Runtime.Drain.Ticket.settle ticket
      pure ()
  | none => pure ()

/-- The route's handler-outcome counts and the number of connections refused at the route
boundary after route stop. -/
private structure DispatchCounts where
  lock : Std.BaseMutex
  handlers : IO.Ref HandlerCounts
  refusedConnections : IO.Ref Nat

private def DispatchCounts.new : IO DispatchCounts := do
  let lock ← Std.BaseMutex.new
  let handlers ← IO.mkRef ({} : HandlerCounts)
  let refusedConnections ← IO.mkRef (0 : Nat)
  pure { lock := lock, handlers := handlers, refusedConnections := refusedConnections }

private def DispatchCounts.withLock {α : Type} (c : DispatchCounts) (act : IO α) : IO α := do
  c.lock.lock
  try
    act
  finally
    c.lock.unlock

private def DispatchCounts.recordOutcome (c : DispatchCounts)
    (outcome : HandlerOutcome) : IO Unit :=
  c.withLock do
    let h ← c.handlers.get
    let updated :=
      match outcome with
      | .completed => { h with completed := h.completed + 1 }
      | .handlerFailed _ => { h with failed := h.failed + 1 }
      | .cancelledBeforeStart =>
          { h with cancelledBeforeStart := h.cancelledBeforeStart + 1 }
      | .cancelledRunning => { h with cancelledRunning := h.cancelledRunning + 1 }
      | .refused => { h with refused := h.refused + 1 }
    c.handlers.set updated

private def DispatchCounts.recordRefusedConnection (c : DispatchCounts) : IO Unit :=
  c.withLock do
    let n ← c.refusedConnections.get
    c.refusedConnections.set (n + 1)

private def DispatchCounts.snapshot (c : DispatchCounts) :
    IO (HandlerCounts × Nat) :=
  c.withLock do
    pure (← c.handlers.get, ← c.refusedConnections.get)

/-- Record one dispatched request's terminal outcome first-wins, count it, and settle its ticket
first-wins outside the request lock. The count is recorded before settlement so a joining route
never observes a settled route handler with an unrecorded outcome. -/
private def RequestState.finishAndSettle (state : RequestState) (counts : DispatchCounts)
    (outcome : HandlerOutcome) : IO Unit := do
  let (won, ticket?) ← state.withLock do
    let d ← state.data.get
    let won := d.outcome?.isNone
    let ticket? := d.ticket?
    let settled := d.ticketSettled || ticket?.isSome
    let updated :=
      if won then
        { d with outcome? := some outcome, stage := .finished,
                 ticket? := none, ticketSettled := settled }
      else
        { d with ticket? := none, ticketSettled := settled }
    state.data.set updated
    pure (won, ticket?)
  if won then
    counts.recordOutcome outcome
  match ticket? with
  | some ticket =>
      let _ ← LeanIn.Runtime.Drain.Ticket.settle ticket
      pure ()
  | none => pure ()

private inductive CancelDecision where
  | none
  | notStarted (ticket? : Option LeanIn.Runtime.Drain.Ticket) (deliver : Bool)
  | runningMailbox (token? : Option LeanIn.Task.Cancel)
      (task? : Option (LeanIn.Task.Task (Except IO.Error Http.Server.Response)))
  | runningInline (token? : Option LeanIn.Task.Cancel)

/-- One per-request cancellation action, registered with the request's ticket at admission and run
by `Drain.close` outside the episode lock. A not-started request becomes `cancelledBeforeStart`,
settles its ticket and resumes its connection once; a running mailbox request has its request
token fired and its handler task cancelled; a running inline request has its cooperative token
fired; a request already in the response path ignores the request. -/
private def requestCancelAction (state : RequestState) (counts : DispatchCounts)
    (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  let decision ← state.withLock do
    let d ← state.data.get
    if d.outcome?.isSome then
      pure CancelDecision.none
    else
      match d.stage with
      | .created | .admitted =>
          let ticket? := d.ticket?
          state.data.set
            { d with outcome? := some .cancelledBeforeStart, stage := .finished,
                     ticket? := none,
                     ticketSettled := d.ticketSettled || ticket?.isSome }
          pure (.notStarted ticket? d.isMailbox)
      | .running =>
          state.data.set { d with cancelRequested := true }
          if d.isMailbox then
            pure (.runningMailbox d.cancelToken? d.mailboxTask?)
          else
            pure (.runningInline d.cancelToken?)
      | .writing | .finished =>
          pure CancelDecision.none
  match decision with
  | .none => pure ()
  | .notStarted ticket? deliver =>
      counts.recordOutcome .cancelledBeforeStart
      match ticket? with
      | some ticket =>
          let _ ← LeanIn.Runtime.Drain.Ticket.settle ticket
          pure ()
      | none => pure ()
      if deliver then
        state.deliver .cancelledBeforeStart
  | .runningMailbox token? task? =>
      let mut firstError : Option IO.Error := none
      match token? with
      | some token =>
          try
            LeanIn.Task.Cancel.cancel token
          catch error =>
            if firstError.isNone then firstError := some error
      | none => pure ()
      match task? with
      | some task =>
          try
            LeanIn.Task.Task.cancel task push (.error handlerCancellationError)
          catch error =>
            if firstError.isNone then firstError := some error
      | none => pure ()
      match firstError with
      | some error => throw error
      | none => pure ()
  | .runningInline token? =>
      match token? with
      | some token => LeanIn.Task.Cancel.cancel token
      | none => pure ()

private inductive MailboxCompletion where
  | served
  | cancelled
  | failed
  | alreadyTerminal

/-- Classify a mailbox handler task that returned a response: cancellation requested while
running wins (`cancelledRunning`, response suppressed); otherwise the request enters the response
path and the response is delivered to its connection. -/
private def RequestState.mailboxAfterSuccess (state : RequestState)
    (counts : DispatchCounts) : IO MailboxCompletion := do
  let (completion, won) ← state.withLock do
    let d ← state.data.get
    if d.outcome?.isSome then
      pure (MailboxCompletion.alreadyTerminal, false)
    else if d.cancelRequested then
      state.data.set { d with outcome? := some .cancelledRunning, stage := .finished }
      pure (MailboxCompletion.cancelled, true)
    else
      state.data.set { d with stage := .writing }
      pure (MailboxCompletion.served, false)
  if won then
    counts.recordOutcome .cancelledRunning
  pure completion

/-- Classify a mailbox handler task that threw: cancellation requested while running wins
(`cancelledRunning`, no handler-failure callback); otherwise the request records
`handlerFailed` for the connection body to settle and report. -/
private def RequestState.mailboxAfterFailure (state : RequestState)
    (counts : DispatchCounts) (error : IO.Error) : IO MailboxCompletion := do
  let (completion, won) ← state.withLock do
    let d ← state.data.get
    if d.outcome?.isSome then
      pure (MailboxCompletion.alreadyTerminal, false)
    else if d.cancelRequested then
      state.data.set { d with outcome? := some .cancelledRunning, stage := .finished }
      pure (MailboxCompletion.cancelled, true)
    else
      state.data.set
        { d with outcome? := some (.handlerFailed error), stage := .finished }
      pure (MailboxCompletion.failed, true)
  match completion with
  | .cancelled =>
      if won then counts.recordOutcome .cancelledRunning
  | .failed =>
      if won then counts.recordOutcome (.handlerFailed error)
  | _ => pure ()
  pure completion

/-- The shared teardown coordinator state, all under the coordinator's lock. -/
private structure TeardownState where
  stopped : Bool := false
  trigger? : Option DispatchedTrigger := none
  stopStatus : StepStatus := .clean
  recordedHandlerFailure? : Option IO.Error := none
  carriersLive : Bool := false
  threadHandle? : Option (_root_.Task (Except IO.Error TeardownResult)) := none
  cleanupDone : Bool := false
  waiters : List (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit) := []

private structure TeardownCoordinator where
  lock : Std.BaseMutex
  state : IO.Ref TeardownState
  drain : LeanIn.Runtime.Drain
  policy : LeanIn.Runtime.Drain.Policy
  pool : LeanIn.Runtime.BlockingPool
  mailbox? : Option (Mailbox (LeanIn.Task.Async Unit))

private def TeardownCoordinator.new (drain : LeanIn.Runtime.Drain)
    (policy : LeanIn.Runtime.Drain.Policy) (pool : LeanIn.Runtime.BlockingPool)
    (mailbox? : Option (Mailbox (LeanIn.Task.Async Unit))) : IO TeardownCoordinator := do
  let lock ← Std.BaseMutex.new
  let state ← IO.mkRef ({} : TeardownState)
  pure { lock := lock, state := state, drain := drain, policy := policy, pool := pool,
         mailbox? := mailbox? }

private def TeardownCoordinator.withLock {α : Type} (c : TeardownCoordinator)
    (act : IO α) : IO α := do
  c.lock.lock
  try
    act
  finally
    c.lock.unlock

/-- Resolve every connection body parked on cleanup completion and mark cleanup complete, so a
later body observes completion immediately. -/
private def TeardownCoordinator.markCleanupComplete (c : TeardownCoordinator) : IO Unit := do
  let waiters ← c.withLock do
    let st ← c.state.get
    c.state.set { st with cleanupDone := true, waiters := [] }
    pure st.waiters
  for resume in waiters do
    resume (.value ())

/-- The dedicated thread's local FIFO item queue and condition variable. -/
private structure LocalDriver (α : Type) where
  state : Std.Mutex (List LeanIn.Task.Item × Option (Except IO.Error α))
  cv : Std.Condvar

private def LocalDriver.new (α : Type) : IO (LocalDriver α) := do
  let state ← Std.Mutex.new ([], (none : Option (Except IO.Error α)))
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

private def LocalDriver.push {α : Type} (q : LocalDriver α) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item =>
    q.state.atomically do
      let (items, result?) ← get
      set (items ++ [item], result?)
      q.cv.notifyAll

private inductive LocalStep (α : Type) where
  | done (result : Except IO.Error α)
  | fire (item : LeanIn.Task.Item)
  | wait

private partial def localDriverLoop {α : Type} (q : LocalDriver α) :
    IO (Except IO.Error α) := do
  let step : LocalStep α ← q.state.atomically do
    let (items, result?) ← get
    match result? with
    | some result => pure (LocalStep.done result)
    | none =>
        match items with
        | item :: rest =>
            set (rest, result?)
            pure (LocalStep.fire item)
        | [] => pure LocalStep.wait
  match step with
  | .done result => pure result
  | .wait =>
      q.state.atomicallyOnce q.cv
        (pred := do
          let (items, result?) ← get
          pure (result?.isSome || !items.isEmpty))
        (k := pure ())
      localDriverLoop q
  | .fire item =>
      let fired : Except IO.Error Unit ←
        try
          LeanIn.Task.Item.fire item
          pure (Except.ok ())
        catch error => pure (Except.error error)
      match fired with
      | .ok () => localDriverLoop q
      | .error error =>
          q.state.atomically do
            let (_, result?) ← get
            if result?.isNone then
              let next : List LeanIn.Task.Item × Option (Except IO.Error α) :=
                ([], some (Except.error error))
              set next
            q.cv.notifyAll
          pure (Except.error error : Except IO.Error α)

/-- Run one `Task.Async` computation on the dedicated thread's local item queue: every
continuation is delivered through the local push, items fire on this thread, and the loop ends
when the computation finishes or a step throws. -/
private def runLocalAsync {α : Type} (q : LocalDriver α)
    (a : LeanIn.Task.Async α) : IO (Except IO.Error α) := do
  let cancel ← LeanIn.Task.Cancel.new
  let push := q.push
  let ctx := LeanIn.Task.Ctx.unbound cancel push
  let finish : α → LeanIn.Task.Ctx → IO Unit := fun value _ => do
    q.state.atomically do
      let (items, result?) ← get
      if result?.isNone then
        set (items, some (Except.ok value : Except IO.Error α))
      q.cv.notifyAll
  let started : Except IO.Error Unit ←
    try
      a.step finish ctx
      pure (Except.ok ())
    catch error => pure (Except.error error)
  match started with
  | .error error =>
      q.state.atomically do
        let (items, result?) ← get
        if result?.isNone then
          set (items, some (Except.error error : Except IO.Error α))
        q.cv.notifyAll
      pure (Except.error error : Except IO.Error α)
  | .ok () => localDriverLoop q

/-- The dedicated teardown thread's program: record the pre-recorded stop-accepting step, run
`Drain.close` on the local driver, shut the mailbox down when the selection is `.mailbox`, then
shut the blocking pool down and wait for it. Each step captures its `IO.Error` into its status
without stopping the remaining safe cleanup; connection bodies parked on cleanup completion are
resolved after steps 1–4. -/
private def teardownThreadMain (c : TeardownCoordinator) : IO TeardownResult := do
  let stopStatus ← c.withLock do
    pure (← c.state.get).stopStatus
  let (handlers, drainStatus) ←
    try
      let driver ← LocalDriver.new LeanIn.Runtime.Drain.Report
      match ← runLocalAsync driver (LeanIn.Runtime.Drain.close c.drain c.policy) with
      | .ok report => pure (report, (StepStatus.clean : StepStatus))
      | .error error => pure (emptyDrainReport, (StepStatus.failed error : StepStatus))
    catch error =>
      pure (emptyDrainReport, (StepStatus.failed error : StepStatus))
  let (mailboxStatus, mailboxReport?) ←
    match c.mailbox? with
    | none =>
        pure ((StepStatus.notNeeded : StepStatus), (none : Option MailboxCloseReport))
    | some mailbox =>
        try
          let report ← Mailbox.shutdown mailbox
          pure (StepStatus.clean, some report)
        catch error => pure (StepStatus.failed error, none)
  let poolStatus ←
    try
      c.pool.shutdown
      c.pool.shutdownAndWait
      pure (StepStatus.clean : StepStatus)
    catch error => pure (StepStatus.failed error : StepStatus)
  c.markCleanupComplete
  pure { stopStatus := stopStatus, handlers := handlers, drainStatus := drainStatus,
         mailboxStatus := mailboxStatus, mailboxReport? := mailboxReport?,
         poolStatus := poolStatus }

/-- Spawn the single teardown thread if carriers are live and a trigger is claimed. The caller
holds the coordinator lock. -/
private def spawnTeardownLocked (c : TeardownCoordinator) (st : TeardownState) :
    IO TeardownState := do
  if st.carriersLive && st.trigger?.isSome && st.threadHandle?.isNone then
    let task ← IO.asTask (teardownThreadMain c) _root_.Task.Priority.dedicated
    pure { st with threadHandle? := some task }
  else
    pure st

/-- Claim the route teardown first-wins: set the route stop flag, call
`Drain.stopAccepting`, record the trigger and spawn the teardown thread once carriers are live.
A later trigger records a handler failure if none was recorded yet but changes no first-wins
trigger. -/
private def TeardownCoordinator.claimTrigger (c : TeardownCoordinator)
    (trigger : DispatchedTrigger) : IO Bool :=
  c.withLock do
    let st ← c.state.get
    let recorded? :=
      match trigger with
      | .inlineFailure error =>
          match st.recordedHandlerFailure? with
          | some _ => st.recordedHandlerFailure?
          | none => some error
      | _ => st.recordedHandlerFailure?
    if st.trigger?.isSome then
      c.state.set { st with stopped := true, recordedHandlerFailure? := recorded? }
      pure false
    else
      let status ←
        try
          LeanIn.Runtime.Drain.stopAccepting c.drain
          pure (StepStatus.clean : StepStatus)
        catch error => pure (StepStatus.failed error : StepStatus)
      let st' : TeardownState :=
        { st with stopped := true, trigger? := some trigger, stopStatus := status,
                  recordedHandlerFailure? := recorded? }
      let st'' ← spawnTeardownLocked c st'
      c.state.set st''
      pure true

/-- Mark the group's carriers live, after the listener is bound and before any accept, and
spawn a teardown thread whose trigger was claimed during startup. -/
private def TeardownCoordinator.markCarriersLive (c : TeardownCoordinator) : IO Unit :=
  c.withLock do
    let st ← c.state.get
    let st' := { st with carriersLive := true }
    let st'' ← spawnTeardownLocked c st'
    c.state.set st''

/-- Whether route admission is stopped. -/
private def TeardownCoordinator.isStopped (c : TeardownCoordinator) : IO Bool :=
  c.withLock do
    pure (← c.state.get).stopped

/-- Whether a trigger has been claimed and cleanup steps 1–4 have not completed. -/
private def TeardownCoordinator.teardownPending (c : TeardownCoordinator) : IO Bool :=
  c.withLock do
    let st ← c.state.get
    pure (st.trigger?.isSome && !st.cleanupDone)

private def TeardownCoordinator.recordedHandlerFailure? (c : TeardownCoordinator) :
    IO (Option IO.Error) :=
  c.withLock do
    pure (← c.state.get).recordedHandlerFailure?

private def TeardownCoordinator.carriersLive? (c : TeardownCoordinator) : IO Bool :=
  c.withLock do
    pure (← c.state.get).carriersLive

/-- Park the connection body on the coordinator's cleanup-completion waiter registry. An
already-complete cleanup resumes immediately. A closed connection ends the wait without
claiming completion. -/
private def TeardownCoordinator.awaitCleanup (c : TeardownCoordinator)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let result : LeanIn.Runtime.PinnedConn.LeafResult Unit ←
    LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc fun resume => do
      let immediate ← c.withLock do
        let st ← c.state.get
        if st.cleanupDone then
          pure true
        else
          c.state.set { st with waiters := st.waiters ++ [resume] }
          pure false
      if immediate then
        resume (.value ())
  match result with
  | .value () => pure ()
  | .error _ => pure ()
  | .abort _ => pure ()

/-- Join the teardown thread spawned for this route. -/
private def TeardownCoordinator.joinThread (c : TeardownCoordinator) :
    IO TeardownResult := do
  let handle? ← c.withLock do
    pure (← c.state.get).threadHandle?
  match handle? with
  | some task =>
      match ← IO.wait task with
      | .ok result => pure result
      | .error error => throw error
  | none =>
      throw (IO.userError
        "HttpServerLeanin.serveDispatchedWithReport: the teardown thread was not started")

/-- The startup-error path before carriers start: set the route stop flag and call
`Drain.stopAccepting` without spawning or joining a teardown thread. -/
private def TeardownCoordinator.abortBeforeCarriers (c : TeardownCoordinator) : IO Unit := do
  c.withLock do
    let st ← c.state.get
    let _ : Except IO.Error Unit ←
      try
        LeanIn.Runtime.Drain.stopAccepting c.drain
        pure (Except.ok ())
      catch error => pure (Except.error error)
    c.state.set { st with stopped := true }

/-- The route's shared serving state. -/
private structure DispatchedRoute (cap : Nat) (Context : Type) where
  executor : LeanIn.Runtime.Executor cap
  push : LeanIn.Task.Item → BaseIO Unit
  handlerContext : Context
  requestLimits : RequestLimits
  pool : LeanIn.Runtime.BlockingPool
  gate? : Option AdmissionGate
  handlers : LeanIn.Runtime.Drain
  coordinator : TeardownCoordinator
  counts : DispatchCounts
  /-- The route clock applied to each connection read. -/
  clock : LeanIn.Runtime.Clock
  /-- The route's per-call controls for connection reads. -/
  recvControls : LeanIn.Runtime.PinnedRecvControls

/-- The compiled mailbox job body: check the request state before starting (a job cancelled while
queued or withheld skips the handler entirely), spawn the handler computation on the shared
executor, record the task handle and cancel it if cancellation was granted before the handle was
stored, await it, then classify by the request state. A cancelled running handler delivers
`cancelledRunning` with no response and no failure callback; an actual handler failure calls
`onHandlerFailure` once and delivers `handlerFailed`. -/
private async def mailboxJobMachine (u : Unit) (cap : Nat) (Context : Type)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (executor : LeanIn.Runtime.Executor cap) (counts : DispatchCounts)
    (mailbox : RequestMailbox Context) (context : Context)
    (request : BufferedRequest) (state : RequestState)
    (local? : Option LeanIn.Task.Local) : Unit := do
  let _unused := u
  let handlerTask? : Option (LeanIn.Task.Task (Except IO.Error Http.Server.Response)) :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO do
      if ← state.tryStart then
        let handlerComputation : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
          let base := mailbox.handler context request
          match local? with
          | some localCtx => LeanIn.Task.Async.withLocal localCtx base
          | none => base
        let handlerTask ←
          LeanIn.Runtime.spawnShared executor handlerComputation
        let shouldCancel ← state.setMailboxTaskAndCheckCancel handlerTask
        if shouldCancel then
          -- The cancel action ran between `running` and the handle being stored and had no task
          -- to cancel; cancel it here. A cleanup error from cancellation must not terminate the
          -- drain loop: the task's token is already set and the wrapper's task result classifies
          -- cancellation from the request state.
          try
            LeanIn.Task.Task.cancel handlerTask push (.error handlerCancellationError)
          catch _ => pure ()
        pure (some handlerTask)
      else
        pure (none : Option (LeanIn.Task.Task (Except IO.Error Http.Server.Response)))))
  match handlerTask? with
  | none => return ()
  | some handlerTask =>
      let outcome : Except IO.Error Http.Server.Response :=
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.await handlerTask))
      await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO do
        match outcome with
        | .ok response0 =>
            let response : Http.Server.Response := response0
            match ← state.mailboxAfterSuccess counts with
            | .served => state.deliver (.served response)
            | .cancelled => state.deliver .cancelledRunning
            | _ => pure ()
        | .error error0 =>
            let error : IO.Error := error0
            match ← state.mailboxAfterFailure counts error with
            | .cancelled => state.deliver .cancelledRunning
            | .failed =>
                mailbox.onHandlerFailure error
                state.deliver (.handlerFailed error)
            | _ => pure ()))
      return ()

/-- Build one mailbox job for a buffered request: check the request state before starting (a job
cancelled while queued or withheld skips the handler entirely), spawn the handler computation on
the shared executor, record the task handle and cancel it if cancellation was granted before the
handle was stored, await it, then classify by the request state. A cancelled running handler
delivers `cancelledRunning` with no response and no failure callback; an actual handler failure
calls `onHandlerFailure` once and delivers `handlerFailed`. The ticket stays open for the
connection body's no-response/close path.

Mapping note: the job body is the compiled `mailboxJobMachine`, offered through this
`Task.Async Unit` mailbox job seam; it spawns the handler on the shared executor through
`spawnShared` and keeps the returned task handle for cancellation and await. -/
private def mailboxJobWithState {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (push : LeanIn.Task.Item → BaseIO Unit)
    (counts : DispatchCounts) (mailbox : RequestMailbox Context)
    (context : Context) (request : BufferedRequest) (state : RequestState)
    (local? : Option LeanIn.Task.Local) :
    LeanIn.Task.Async Unit := do
  match ← mailboxJobMachine () cap Context push executor counts mailbox context request state
    local? with
  | .ok () => pure ()
  | .error error => LeanIn.Task.Async.ofIO (throw error)

/-- Dispatch one mailbox request: buffer the body, register the resume callback and admit the
ticket atomically before offering the job inside `PinnedConn.awaitLeaf`, and return the typed
result to the connection loop. Cancellation that won before the offer skips the offer; a job
already offered sees the terminal state when it is popped and skips its handler. -/
private def dispatchMailboxRequest {cap : Nat} {Context : Type}
    (route : DispatchedRoute cap Context) (mailbox : RequestMailbox Context)
    (pc : LeanIn.Runtime.PinnedConn) (head : Http.H1.RequestHead)
    (cursor : RequestCursor)
    (lifecycle? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned (Option (RequestState × PendingResponse)) := do
  let body? ← cursor.buffer
  match body? with
  | none => do
      match lifecycle? with
      | none => pure ()
      | some _ =>
          let outcome ← pinnedLiftIO pc cursor.failureOutcome
          completeServerLifecycle? lifecycle? outcome
      cursor.release pc
      pure none
  | some (body, rest) =>
      let proceeded? ← pinnedLiftIO pc do
        let bodyFailure? ←
          match cursor with
          | .empty _ => pure (none : Option Http.Telemetry.Outcome)
          | .live liveCursor =>
              let state ← liveCursor.cell.get
              liveCursor.cell.destroy
              if state.overflowed then
                pure (some (.failure .bodyTooLarge))
              else if state.trailerLimited then
                pure (some (.failure .refused))
              else pure none
        match bodyFailure? with
        | some outcome =>
            match lifecycle? with
            | some lifecycle => lifecycle.complete outcome
            | none => pure ()
            pure (none : Option (LeanIn.Task.Cancel × RequestState))
        | none =>
            if ← route.coordinator.isStopped then
              route.counts.recordOutcome .refused
              match lifecycle? with
              | some lifecycle => lifecycle.complete (.failure .refused)
              | none => pure ()
              pure none
            else do
              let cancel ← LeanIn.Task.Cancel.new
              let state ← RequestState.new (some cancel) true
              pure (some (cancel, state))
      match proceeded? with
      | none => pure none
      | some (cancel, state) =>
        let lane? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
        let leafOutcome : LeanIn.Runtime.PinnedConn.LeafResult MailboxResult ←
          LeanIn.Runtime.PinnedConn.awaitLeaf (α := MailboxResult) pc fun resume => do
            let pending? ← state.registerResume resume
            match pending? with
            | some result => resume (.value result)
            | none =>
              let admission : LeanIn.Runtime.Drain.Admission ← state.withLock do
                match (← LeanIn.Runtime.Drain.admit route.handlers
                    (requestCancelAction state route.counts route.push) :
                      LeanIn.Runtime.Drain.Admission) with
                | .refused => pure .refused
                | .accepted ticket =>
                    let d ← state.data.get
                    state.data.set { d with ticket? := some ticket, stage := .admitted }
                    pure (.accepted ticket)
              match admission with
              | .refused =>
                  state.finishAndSettle route.counts .refused
                  state.deliver .refused
              | .accepted _ =>
                  let request : BufferedRequest :=
                    { head := head, lane? := lane?, body := body, cancel? := some cancel }
                  let local? : Option LeanIn.Task.Local :=
                    match lifecycle? with
                    | none => none
                    | some lifecycle => lifecycle.local?
                  let job : LeanIn.Task.Async Unit :=
                    mailboxJobWithState route.executor route.push route.counts mailbox
                      route.handlerContext request state local?
                  -- Holding the request lock across the offer orders it against cancellation: a
                  -- cancel action that already won makes the state terminal and no offer is made,
                  -- while one that runs after the offer waits and then sees the offered job's
                  -- admitted stage (or the wrapper's running stage).
                  let offerError? ← state.withLock do
                    let d ← state.data.get
                    if d.outcome?.isSome then
                      pure (none : Option IO.Error)
                    else
                      try
                        let _ ← Mailbox.offer mailbox.mailbox job
                        pure (none : Option IO.Error)
                      catch error => pure (some error)
                  match offerError? with
                  | none => pure ()
                  | some error =>
                      state.finishAndSettle route.counts (.handlerFailed error)
                      throw error
        match leafOutcome with
        | .value (.served response) =>
            pure (some (state, PendingResponse.mailbox rest response))
        | .value (.handlerFailed _error) =>
            pinnedLiftIO pc state.settleTicketOnly
            completeServerLifecycle? lifecycle? (.failure .handler)
            pure none
        | .value .cancelledBeforeStart =>
            pinnedLiftIO pc state.settleTicketOnly
            completeServerLifecycle? lifecycle? (.failure .cancelled)
            pure none
        | .value .cancelledRunning =>
            pinnedLiftIO pc state.settleTicketOnly
            completeServerLifecycle? lifecycle? (.failure .cancelled)
            pure none
        | .value .refused =>
            completeServerLifecycle? lifecycle? (.failure .refused)
            pure none
        | .error error =>
            pinnedLiftIO pc (state.finishAndSettle route.counts (.handlerFailed error))
            completeServerLifecycle? lifecycle? (.failure .handler)
            pure none
        | .abort error =>
            pinnedLiftIO pc (state.finishAndSettle route.counts (.handlerFailed error))
            completeServerLifecycle? lifecycle? (.failure .handler)
            pure none

/-- Serve one accepted connection through the dispatched route: parse heads, validate framing
and limits, create the lazy bodyless or live body cursor, dispatch one request, write its response
while its ticket is open, settle the ticket after the write or failure, and observe route stop
before reading the next keep-alive request. -/
private partial def handleDispatchedConnection {cap : Nat} {Context : Type}
    (route : DispatchedRoute cap Context)
    (dispatch : LeanIn.Runtime.PinnedConn → Http.H1.RequestHead → RequestCursor →
      Option ServerLifecycleState →
      LeanIn.Runtime.Pinned (Option (RequestState × PendingResponse)))
    (runtime? : Option ServerTelemetryRuntime)
    (pc : LeanIn.Runtime.PinnedConn) (pending : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  let io := ConnectionIo.raw pc
  let headRead : Except IO.Error HeadRead ←
    match runtime? with
    | none => pure (.ok (← readHeadPinned io route.clock route.recvControls
        route.requestLimits pending))
    | some runtime =>
        try
          pure (.ok (← readHeadPinned io route.clock route.recvControls
            route.requestLimits pending))
        catch error => do
          let lifecycle ← pinnedLiftIO pc (runtime.startRequest fun id =>
            { requestId := id, parseRefusal := true })
          pinnedLiftIO pc (lifecycle.complete (serverHeadReadOutcome error))
          pure (.error error)
  match headRead with
  | .error error => throw error
  | .ok (.endOfConnection) => pure ()
  | .ok (.malformed error) => do
      let lifecycle? ←
        startServerLifecyclePinned pc runtime? fun id =>
          { requestId := id, parseRefusal := true }
      completeServerLifecycle? lifecycle? (.failure .parse)
      throw (.userError s!"malformed request head: {reprStr error}")
  | .ok .limit => do
      let lifecycle? ←
        startServerLifecyclePinned pc runtime? fun id =>
          { requestId := id, parseRefusal := true }
      completeLifecycleOnError lifecycle? do
        if ← pinnedLiftIO pc route.coordinator.isStopped then
          pinnedLiftIO pc (route.counts.recordOutcome .refused)
          completeServerLifecycle? lifecycle? (.failure .refused)
          pure ()
        else do
          completeAfterRefusalWrite lifecycle? (.response { code := 431 }) do
            let _ ← writeResponsePinned io route.pool .get none headLimitRefusal
            pure ()
          pure ()
  | .ok (.ok head afterHead) => do
      let lifecycle? ←
        startServerLifecyclePinned pc runtime? fun id =>
          { requestId := id
            parseRefusal := false
            method := some head.method
            routeTemplate :=
              match runtime? with
              | none => none
              | some runtime => runtime.config.routeTemplate head
            headers := serverStartHeaders head }
      let requestScan := requestHeadScan head
      let cursor? ← completeLifecycleOnError lifecycle? do
        if ← pinnedLiftIO pc route.coordinator.isStopped then
          pinnedLiftIO pc (route.counts.recordOutcome .refused)
          completeServerLifecycle? lifecycle? (.failure .refused)
          pure (none : Option RequestCursor)
        else do
          match requestScan.refusal? with
          | some status => do
              completeAfterRefusalWrite lifecycle? (.response status) do
                let _ ← writeResponsePinned io route.pool head.method none
                  (refusalResponse head status)
                pure ()
              pure none
          | none => do
              if requestScan.fixedBodyOverLimit route.requestLimits then do
                completeAfterRefusalWrite lifecycle? (.response { code := 413 }) do
                  let _ ← writeResponsePinned io route.pool head.method none
                    (refusalResponse head { code := 413 })
                  pure ()
                pure none
              else do
                let cursor ←
                  if requestScan.bodyless then
                    pure (RequestCursor.empty afterHead)
                  else do
                    let decoder ←
                      match requestScan.decoder? with
                      | .ok state => pure state
                      | .error error => do
                          completeServerLifecycle? lifecycle? (.failure .parse)
                          throw (.userError s!"request body framing refused: {reprStr error}")
                    let live ← pinnedLiftIO pc
                      (PinnedBodyCursor.new io route.clock route.recvControls
                        route.requestLimits.wire route.requestLimits.maxBodyBytes decoder afterHead
                        lifecycle?)
                    pure (RequestCursor.live live)
                pure (some cursor)
      match cursor? with
      | none => pure ()
      | some cursor => do
              let turn? ←
                try
                  dispatch pc head cursor lifecycle?
                catch error => do
                  cursor.release pc
                  completeServerLifecycle? lifecycle? (.failure .handler)
                  throw error
              match turn? with
              | none => do
                  cursor.release pc
                  pure ()
              | some (state, pendingResponse) => do
                  let written : Except IO.Error (Option ByteArray) ←
                    try
                      let rest? ←
                        match pendingResponse with
                        | .inline cursor response =>
                            finishResponsePinned io route.pool route.clock route.recvControls
                              head requestScan afterHead cursor response lifecycle?
                        | .mailbox rest response => do
                            let reusable ← writeResponsePinned io route.pool head.method
                              (some requestScan) response lifecycle?
                            pure (if reusable then some rest else none)
                      pure (.ok rest?)
                    catch error => pure (.error error)
                  match written with
                  | .ok rest? =>
                      match rest? with
                      | none =>
                          pinnedLiftIO pc (state.finishAndSettle route.counts .completed)
                      | some rest =>
                          if ← pinnedLiftIO pc do
                            state.finishAndSettle route.counts .completed
                            route.coordinator.isStopped
                          then pure ()
                          else
                            handleDispatchedConnection route dispatch runtime? pc rest
                  | .error error => do
                      match pendingResponse with
                      | .inline cursor _ => cursor.release pc
                      | .mailbox _ _ => pure ()
                      pinnedLiftIO pc
                        (state.finishAndSettle route.counts (.handlerFailed error))
                      completeServerLifecycle? lifecycle? (serverErrorOutcome error)
                      throw error

/-- One accepted connection's body on the dispatched route: refuse it empty and count it when
route admission is stopped, otherwise serve it under the accept admission gate, and park in
`PinnedConn.awaitLeaf` on cleanup completion whenever teardown is pending when the body exits. -/
private def serveDispatchedConnectionBody {cap : Nat} {Context : Type}
    (route : DispatchedRoute cap Context)
    (dispatch : LeanIn.Runtime.PinnedConn → Http.H1.RequestHead → RequestCursor →
      Option ServerLifecycleState →
      LeanIn.Runtime.Pinned (Option (RequestState × PendingResponse)))
    (runtime? : Option ServerTelemetryRuntime)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let outcome : Except IO.Error Unit ←
    try
      if ← pinnedLiftIO pc route.coordinator.isStopped then
        pinnedLiftIO pc route.counts.recordRefusedConnection
      else
        serveWithAdmission route.gate? pc
          (handleDispatchedConnection route dispatch runtime? pc ByteArray.empty)
      pure (.ok ())
    catch error => pure (.error error)
  if ← pinnedLiftIO pc route.coordinator.teardownPending then
    route.coordinator.awaitCleanup pc
  match outcome with
  | .ok () => pure ()
  | .error error => throw error
private def serveDispatchedMailboxRoute {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (mailbox : RequestMailbox Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × DispatchReport) := do
  let gate? ← match options.admission? with
    | some bound => some <$> AdmissionGate.new bound
    | none => pure none
  let hooks ← LeanIn.Runtime.Hooks.new
  let (clock, recvControls) := resolveReadControls hooks readControls
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  let handlers ← LeanIn.Runtime.Drain.new
  let mailbox? : Option (Mailbox (LeanIn.Task.Async Unit)) := some mailbox.mailbox
  let coordinator ← TeardownCoordinator.new handlers options.teardown pool mailbox?
  let counts ← DispatchCounts.new
  let push := LeanIn.Runtime.sharedPush executor
  let route : DispatchedRoute cap Context :=
    { executor := executor, push := push, handlerContext := handlerContext,
      requestLimits := requestLimits, pool := pool, gate? := gate?, handlers := handlers,
      coordinator := coordinator, counts := counts, clock := clock,
      recvControls := recvControls }
  let runtime? ← ServerTelemetryRuntime.new options.telemetry?
  let connectionBody : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit :=
    fun pc => serveDispatchedConnectionBody route
      (fun pc head cursor lifecycle? =>
        dispatchMailboxRequest route mailbox pc head cursor lifecycle?) runtime? pc
  let announceWithSignal : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
    fun boundAddr listenerRoute => do
      coordinator.markCarriersLive
      announce boundAddr listenerRoute
  let watchId? ← match options.stop? with
    | none => pure (none : Option Nat)
    | some token =>
        LeanIn.Task.Cancel.watch token (do
          let _ ← coordinator.claimTrigger .stopToken
          pure ())
  let unwatch : IO Unit := do
    match options.stop?, watchId? with
    | some token, some id => LeanIn.Task.Cancel.unwatch token id
    | _, _ => pure ()
  let groupAttempt :
      Except IO.Error
        (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × LeanIn.Runtime.Drain.Report) ←
    try
      pure (.ok (← LeanIn.Runtime.serveGroupCarriersWithReport executor hooks p address
        count? forceHandoff announceWithSignal connectionBody))
    catch error => pure (.error error)
  match groupAttempt with
  | .error outerError =>
      let live ← coordinator.carriersLive?
      if live then
        let _ ← coordinator.claimTrigger .naturalReturn
        let _ ← coordinator.joinThread
        unwatch
        throw outerError
      else
        coordinator.abortBeforeCarriers
        (match mailbox? with
         | some mailbox =>
             try
               mailbox.closeChannels
             catch _error => pure ()
         | none => pure ())
        (try
           pool.shutdown
           pool.shutdownAndWait
         catch _error => pure ())
        unwatch
        throw outerError
  | .ok (carriers, outcome, groupReport) =>
      let _ ← coordinator.claimTrigger .naturalReturn
      let teardown ← coordinator.joinThread
      unwatch
      let recordedFailure? ← coordinator.recordedHandlerFailure?
      let waitStatus : StepStatus :=
        if groupReport.accepted == groupReport.settled then
          match outcome with
          | .ok () => .clean
          | .error error =>
              match recordedFailure? with
              | some _ => .clean
              | none => .failed error
        else
          match outcome with
          | .error error => .failed error
          | .ok () =>
              .failed (.userError
                "HttpServerLeanin.serveDispatchedWithReport: the group returned with accepted connections not settled")
      let steps : List StepRecord :=
        [ { step := .stopAccepting, status := teardown.stopStatus },
          { step := .drainHandlers, status := teardown.drainStatus },
          { step := .closeMailboxes, status := teardown.mailboxStatus },
          { step := .closeBlockingPool, status := teardown.poolStatus },
          { step := .waitConnections, status := waitStatus } ]
      let (handlerOutcomes, refusedConnections) ← counts.snapshot
      let closeOutcome : CloseOutcome :=
        match steps.find? (fun record =>
            match record.status with
            | .failed _ => true
            | _ => false) with
        | some record =>
            match record.status with
            | .failed error => .stepFailed record.step error
            | _ => .closed
        | none =>
            match recordedFailure? with
            | some error => .handlerFailed error
            | none =>
                match teardown.handlers.kind with
                | .aborted => .aborted
                | .timedOut => .timedOut
                | .closed => .closed
      let report : DispatchReport :=
        { outcome := closeOutcome, steps := steps, group := groupReport,
          handlers := teardown.handlers, handlerOutcomes := handlerOutcomes,
          refusedConnections := refusedConnections, mailbox? := teardown.mailboxReport? }
      pure (carriers, outcome, report)

/-! ## The inline dispatch selection's owner-lane fast path and per-request state -/

/-- The per-connection state whose operations run only on the connection's owner lane: the
current request's generation, stage, ticket flag and recorded outcome, and the connection's
cached accepted-loop identity. No thread other than the owner lane reads or writes this cell. -/
private structure DispatchConnectionState where
  generation : Nat := 0
  stage : RequestStage := .finished
  ticketActive : Bool := false
  outcome? : Option HandlerOutcome := none
  /-- The connection's accepted-loop identity, read once at connection start. -/
  acceptedLoopId? : Option Nat := none

private instance : Nonempty DispatchConnectionState :=
  ⟨{ }⟩

private def atomNew (initial : UInt64) : IO LeanIn.Runtime.AtomicUInt64 :=
  LeanIn.Runtime.AtomicUInt64.new initial

private def atomLoad (cell : LeanIn.Runtime.AtomicUInt64) : IO UInt64 :=
  liftM (LeanIn.Runtime.AtomicUInt64.loadAcquire cell)

private def atomStore (cell : LeanIn.Runtime.AtomicUInt64) (value : UInt64) : IO Unit :=
  liftM (LeanIn.Runtime.AtomicUInt64.storeRelease cell value)

private def atomAdd (cell : LeanIn.Runtime.AtomicUInt64) (delta : UInt64) : IO UInt64 :=
  liftM (LeanIn.Runtime.AtomicUInt64.fetchAddRelaxed cell delta)

/-- The 64-bit decrement for an atomic admission guard. -/
private def decrementOne : UInt64 := 0xFFFFFFFFFFFFFFFF

private def encodePhase (gen : Nat) (stage : RequestStage) (active : Bool) : UInt64 :=
  let stageNat : Nat :=
    match stage with
    | .created => 0
    | .admitted => 1
    | .running => 2
    | .writing => 3
    | .finished => 4
  UInt64.ofNat (gen * 16 + stageNat + (if active then 8 else 0))

/-- Decode a phase word into its generation, stage and ticket-active flag. -/
private def decodePhase (word : UInt64) : Nat × RequestStage × Bool :=
  let value := word.toNat
  let gen := value / 16
  let rest := value % 16
  let active := rest >= 8
  let stage :=
    match rest % 8 with
    | 0 => RequestStage.created
    | 1 => RequestStage.admitted
    | 2 => RequestStage.running
    | 3 => RequestStage.writing
    | _ => RequestStage.finished
  (gen, stage, active)

private def closeKindCode (kind : LeanIn.Runtime.Drain.CloseKind) : UInt64 :=
  match kind with
  | .closed => 1
  | .aborted => 2
  | .timedOut => 3

private def closeKindName (code : UInt64) : LeanIn.Runtime.Drain.CloseKind :=
  match code with
  | 1 => .closed
  | 2 => .aborted
  | _ => .timedOut

/-- The cancellation-only publication state of one connection in a cancellation-capable
route: the current request's generation, its request token, and whether a cancel action
already won the race to cancel it. -/
private structure CancelPublication where
  generation : Nat := 0
  token? : Option LeanIn.Task.Cancel := none
  cancelWon : Bool := false
  tokenFired : Bool := false

/-- The slow cancellation control allocated once per connection only when the route is
cancellation-capable (`options.stop?` present or a non-`.settle` teardown policy). Owner-lane
requests publish their token and task handle under its lock, and the teardown cancel action
takes it to fire cancellation exactly once per request. -/
private structure DispatchCancelControl where
  lock : Std.BaseMutex
  state : IO.Ref CancelPublication

private def DispatchCancelControl.new : IO DispatchCancelControl := do
  let lock ← Std.BaseMutex.new
  let state ← IO.mkRef ({} : CancelPublication)
  pure { lock := lock, state := state }

private def DispatchCancelControl.withLock {α : Type} (c : DispatchCancelControl)
    (act : IO α) : IO α := do
  c.lock.lock
  try
    act
  finally
    c.lock.unlock

/-- Publish the request token for a new generation, clearing the previous request's publish. -/
private def DispatchCancelControl.publishToken (c : DispatchCancelControl) (gen : Nat)
    (token : LeanIn.Task.Cancel) : IO Unit :=
  c.withLock do
    c.state.set { generation := gen, token? := some token }

/-- Fire a running request's cancellation: mark the publication won, take the token if it has
not yet been fired, then fire it outside the slow lock. -/
private def DispatchCancelControl.cancelRunning (c : DispatchCancelControl) (gen : Nat) :
    IO Unit := do
  let token? : Option LeanIn.Task.Cancel ←
    c.withLock do
      let st ← c.state.get
      if st.generation != gen then pure none
      else
        let token? :=
          match st.token? with
          | some token => if st.tokenFired then none else some token
          | none => none
        c.state.set
          { st with cancelWon := true,
                    tokenFired := st.tokenFired || token?.isSome }
        pure token?
  match token? with
  | some token => LeanIn.Task.Cancel.cancel token
  | none => pure ()

/-- The per-connection cross-thread control, allocated once at connection start: the four
atomics the owner lane and a teardown cancel action share, the optional slow cancellation
control, and the immutable connection handle and owner-lane state cell used by targeted
owner-lane result delivery. -/
private structure DispatchConnControl where
  cancelRequested : LeanIn.Runtime.AtomicUInt64
  terminalClaim : LeanIn.Runtime.AtomicUInt64
  phaseWord : LeanIn.Runtime.AtomicUInt64
  settleWord : LeanIn.Runtime.AtomicUInt64
  cancelControl? : Option DispatchCancelControl

private def DispatchConnControl.new (cancelCapable : Bool) :
    IO DispatchConnControl := do
  let cancelRequested ← atomNew 0
  let terminalClaim ← atomNew 0
  let phaseWord ← atomNew 0
  let settleWord ← atomNew 0
  let cancelControl? ← if cancelCapable then some <$> DispatchCancelControl.new else pure none
  pure { cancelRequested := cancelRequested, terminalClaim := terminalClaim,
         phaseWord := phaseWord, settleWord := settleWord, cancelControl? := cancelControl? }

/-- One accepted connection's registry slot: its control handle and the teardown cancellation
action that cancels or ignores its current request. -/
private structure DispatchConnectionSlot where
  control : DispatchConnControl
  cancel : IO Unit

/-- The route's handler-outcome counts and refused-connection count, all atomics. -/
private structure InlineDispatchCounts where
  completed : LeanIn.Runtime.AtomicUInt64
  failed : LeanIn.Runtime.AtomicUInt64
  cancelledBeforeStart : LeanIn.Runtime.AtomicUInt64
  cancelledRunning : LeanIn.Runtime.AtomicUInt64
  refused : LeanIn.Runtime.AtomicUInt64
  refusedConnections : LeanIn.Runtime.AtomicUInt64

private def InlineDispatchCounts.new : IO InlineDispatchCounts := do
  pure { completed := ← atomNew 0, failed := ← atomNew 0,
         cancelledBeforeStart := ← atomNew 0, cancelledRunning := ← atomNew 0,
         refused := ← atomNew 0, refusedConnections := ← atomNew 0 }

private def InlineDispatchCounts.recordOutcome (c : InlineDispatchCounts)
    (outcome : HandlerOutcome) : IO Unit := do
  match outcome with
  | .completed => let _ ← atomAdd c.completed 1; pure ()
  | .handlerFailed _ => let _ ← atomAdd c.failed 1; pure ()
  | .cancelledBeforeStart => let _ ← atomAdd c.cancelledBeforeStart 1; pure ()
  | .cancelledRunning => let _ ← atomAdd c.cancelledRunning 1; pure ()
  | .refused => let _ ← atomAdd c.refused 1; pure ()

private def InlineDispatchCounts.recordRefusedConnection (c : InlineDispatchCounts) : IO Unit := do
  let _ ← atomAdd c.refusedConnections 1
  pure ()

private def InlineDispatchCounts.snapshot (c : InlineDispatchCounts) :
    IO (HandlerCounts × Nat) := do
  let completed ← atomLoad c.completed
  let failed ← atomLoad c.failed
  let cancelledBeforeStart ← atomLoad c.cancelledBeforeStart
  let cancelledRunning ← atomLoad c.cancelledRunning
  let refused ← atomLoad c.refused
  let refusedConnections ← atomLoad c.refusedConnections
  pure ({ completed := completed.toNat, failed := failed.toNat,
          cancelledBeforeStart := cancelledBeforeStart.toNat,
          cancelledRunning := cancelledRunning.toNat, refused := refused.toNat },
        refusedConnections.toNat)

/-- The slow teardown state of a `DispatchDrain`, touched only by close and its deadline
callback under `closeLock`. -/
private structure DrainCloseState where
  closeClaimed : Bool := false
  kindCode : UInt64 := 0
  deadlineToken? : Option LeanIn.Task.Cancel := none
  deadlineWon : Bool := false
  retire? : Option (IO Unit) := none

/-- How a `DispatchDrain.close` starts: its kind is already decided, it waits for settlements,
it cancels now, or it arms a `.cancelAfter` deadline. -/
private inductive DrainCloseStart where
  | decided (kind : LeanIn.Runtime.Drain.CloseKind)
  | waiting
  | cancelNow (kind : LeanIn.Runtime.Drain.CloseKind)
  | arm (clock : LeanIn.Runtime.Clock) (after : Std.Time.Millisecond.Offset)
      (token : LeanIn.Task.Cancel)

/-- The route-owned handler drain: atomic admission, acceptance, settlement and counts on the
request path, with policy close, cancellation and deadline handling only on the slow teardown
path. -/
private structure DispatchDrain where
  admissionOpen : LeanIn.Runtime.AtomicUInt64
  admitting : LeanIn.Runtime.AtomicUInt64
  accepted : LeanIn.Runtime.AtomicUInt64
  settled : LeanIn.Runtime.AtomicUInt64
  closeKind : LeanIn.Runtime.AtomicUInt64
  cancelRequested : LeanIn.Runtime.AtomicUInt64
  cancelFailures : LeanIn.Runtime.AtomicUInt64
  cancelOutstanding : LeanIn.Runtime.AtomicUInt64
  cancelBatchDone : LeanIn.Runtime.AtomicUInt64
  policy : LeanIn.Runtime.Drain.Policy
  closeLock : Std.Mutex DrainCloseState

private def DispatchDrain.new (policy : LeanIn.Runtime.Drain.Policy) : IO DispatchDrain := do
  let admissionOpen ← atomNew 1
  let admitting ← atomNew 0
  let accepted ← atomNew 0
  let settled ← atomNew 0
  let closeKind ← atomNew 0
  let cancelRequested ← atomNew 0
  let cancelFailures ← atomNew 0
  let cancelOutstanding ← atomNew 0
  let cancelBatchDone ← atomNew 0
  let closeLock ← Std.Mutex.new ({} : DrainCloseState)
  pure { admissionOpen := admissionOpen, admitting := admitting, accepted := accepted,
         settled := settled, closeKind := closeKind, cancelRequested := cancelRequested,
         cancelFailures := cancelFailures, cancelOutstanding := cancelOutstanding,
         cancelBatchDone := cancelBatchDone, policy := policy, closeLock := closeLock }

private def DispatchDrain.stopAccepting (d : DispatchDrain) : IO Unit := do
  atomStore d.admissionOpen 0

/-- Begin one request's ticket admission atomically with stop: the admitting guard is held until
the caller finishes publishing the request, and a close waits for it before snapshotting
accepted and invoking cancel actions. -/
private def DispatchDrain.beginAdmit (d : DispatchDrain) : IO Bool := do
  let _ ← atomAdd d.admitting 1
  if (← atomLoad d.admissionOpen) == 0 then
    let _ ← atomAdd d.admitting decrementOne
    pure false
  else
    let _ ← atomAdd d.accepted 1
    pure true

private def DispatchDrain.endAdmit (d : DispatchDrain) : IO Unit := do
  let _ ← atomAdd d.admitting decrementOne
  pure ()

private partial def DispatchDrain.waitAdmitting (d : DispatchDrain) : IO Unit := do
  if (← atomLoad d.admitting) == 0 then pure ()
  else
    IO.sleep 1
    d.waitAdmitting

/-- Settle one request's ticket first-wins: the claimant clears the phase ticket flag and
increments the route's settled counter, and a later call changes nothing. -/
private def settleDispatchedTicket (d : DispatchDrain) (control : DispatchConnControl)
    (gen : Nat) : IO Bool := do
  let prior ← atomAdd control.settleWord 1
  if prior == 0 then
    let _ ← atomAdd d.settled 1
    atomStore control.phaseWord (encodePhase gen .finished false)
    pure true
  else
    pure false

/-- Synchronize with the owner-lane ticket publications before reading the drain counts: the
coordinator slot snapshot's lock pairs with connection registration/unregistration, and an
acquire load of each registered connection's phase word pairs with the release store after its
admission and settlement counter updates. -/
private def DispatchDrain.syncCounts (d : DispatchDrain)
    (snapshot : IO (List DispatchConnectionSlot)) : IO (UInt64 × UInt64) := do
  let slots ← snapshot
  for slot in slots do
    let _ ← atomLoad slot.control.phaseWord
  let accepted ← atomLoad d.accepted
  let settled ← atomLoad d.settled
  pure (accepted, settled)

/-- The teardown thread's wait for every accepted ticket to settle and every cancel action
batch to finish, claiming `.closed` when a `.cancelAfter` deadline completed first. -/
private partial def DispatchDrain.waitForClose (d : DispatchDrain)
    (snapshot : IO (List DispatchConnectionSlot)) : IO Unit := do
  let (accepted, settled) ← d.syncCounts snapshot
  let kind ← atomLoad d.closeKind
  let outstanding ← atomLoad d.cancelOutstanding
  let batchDone ← atomLoad d.cancelBatchDone
  let batchSettled := kind == closeKindCode .closed || batchDone != 0
  if kind != 0 && accepted == settled && outstanding == 0 && batchSettled then
    pure ()
  else do
    if kind == 0 && accepted == settled && outstanding == 0 then
      let (claimed?, token?, retire?) ← d.closeLock.atomically do
        let cs ← get
        if cs.kindCode != 0 then
          pure (false, (none : Option LeanIn.Task.Cancel), cs.retire?)
        else
          set { cs with kindCode := closeKindCode .closed,
                        deadlineWon := true, retire? := none }
          pure (true, cs.deadlineToken?, cs.retire?)
      if claimed? then
        atomStore d.closeKind (closeKindCode .closed)
        match token? with
        | some token => LeanIn.Task.Cancel.set token
        | none => pure ()
        match retire? with
        | some retire => retire
        | none => pure ()
    IO.sleep 1
    d.waitForClose snapshot

/-- Run one cancel-action batch over the registered connection slots: take a snapshot of the
slots, count one cancel request for every slot whose ticket is active, run its cancel action,
and count a thrown cancel action without stopping the rest. The outstanding guard keeps close
waiting until the batch has finished. -/
private def DispatchDrain.runCancelActions (d : DispatchDrain)
    (snapshot : IO (List DispatchConnectionSlot)) : IO Unit := do
  let _ ← atomAdd d.cancelOutstanding 1
  let failed ←
    try
      let slots ← snapshot
      for slot in slots do
        let phase ← atomLoad slot.control.phaseWord
        let (_, _, active) := decodePhase phase
        if active then do
          let _ ← atomAdd d.cancelRequested 1
          try
            slot.cancel
          catch _error =>
            let _ ← atomAdd d.cancelFailures 1
            pure ()
      pure (none : Option IO.Error)
    catch error => pure (some error)
  let _ ← atomAdd d.cancelOutstanding decrementOne
  atomStore d.cancelBatchDone 1
  match failed with
  | some error => throw error
  | none => pure ()

private def DispatchDrain.snapshotReport (d : DispatchDrain) :
    IO LeanIn.Runtime.Drain.Report := do
  let kind ← atomLoad d.closeKind
  let accepted ← atomLoad d.accepted
  let settled ← atomLoad d.settled
  let cancelRequested ← atomLoad d.cancelRequested
  let cancelFailures ← atomLoad d.cancelFailures
  pure { kind := closeKindName kind, accepted := accepted.toNat, settled := settled.toNat,
         cancelRequested := cancelRequested.toNat, cancelFailures := cancelFailures.toNat }

/-- Close the drain under its policy: stop admission, wait for an in-flight admission leaf,
then either wait for settlement, cancel the registered connections' live requests, or arm the
supplied clock's deadline and wait. The returned report always has `settled == accepted`. -/
private def DispatchDrain.close (d : DispatchDrain)
    (snapshot : IO (List DispatchConnectionSlot)) : IO LeanIn.Runtime.Drain.Report := do
  d.stopAccepting
  d.waitAdmitting
  let deadlineToken? ←
    match d.policy with
    | .cancelAfter _ _ => some <$> LeanIn.Task.Cancel.new
    | _ => pure none
  let (accepted, settled) ← d.syncCounts snapshot
  let start ← d.closeLock.atomically do
    let cs ← get
    if cs.closeClaimed then
      pure DrainCloseStart.waiting
    else
      match d.policy with
      | .settle =>
          if settled == accepted then
            set { cs with closeClaimed := true, kindCode := closeKindCode .closed }
            pure (DrainCloseStart.decided .closed)
          else
            set { cs with closeClaimed := true }
            pure DrainCloseStart.waiting
      | .abort =>
          set { cs with closeClaimed := true, kindCode := closeKindCode .aborted }
          pure (DrainCloseStart.cancelNow .aborted)
      | .cancelAfter clock after =>
          if settled == accepted then
            set { cs with closeClaimed := true, kindCode := closeKindCode .closed }
            pure (DrainCloseStart.decided .closed)
          else
            match deadlineToken? with
            | some token =>
                set { cs with closeClaimed := true, deadlineToken? := some token }
                pure (DrainCloseStart.arm clock after token)
            | none => pure DrainCloseStart.waiting
  match start with
  | .decided kind =>
      atomStore d.closeKind (closeKindCode kind)
      d.waitForClose snapshot
  | .waiting =>
      d.waitForClose snapshot
  | .cancelNow kind =>
      atomStore d.closeKind (closeKindCode kind)
      d.runCancelActions snapshot
      d.waitForClose snapshot
  | .arm clock after token =>
      let fire : IO Unit := do
        let (acc, sett) ← d.syncCounts snapshot
        let decision ← d.closeLock.atomically do
          let cs ← get
          if cs.kindCode != 0 then
            pure ((0 : UInt64), false)
          else if sett == acc then
            set { cs with kindCode := closeKindCode .closed, deadlineWon := true }
            pure (closeKindCode .closed, false)
          else
            set { cs with kindCode := closeKindCode .timedOut, deadlineWon := true }
            pure (closeKindCode .timedOut, true)
        let (code, cancelNow) := decision
        if code != 0 then atomStore d.closeKind code
        if cancelNow then d.runCancelActions snapshot else pure ()
      let retire ← clock.scheduleCancel after token fire (pure ())
      let retireNow ← d.closeLock.atomically do
        let cs ← get
        if cs.kindCode != 0 || cs.deadlineWon then
          set { cs with retire? := none }
          pure true
        else
          set { cs with retire? := some retire }
          pure false
      if retireNow then
        LeanIn.Task.Cancel.set token
        retire
      d.waitForClose snapshot
  d.snapshotReport

private def cancelRunningRequest (control : DispatchConnControl) (gen : Nat) : IO Unit := do
  atomStore control.cancelRequested 1
  match control.cancelControl? with
  | some cc => cc.cancelRunning gen
  | none => pure ()

/-- The teardown cancel action for one connection's current request. A not-started request
wins the terminal claim, records `cancelledBeforeStart` and settles its ticket; a running
request has its token fired; a request already in the response path ignores the cancellation. -/
private def dispatchCancelAction (drain : DispatchDrain) (counts : InlineDispatchCounts)
    (control : DispatchConnControl) : IO Unit := do
  let phase ← atomLoad control.phaseWord
  let (gen, stage, active) := decodePhase phase
  if !active then pure ()
  else
    match stage with
    | .created | .admitted =>
        let prior ← atomAdd control.terminalClaim 1
        if prior == 0 then
          counts.recordOutcome .cancelledBeforeStart
          let _ ← settleDispatchedTicket drain control gen
        else
          cancelRunningRequest control gen
    | .running => cancelRunningRequest control gen
    | .writing | .finished => pure ()

/-- The shared teardown coordinator state, all under the coordinator's lock. -/
private structure InlineTeardownState where
  stopped : Bool := false
  trigger? : Option DispatchedTrigger := none
  stopStatus : StepStatus := .clean
  recordedHandlerFailure? : Option IO.Error := none
  carriersLive : Bool := false
  threadHandle? : Option (_root_.Task (Except IO.Error TeardownResult)) := none
  cleanupDone : Bool := false
  waiters : List (LeanIn.Runtime.PinnedConn.LeafResult Unit → IO Unit) := []
  slots : List (Nat × DispatchConnectionSlot) := []
  nextSlotId : Nat := 0

private structure InlineTeardownCoordinator where
  lock : Std.BaseMutex
  state : IO.Ref InlineTeardownState
  drain : DispatchDrain
  pool : LeanIn.Runtime.BlockingPool
  stoppedFlag : LeanIn.Runtime.AtomicUInt64
  teardownPendingFlag : LeanIn.Runtime.AtomicUInt64

private def InlineTeardownCoordinator.new (drain : DispatchDrain)
    (pool : LeanIn.Runtime.BlockingPool) : IO InlineTeardownCoordinator := do
  let lock ← Std.BaseMutex.new
  let state ← IO.mkRef ({} : InlineTeardownState)
  let stoppedFlag ← atomNew 0
  let teardownPendingFlag ← atomNew 0
  pure { lock := lock, state := state, drain := drain, pool := pool,
         stoppedFlag := stoppedFlag, teardownPendingFlag := teardownPendingFlag }

private def InlineTeardownCoordinator.withLock {α : Type} (c : InlineTeardownCoordinator)
    (act : IO α) : IO α := do
  c.lock.lock
  try
    act
  finally
    c.lock.unlock

/-- Publish the coordinator's stopped and teardown-pending flags from a state under its lock,
so the request path observes them with acquire loads and no coordinator lock. -/
private def InlineTeardownCoordinator.refreshFlags (c : InlineTeardownCoordinator)
    (st : InlineTeardownState) : IO Unit := do
  atomStore c.stoppedFlag (if st.stopped then 1 else 0)
  atomStore c.teardownPendingFlag
    (if st.trigger?.isSome && !st.cleanupDone then 1 else 0)

private def InlineTeardownCoordinator.registerSlot (c : InlineTeardownCoordinator)
    (slot : DispatchConnectionSlot) : IO Nat :=
  c.withLock do
    let st ← c.state.get
    let id := st.nextSlotId
    c.state.set { st with nextSlotId := id + 1, slots := (id, slot) :: st.slots }
    pure id

private def InlineTeardownCoordinator.unregisterSlot (c : InlineTeardownCoordinator) (id : Nat) : IO Unit :=
  c.withLock do
    let st ← c.state.get
    c.state.set { st with slots := st.slots.filter fun entry => entry.1 != id }

private def InlineTeardownCoordinator.snapshotSlots (c : InlineTeardownCoordinator) :
    IO (List DispatchConnectionSlot) :=
  c.withLock do
    let st ← c.state.get
    pure (st.slots.map fun entry => entry.2)

/-- Resolve every connection body parked on cleanup completion and mark cleanup complete, so a
later body observes completion immediately. -/
private def InlineTeardownCoordinator.markCleanupComplete (c : InlineTeardownCoordinator) : IO Unit := do
  let waiters ← c.withLock do
    let st ← c.state.get
    let st' := { st with cleanupDone := true, waiters := [] }
    c.state.set st'
    c.refreshFlags st'
    pure st.waiters
  for resume in waiters do
    resume (.value ())

/-- The dedicated teardown thread's program for an inline route: record the pre-recorded
stop-accepting step, close the route's handler drain under its policy, record the
mailbox-shutdown step as not needed, then shut the blocking pool down and wait for it. Each
step captures its `IO.Error` into its status without stopping the remaining safe cleanup;
connection bodies parked on cleanup completion are resolved after steps 1–4. -/
private def inlineTeardownThreadMain (c : InlineTeardownCoordinator) : IO TeardownResult := do
  let stopStatus ← c.withLock do
    pure (← c.state.get).stopStatus
  let (handlers, drainStatus) ←
    try
      let report ← c.drain.close c.snapshotSlots
      pure (report, (StepStatus.clean : StepStatus))
    catch error => pure (emptyDrainReport, (StepStatus.failed error : StepStatus))
  let mailboxStatus : StepStatus := .notNeeded
  let mailboxReport? : Option MailboxCloseReport := none
  let poolStatus ←
    try
      c.pool.shutdown
      c.pool.shutdownAndWait
      pure (StepStatus.clean : StepStatus)
    catch error => pure (StepStatus.failed error : StepStatus)
  c.markCleanupComplete
  pure { stopStatus := stopStatus, handlers := handlers, drainStatus := drainStatus,
         mailboxStatus := mailboxStatus, mailboxReport? := mailboxReport?,
         poolStatus := poolStatus }

/-- Spawn the single teardown thread if carriers are live and a trigger is claimed. The caller
holds the coordinator lock. -/
private def inlineSpawnTeardownLocked (c : InlineTeardownCoordinator) (st : InlineTeardownState) :
    IO InlineTeardownState := do
  if st.carriersLive && st.trigger?.isSome && st.threadHandle?.isNone then
    let task ← IO.asTask (inlineTeardownThreadMain c) _root_.Task.Priority.dedicated
    pure { st with threadHandle? := some task }
  else
    pure st

/-- Claim the route teardown first-wins: set the route stop flag, stop handler admission, record
the trigger and spawn the teardown thread once carriers are live. A later trigger records a
handler failure if none was recorded yet but changes no first-wins trigger. -/
private def InlineTeardownCoordinator.claimTrigger (c : InlineTeardownCoordinator)
    (trigger : DispatchedTrigger) : IO Bool :=
  c.withLock do
    let st ← c.state.get
    let recorded? :=
      match trigger with
      | .inlineFailure error =>
          match st.recordedHandlerFailure? with
          | some _ => st.recordedHandlerFailure?
          | none => some error
      | _ => st.recordedHandlerFailure?
    if st.trigger?.isSome then
      let st' := { st with stopped := true, recordedHandlerFailure? := recorded? }
      c.state.set st'
      c.refreshFlags st'
      pure false
    else
      let status ←
        try
          c.drain.stopAccepting
          pure (StepStatus.clean : StepStatus)
        catch error => pure (StepStatus.failed error : StepStatus)
      let st' : InlineTeardownState :=
        { st with stopped := true, trigger? := some trigger, stopStatus := status,
                  recordedHandlerFailure? := recorded? }
      let st'' ← inlineSpawnTeardownLocked c st'
      c.state.set st''
      c.refreshFlags st''
      pure true

/-- Mark the group's carriers live, after the listener is bound and before any accept, and
spawn a teardown thread whose trigger was claimed during startup. -/
private def InlineTeardownCoordinator.markCarriersLive (c : InlineTeardownCoordinator) : IO Unit :=
  c.withLock do
    let st ← c.state.get
    let st' := { st with carriersLive := true }
    let st'' ← inlineSpawnTeardownLocked c st'
    c.state.set st''
    c.refreshFlags st''

/-- Fast atomic observation of whether route admission is stopped. -/
private def InlineTeardownCoordinator.isStoppedFast (c : InlineTeardownCoordinator) : IO Bool := do
  pure ((← atomLoad c.stoppedFlag) == 1)

/-- Fast atomic observation of whether a trigger has been claimed and cleanup has not
completed. -/
private def InlineTeardownCoordinator.teardownPendingFast (c : InlineTeardownCoordinator) : IO Bool := do
  pure ((← atomLoad c.teardownPendingFlag) == 1)

private def InlineTeardownCoordinator.recordedHandlerFailure? (c : InlineTeardownCoordinator) :
    IO (Option IO.Error) :=
  c.withLock do
    pure (← c.state.get).recordedHandlerFailure?

private def InlineTeardownCoordinator.carriersLive? (c : InlineTeardownCoordinator) : IO Bool :=
  c.withLock do
    pure (← c.state.get).carriersLive

/-- Park the connection body on the coordinator's cleanup-completion waiter registry. An
already-complete cleanup resumes immediately. A closed connection ends the wait without
claiming completion. -/
private def InlineTeardownCoordinator.awaitCleanup (c : InlineTeardownCoordinator)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let result : LeanIn.Runtime.PinnedConn.LeafResult Unit ←
    LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pc fun resume => do
      let immediate ← c.withLock do
        let st ← c.state.get
        if st.cleanupDone then
          pure true
        else
          c.state.set { st with waiters := st.waiters ++ [resume] }
          pure false
      if immediate then
        resume (.value ())
  match result with
  | .value () => pure ()
  | .error _ => pure ()
  | .abort _ => pure ()

/-- Join the teardown thread spawned for this route. -/
private def InlineTeardownCoordinator.joinThread (c : InlineTeardownCoordinator) :
    IO TeardownResult := do
  let handle? ← c.withLock do
    pure (← c.state.get).threadHandle?
  match handle? with
  | some task =>
      match ← IO.wait task with
      | .ok result => pure result
      | .error error => throw error
  | none =>
      throw (IO.userError
        "HttpServerLeanin.serveDispatchedWithReport: the teardown thread was not started")

/-- The startup-error path before carriers start: set the route stop flag and stop handler
admission without spawning or joining a teardown thread. -/
private def InlineTeardownCoordinator.abortBeforeCarriers (c : InlineTeardownCoordinator) : IO Unit := do
  c.withLock do
    let st ← c.state.get
    let _ : Except IO.Error Unit ←
      try
        c.drain.stopAccepting
        pure (Except.ok ())
      catch error => pure (Except.error error)
    let st' := { st with stopped := true }
    c.state.set st'
    c.refreshFlags st'

/-- The route's shared serving state. -/
private structure InlineDispatchedRoute (cap : Nat) (Context : Type) where
  handlerContext : Context
  requestLimits : RequestLimits
  pool : LeanIn.Runtime.BlockingPool
  gate? : Option AdmissionGate
  drain : DispatchDrain
  coordinator : InlineTeardownCoordinator
  counts : InlineDispatchCounts
  /-- The route clock applied to each connection read. -/
  clock : LeanIn.Runtime.Clock
  /-- The route's per-call controls for connection reads. -/
  recvControls : LeanIn.Runtime.PinnedRecvControls
  /-- Whether the route can request request cancellation, enabling its slow cancel control. -/
  cancelCapable : Bool

/-- One connection's owner-lane state cell and cross-thread control, passed to its dispatch
step. -/
private structure DispatchConnection where
  stateCell : LeanIn.Runtime.OwnerLaneCell DispatchConnectionState
  control : DispatchConnControl

/-- One inline response awaiting its owner-lane write through the request cursor. -/
private structure InlinePendingResponse where
  cursor : RequestCursor
  response : Http.Server.Response

/-- Dispatch one inline request on the connection's owner lane: claim admission and ticket
with atomics in one owner-lane `liftIO` leaf, invoke the handler directly, classify the result
in one fused leaf with count-before-settlement ordering, and on an actual failure settle the
ticket, claim the route teardown and hold the connection body until cleanup completes before
rethrowing the original error. -/
private def dispatchInlineRequest {cap : Nat} {Context : Type}
    (route : InlineDispatchedRoute cap Context) (handler : DispatchHandler Context)
    (pc : LeanIn.Runtime.PinnedConn) (conn : DispatchConnection)
    (head : Http.H1.RequestHead) (cursor : RequestCursor)
    (lifecycle? : Option ServerLifecycleState := none) :
    LeanIn.Runtime.Pinned (Option InlinePendingResponse) := do
  let started? ← pinnedLiftIO pc do
    if ← route.coordinator.isStoppedFast then
      route.counts.recordOutcome .refused
      pure (none : Option (Nat × LeanIn.Task.Cancel × Option Nat))
    else do
      let admitted ← route.drain.beginAdmit
      if !admitted then
        route.counts.recordOutcome .refused
        pure (none : Option (Nat × LeanIn.Task.Cancel × Option Nat))
      else do
        let control := conn.control
        let state : DispatchConnectionState ← liftM conn.stateCell.get
        let gen := state.generation + 1
        let tokenResult : Except IO.Error LeanIn.Task.Cancel ←
          try
            atomStore control.terminalClaim 0
            atomStore control.cancelRequested 0
            atomStore control.settleWord 0
            atomStore control.phaseWord (encodePhase gen .running true)
            let _ ← atomAdd control.terminalClaim 1
            let cancel ← LeanIn.Task.Cancel.new
            match control.cancelControl? with
            | some cc => cc.publishToken gen cancel
            | none => pure ()
            pure (.ok cancel)
          catch error => pure (.error error)
        match tokenResult with
        | .error error =>
            route.counts.recordOutcome (.handlerFailed error)
            let _ ← settleDispatchedTicket route.drain control gen
            route.drain.endAdmit
            throw error
        | .ok cancel =>
            let state' :=
              { state with generation := gen, stage := .running, ticketActive := true,
                           outcome? := none }
            liftM (conn.stateCell.set state')
            route.drain.endAdmit
            pure (some (gen, cancel, state'.acceptedLoopId?))
  match started? with
  | none => do
      completeServerLifecycle? lifecycle? (.failure .refused)
      pure none
  | some (gen, cancel, lane?) =>
      let request : DispatchRequest :=
        { head := head, lane? := lane?, body := .live cursor.next, cancel? := some cancel }
      let result : Except IO.Error Http.Server.Response ←
        try
          let computation : LeanIn.Runtime.Pinned Http.Server.Response :=
            match lifecycle? with
            | some state =>
                match state.local? with
                | some localCtx =>
                    LeanIn.Runtime.Pinned.withLocal localCtx
                      (handler route.handlerContext request)
                | none => handler route.handlerContext request
            | none => handler route.handlerContext request
          pure (.ok (← computation))
        catch error => pure (.error error)
      match result with
      | .ok response =>
          let turn ← pinnedLiftIO pc do
            let control := conn.control
            if (← atomLoad control.cancelRequested) == 1 then
              route.counts.recordOutcome .cancelledRunning
              let state : DispatchConnectionState ← liftM conn.stateCell.get
              liftM (conn.stateCell.set
                { state with stage := .finished, outcome? := some .cancelledRunning,
                              ticketActive := false })
              let _ ← settleDispatchedTicket route.drain control gen
              pure (false)
            else do
              let state : DispatchConnectionState ← liftM conn.stateCell.get
              liftM (conn.stateCell.set
                { state with stage := .writing, outcome? := none, ticketActive := true })
              atomStore control.phaseWord (encodePhase gen .writing true)
              pure true
          if turn then pure (some { cursor := cursor, response := response })
          else do
            completeServerLifecycle? lifecycle? (.failure .cancelled)
            pure none
      | .error error =>
          let turn ← pinnedLiftIO pc do
            let control := conn.control
            if (← atomLoad control.cancelRequested) == 1 then
              route.counts.recordOutcome .cancelledRunning
              let state : DispatchConnectionState ← liftM conn.stateCell.get
              liftM (conn.stateCell.set
                { state with stage := .finished, outcome? := some .cancelledRunning,
                              ticketActive := false })
              let _ ← settleDispatchedTicket route.drain control gen
              pure (false)
            else do
              route.counts.recordOutcome (.handlerFailed error)
              let state : DispatchConnectionState ← liftM conn.stateCell.get
              liftM (conn.stateCell.set
                { state with stage := .finished, outcome? := some (.handlerFailed error),
                              ticketActive := false })
              let _ ← settleDispatchedTicket route.drain control gen
              pure true
          if turn then
            let _ ← pinnedLiftIO pc
              (route.coordinator.claimTrigger (.inlineFailure error))
            route.coordinator.awaitCleanup pc
            completeServerLifecycle? lifecycle? (.failure .handler)
            throw error
          else do
            completeServerLifecycle? lifecycle? (.failure .cancelled)
            pure none

/-- Finish one written request on the owner lane in one fused step: record the outcome count,
mark the owner state finished, settle the ticket first-wins, and optionally read the route stop
flag for the keep-alive decision. -/
private def finishWrittenRequest {cap : Nat} {Context : Type}
    (route : InlineDispatchedRoute cap Context) (conn : DispatchConnection)
    (outcome : HandlerOutcome) (checkStopped : Bool) : IO Bool := do
  let control := conn.control
  let state : DispatchConnectionState ← liftM conn.stateCell.get
  let gen := state.generation
  route.counts.recordOutcome outcome
  liftM (conn.stateCell.set
    { state with stage := .finished, outcome? := some outcome, ticketActive := false })
  let _ ← settleDispatchedTicket route.drain control gen
  if checkStopped then route.coordinator.isStoppedFast else pure false

/-- Serve one accepted connection through the dispatched route: parse heads, validate framing
and limits, create the lazy bodyless or live body cursor, dispatch one request, write its response
while its ticket is open, settle the ticket after the write or failure, and observe route stop
before reading the next keep-alive request. -/
private partial def inlineHandleDispatchedConnection {cap : Nat} {Context : Type}
    (route : InlineDispatchedRoute cap Context)
    (dispatch : LeanIn.Runtime.PinnedConn → DispatchConnection →
      Http.H1.RequestHead → RequestCursor → Option ServerLifecycleState →
      LeanIn.Runtime.Pinned (Option InlinePendingResponse))
    (runtime? : Option ServerTelemetryRuntime)
    (conn : DispatchConnection)
    (pc : LeanIn.Runtime.PinnedConn) (pending : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  let io := ConnectionIo.raw pc
  let headRead : Except IO.Error HeadRead ←
    match runtime? with
    | none => pure (.ok (← readHeadPinned io route.clock route.recvControls
        route.requestLimits pending))
    | some runtime =>
        try
          pure (.ok (← readHeadPinned io route.clock route.recvControls
            route.requestLimits pending))
        catch error => do
          let lifecycle ← pinnedLiftIO pc (runtime.startRequest fun id =>
            { requestId := id, parseRefusal := true })
          pinnedLiftIO pc (lifecycle.complete (serverHeadReadOutcome error))
          pure (.error error)
  match headRead with
  | .error error => throw error
  | .ok (.endOfConnection) => pure ()
  | .ok (.malformed error) => do
      let lifecycle? ←
        startServerLifecyclePinned pc runtime? fun id =>
          { requestId := id, parseRefusal := true }
      completeServerLifecycle? lifecycle? (.failure .parse)
      throw (.userError s!"malformed request head: {reprStr error}")
  | .ok .limit => do
      let lifecycle? ←
        startServerLifecyclePinned pc runtime? fun id =>
          { requestId := id, parseRefusal := true }
      completeLifecycleOnError lifecycle? do
        if ← pinnedLiftIO pc route.coordinator.isStoppedFast then
          pinnedLiftIO pc (route.counts.recordOutcome .refused)
          completeServerLifecycle? lifecycle? (.failure .refused)
          pure ()
        else do
          completeAfterRefusalWrite lifecycle? (.response { code := 431 }) do
            let _ ← writeResponsePinned io route.pool .get none headLimitRefusal
            pure ()
          pure ()
  | .ok (.ok head afterHead) => do
      let lifecycle? ←
        startServerLifecyclePinned pc runtime? fun id =>
          { requestId := id
            parseRefusal := false
            method := some head.method
            routeTemplate :=
              match runtime? with
              | none => none
              | some runtime => runtime.config.routeTemplate head
            headers := serverStartHeaders head }
      let requestScan := requestHeadScan head
      let cursor? ← completeLifecycleOnError lifecycle? do
        if ← pinnedLiftIO pc route.coordinator.isStoppedFast then
          pinnedLiftIO pc (route.counts.recordOutcome .refused)
          completeServerLifecycle? lifecycle? (.failure .refused)
          pure (none : Option RequestCursor)
        else do
          match requestScan.refusal? with
          | some status => do
              completeAfterRefusalWrite lifecycle? (.response status) do
                let _ ← writeResponsePinned io route.pool head.method none
                  (refusalResponse head status)
                pure ()
              pure none
          | none => do
              if requestScan.fixedBodyOverLimit route.requestLimits then do
                completeAfterRefusalWrite lifecycle? (.response { code := 413 }) do
                  let _ ← writeResponsePinned io route.pool head.method none
                    (refusalResponse head { code := 413 })
                  pure ()
                pure none
              else do
                let cursor ←
                  if requestScan.bodyless then
                    pure (RequestCursor.empty afterHead)
                  else do
                    let decoder ←
                      match requestScan.decoder? with
                      | .ok state => pure state
                      | .error error => do
                          completeServerLifecycle? lifecycle? (.failure .parse)
                          throw (.userError s!"request body framing refused: {reprStr error}")
                    let live ← pinnedLiftIO pc
                      (PinnedBodyCursor.new io route.clock route.recvControls
                        route.requestLimits.wire route.requestLimits.maxBodyBytes decoder afterHead
                        lifecycle?)
                    pure (RequestCursor.live live)
                pure (some cursor)
      match cursor? with
      | none => pure ()
      | some cursor => do
              let turn? ←
                try
                  dispatch pc conn head cursor lifecycle?
                catch error => do
                  cursor.release pc
                  completeServerLifecycle? lifecycle? (.failure .handler)
                  throw error
              match turn? with
              | none => do
                  cursor.release pc
                  pure ()
              | some pendingResponse => do
                  let written : Except IO.Error (Option ByteArray) ←
                    try
                      let rest? ←
                        finishResponsePinned io route.pool route.clock route.recvControls
                          head requestScan afterHead pendingResponse.cursor pendingResponse.response
                          lifecycle?
                      pure (.ok rest?)
                    catch error => pure (.error error)
                  match written with
                  | .ok rest? =>
                      match rest? with
                      | none =>
                          let _ ← pinnedLiftIO pc
                            (finishWrittenRequest route conn .completed false)
                          pure ()
                      | some rest =>
                          if ← pinnedLiftIO pc
                            (finishWrittenRequest route conn .completed true)
                          then pure ()
                          else
                            inlineHandleDispatchedConnection route dispatch runtime? conn pc rest
                  | .error error => do
                      pendingResponse.cursor.release pc
                      let _ ← pinnedLiftIO pc
                        (finishWrittenRequest route conn (.handlerFailed error) false)
                      completeServerLifecycle? lifecycle? (serverErrorOutcome error)
                      throw error

/-- One accepted connection's body on the dispatched route: refuse it empty and count it when
route admission is stopped, otherwise serve it under the accept admission gate with one
owner-lane state cell, control handle and registry slot created and removed once per
connection, and park in `PinnedConn.awaitLeaf` on cleanup completion only when the atomic
teardown-pending flag is set when the body exits. -/
private def inlineServeDispatchedConnectionBody {cap : Nat} {Context : Type}
    (route : InlineDispatchedRoute cap Context)
    (dispatch : LeanIn.Runtime.PinnedConn → DispatchConnection →
      Http.H1.RequestHead → RequestCursor → Option ServerLifecycleState →
      LeanIn.Runtime.Pinned (Option InlinePendingResponse))
    (runtime? : Option ServerTelemetryRuntime)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let stopped ← pinnedLiftIO pc route.coordinator.isStoppedFast
  let outcome : Except IO.Error Unit ←
    try
      if stopped then
        pinnedLiftIO pc route.counts.recordRefusedConnection
        pure (.ok ())
      else do
        serveWithAdmission route.gate? pc do
          let stateCell ← pinnedLiftIO pc
            (LeanIn.Runtime.OwnerLaneCell.new ({} : DispatchConnectionState))
          let controlCreated : Except IO.Error DispatchConnControl ←
            try
              pure (.ok (← pinnedLiftIO pc
                (DispatchConnControl.new route.cancelCapable)))
            catch error => pure (.error error)
          match controlCreated with
          | .error error =>
              pinnedLiftIO pc
                (show IO Unit from liftM
                  (LeanIn.Runtime.OwnerLaneCell.markOnPublish stateCell))
              throw error
          | .ok control =>
              let lane? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
              pinnedLiftIO pc do
                let st : DispatchConnectionState ← liftM stateCell.get
                liftM (stateCell.set { st with acceptedLoopId? := lane? })
              let conn : DispatchConnection :=
                { stateCell := stateCell, control := control }
              let slotId ← pinnedLiftIO pc
                (route.coordinator.registerSlot
                  { control := control,
                    cancel := dispatchCancelAction route.drain route.counts control })
              let handlerOutcome : Except IO.Error Unit ←
                try
                  let _ ← inlineHandleDispatchedConnection route dispatch runtime? conn pc
                    ByteArray.empty
                  pure (.ok ())
                catch error => pure (.error error)
              pinnedLiftIO pc do
                route.coordinator.unregisterSlot slotId
                let st : DispatchConnectionState ← liftM stateCell.get
                liftM (stateCell.set
                  { st with generation := st.generation + 1, stage := .finished,
                              ticketActive := false })
                liftM (LeanIn.Runtime.OwnerLaneCell.markOnPublish stateCell)
              match handlerOutcome with
              | .ok () => pure ()
              | .error error => throw error
        pure (.ok ())
    catch error => pure (.error error)
  if ← pinnedLiftIO pc route.coordinator.teardownPendingFast then
    route.coordinator.awaitCleanup pc
  match outcome with
  | .ok () => pure ()
  | .error error => throw error

/-- Serve the inline selection through the owner-lane fast path: per-connection state in one
`OwnerLaneCell`, route counters and handler drain on atomics, teardown observing atomic flags,
and the handler running on the connection's owner lane. The mailbox step is `notNeeded` and
`mailbox?` is `none` in the returned report. -/
private def serveDispatchedInlineRoute {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (handler : DispatchHandler Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × DispatchReport) := do
  let gate? ← match options.admission? with
    | some bound => some <$> AdmissionGate.new bound
    | none => pure none
  let hooks ← LeanIn.Runtime.Hooks.new
  let (clock, recvControls) := resolveReadControls hooks readControls
  let pool ← LeanIn.Runtime.BlockingPool.new streamingPoolWidth
  let drain ← DispatchDrain.new options.teardown
  let coordinator ← InlineTeardownCoordinator.new drain pool
  let counts ← InlineDispatchCounts.new
  let cancelCapable : Bool :=
    options.stop?.isSome ||
      match options.teardown with
      | .settle => false
      | _ => true
  let route : InlineDispatchedRoute cap Context :=
    { handlerContext := handlerContext, requestLimits := requestLimits, pool := pool,
      gate? := gate?, drain := drain, coordinator := coordinator, counts := counts,
      clock := clock, recvControls := recvControls, cancelCapable := cancelCapable }
  let runtime? ← ServerTelemetryRuntime.new options.telemetry?
  let connectionBody : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned Unit :=
    fun pc => inlineServeDispatchedConnectionBody route
      (fun pc conn head cursor lifecycle? =>
        dispatchInlineRequest route handler pc conn head cursor lifecycle?) runtime? pc
  let announceWithSignal : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
    fun boundAddr listenerRoute => do
      coordinator.markCarriersLive
      announce boundAddr listenerRoute
  let watchId? ← match options.stop? with
    | none => pure (none : Option Nat)
    | some token =>
        LeanIn.Task.Cancel.watch token (do
          let _ ← coordinator.claimTrigger .stopToken
          pure ())
  let unwatch : IO Unit := do
    match options.stop?, watchId? with
    | some token, some id => LeanIn.Task.Cancel.unwatch token id
    | _, _ => pure ()
  let groupAttempt :
      Except IO.Error
        (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × LeanIn.Runtime.Drain.Report) ←
    try
      pure (.ok (← LeanIn.Runtime.serveGroupCarriersWithReport executor hooks p address
        count? forceHandoff announceWithSignal connectionBody))
    catch error => pure (.error error)
  match groupAttempt with
  | .error outerError =>
      let live ← coordinator.carriersLive?
      if live then
        let _ ← coordinator.claimTrigger .naturalReturn
        let _ ← coordinator.joinThread
        unwatch
        throw outerError
      else
        coordinator.abortBeforeCarriers
        (try
           pool.shutdown
           pool.shutdownAndWait
         catch _error => pure ())
        unwatch
        throw outerError
  | .ok (carriers, outcome, groupReport) =>
      let _ ← coordinator.claimTrigger .naturalReturn
      let teardown ← coordinator.joinThread
      unwatch
      let recordedFailure? ← coordinator.recordedHandlerFailure?
      let waitStatus : StepStatus :=
        if groupReport.accepted == groupReport.settled then
          match outcome with
          | .ok () => .clean
          | .error error =>
              match recordedFailure? with
              | some _ => .clean
              | none => .failed error
        else
          match outcome with
          | .error error => .failed error
          | .ok () =>
              .failed (.userError
                "HttpServerLeanin.serveDispatchedWithReport: the group returned with accepted connections not settled")
      let steps : List StepRecord :=
        [ { step := .stopAccepting, status := teardown.stopStatus },
          { step := .drainHandlers, status := teardown.drainStatus },
          { step := .closeMailboxes, status := teardown.mailboxStatus },
          { step := .closeBlockingPool, status := teardown.poolStatus },
          { step := .waitConnections, status := waitStatus } ]
      let (handlerOutcomes, refusedConnections) ← counts.snapshot
      let closeOutcome : CloseOutcome :=
        match steps.find? (fun record =>
            match record.status with
            | .failed _ => true
            | _ => false) with
        | some record =>
            match record.status with
            | .failed error => .stepFailed record.step error
            | _ => .closed
        | none =>
            match recordedFailure? with
            | some error => .handlerFailed error
            | none =>
                match teardown.handlers.kind with
                | .aborted => .aborted
                | .timedOut => .timedOut
                | .closed => .closed
      let report : DispatchReport :=
        { outcome := closeOutcome, steps := steps, group := groupReport,
          handlers := teardown.handlers, handlerOutcomes := handlerOutcomes,
          refusedConnections := refusedConnections, mailbox? := none }
      pure (carriers, outcome, report)

/-- Serve ordinary HTTP responses on the pinned group-carrier route through the one dispatch
interface, returning the route's observational teardown report beside the existing pair.
`DispatchSelection.inline` runs the handler on the connection's owner lane through the
owner-lane fast path: per-connection request state lives in one `OwnerLaneCell`, route counters
and handler drain use atomics, and teardown observes atomic flags with no coordinator lock on
the request path. `DispatchSelection.mailbox` keeps the bounded mailbox path: the request body
is buffered on the owner lane and the handler job runs off the connection's lane through the
route mailbox, with the connection parked on `PinnedConn.awaitLeaf` until the result returns.

Both selections share the route's pipeline, refusal, limits, framing, reuse and handler-error
behavior, the accept-boundary `options.admission?` occupancy bound, and the trailing
`readControls` for request reads. Teardown is claimed first-wins by the optional `options.stop?`
token, an actual inline handler failure, or natural group return; the route stops accepting
handlers, closes the handler drain under `options.teardown`, shuts the mailbox down for the
mailbox selection (`closeMailboxes` is `notNeeded` for inline), shuts the blocking pool down and
waits for it, and observes the group's own connection drain at group return. The returned
`DispatchReport` carries the terminal `CloseOutcome`, one `StepRecord` per teardown step in
fixed order, the group and handler drain reports, first-wins handler outcome counts, generated
refused-connection count, and `mailbox?` (`none` for inline). -/
def serveH1CarrierGroupPinnedDispatchWithReport {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (selection : DispatchSelection Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × DispatchReport) := do
  match selection with
  | .inline handler =>
      serveDispatchedInlineRoute executor handlerContext p address handler options requestLimits
        count? forceHandoff announce readControls
  | .mailbox mailbox =>
      serveDispatchedMailboxRoute executor handlerContext p address mailbox options requestLimits
        count? forceHandoff announce readControls

/-- Deprecated alias of `serveH1CarrierGroupPinnedDispatchWithReport`. -/
@[deprecated "use HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport" (since := "2026-12-20")]
def serveDispatchedWithReport {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (selection : DispatchSelection Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit × DispatchReport) :=
  serveH1CarrierGroupPinnedDispatchWithReport executor handlerContext p address selection options
    requestLimits count? forceHandoff announce readControls

/-- Serve ordinary HTTP responses on the pinned group-carrier route through the one dispatch
interface. Same parameters and pair result as `serveH1CarrierGroupPinnedDispatchWithReport`, which it calls and
whose observational report it discards; `options.admission?` bounds connections currently being
served on both selection branches, the trailing `readControls` is forwarded to
`serveH1CarrierGroupPinnedDispatchWithReport` for the route's connection reads; `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingUpgrade` take no
`DispatchOptions` and accept their own trailing `readControls`. -/
def serveH1CarrierGroupPinnedDispatch {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (selection : DispatchSelection Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let (carriers, outcome, _report) ←
    serveH1CarrierGroupPinnedDispatchWithReport executor handlerContext p address selection options
      requestLimits count? forceHandoff announce readControls
  pure (carriers, outcome)

/-- Deprecated alias of `serveH1CarrierGroupPinnedDispatch`. -/
@[deprecated "use HttpServerLeanin.serveH1CarrierGroupPinnedDispatch" (since := "2026-12-20")]
def serveDispatched {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress)
    (selection : DispatchSelection Context)
    (options : DispatchOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH1CarrierGroupPinnedDispatch executor handlerContext p address selection options
    requestLimits count? forceHandoff announce readControls

end HttpServerLeanin

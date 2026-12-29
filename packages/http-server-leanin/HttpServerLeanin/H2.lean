/-
  The HTTP/2 serving route over LeanIn's pinned group-carrier entrypoint.

  One accepted `PinnedConn` owns the protocol on its owner lane. Under `.mailbox`, one long-lived
  compiled connection machine, a connection reader child and the connection event channel run the
  handshake and frame loop; the machine feeds each frame to the pure server core in
  `Http.H2.Server`, performs the core's delivery actions on the owner lane, and writes each
  coalesced batch through `PinnedConn.sendAsync` (one chunk) or `PinnedConn.sendAllAsync` (several
  chunks). Under `.inline`, a Pinned-native owner-lane connection loop reads directly with
  `PinnedConn.recvOnDeliverRoute` (or `PinnedConn.recvWithPinned` only when the caller supplies
  read controls) and writes each coalesced batch through `PinnedConn.send` (one chunk) or
  `PinnedConn.sendAll` (several chunks) from the owner-lane step; the fixed/eager inline path
  creates no event channel and no reader child. Only the owner writes, so every frame keeps its
  wire order.

  Under the default `.mailbox` dispatch (`H2Options.dispatch`), a bodyful request stream (one whose
  head arrives without `END_STREAM`) gets one bounded mailbox channel with one receiving
  computation: the stream's worker task, spawned on the shared executor. The owner offers the
  stream's typed work item and every body piece or trailers block with the channel's non-blocking
  `trySend`; when a mailbox is full the message stays in the owner's per-stream pending queue, and
  every delivery opportunity re-offers the queue's head until the mailbox is full or the queue is
  empty, so a not-yet-started stream's work item and a live stream's trailing block are delivered
  promptly. The pending queue is bounded by the pure core's withheld receive credit, because no
  `bodyConsumed` event is reported for octets the handler has not received from the mailbox. A
  bodyless request stream (one whose head arrives with `END_STREAM`) takes a direct worker task
  instead: no per-stream mailbox channel, no channel work item, no pending queue and no close drain
  are created, its request body reader constantly reports `.end`, and the owner spawns its one
  worker task at the complete-frame-batch delivery flush so a reset in the same batch retires the
  stream before its handler starts, keeping the handler off the owner lane and concurrent across
  bodyless streams. Under `.inline`, no per-stream mailbox channel, per-stream handler worker
  task, or channel work item is created: the owner buffers the request body on its lane
  (reporting each buffered piece as consumed) and, once the request side is complete —
  immediately for a bodyless request — runs the handler first step synchronously on the
  connection's owner lane under a connection-local operation context, one handler at a time, so a
  synchronously completing handler continues inline with no await and the next inline stream's
  handler starts only after the previous one returns. Only a handler whose first step suspends
  uses the connection-local bounded owner-lane handoff. After a handler commits a non-fast
  streaming response, its owner-lane response pump opens and pulls the source through
  `BlockingPool.spawnBlockingDirect` continuations that return to the owner lane, frames each
  piece immediately under the response buffer credit, and remains between pulls while pending,
  so the owner keeps reading frames and observing resets; a sink producer still runs off-owner
  and reports through the connection's bounded targeted owner handoff. Body pieces carry the
  stream offset the pure core assigned; the body cursor asserts each piece continues at the
  expected offset, so order is established by the offset relation rather than by delivery order
  under both selections, and under `.inline` the cursor reads the owner-buffered snapshot from
  its owner-thread cell.
  Under `.mailbox` the typed work item implements `Dispatch.MailboxJob` here without touching
  `Dispatch.lean`, so the dispatch seam does not depend on how a handler is authored.

  Handler response sources that are not strictly attested run on the route's H2-owned blocking
  pool (`BlockingPool`) at width `serveH2SharedPoolWidth` (16), so more than four concurrent
  long-lived streaming responses each keep a pool worker for their source open and pull. Both the
  group route and `serveH2SinglePinnedStreaming` use that width; H1 routes keep their own. Those
  streaming response pumps on both dispatch selections are credit-aware and bounded: the owner
  computes the grant from `Http.H2.Server.State.responseCredit` (bounded by
  `Http.H2.Server.maxResponsePendingBytes`, 65536 octets) and re-grants whenever a response step
  or received frame drains buffered response bytes, so a slow or zero send window stops source
  pulls at the pending bound instead of growing unsent response bytes without bound. A mailbox
  pump asks the owner lane for response pending credit (`ServerEvent.responseCreditRequest`),
  slices a source piece into chunks no larger than the granted credit, and awaits the grant on
  its per-stream capacity-1 credit channel; an inline pump computes and slices on the owner lane
  directly with no per-stream credit channel, and a reset, stream retirement, GOAWAY or
  connection failure stops it with no further pull or send. The empty final DATA chunk needs no
  credit. The attested and prefetch fast paths deliver their bounded bytes in one action batch
  without a credit request. When a handler returns
  nonempty `H2Response.trailers`, the response is delivered without `END_STREAM` on its body DATA
  and a `ServerEvent.responseTrailers` event hands the trailing headers to the owner event path
  after the body completes (or after a bodyless response's head without `END_STREAM`); the
  streaming pump sends that trailers event at the source's `.end` instead of the empty final
  chunk, and the owner steps it through the pure core's `Event.responseTrailers`, which frames a
  trailing HEADERS block carrying `END_STREAM` (split into CONTINUATION frames by the peer's
  frame-size limit) after every buffered body DATA octet has drained under flow control. A
  trailer-bearing response skips the attested and prefetch fast paths and uses the generic
  streaming or head path; a head-only response (HEAD, a no-body status, or 205) with nonempty
  trailers is a pre-byte stream-local failure; a reset, GOAWAY or connection failure while
  trailers are pending discards them with the existing typed failure and callback behavior. On an
  inline route, a response body source that strictly attests its exact eager bytes — its
  `eagerBytes?` is present and its declared `length` equals those bytes' size — at most
  `h2InlineResponseBufferLimit` octets long, on a non-head-only response carrying no `Trailer`
  header field (matched ASCII-case-insensitively), is delivered directly from those attested bytes
  on the owner lane regardless of `inlineResponsePrefetch`: the response head and body chunk
  events are stepped through the pure core as one action batch, with no reader open and no
  blocking-pool hop, so the contiguous HEADERS/CONTINUATION and DATA frames go out as one write
  batch where flow control allows, and empty attested bytes frame as a head without END_STREAM
  followed by one empty final DATA chunk. Otherwise inline response delivery streams by default:
  with `inlineResponsePrefetch := false` (the default) a streaming inline response writes its
  HEADERS on the owner lane before opening or pulling the source, then installs an owner-lane
  response pump that opens and pulls the body source through `BlockingPool.spawnBlockingDirect`
  continuations returning to the owner lane, slices each piece under the response buffer credit,
  and frames every non-empty piece immediately as non-final DATA followed by one empty final
  DATA chunk or the response trailers event. The owner keeps reading connection frames between
  pending pulls, so a peer RST_STREAM or GOAWAY during a live response retires the stream and
  drops its pump with no further DATA; resolving an off-owner completion back onto the owner
  lane lazily creates the connection's bounded targeted handoff ring and reader child. With
  `inlineResponsePrefetch := true`
  on an inline route, such a body source whose exact declared length is at most
  `h2InlineResponseBufferLimit` and whose response carries no `Trailer` header field is drained in
  one blocking-pool action (opening the source and pulling its pieces up to the declared length or
  early end) and its response head and pieces are stepped through the pure core as one action
  batch, so the contiguous HEADERS/CONTINUATION and DATA frames go out as one write batch where
  flow control allows; a source that overruns its declared length frames the head, the collected
  pieces and the oversized piece as non-final chunks in that batch and then installs the
  owner-lane streaming pump for the open reader. Head-only and bodyless responses send the head with `END_STREAM` and never open
  the source; larger, unknown-length and trailer-bearing responses keep the streaming delivery
  machine, and a moved attestation whose declared length disagrees with its eager bytes takes this
  non-attested inline path with its declared length (streaming by default, or the prefetch path
  when eligible and opted in). On a mailbox route, a response body source that meets the same
  strict attested eligibility on a non-head-only final response is delivered as one response
  batch event from the stream's worker to the owner lane: the owner steps the response head, its
  non-final body chunk event and one empty final body chunk event (just the empty final chunk for
  empty attested bytes) through the pure core as one action batch, with no reader open and no
  blocking-pool hop, so the contiguous
  HEADERS/CONTINUATION and DATA frames go out as one write batch where flow control allows, and
  flow-control withholding, reset suppression, trailers exclusion and failure mapping are those
  of the pure core. Non-attested mailbox responses keep the generic streaming machine, writing
  the head before opening or pulling the source on the blocking pool and pulling to its terminal
  `.end`; `inlineResponsePrefetch` is ignored for them, so it selects only the inline prefetch
  path for non-attested sources. A handler or response-policy failure before any response
  byte is stream-local: the route writes `RST_STREAM(INTERNAL_ERROR)` for that stream, writes no
  response byte, retires the stream with its withheld connection credit returned, and keeps
  serving the other streams. A peer reset or a connection-level failure closes a bodyful mailbox
  stream's mailbox after setting its reset flag, marks a bodyless mailbox stream reset and removes
  its runtime, or retires the inline stream, drops its owner-lane response pump and marks its
  cursor reset, destroying the cursor's owner-thread cell on the owner thread;
  a bodyful mailbox stream's single receiver drains every buffered message without starting work
  for a reset stream, and a handler's body cursor reports the reset instead of delivering queued or
  buffered body pieces while a bodyless stream's constant reader keeps reporting `.end`. A
  connection-level failure writes a GOAWAY carrying its mapped RFC 9113 error code, applies
  `failAll`, closes every active bodyful stream's mailbox or marks each active bodyless mailbox
  stream reset and removes its runtime or drops each active inline stream's response pump, marks
  its cursor reset and destroys its owner-thread cursor cell, clears the inline state, closes a
  mailbox event channel or destroys an inline targeted handoff ring, and reports the failure
  and every `failAll` stream outcome through the required `onFailure` callback.

  On the v0.34.1 runtime, the inline default no-controls read uses
  `PinnedConn.recvOnDeliverRoute` and a caller-controlled read uses `PinnedConn.recvWithPinned`;
  both first attempt one eager owner-lane buffered take (`Io.ownerBufferedRead`) behind the
  owner-lane close/cancel gate and keep their unchanged fallback when it is declined or the buffer
  is empty. `PinnedConn.readEvent` is not used for that default read: its non-eager path
  delegates to `recvAsync` and its private mutex/condvar arbiter, which would reintroduce
  per-request runtime locks on a declined or empty buffered take. The owner-lane read
  helper takes a point-in-time `PinnedConn.state` snapshot (owner-checked acquire loads of the
  sticky `closed`, `writeShutdown`, `peerClosed` and `peerReset` flags, no lock, stop
  registration or wake) and short-circuits a closed or peer-terminal connection; the peer flags
  are set only by `readEvent`, so they remain false on this route and are carried only for a
  future explicit `readEvent` path.

  The inline connection's lazily created bounded targeted event handoff remains
  `LaneHandoff.Mpsc`. That ring is not migrated to the v0.34.1 native `StreamJob`: the ring
  carries three producer classes — the owner-lane reader child's bytes/eof, the
  owner-lane response-pump completion wakes, and concurrent off-owner inline sink producer
  `sinkReady`/`responseFailed` notifications — and applies multi-waiter bounded backpressure
  when full, whereas `StreamJob` is a single-producer/single-owner queue with at most one parked
  producer (a second producer is refused `.busy`) and no equivalent multi-producer full-queue
  handoff. Replacing it would need split queues/`selectOwner`, a coalesced wake plus owner scan, or
  admission-push staging and would risk the existing sink timing. The existing per-stream
  capacity-1 `StreamJob` sink-operation queue is unchanged, and the inline handler-deferred
  handoff is one
  resume callback through the bounded `awaitLeaf` handoff rather than a queue
  (`StreamJobOwner`/`OwnerSession` are not applicable to the inline route). The `.mailbox`
  route keeps its per-stream `Task.Sync.Channel`/`Task`/spawn machinery: mailbox native-ring and
  `StreamJob` adoption and the related general client/runtime (#302), stream-job/fallback (#298)
  and mailbox (#316) residuals are deferred. No claim is made that LeanIn-internal operations
  allocate nothing or take no locks beyond the route-level counters and the externally measured
  evidence; the direct pinned `send`/`sendAll` eager send path and the deferred handoff retain
  their runtime registrations and are measured rather than asserted absent.

  The approved inline owner-lane acceptance scope is the eager/ready fast path: attested
  eager/fixed response sources, already-buffered or bodyless requests, and ready owner-lane
  send/receive carry no per-request route/runtime mutex, condvar, global registry/stop-table lock,
  or wake-all, with bounded owner-targeted handoff only for gated/off-owner work. Sequential
  empty-buffer receive fallback remains a documented residual (#319: stop-registration/commit
  basemutex ~5/req, global `Leaf.watchCancel` observer locks 3/req, `pinnedTaken` 2/req, and
  downstream inline `Task.Cancel.new` token-mint allocations (2 `Std.Mutex` allocs/req,
  downstream); H2 non-eager `pthread_mutex` and `CarrierLoop.notePoll` costs remain
  (`pthread_mutex_lock` increment 0.381/req; `CarrierLoop.notePoll` increment 0.127/req,
  floor 3)), adverse allocator-call rows are disclosed (inline
  1138.93→1195.36 and dispatch-inline 1151.93→1195.05 calls/req, with Ir/req 196,155.1→141,093.3
  and 198,503.8→141,050.6), and mailbox route adoption/speedups remain deferred (#302/#298/#316)
  and are not claimed lock-free. No strict lock-free sequential-empty-buffer, zero-allocation, or
  speedup claim is made.

  Telemetry: the route accepts an inert-by-default telemetry seam on `H2Options` and
  `H2InlineOptions` (`telemetry`, `routeTemplate`, `streamLocal`). For every request stream it
  calls `Http.Telemetry.Observer.onServerComplete` exactly once with the parsed method (or `none`
  for a parse refusal before a method is known), the application-supplied route
  template (never a raw request path), terminal outcome, application request/response DATA payload
  bytes, and a route-measured monotonic duration. The application route-template resolver runs
  once per delivered request head and only its `RouteTemplate` result is retained; the application
  stream-local factory runs once per stream with `H2StreamTelemetry` (stream id, method, route
  template) and a returned `Task.Local` is installed through `Pinned.withLocal` on inline
  owner-lane handler execution and `Task.Async.withLocal` on mailbox worker dispatch and on the
  route-spawned off-owner streaming-response producer, so handler code observes it through
  `Task.Local.traceContext`. With inert defaults no resolver or factory
  runs, no `withLocal` call is made, and all existing route behavior is preserved.

  `H2Options.serverTelemetry` and `H2InlineOptions.serverTelemetry` add an inert-by-default
  start/complete seam (`H2ServerStart`, `H2ServerComplete`, `H2ServerTelemetry`). When
  `serverTelemetry = some config` it is authoritative: the route resolves the route template once
  per parsed head before `config.onStart` (carrying the stream id, parsed method, validated
  template and decoded regular headers in received name/value form, never pseudo-headers or a raw
  path), inserts the stream's completion claim after a successful start and before calling
  `config.localContext` for non-refusal streams (installing its local through the same per-stream
  transport), and emits exactly one `config.onComplete` per started stream across normal
  completion, reset, GOAWAY/fail-all, connection failure and teardown. A parse refusal naming a
  known nonzero stream emits a start with `parseRefusal := true` and empty method/template/headers
  and completes immediately without calling `localContext`; connection-level failures with no
  identifiable stream emit no lifecycle. With `serverTelemetry := none` the legacy
  `telemetry.onServerComplete`/`streamLocal` path above is unchanged. When `some config`, legacy
  `telemetry.onServerComplete` and `streamLocal` are never called.
-/
import HttpServerLeanin.Dispatch
import HttpServerLeanin.Server
import Http.H2
import Http.Telemetry
import LeanIn.Async
import LeanIn.Runtime.AtomicUInt64
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Blocking
import LeanIn.Runtime.Clock
import LeanIn.Runtime.LaneHandoff.Mpsc
import LeanIn.Runtime.Net
import LeanIn.Runtime.OwnerLaneCell
import LeanIn.Runtime.StreamJob
import LeanIn.Task.Error
import LeanIn.Task.Slot
import LeanIn.Task.Sync
import Std.Data.HashMap
import Std.Sync.Mutex

namespace HttpServerLeanin

open Http
open HttpServerLeanin.Dispatch

/-! ## The public HTTP/2 handler surface -/

/-- How `serveH2CarrierGroupPinnedStreaming` dispatches one request stream's handler computation. -/
inductive H2Dispatch where
  /-- The default: each bodyful request stream gets one bounded mailbox channel and one worker
  computation spawned on the executor, while a bodyless request (head with `END_STREAM`) gets one
  direct worker task with a constant `.end` body reader and no per-stream mailbox channel, work
  item, pending queue or close drain. -/
  | mailbox
  /-- Each request stream runs without a per-stream mailbox channel or per-stream handler worker
  computation: the connection's owner lane buffers the request body and runs the handler first
  step synchronously on the owner lane under a connection-local context, one handler at a time;
  a suspended handler uses the connection's bounded owner-lane handoff. A non-fast streaming
  response's owner-lane pump pulls its source through `BlockingPool.spawnBlockingDirect`
  continuations that return to the owner lane, so the owner keeps observing peer frames and
  resets during a live response. The owner-lane reader takes a point-in-time `PinnedConn.state`
  snapshot and reads through v0.30 eager `PinnedConn.recvOnDeliverRoute` (no controls) or
  `PinnedConn.recvWithPinned` (caller controls) with their unchanged fallbacks. -/
  | inline
  deriving Repr, BEq, DecidableEq

/-- One observation from an HTTP/2 request body cursor. Each body piece carries the cumulative
stream offset the server core assigned it, so a consumer can assert contiguous delivery without
relying on channel delivery order. -/
inductive H2BodyRead where
  /-- Body bytes at `offset`, and whether the frame that carried them ended the request. -/
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  /-- The request's trailing headers, which ended the request side. -/
  | trailers (trailers : Array Http.Header)
  /-- The request body ended with no further bytes. -/
  | end
  /-- The request body could not be completed; the detail says why. -/
  | error (detail : String)
  deriving BEq

/-- A live cursor over one HTTP/2 request body. Each pull is a runtime computation: under
`.mailbox` a bodyful stream's cursor is its mailbox's single receiving computation while a bodyless
stream's cursor constantly reports `.end`; under `.inline` it reads the owner-buffered request
body (and a bodyless stream's cursor likewise reports `.end`). -/
structure H2BodyReader where
  /-- The next observation from the body. -/
  next : LeanIn.Task.EAsync IO.Error H2BodyRead

/-- Step one body read to completion with an unbound context and a no-op push. The cursor's own
captured push drives its awaits, so the completion callback may run synchronously in `step` or
later on the worker that fires the cursor's awaited operation; either way the single result is
published under a mutex and the caller waits on a condition variable. -/
private def stepH2BodyReadIO (next : LeanIn.Task.EAsync IO.Error H2BodyRead) :
    IO (Except IO.Error H2BodyRead) := do
  let outcome ← Std.Mutex.new (none : Option (Except IO.Error H2BodyRead))
  let ready ← Std.Condvar.new
  let publish (value : Except IO.Error H2BodyRead) : IO Unit := do
    outcome.atomically do
      if (← get).isNone then
        set (some value)
    ready.notifyAll
  let cancel ← LeanIn.Task.Cancel.new
  let ctx := LeanIn.Task.Ctx.unbound cancel (fun _ => pure ())
  try
    next.step (fun value _ => publish value) ctx
  catch error =>
    publish (.error error)
  outcome.atomicallyOnce ready
    (pred := do pure (← get).isSome)
    (k := do
      match ← get with
      | some value => pure value
      | none =>
          pure (.error (.userError "the HTTP/2 request body pull completed without a result")))

/-- Pull the next request body observation for a live body source, preserving the cumulative
offset relation the HTTP/2 cursor assigns, skipping empty non-final pieces, yielding an
`endStream` piece before the following `.end`, mapping request trailers to `.end`, and preserving
cursor failure details as `.error`. -/
private partial def pullBodySourceReadIO (reader : H2BodyReader)
    (expectedOffset : IO.Ref Nat) (ended : IO.Ref Bool)
    (failure : IO.Ref (Option String)) : IO Http.BodyRead := do
  match ← failure.get with
  | some detail => pure (.error detail)
  | none =>
      if ← ended.get then
        pure .end
      else
        match ← stepH2BodyReadIO reader.next with
        | .error error =>
            let detail := toString error
            failure.set (some detail)
            pure (.error detail)
        | .ok observation =>
            match observation with
            | .piece offset bytes endStream =>
                let expected ← expectedOffset.get
                if offset != expected then
                  let detail :=
                    s!"the HTTP/2 request body chunk at offset {offset} does not continue the previous chunk at {expected}"
                  failure.set (some detail)
                  pure (.error detail)
                else
                  expectedOffset.set (expected + bytes.size)
                  if bytes.isEmpty && !endStream then
                    pullBodySourceReadIO reader expectedOffset ended failure
                  else
                    if endStream then
                      ended.set true
                    pure (.piece bytes)
            | .trailers _ =>
                ended.set true
                pure .end
            | .end =>
                ended.set true
                pure .end
            | .error detail =>
                failure.set (some detail)
                pure (.error detail)

/-- The live `Http.BodySource` form of this request body cursor: `length` is absent, there is no
eager attestation, and `openReader` is single-use — a second open yields a reader whose first
pull returns a typed `.error` instead of replaying a non-replayable live body. Each pull steps
the cursor's `EAsync` computation under an unbound context with a no-op push while the cursor's
captured route push drives its awaits, waiting on a mutex and condition variable so the pull can
be called from an off-owner consumer such as a transport body pump.

A cursor is pulled off-owner; a handler running on the connection's owner lane must not block on
a pull, because the owner lane drives the frame and credit steps the awaited cursor operation
needs. Empty non-final pieces are skipped, an `endStream` piece yields its chunk before the
following `.end`, request trailers map to `.end`, and cursor errors or thrown IO exceptions are
delivered as `.error` with the original detail. -/
def H2BodyReader.toBodySource (reader : H2BodyReader) : IO Http.BodySource := do
  let opened ← IO.mkRef false
  pure
    { length := none
      openReader := do
        let wasOpened : Bool ← opened.swap true
        if wasOpened then
          let refused : IO Http.BodyRead :=
            pure (.error "the HTTP/2 request body source is single-use and was already opened")
          pure { next := refused }
        else
          let expectedOffset ← IO.mkRef (0 : Nat)
          let ended ← IO.mkRef false
          let failure ← IO.mkRef (none : Option String)
          pure { next := pullBodySourceReadIO reader expectedOffset ended failure } }

/-- A request as `serveH2CarrierGroupPinnedStreaming` delivers it to an `H2StreamingHandler`: its stream identity, its parsed head,
and a live cursor over the body octets in the cumulative offset order the pure core defined. -/
structure H2Request where
  /-- The client stream identifier this request occupies. -/
  streamId : UInt32
  /-- The parsed request head: method, scheme, authority, path and regular fields. -/
  head : Http.H2.Server.RequestHead
  /-- A live cursor over the request body. -/
  body : H2BodyReader

/-- An HTTP/2 handler: the caller's own handler context, the request, and the response
computation. Under the default `.mailbox` dispatch the handler runs off the connection's owner
  lane, a bodyful stream's body pulls are the stream mailbox's receives while a bodyless request's
  body reader constantly reports `.end`, and its response body source's IO work runs on the route's
  blocking pool unless the source is an eligible attested eager source, whose bytes the worker hands
  to the owner lane as one response batch; under `.inline` the owner lane runs the handler first
  step itself over its buffered request body, delivers eligible attested responses directly from
  their attested bytes, and after writing a non-fast streaming response's head installs an
  owner-lane response pump whose source work runs on the route's blocking pool and returns to the
  owner lane through `BlockingPool.spawnBlockingDirect` continuations. -/
abbrev H2StreamingHandler (Context : Type) :=
  Context → H2Request → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- One HTTP/2 handler response: the response head `head` and optional trailing headers
`trailers`. When `trailers` is nonempty the response's body DATA never carries `END_STREAM`;
instead the route sends the trailing headers after the body completes and the pure core frames
them as a trailing HEADERS block carrying `END_STREAM`, after all buffered body DATA has drained
under flow control. A trailer-bearing response never takes the attested or prefetch response fast
path. A head-only response (HEAD method, a no-body status, or 205) with nonempty trailers is a
pre-byte stream-local failure, and a trailer-free response keeps the existing response framing,
credit, backpressure and fast-path behavior. -/
structure H2Response where
  /-- The response status, headers and optional body source. -/
  head : Http.Server.Response
  /-- Trailing headers sent after the response body completes; empty by default. -/
  trailers : Array Http.Header := #[]

/-- An HTTP/2 handler that returns response trailers alongside the response head. The
trailer-aware sibling routes (`serveH2CarrierGroupPinnedStreamingTrailers`,
`serveH2CarrierGroupPinnedStreamingInlineTrailers`, `serveH2SinglePinnedStreamingTrailers`) take
this handler shape; a trailer-free `H2Response` behaves exactly like `H2StreamingHandler`. -/
abbrev H2TrailerStreamingHandler (Context : Type) :=
  Context → H2Request → LeanIn.Task.EAsync IO.Error H2Response

/-- Adapt an `H2StreamingHandler` to the trailer-aware handler shape by wrapping its response head
with no trailers, preserving every existing route's behavior and source compatibility. -/
private def adaptH2StreamingHandler {Context : Type} (handler : H2StreamingHandler Context) :
    H2TrailerStreamingHandler Context :=
  fun context request => do
    let response ← handler context request
    pure { head := response }

/-- Deprecated alias of `H2StreamingHandler`. -/
@[deprecated "use HttpServerLeanin.H2StreamingHandler" (since := "2026-12-20")]
abbrev H2Handler (Context : Type) :=
  H2StreamingHandler Context

/-- Application-supplied telemetry context for one HTTP/2 request stream. Carries the parsed
method and the application-resolved route template; there is no raw request path field. -/
structure H2StreamTelemetry where
  /-- The client stream identifier. -/
  streamId : UInt32
  /-- The parsed request method. -/
  method : Http.Method
  /-- The application-supplied route template, never the raw request path. -/
  routeTemplate : Option Http.Telemetry.RouteTemplate
deriving Repr, BEq

/-- The start record for one HTTP/2 request stream delivered to the start/complete telemetry seam.
`headers` holds the decoded regular request header fields in received name/value form; it carries
no pseudo-headers, raw request path or query. `parseRefusal` is `true` for a lifecycle synthesized
from a parse refusal naming a known stream, where `method?` and `routeTemplate?` are `none` and
`headers` is empty. -/
structure H2ServerStart where
  /-- The client stream identifier. -/
  streamId : UInt32
  /-- Whether this start is a parse refusal out of the request head. -/
  parseRefusal : Bool
  /-- The parsed request method; `none` for a parse refusal. -/
  method? : Option Http.Method := none
  /-- The application-supplied route template, never the raw request path; `none` when unresolved
  or refused. -/
  routeTemplate? : Option Http.Telemetry.RouteTemplate := none
  /-- The decoded regular request header fields in received name/value form. -/
  headers : Array (String × String) := #[]
deriving Repr, BEq

/-- The completion record for one stream started through the start/complete telemetry seam: the
original start record and the terminal server lifecycle. -/
structure H2ServerComplete where
  /-- The start record of the stream that completed. -/
  start : H2ServerStart
  /-- The terminal lifecycle with method, route template, outcome, payload bytes and duration. -/
  lifecycle : Http.Telemetry.ServerLifecycle
deriving Repr, BEq

/-- The additive start/complete server telemetry seam for an HTTP/2 route. All callbacks are inert
by default. When supplied as `H2Options.serverTelemetry` or `H2InlineOptions.serverTelemetry` it
is authoritative: `onStart` runs once per stream before handler dispatch and local installation,
`localContext` runs once per non-refusal stream after `onStart`, and `onComplete` runs once per
started stream; the legacy `telemetry.onServerComplete` and `streamLocal` are not called. When
absent (`none`), the legacy completion-only seam and `streamLocal` behave unchanged. -/
structure H2ServerTelemetry where
  /-- Called once per new request stream before handler dispatch and local installation. An
  exception propagates through the connection failure path and the stream has no completion. -/
  onStart : H2ServerStart → IO Unit := fun _ => pure ()
  /-- Called once per started stream when its lifecycle completes, first-wins. An exception
  propagates after the completion claim was removed, so it cannot produce a second completion. -/
  onComplete : H2ServerComplete → IO Unit := fun _ => pure ()
  /-- Called once per non-refusal stream after `onStart`; `some local` is installed per stream
  through `Pinned.withLocal` on inline handler execution and `Task.Async.withLocal` on mailbox
  worker dispatch and off-owner streaming/sink response producers. -/
  localContext : H2ServerStart → IO (Option LeanIn.Task.Local) := fun _ => pure none

/-- The HTTP/2 route's options. `serverSettings` is what the server advertises in its initial
SETTINGS frame and applies to inbound frames; `dispatch` selects how each request stream's handler
computation is dispatched; `readControls` supplies the per-call controls for the connection
reader's reads; `inlineResponsePrefetch` opts the route's inline response delivery into the
bounded buffered fast path for non-attested response body sources. An eligible attested eager
response takes the fast path on both dispatch selections regardless of this option. Under either
dispatch selection a streaming response body pump is credit-bounded by
`Http.H2.Server.maxResponsePendingBytes`: it pulls only while the owner grants pending credit from
`State.responseCredit` and waits for a fresh grant after every DATA chunk, so a stalled send window
backpressures the source and a reset or connection failure releases the wait. `telemetry` is the
observer seam called once per request stream; `routeTemplate` resolves the application route
template once per delivered request head; `streamLocal` supplies the per-stream `Task.Local`
installed for the handler computation and the route-spawned off-owner streaming-response producer.
`telemetry := Http.Telemetry.Observer.inert`, `routeTemplate := none` and
`streamLocal := none` are inert defaults that call no resolver or factory and make no `withLocal`
call, preserving the existing route behavior. `serverTelemetry` is the additive start/complete
telemetry seam; its default `none` keeps the legacy behavior, while `some config` is
authoritative and replaces `telemetry` and `streamLocal` for lifecycle callbacks and the
per-stream local. -/
structure H2Options where
  /-- The server's advertised HTTP/2 settings. -/
  serverSettings : Http.H2.ServerSettings := {}
  /-- How each request stream's handler computation is dispatched. Defaults to `.mailbox`.
  Under `.inline`, handler first steps run synchronously one at a time on the connection's owner
  lane; a suspended handler uses a connection-local bounded owner-lane handoff. A non-fast
  streaming response's owner-lane pump pulls its source through blocking-pool continuations that
  return to the owner lane, so the owner observes peer resets during a live response and >4
  concurrent long-lived streaming responses each progress on the H2 blocking pool (width 16). -/
  dispatch : H2Dispatch := .mailbox
  /-- Per-call controls for the connection reader's reads: the clock for per-call deadlines
  (default the route's live clock), an optional relative deadline and an optional caller-owned
  stop arm. The default empty value preserves the route's read behavior: live clock, no deadline
  and no stop arm. -/
  readControls : ReadControls := {}
  /-- Opt in to the bounded buffered inline response fast path for non-attested response body
  sources. A response body source that strictly attests its exact eager bytes (`eagerBytes?` is
  present and its declared `length` equals those bytes' size), at most
  `h2InlineResponseBufferLimit` octets long, on a non-head-only response carrying no `Trailer`
  header field is delivered directly from its attested bytes on the owner lane regardless of this
  option, with no reader open and no blocking-pool hop. Under `.mailbox`, the same eligible
  response is handed to the owner lane as one response batch event and stepped through the pure
  core as one action batch regardless of this option. Head-only and bodyless responses send the
  head with `END_STREAM` and never open the source. Default `false` streams every other
  non-head-only inline response body source through the generic inline branch, writing `HEADERS`
  on the owner lane before installing an owner-lane pump that opens and pulls the source on the
  route's blocking pool through owner-targeted continuations to its terminal `.end`, so the owner
  keeps observing peer frames between pulls and retires the stream and drops the pump on reset.
  When `true`
  on an inline route, a body source that does not take the attested path with an exact declared
  length at most `h2InlineResponseBufferLimit` and no `Trailer` header field is drained in one
  blocking-pool action and its head and body are framed in one write batch where flow control
  allows; this is the caller's attestation that response body sources on the route are safe to
  pre-read. Ignored under `.mailbox` dispatch for sources that do not take the attested path,
  which keep the streaming response machine. -/
  inlineResponsePrefetch : Bool := false
  /-- The observer-agnostic server telemetry seam. Default `Http.Telemetry.Observer.inert` (the
  all-default `Observer`): no callbacks have editable policy and `onServerComplete` defaults to
  `pure ()`. The route calls `onServerComplete` exactly once per request stream with method,
  application route template, terminal outcome, payload bytes and measured duration. -/
  telemetry : Http.Telemetry.Observer := Http.Telemetry.Observer.inert
  /-- Application-supplied route-template resolver called once for each delivered request head.
  It receives the parsed head only to choose a template; the returned `RouteTemplate` is the
  only value retained by telemetry. Default `none` leaves `routeTemplate` absent. -/
  routeTemplate :
      Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate) := none
  /-- Application-supplied current stream span/local factory called once when a stream starts,
  after the route template is resolved and before the handler computes. `some local` is
  installed for the handler computation through `LeanIn.Runtime.Pinned.withLocal` on inline
  owner-lane execution and `LeanIn.Task.Async.withLocal` on mailbox worker dispatch, and for the
  route-spawned off-owner streaming-response producer through `LeanIn.Task.Async.withLocal`;
  handler code reads it through `LeanIn.Task.Local.traceContext`. `none` installs no local and
  preserves existing handler context. Default `none`. -/
  streamLocal :
      Option (H2StreamTelemetry → IO (Option LeanIn.Task.Local)) := none
  /-- Additive start/complete server telemetry configuration. Default `none` preserves the legacy
  `telemetry`/`streamLocal` behavior. When `some config`, it is authoritative: the route calls
  `config.onStart` before handler dispatch, `config.localContext` once per non-refusal stream and
  `config.onComplete` once per started stream, and never calls legacy `telemetry.onServerComplete`
  or `streamLocal`. -/
  serverTelemetry : Option H2ServerTelemetry := none

/-- The non-dispatched HTTP/2 route's options: the server's advertised SETTINGS, the connection
reader's per-call read controls, the inline response attested/prefetch fast-path controls, and
the telemetry seam with its route-template resolver, per-stream local factory and additive
start/complete `serverTelemetry`. Handler dispatch is fixed `.inline`. -/
structure H2InlineOptions where
  /-- The server's advertised HTTP/2 settings. -/
  serverSettings : Http.H2.ServerSettings := {}
  /-- Per-call controls for the connection reader's reads. Default `{}`. -/
  readControls : ReadControls := {}
  /-- Opt in to the bounded buffered inline response fast path for non-attested response body
  sources. A response body source that strictly attests its exact eager bytes (`eagerBytes?` is
  present and its declared `length` equals those bytes' size), at most
  `h2InlineResponseBufferLimit` octets long, on a non-head-only response carrying no `Trailer`
  header field is delivered directly from its attested bytes on the owner lane regardless of this
  option, with no reader open and no blocking-pool hop. Head-only and bodyless responses send the
  head with `END_STREAM` and never open the source. Default `false` streams every other
  non-head-only inline response body source through the generic inline branch, writing `HEADERS`
  on the owner lane before installing an owner-lane pump that opens and pulls the source on the
  route's blocking pool through owner-targeted continuations to its terminal `.end`, so the owner
  keeps observing peer frames between pulls and retires the stream and drops the pump on reset.
  When `true`,
  a body source that does not take the attested path with an exact declared length at most
  `h2InlineResponseBufferLimit` and no `Trailer` header field is drained in one blocking-pool
  action and its head and body are framed in one write batch where flow control allows; this is
  the caller's attestation that response body sources on the route are safe to pre-read. -/
  inlineResponsePrefetch : Bool := false
  /-- The observer-agnostic server telemetry seam. Default `Http.Telemetry.Observer.inert` (the
  all-default `Observer`): no callbacks have editable policy and `onServerComplete` defaults to
  `pure ()`. The route calls `onServerComplete` exactly once per request stream with method,
  application route template, terminal outcome, payload bytes and measured duration. -/
  telemetry : Http.Telemetry.Observer := Http.Telemetry.Observer.inert
  /-- Application-supplied route-template resolver called once for each delivered request head.
  It receives the parsed head only to choose a template; the returned `RouteTemplate` is the
  only value retained by telemetry. Default `none` leaves `routeTemplate` absent. -/
  routeTemplate :
      Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate) := none
  /-- Application-supplied current stream span/local factory called once when a stream starts,
  after the route template is resolved and before the handler computes. `some local` is
  installed for the handler computation through `LeanIn.Runtime.Pinned.withLocal` on inline
  owner-lane execution and `LeanIn.Task.Async.withLocal` on mailbox worker dispatch, and for the
  route-spawned off-owner streaming-response producer through `LeanIn.Task.Async.withLocal`;
  handler code reads it through `LeanIn.Task.Local.traceContext`. `none` installs no local and
  preserves existing handler context. Default `none`. -/
  streamLocal :
      Option (H2StreamTelemetry → IO (Option LeanIn.Task.Local)) := none
  /-- Additive start/complete server telemetry configuration. Default `none` preserves the legacy
  `telemetry`/`streamLocal` behavior. When `some config`, it is authoritative: the route calls
  `config.onStart` before handler dispatch, `config.localContext` once per non-refusal stream and
  `config.onComplete` once per started stream, and never calls legacy `telemetry.onServerComplete`
  or `streamLocal`. -/
  serverTelemetry : Option H2ServerTelemetry := none

/-- The most response-body octets the HTTP/2 routes deliver through an attested or prefetch
response fast path. A response body source that strictly attests its exact eager bytes within
this bound on a non-head-only final response carrying no `Trailer` header field is delivered from
its attested bytes regardless of `inlineResponsePrefetch`: directly on the owner lane on an inline
route, and as one response batch event stepped on the owner lane on a mailbox route. With
`inlineResponsePrefetch := true` on an inline route, a body source that does not take the
attested path with an exact declared length at most this bound and no `Trailer` header field is
  drained in one blocking-pool action and its head and body steps are performed as one write
  batch; an overrun frames the head, the collected pieces and the oversized piece as non-final
  chunks there and installs the owner-lane streaming pump for the open reader. Head-only and
  bodyless responses send the head with `END_STREAM`
  and never open the source; larger, unknown-length and trailer-bearing responses keep the
  generic streaming path (owner-lane inline pump or worker-pumped mailbox), as does every
inline response body source while
`inlineResponsePrefetch` is its default `false`. Non-attested mailbox responses keep the
streaming delivery machine regardless of the option. -/
def h2InlineResponseBufferLimit : Nat := 4096

/-- One response-sink operation submitted by an off-owner H2 producer. -/
private inductive H2SinkOp where
  | ready (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | write (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus) (bytes : ByteArray)
  | end (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | waitClosed (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | status (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)

/-- The notification closures one sink uses: `notify` wakes the owner lane for a submitted sink
operation, and `fail` reports a post-head producer failure. A mailbox sink sends on the
connection event channel; an inline sink offers into the connection's lazy bounded
`LaneHandoff.Mpsc` targeted handoff ring (the single-producer/single-owner `StreamJob` does not
provide the ring's multi-producer bounded full-queue handoff, so it is not used for the ring while
the per-stream sink-operation `StreamJob` remains). -/
private structure H2SinkWake where
  notify : Unit → LeanIn.Task.Async LeanIn.Task.Sync.SendResult
  fail : String → LeanIn.Task.Async LeanIn.Task.Sync.SendResult

/-- The private state behind one H2 streaming response sink. -/
private structure H2ResponseSinkImpl where
  streamId : UInt32
  job : LeanIn.Runtime.StreamJob H2SinkOp
  closed : IO.Ref Bool
  aborted : IO.Ref Bool
  wake : H2SinkWake

private structure H2ResponseSinkSpec where
  ty : Type
  ofImpl : H2ResponseSinkImpl → ty
  toImpl : ty → H2ResponseSinkImpl

private def h2ResponseSinkSpecImpl : H2ResponseSinkSpec where
  ty := H2ResponseSinkImpl
  ofImpl := id
  toImpl := id

private opaque h2ResponseSinkSpec : H2ResponseSinkSpec := h2ResponseSinkSpecImpl

/-- A streaming HTTP/2 response sink: an opaque runtime token over one committed response's
producer-to-owner operation queue and open/closed observation. The producer runs off the
connection's owner lane and uses `ready`, `write`, `end`, `waitClosed` and `status`; the owner
lane services each operation through the stream's capacity-1 `StreamJob`, credit bound and reset
lifecycle. No constructor, field, or eliminator is public. -/
def H2ResponseSink : Type := h2ResponseSinkSpec.ty

namespace H2ResponseSink

private def ofImpl (impl : H2ResponseSinkImpl) : H2ResponseSink := h2ResponseSinkSpec.ofImpl impl
private def toImpl (sink : H2ResponseSink) : H2ResponseSinkImpl := h2ResponseSinkSpec.toImpl sink

private def sinkIO {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

private def submit (sink : H2ResponseSink)
    (make : LeanIn.Task.Slot Http.Server.ResponseSinkStatus → H2SinkOp) :
    LeanIn.Task.EAsync IO.Error Http.Server.ResponseSinkStatus := do
  let impl := H2ResponseSink.toImpl sink
  let closed ← sinkIO impl.closed.get
  if closed then
    pure .closed
  else do
    let completion ← sinkIO
      (LeanIn.Task.Slot.new : IO (LeanIn.Task.Slot Http.Server.ResponseSinkStatus))
    let pushed : LeanIn.Runtime.StreamJob.PushOutcome ←
      LeanIn.Task.EAsync.ofAsync
        (LeanIn.Runtime.StreamJob.push impl.job (make completion))
    match pushed with
    | .pushed =>
        let sent : LeanIn.Task.Sync.SendResult ←
          LeanIn.Task.EAsync.ofAsync (impl.wake.notify ())
        match sent with
        | .sent =>
            LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Slot.await completion)
        | .full => pure .closed
        | .closed => pure .closed
    | .closed => pure .closed
    | .busy => pure .closed
    | .full => pure .closed

private def isAborted (sink : H2ResponseSink) : IO Bool :=
  (H2ResponseSink.toImpl sink).aborted.get

private def reportPostHeadFailure (sink : H2ResponseSink) (detail : String) :
    LeanIn.Task.Async LeanIn.Task.Sync.SendResult :=
  (H2ResponseSink.toImpl sink).wake.fail detail

/-- Whether the response sink can accept a body piece without exceeding the stream's bounded
pending credit: `.ok` once the stream has positive response credit, `.closed` after end, reset,
retirement or connection failure. -/
def ready (sink : H2ResponseSink) :
    LeanIn.Task.EAsync IO.Error Http.Server.ResponseSinkStatus :=
  submit sink H2SinkOp.ready

/-- Write one body piece through the sink: slices the piece to granted response credit, emits
each non-final DATA chunk through the owner lane, requests fresh credit for the next slice, and
returns `.ok` once the whole piece is accepted or `.closed` when the sink closed. An empty piece
emits no DATA and returns `.ok` when open. -/
def write (sink : H2ResponseSink) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Http.Server.ResponseSinkStatus :=
  submit sink (H2SinkOp.write · bytes)

/-- End the response with the plan's trailers when nonempty, or with an empty final DATA chunk
otherwise, returning `.ok` when this call ended the response or `.closed` when already closed. -/
def «end» (sink : H2ResponseSink) :
    LeanIn.Task.EAsync IO.Error Http.Server.ResponseSinkStatus :=
  submit sink H2SinkOp.end

/-- Wait until the response closes, returning `.closed` once downstream reset, stream retirement,
connection failure or an earlier end closes the sink. -/
def waitClosed (sink : H2ResponseSink) :
    LeanIn.Task.EAsync IO.Error Http.Server.ResponseSinkStatus :=
  submit sink H2SinkOp.waitClosed

/-- The sink's current open/closed observation. -/
def status (sink : H2ResponseSink) :
    LeanIn.Task.EAsync IO.Error Http.Server.ResponseSinkStatus :=
  submit sink H2SinkOp.status

end H2ResponseSink

/-- A streaming HTTP/2 response plan: the response's trailing headers and the producer that
delivers its body pieces through the response sink. -/
structure H2ResponsePlan where
  /-- Trailing headers sent when the response ends; empty by default. -/
  trailers : Array Http.Header := #[]
  /-- The off-owner response producer. -/
  produce : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit

/-- The result of one HTTP/2 response-plan handler: either a finite response written exactly as
the existing routes write it, or a streaming response head and producer plan. -/
inductive H2ResponsePlanResult where
  /-- A finite response delivered through the existing response paths unchanged. -/
  | finite (response : H2Response)
  /-- A streaming response head committed before the producer runs, with its producer plan. -/
  | streaming (head : Http.Server.StreamingResponseHead) (plan : H2ResponsePlan)

/-- A handler on an HTTP/2 streaming-sink route. -/
abbrev H2ResponsePlanHandler (Context : Type) :=
  Context → H2Request → LeanIn.Task.EAsync IO.Error H2ResponsePlanResult

/-- One failure observation `serveH2CarrierGroupPinnedStreaming` reports through its required `onFailure` callback. A
stream-scoped failure is local to one stream and leaves the connection serving its siblings; a
connection-scoped failure ends the connection after its GOAWAY. -/
inductive H2Failure where
  /-- A stream-local failure: `streamId` names the failed stream and `detail` states why. -/
  | stream (streamId : UInt32) (detail : String)
  /-- A connection-level failure: `detail` states why the connection ended. -/
  | connection (detail : String)
  deriving Repr, BEq

/-- The typed work item a bodyful `.mailbox` stream's handler dispatch carries through its
mailbox. The dispatch core runs it through `Dispatch.MailboxJob` without knowing how the handler
was written. -/
structure H2WorkItem where
  /-- The client stream identifier this work belongs to. -/
  streamId : UInt32
  /-- The parsed request head this stream's handler receives. -/
  head : Http.H2.Server.RequestHead
  /-- The stream's handler computation over its body cursor. -/
  run : LeanIn.Task.Async Unit

/-- The dispatch seam's class instance for the HTTP/2 stream work item: running the item executes
its typed handler computation. Declared in this module so `Dispatch.lean` stays unchanged. -/
instance : Dispatch.MailboxJob H2WorkItem where
  run item := item.run

namespace H2Internal

/-! ## Internal message and runtime types -/

/-- One observation the connection's owner-lane event path carries: raw connection octets from
the reader, a closure from the reader, a request-body consumption report, a
handler's response head or body piece, a mailbox attested response batch (its status, headers and
attested body bytes), or a response failure (`started` reports whether a response byte was already
produced; a pre-byte failure is stream-local, a post-byte failure is connection-inconsistent). -/
private inductive ServerEvent where
  | bytes (chunk : ByteArray)
  | eof (detail : Option String)
  | bodyConsumed (streamId : UInt32) (octets : Nat)
  | responseHead (streamId : UInt32) (status : Http.Status)
      (headers : Array Http.Header) (endStream : Bool)
  | responseChunk (streamId : UInt32) (piece : ByteArray) (last : Bool)
  | responseTrailers (streamId : UInt32) (trailers : Array Http.Header)
  | responseBatch (streamId : UInt32) (status : Http.Status)
      (headers : Array Http.Header) (body : ByteArray)
  | responseFailed (streamId : UInt32) (detail : String) (started : Bool)
  /-- A streaming response pump asks the owner lane for response pending credit: the owner
  computes the stream's `Http.H2.Server.State.responseCredit` and grants it on the stream's credit
  channel, or holds the request until draining buffered response bytes releases credit. -/
  | responseCreditRequest (streamId : UInt32)
  /-- A streaming response plan's validated head, trailers and off-owner producer for the owner
  lane to commit and start. -/
  | responseStreamHead (streamId : UInt32) (status : Http.Status)
      (headers : Array Http.Header) (trailers : Array Http.Header)
      (producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit)
  /-- One stream's producer submitted a sink operation to its `StreamJob`. -/
  | sinkReady (streamId : UInt32)
  /-- An inline response pump's blocking-pool completion reached the owner lane. -/
  | inlinePumpWake (streamId : UInt32)

/-- One message of a per-stream mailbox: the stream's work item, one body piece with its offset,
or its trailing headers. -/
private inductive StreamMessage where
  | work (item : H2WorkItem)
  | body (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (trailers : Array Http.Header)

private def stageInstrumentVariable : String := "H2_STAGE_INSTRUMENT"

private def stageDefaultRate : Nat := 64

private def stageDefaultDumpPath : String := "/tmp/h2-stage-instrument.dump"

private def stageRingCapacity : Nat := 1024

private def stageSlotStride : Nat := 23

private def stageIndexTicket : Nat := 0
private def stageIndexRequestId : Nat := 1
private def stageIndexConnectionId : Nat := 2
private def stageIndexStreamId : Nat := 3
private def stageIndexAccept : Nat := 4
private def stageIndexRead : Nat := 5
private def stageIndexDecode : Nat := 6
private def stageIndexStreamOpen : Nat := 7
private def stageIndexHandlerStart : Nat := 8
private def stageIndexHandlerDone : Nat := 9
private def stageIndexResponseEncode : Nat := 10
private def stageIndexWriteComplete : Nat := 11
private def stageIndexSpawnCrossings : Nat := 12
private def stageIndexChannelCrossings : Nat := 13
private def stageIndexOutcomeAwaits : Nat := 14
private def stageIndexLocks : Nat := 15
private def stageIndexWaits : Nat := 16
private def stageIndexWakeAlls : Nat := 17
private def stageIndexOwnerStops : Nat := 18
private def stageIndexTargetedWakes : Nat := 19
private def stageIndexRing : Nat := 20
private def stageIndexSyncHandlers : Nat := 21
private def stageIndexDeferredHandlers : Nat := 22

/-- The route-level stage instrument: one fixed ring of per-slot native atomic words, a lock-free
request/sequence/connection reservation word set, and the dump path. Every sample and counter
update is an atomic reservation or per-slot word update; no route-level mutex or condition
variable is taken by the instrument. The `locks=`, `waits=` and `wake-alls=` fields count H2
route-level lock/condition-variable/wake-all operations instrumented by the route itself, not
LeanIn-internal runtime work, which is measured externally. `owner-stops=` counts connection
owner-lane stop/handoff registrations made by the route's deferred handoffs, `targeted-wakes=`
counts owner-lane targeted handoff completions, and `ring=` counts entries placed through the
connection's bounded targeted handoff queue and blocking-completion handoffs. `sync-handlers=` and
`deferred-handlers=` count inline handlers that completed on their first synchronous step and
those that suspended into the bounded owner-lane handoff, respectively. These counters describe
the route-level instrumentation only; they are not a claim that LeanIn-internal pinned verbs are
allocation-free or lock-free. The approved acceptance scope and documented residuals are
recorded in the module documentation at the top of this file. -/
private structure StageInstrument where
  path : String
  cells : Array LeanIn.Runtime.AtomicUInt64
  nextSequence : LeanIn.Runtime.AtomicUInt64
  nextRequestId : LeanIn.Runtime.AtomicUInt64
  nextConnectionId : LeanIn.Runtime.AtomicUInt64
  rate : Nat

private structure StageConnection where
  instrument : StageInstrument
  connectionId : Nat
  acceptNs : Nat
  readNs : LeanIn.Runtime.OwnerLaneCell Nat

/-- A bodyful stream's single computation's cursor over its request body. It is the mailbox's one
receiving computation: every pull receives from the stream mailbox, asserts the cumulative offset
relation, reports consumed octets to the connection owner, and obeys a reset. -/
private structure BodyCursor where
  streamId : UInt32
  mailbox : LeanIn.Task.Sync.Channel StreamMessage
  events : LeanIn.Task.Sync.Channel ServerEvent
  reset : IO.Ref Bool
  initialEndStream : Bool
  expectedOffset : IO.Ref Nat
  finished : IO.Ref Bool
  failure : IO.Ref (Option String)
  push : LeanIn.Task.Item → BaseIO Unit
  stage? : Option StageConnection
  stageTicket : Nat

/-- The owner's per-stream runtime under `.mailbox`. A bodyful stream owns the bounded mailbox,
the reset flag shared with its receiver and body cursor, and the owner's pending messages for a
mailbox that had no room.

The pending list is the holding queue for a bodyful stream's messages and keeps their delivery
order: a stream's work item sits at its head until offered, and later body pieces or a trailing
block queue behind it. Its size is bounded by the pure core's receive-credit withholding for that
stream: every pending body message corresponds to DATA wire octets the core charged and withholds
until `bodyConsumed`, and the body cursor reports consumption only for a piece it received from
the mailbox, so the peer cannot push more pending body octets than its receive windows allow. A
message the mailbox cannot yet take stays here, and every delivery opportunity re-offers the head
with the channel's non-blocking `trySend` until the mailbox is full or the queue is empty.

  A bodyless stream (head with `END_STREAM`) owns only its reset flag, stage ticket, one direct
  worker task and whether that task has been spawned: it has no mailbox channel, no pending queue and
  no body cursor. The owner spawns the worker task at the complete-frame-batch delivery flush so a
  reset in that batch retires the stream before its handler starts. Every runtime also owns its
  capacity-1 response credit channel and owner-lane credit-waiting flag, closed when the stream
  retires so a pump blocked waiting for a credit grant wakes and stops. -/
private inductive StreamRuntime where
  | bodyful (streamId : UInt32) (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
      (reset : IO.Ref Bool) (pending : IO.Ref (List StreamMessage))
      (credit : LeanIn.Task.Sync.Channel Nat) (creditWaiting : IO.Ref Bool)
      (stageTicket : Nat) (local? : Option LeanIn.Task.Local)
  | bodyless (streamId : UInt32) (reset : IO.Ref Bool)
      (credit : LeanIn.Task.Sync.Channel Nat) (creditWaiting : IO.Ref Bool)
      (stageTicket : Nat) (work : LeanIn.Task.Async Unit) (spawned : IO.Ref Bool)
      (local? : Option LeanIn.Task.Local)

private def StreamRuntime.streamId : StreamRuntime → UInt32
  | .bodyful streamId .. => streamId
  | .bodyless streamId .. => streamId

private def StreamRuntime.stageTicket : StreamRuntime → Nat
  | .bodyful _ _ _ _ _ _ stageTicket _ => stageTicket
  | .bodyless _ _ _ _ stageTicket _ _ _ => stageTicket

private def StreamRuntime.local? : StreamRuntime → Option LeanIn.Task.Local
  | .bodyful _ _ _ _ _ _ _ local? => local?
  | .bodyless _ _ _ _ _ _ _ local? => local?

/-- One request-body piece buffered on the owner lane for an inline stream. -/
private structure InlinePiece where
  offset : Nat
  bytes : ByteArray
  endStream : Bool

/-- The progress of one inline request body cursor. The cursor owns its progress ref, which holds
`none` until the first `.next` pull allocates the state; `reset` is marked when the stream entry is
retired by reset or the connection fails, so a live cursor observes the reset even after the
stream entry is removed. -/
private structure InlineCursorState where
  expectedOffset : Nat := 0
  index : Nat := 0
  finished : Bool := false
  failure : Option String := none
  reset : Bool := false

private def InlineCursorState.initial : InlineCursorState := {}

private instance : Inhabited InlineCursorState := ⟨InlineCursorState.initial⟩

/-- One inline response body pump's owner-lane state. The pump opens its source and pulls pieces
through `BlockingPool.spawnBlockingDirect` jobs whose continuations return to the connection owner
lane, so the connection keeps reading frames and observing resets while a source pull is pending.
The owner lane frames each piece immediately as a non-final DATA chunk under the response credit
the pure core grants, then starts the next pull. -/
private structure InlinePumpState where
  source : Http.BodySource
  reader : Option Http.BodyReader := none
  opening : Bool := false
  pulling : Bool := false
  openResultOpt : Option (Except IO.Error Http.BodyReader) := none
  pullResultOpt : Option (Except IO.Error Http.BodyRead) := none
  trailers : Array Http.Header := #[]
  credit : Nat := 0
  pendingBytes : ByteArray := ByteArray.empty

/-- One request stream under inline dispatch: no per-stream mailbox channel, handler work item or
handler worker computation. The owner buffers body pieces on its lane, marks the stream ready
when the request side is complete, and runs the handler on the owner lane. Every field lives in
the connection's unpublished owner-thread `OwnerLaneCell` inline state. `reset` is set when the
stream is reset; `ready` marks a stream whose request side is complete and whose handler has not
started; `cursorCell?` holds the live body cursor's owner-thread progress cell so retirement and
teardown can mark its reset flag and destroy it on the owner thread; `pump?` holds an active
inline response body pump's owner-lane state. -/
private structure InlineRuntime where
  streamId : UInt32
  head : Http.H2.Server.RequestHead
  initialEndStream : Bool
  reset : Bool := false
  pieces : Array InlinePiece := #[]
  trailers : Option (Array Http.Header) := none
  ready : Bool := false
  cursorCell? : Option (LeanIn.Runtime.OwnerLaneCell InlineCursorState) := none
  pump : Option InlinePumpState := none
  stageTicket : Nat
  local? : Option LeanIn.Task.Local := none

/-- The owner lane's inline-stream bookkeeping: the active inline streams keyed for O(1)
owner-local lookup and settle, the FIFO queue of stream identifiers whose request side became
ready, the buffered request-body octets whose receive credit the owner still has to report to the
pure core, and the connection's lazily created bounded targeted event handoff ring when off-owner
work needs one. The ring remains `LaneHandoff.Mpsc`: its producers include concurrent off-owner
sink producers plus the owner-lane reader/pump completions and need multi-waiter bounded
backpressure; the v0.34.1 single-producer/single-owner `StreamJob` is not used for this ring
(the per-stream sink `StreamJob` is preserved). All of it lives in one unpublished
owner-thread `OwnerLaneCell`. -/
private structure InlineState where
  streams : Std.HashMap UInt32 InlineRuntime := {}
  cursorCells : Std.HashMap UInt32 (LeanIn.Runtime.OwnerLaneCell InlineCursorState) := {}
  readyQueue : Array UInt32 := #[]
  readyHead : Nat := 0
  consumed : Array (UInt32 × Nat) := #[]
  consumedHead : Nat := 0
  eventsRing : Option LeanIn.Runtime.LaneHandoff.Mpsc := none

private instance : Inhabited InlineState := ⟨{}⟩

/-- The connection-local handoff state of the single inline handler. A synchronously completing
first step stores its result in `.completed`, which the owner lane observes immediately after the
step returns with no await, stop registration, or wake. A suspended first step stores the
owner-lane resume callback in `.waiting`; the handler's completion continuation clears the cell
and calls that callback, which commits the result back onto the owner lane through the
connection's targeted handoff. The cell is unpublished and destroyed on its owner thread at
connection teardown. -/
private inductive InlineHandlerState where
  | idle
  | pending
  | completed (result : Except IO.Error H2ResponsePlanResult)
  | waiting (resume : LeanIn.Runtime.PinnedConn.LeafResult
      (Except IO.Error H2ResponsePlanResult) → IO Unit)

private instance : Inhabited InlineHandlerState := ⟨InlineHandlerState.idle⟩

private def streamMailboxCapacity : Nat := 8

private def eventChannelCapacity : Nat := 256

/-- One unresolved sink operation held by the owner for a stream. -/
private inductive H2SinkPending where
  | ready (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
  | write (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus) (remaining : ByteArray)
  | waitClosed (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)

private def H2SinkPending.completion : H2SinkPending → LeanIn.Task.Slot Http.Server.ResponseSinkStatus
  | .ready completion => completion
  | .write completion _ => completion
  | .waitClosed completion => completion

/-- One streaming response's owner-lane bookkeeping: its capacity-1 sink-operation queue, sink
closed/aborted flags, current unresolved operation, plan trailers, and spawned producer handle. -/
private structure H2SinkStreamRuntime where
  streamId : UInt32
  job : LeanIn.Runtime.StreamJob H2SinkOp
  closed : IO.Ref Bool
  aborted : IO.Ref Bool
  pending : IO.Ref (Option H2SinkPending)
  trailers : Array Http.Header
  producer : IO.Ref (Option (LeanIn.Task.Task (Except IO.Error Unit)))

/-- One request stream's telemetry bookkeeping: the monotonic start instant, the parsed method
(`none` only for a parse refusal before a method is known), the application route template, the
payload-byte counters, the first recorded response status, and whether the route recorded a
handler/response-policy failure override for the stream. No raw request path is stored. -/
private structure H2StreamTelemetryState where
  startNs : Nat
  method : Option Http.Method := none
  routeTemplate : Option Http.Telemetry.RouteTemplate := none
  requestBytes : Nat := 0
  responseBytes : Nat := 0
  status : Option Http.Status := none
  handlerFailure : Bool := false
  serverStart : Option H2ServerStart := none

/-- The connection's serving state threaded through its machines and owner-lane steps: the handler
closures over the caller's context, the dispatch selection, the mailbox event channel when
present, the owner bookkeeping cells and refs, the connection-local handler and blocking contexts,
the failure callback, the stage record, the telemetry seam and per-stream table, and the owner
and shared routes. -/
private structure ConnectionRuntime where
  handler : H2Request → LeanIn.Task.EAsync IO.Error H2Response
  sinkHandler? : Option (H2Request → LeanIn.Task.EAsync IO.Error H2ResponsePlanResult)
  pool : LeanIn.Runtime.BlockingPool
  hooks : LeanIn.Runtime.Hooks
  dispatch : H2Dispatch
  io : ConnectionIo
  initialPrefix : ByteArray
  inlineResponsePrefetch : Bool
  liveOwnerHandler : Bool
  events : Option (LeanIn.Task.Sync.Channel ServerEvent)
  streamsRef : IO.Ref (Array StreamRuntime)
  inlineStateCell : LeanIn.Runtime.OwnerLaneCell InlineState
  inlineHandlerCell : LeanIn.Runtime.OwnerLaneCell InlineHandlerState
  sinkStreamsRef : IO.Ref (Array H2SinkStreamRuntime)
  handlerCtx : LeanIn.Task.Ctx
  blockingCtx : LeanIn.Task.Ctx
  ownerTid : UInt64
  handlerLive : LeanIn.Runtime.AtomicUInt64
  stage? : Option StageConnection
  onFailure : H2Failure → IO Unit
  telemetry : Http.Telemetry.Observer
  routeTemplateResolver :
    Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate)
  streamLocalFactory :
    Option (H2StreamTelemetry → IO (Option LeanIn.Task.Local))
  serverTelemetry : Option H2ServerTelemetry
  telemetryTable : Std.Mutex (Std.HashMap UInt32 H2StreamTelemetryState)
  clock : LeanIn.Runtime.Clock
  readControls : LeanIn.Runtime.PinnedRecvControls
  push : LeanIn.Task.Item → BaseIO Unit
  sharedPush : LeanIn.Task.Item → BaseIO Unit
  spawnWorker : LeanIn.Task.Async (Except IO.Error Unit) → IO Unit
  spawnWorkerHandle : LeanIn.Task.Async (Except IO.Error Unit) → IO (LeanIn.Task.Task (Except IO.Error Unit))

/-- Record one fresh stream's telemetry entry and return the application-supplied local for the
stream, if any. The route-template resolver receives the parsed head and only its returned
template is retained; the stream-local factory is called once with the stream's method and
template. -/
private def telemetryRegisterIO (connection : ConnectionRuntime) (streamId : UInt32)
    (head : Http.H2.Server.RequestHead) : IO (Option LeanIn.Task.Local) := do
  let routeTemplate? : Option Http.Telemetry.RouteTemplate :=
    match connection.routeTemplateResolver with
    | some resolve => resolve head
    | none => none
  match connection.serverTelemetry with
  | some config =>
      let start : H2ServerStart :=
        { streamId := streamId, parseRefusal := false, method? := some head.method,
          routeTemplate? := routeTemplate?,
          headers := head.headers.map fun header => (header.name, header.value) }
      let startNs ← IO.monoNanosNow
      config.onStart start
      connection.telemetryTable.atomically do
        let map ← get
        set (map.insert streamId
          { startNs := startNs, method := some head.method, routeTemplate := routeTemplate?,
            serverStart := some start })
      config.localContext start
  | none =>
      let startNs ← IO.monoNanosNow
      connection.telemetryTable.atomically do
        let map ← get
        set (map.insert streamId
          { startNs := startNs, method := some head.method, routeTemplate := routeTemplate? })
      match connection.streamLocalFactory with
      | some build =>
          build { streamId := streamId, method := head.method, routeTemplate := routeTemplate? }
      | none => pure none

/-- Create one synthetic parse-refusal lifecycle entry when the refused frame names a nonzero
stream that has no registered telemetry entry. -/
private def telemetryRegisterParseRefusalIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO Unit := do
  match connection.serverTelemetry with
  | some config =>
      let start : H2ServerStart := { streamId := streamId, parseRefusal := true }
      let startNs ← IO.monoNanosNow
      config.onStart start
      connection.telemetryTable.atomically do
        let map ← get
        if (map[streamId]?).isNone then
          set (map.insert streamId { startNs := startNs, serverStart := some start })
  | none =>
      let startNs ← IO.monoNanosNow
      connection.telemetryTable.atomically do
        let map ← get
        if (map[streamId]?).isNone then
          set (map.insert streamId { startNs := startNs })

/-- Whether a stream currently has a telemetry entry. -/
private def telemetryRegisteredIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO Bool := do
  connection.telemetryTable.atomically do
    let map ← get
    pure (map[streamId]?).isSome

/-- Modify one active stream's telemetry state when its entry exists. -/
private def telemetryModifyIO (connection : ConnectionRuntime) (streamId : UInt32)
    (f : H2StreamTelemetryState → H2StreamTelemetryState) : IO Unit := do
  connection.telemetryTable.atomically do
    let map ← get
    match map[streamId]? with
    | some state => set (map.insert streamId (f state))
    | none => pure ()

/-- Add delivered request-body DATA payload octets to one active stream's telemetry entry. -/
private def telemetryAddRequestBytesIO (connection : ConnectionRuntime) (streamId : UInt32)
    (octets : Nat) : IO Unit := do
  if octets == 0 then pure ()
  else
    telemetryModifyIO connection streamId fun state =>
      { state with requestBytes := state.requestBytes + octets }

/-- Add successfully written response-body DATA payload octets to each stream named by the
write batch. -/
private def telemetryAddResponseDataIO (connection : ConnectionRuntime)
    (data : Array (UInt32 × Nat)) : IO Unit := do
  if data.isEmpty then pure ()
  else
    connection.telemetryTable.atomically do
      let mut map ← get
      for entry in data do
        let streamId : UInt32 := entry.1
        let octets : Nat := entry.2
        if octets > 0 then
          match map[streamId]? with
          | some state =>
              map := map.insert streamId
                { state with responseBytes := state.responseBytes + octets }
          | none => pure ()
      set map

/-- Record a stream's first response status when its response head is accepted. -/
private def telemetryRecordStatusIO (connection : ConnectionRuntime) (streamId : UInt32)
    (status : Http.Status) : IO Unit := do
  telemetryModifyIO connection streamId fun state =>
    match state.status with
    | none => { state with status := some status }
    | some _ => state

/-- Mark one stream's route-originated handler/response-policy failure override so the core's
reset publish maps to `.failure .handler` instead of `.failure .reset`. -/
private def telemetryMarkHandlerFailureIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO Unit := do
  telemetryModifyIO connection streamId fun state =>
    { state with handlerFailure := true }

/-- Map one core or connection error to the observer-agnostic failure kind. -/
private def telemetryOutcomeOfServerError (error : Http.H2.Server.ServerError) :
    Http.Telemetry.Outcome :=
  match error with
  | .requestHead _ => .failure .parse
  | .prefaceMismatch => .failure .parse
  | .hpack _ => .failure .parse
  | .transport _ => .failure .transport
  | .invalidEvent _ => .failure .handler
  | .protocol protocolError =>
      match protocolError with
      | .malformedFrame _ => .failure .parse
      | .reset _ => .failure .reset
      | .goAway _ _ => .failure .protocol
      | _ => .failure .protocol

/-- Whether a frame-step refusal is a parse-class refusal that may name a refused new stream. -/
private def telemetryIsParseRefusal (error : Http.H2.Server.ServerError) : Bool :=
  match error with
  | .requestHead _ => true
  | .prefaceMismatch => true
  | .hpack _ => true
  | .protocol (.malformedFrame _) => true
  | _ => false

/-- Emit one stream's terminal lifecycle through the selected seam: `serverTelemetry.onComplete`
with the recorded start record when the start/complete seam is active, otherwise the legacy
`telemetry.onServerComplete`. An exception propagates after the completion claim was removed. -/
private def emitTelemetryLifecycleIO (connection : ConnectionRuntime)
    (state : H2StreamTelemetryState) (outcome : Http.Telemetry.Outcome) : IO Unit := do
  let now ← IO.monoNanosNow
  let durationMs : Nat :=
    if now >= state.startNs then (now - state.startNs) / 1_000_000 else 0
  let lifecycle : Http.Telemetry.ServerLifecycle :=
    { method := state.method
      routeTemplate := state.routeTemplate
      outcome := outcome
      bytes := { requestBytes := state.requestBytes, responseBytes := state.responseBytes }
      durationMs := some durationMs }
  match connection.serverTelemetry with
  | some config =>
      match state.serverStart with
      | some start => config.onComplete { start := start, lifecycle := lifecycle }
      | none => pure ()
  | none => connection.telemetry.onServerComplete lifecycle

/-- Finalize one stream's telemetry entry exactly once: atomically remove the entry, then emit its
lifecycle with the mapped outcome, payload bytes and measured monotonic duration. A missing entry
is a no-op, and a hook exception propagates after the entry was removed. -/
private def finalizeTelemetryIO (connection : ConnectionRuntime) (streamId : UInt32)
    (makeOutcome : Option H2StreamTelemetryState → Http.Telemetry.Outcome) : IO Unit := do
  let entry? ← connection.telemetryTable.atomically do
    let map ← get
    match map[streamId]? with
    | none => pure none
    | some state =>
        set (map.erase streamId)
        pure (some state)
  match entry? with
  | none => pure ()
  | some state =>
      emitTelemetryLifecycleIO connection state (makeOutcome (some state))

/-- Finalize a stream on its core publish outcome: a normal both-sides-closed publish reports
`.response status` with the first recorded status; a reset, protocol, parse, handler or transport
publish maps to its failure kind, honoring the route's handler-failure override. -/
private def finalizeTelemetryPublishIO (connection : ConnectionRuntime) (streamId : UInt32)
    (outcome : Except Http.H2.Server.ServerError Unit) : IO Unit :=
  finalizeTelemetryIO connection streamId fun entry? =>
    match outcome with
    | .ok () =>
        match entry?.bind fun state => state.status with
        | some status => .response status
        | none => .failure .other
    | .error error =>
        match entry? with
        | some state =>
            if state.handlerFailure then .failure .handler
            else telemetryOutcomeOfServerError error
        | none => telemetryOutcomeOfServerError error

/-- Finalize one active stream on a connection-level failure with the mapped failure kind. -/
private def finalizeTelemetryFailureIO (connection : ConnectionRuntime) (streamId : UInt32)
    (error : Http.H2.Server.ServerError) : IO Unit :=
  finalizeTelemetryIO connection streamId fun entry? =>
    match entry? with
    | some state =>
        if state.handlerFailure then .failure .handler
        else telemetryOutcomeOfServerError error
    | none => telemetryOutcomeOfServerError error

/-- Finalize one refused head stream immediately with `.failure .parse` and no method/template. -/
private def finalizeTelemetryParseRefusalIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO Unit :=
  finalizeTelemetryIO connection streamId fun _ => .failure .parse

/-- Handle a frame-step refusal that names a nonzero stream with no active or registered stream:
record and finalize a parse-refusal lifecycle. Active streams are finalized by the connection
failure path; a frame with no identifiable stream creates no synthetic lifecycle. -/
private def handleFrameStepRefusalTelemetryIO (connection : ConnectionRuntime)
    (state : Http.H2.Server.State) (frame : Http.H2.Codec.Frame)
    (error : Http.H2.Server.ServerError) : IO Unit := do
  if frame.streamId != 0 && telemetryIsParseRefusal error
      && !Http.H2.Server.State.streamActive state frame.streamId then
    if !(← telemetryRegisteredIO connection frame.streamId) then
      telemetryRegisterParseRefusalIO connection frame.streamId
      finalizeTelemetryParseRefusalIO connection frame.streamId

/-- Finalize any residual telemetry entry at connection teardown with `.failure .transport`. -/
private def finalizeResidualTelemetryIO (connection : ConnectionRuntime) : IO Unit := do
  let entries ← connection.telemetryTable.atomically do
    let map ← get
    set ({} : Std.HashMap UInt32 H2StreamTelemetryState)
    pure map.toList
  for entry in entries do
    emitTelemetryLifecycleIO connection entry.2 (.failure .transport)

/-- Finalize every active stream on a connection-level failure with the mapped error, then finalize
any residual entry still present at teardown with `.failure .transport`. -/
private def finishFailureTelemetryIO (connection : ConnectionRuntime)
    (outcomes : Array (UInt32 × Except Http.H2.Server.ServerError Unit))
    (error : Http.H2.Server.ServerError) : IO Unit := do
  for entry in outcomes do
    finalizeTelemetryFailureIO connection entry.1 error
  finalizeResidualTelemetryIO connection

private def resetDetail : String := "the HTTP/2 stream was reset by the peer"

private def internalErrorCode : UInt32 := 2

private def errorCodeBytes (code : UInt32) : ByteArray :=
  ByteArray.mk
    #[(code >>> 24).toUInt8, (code >>> 16).toUInt8, (code >>> 8).toUInt8, code.toUInt8]

private def streamResetFrame (streamId code : UInt32) : Http.H2.Codec.Frame :=
  { frameType := .rstStream, flags := Http.H2.Codec.Flags.none, streamId,
    payload := errorCodeBytes code }

/-- The RFC 9113 §7 error code a connection-level `ServerError` maps to in the GOAWAY the route
writes before closing. Flow-control refusals carry `FLOW_CONTROL_ERROR`, unreadable header blocks
`COMPRESSION_ERROR`, frame-size violations `FRAME_SIZE_ERROR`, excess resource use
`ENHANCE_YOUR_CALM`, local inconsistencies `INTERNAL_ERROR`, a controlled transport close
`NO_ERROR`, and the remaining protocol, preface and request-head refusals `PROTOCOL_ERROR`. -/
private def rfcErrorCode (error : Http.H2.Server.ServerError) : UInt32 :=
  match error with
  | .transport _ => 0
  | .prefaceMismatch => 1
  | .hpack _ => 9
  | .requestHead _ => 1
  | .invalidEvent _ => 2
  | .protocol protocolError =>
      match protocolError with
      | .flowControl _ => 3
      | .malformedFrame (.frameTooLarge _ _) => 6
      | .invalidFramePayload _ _ => 6
      | .tooManyFrames _ => 11
      | .goAway code _ => code
      | .reset code => code
      | _ => 1

/-- The GOAWAY frame for a connection-level failure: the highest client stream the server opened
and the failure's mapped RFC error code. -/
private def goAwayFrame (state : Http.H2.Server.State)
    (error : Http.H2.Server.ServerError) : Http.H2.Codec.Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := errorCodeBytes (UInt32.ofNat state.highestClientStreamId)
      ++ errorCodeBytes (rfcErrorCode error) }

private def describeServerError (error : Http.H2.Server.ServerError) : String :=
  reprStr error

/-! ## Stage timing and crossing-count instrumentation

  The route reads `H2_STAGE_INSTRUMENT` once when `serveH2CarrierGroupPinnedStreaming` starts. The value is the dump path,
  optionally followed by `|N` to sample one request in `N` (default 64; the first request of each
  cycle is sampled). An empty value uses `/tmp/h2-stage-instrument.dump`. When the variable is
  absent the private handle is `none` and every stage point takes the dormant branch without
  reading a clock or touching the ring; no request or option field is added to the public surface.
  When enabled the route keeps one preallocated fixed-size ring of request records (oldest
  overwritten) and writes one single-line record per sampled request at route end: the request,
  connection and stream identifiers, monotonic nanosecond timestamps at accept/read, frame
  decode, stream open/handoff, handler start, handler done, response encode and write completion,
  and the route's own seam-crossing counters (route spawns, event/mailbox channel offers and
  wakes, handler-bridge outcome awaits, route-level lock/condition/wake-all/bounded-handoff
  counts, and synchronous/deferred inline handler counts). The instrument records only; the
  route's behavior and response bytes are unchanged. These are route-level counters, not a
  measurement of LeanIn-internal registrations. -/

private def stageAtomicLoad (cell : LeanIn.Runtime.AtomicUInt64) : IO Nat := do
  return (← LeanIn.Runtime.AtomicUInt64.loadAcquire cell).toNat

private def stageAtomicStore (cell : LeanIn.Runtime.AtomicUInt64) (value : Nat) : IO Unit := do
  LeanIn.Runtime.AtomicUInt64.storeRelease cell value.toUInt64

private def stageAtomicAdd (cell : LeanIn.Runtime.AtomicUInt64) (delta : Nat) : IO Nat := do
  return (← LeanIn.Runtime.AtomicUInt64.fetchAddRelaxed cell delta.toUInt64).toNat

private def StageInstrument.start : IO (Option StageInstrument) := do
  match ← IO.getEnv stageInstrumentVariable with
  | none => pure none
  | some raw =>
      let pieces := raw.splitOn "|"
      let rawPath := pieces.headD raw
      let path := if rawPath.isEmpty then stageDefaultDumpPath else rawPath
      let rate := match pieces with
        | _ :: n :: _ =>
            match String.toNat? n with
            | some value => if value == 0 then stageDefaultRate else value
            | none => stageDefaultRate
        | _ => stageDefaultRate
      let mut cells : Array LeanIn.Runtime.AtomicUInt64 := #[]
      for _ in List.range (stageRingCapacity * stageSlotStride) do
        cells := cells.push (← LeanIn.Runtime.AtomicUInt64.new 0)
      let nextSequence ← LeanIn.Runtime.AtomicUInt64.new 0
      let nextRequestId ← LeanIn.Runtime.AtomicUInt64.new 0
      let nextConnectionId ← LeanIn.Runtime.AtomicUInt64.new 0
      pure (some { path := path, cells := cells, nextSequence := nextSequence,
                   nextRequestId := nextRequestId, nextConnectionId := nextConnectionId
                   rate := rate })

/-- Start one connection's instrument state: capture the accept timestamp and reserve a connection
identifier. A request sample starts with zero spawn, channel and handoff counters; the connection's
stage points add their own route-level counts. -/
private def StageInstrument.beginConnection (inst : StageInstrument) : IO StageConnection := do
  let now ← IO.monoNanosNow
  let connectionId := (← stageAtomicAdd inst.nextConnectionId 1) + 1
  let readNs ← LeanIn.Runtime.OwnerLaneCell.new now
  pure { instrument := inst, connectionId := connectionId, acceptNs := now,
         readNs := readNs }

private def StageConnection.noteRead (stage : StageConnection) : IO Unit := do
  let now ← IO.monoNanosNow
  LeanIn.Runtime.OwnerLaneCell.set stage.readNs now

private def stageNoteRead (stage? : Option StageConnection) : IO Unit := do
  match stage? with
  | none => pure ()
  | some stage => stage.noteRead

private def stageAtomicCell (cells : Array LeanIn.Runtime.AtomicUInt64) (index : Nat) :
    Option LeanIn.Runtime.AtomicUInt64 :=
  cells[index]?

private def stageWriteCell (cells : Array LeanIn.Runtime.AtomicUInt64) (index : Nat) (value : Nat) :
    IO Unit := do
  match stageAtomicCell cells index with
  | some cell => stageAtomicStore cell value
  | none => pure ()

private def stageReadCell (cells : Array LeanIn.Runtime.AtomicUInt64) (index : Nat) : IO Nat := do
  match stageAtomicCell cells index with
  | some cell => stageAtomicLoad cell
  | none => pure 0

/-- Record one request's sample ticket, or `0` when this request is not sampled. The request
identifier and sampled sequence are reserved with lock-free atomic increments, so concurrent
requests take distinct slots without a route mutex; the slot's ticket is published with a release
store, and later updates read it with an acquire load before writing the slot's own atomic words. -/
private def StageInstrument.sampleRequest (inst : StageInstrument) (connectionId : Nat)
    (streamId : Nat) (acceptNs readNs decodeNs streamOpenNs : Nat) : IO Nat := do
  let requestId := (← stageAtomicAdd inst.nextRequestId 1) + 1
  if (requestId - 1) % inst.rate == 0 then
    let sequence := (← stageAtomicAdd inst.nextSequence 1) + 1
    let slot := (sequence - 1) % stageRingCapacity
    let base := slot * stageSlotStride
    let cells := inst.cells
    stageWriteCell cells (base + stageIndexRequestId) requestId
    stageWriteCell cells (base + stageIndexConnectionId) connectionId
    stageWriteCell cells (base + stageIndexStreamId) streamId
    stageWriteCell cells (base + stageIndexAccept) acceptNs
    stageWriteCell cells (base + stageIndexRead) readNs
    stageWriteCell cells (base + stageIndexDecode) decodeNs
    stageWriteCell cells (base + stageIndexStreamOpen) streamOpenNs
    stageWriteCell cells (base + stageIndexHandlerStart) 0
    stageWriteCell cells (base + stageIndexHandlerDone) 0
    stageWriteCell cells (base + stageIndexResponseEncode) 0
    stageWriteCell cells (base + stageIndexWriteComplete) 0
    stageWriteCell cells (base + stageIndexSpawnCrossings) 0
    stageWriteCell cells (base + stageIndexChannelCrossings) 0
    stageWriteCell cells (base + stageIndexOutcomeAwaits) 0
    stageWriteCell cells (base + stageIndexLocks) 0
    stageWriteCell cells (base + stageIndexWaits) 0
    stageWriteCell cells (base + stageIndexWakeAlls) 0
    stageWriteCell cells (base + stageIndexOwnerStops) 0
    stageWriteCell cells (base + stageIndexTargetedWakes) 0
    stageWriteCell cells (base + stageIndexRing) 0
    stageWriteCell cells (base + stageIndexSyncHandlers) 0
    stageWriteCell cells (base + stageIndexDeferredHandlers) 0
    stageWriteCell cells (base + stageIndexTicket) sequence
    pure sequence
  else
    pure 0

/-- Write one stage timestamp into a sampled request's slot unless the slot has been overwritten. -/
private def StageInstrument.record (inst : StageInstrument) (ticket : Nat)
    (index : Nat) : IO Unit := do
  if ticket == 0 then pure ()
  else
    let slot := (ticket - 1) % stageRingCapacity
    let base := slot * stageSlotStride
    let currentTicket ← stageReadCell inst.cells (base + stageIndexTicket)
    if currentTicket == ticket then
      let now ← IO.monoNanosNow
      stageWriteCell inst.cells (base + index) now
    else pure ()

/-- Increment one counter in a sampled request's slot with an atomic fetch-add unless the slot has
been overwritten. -/
private def StageInstrument.bump (inst : StageInstrument) (ticket : Nat)
    (index : Nat) : IO Unit := do
  if ticket == 0 then pure ()
  else
    let slot := (ticket - 1) % stageRingCapacity
    let base := slot * stageSlotStride
    let currentTicket ← stageReadCell inst.cells (base + stageIndexTicket)
    if currentTicket == ticket then
      match stageAtomicCell inst.cells (base + index) with
      | some cell =>
          let _ ← stageAtomicAdd cell 1
          pure ()
      | none => pure ()
    else pure ()

private def stageRecord (stage? : Option StageConnection) (ticket : Nat)
    (index : Nat) : IO Unit := do
  match stage? with
  | none => pure ()
  | some stage => stage.instrument.record ticket index

private def stageBump (stage? : Option StageConnection) (ticket : Nat)
    (index : Nat) : IO Unit := do
  match stage? with
  | none => pure ()
  | some stage => stage.instrument.bump ticket index

private def stageRecordAsync (stage? : Option StageConnection) (ticket : Nat)
    (index : Nat) : LeanIn.Task.Async Unit := do
  if ticket == 0 then pure ()
  else LeanIn.Task.Async.ofIO (stageRecord stage? ticket index)

private def stageBumpAsync (stage? : Option StageConnection) (ticket : Nat)
    (index : Nat) : LeanIn.Task.Async Unit := do
  if ticket == 0 then pure ()
  else LeanIn.Task.Async.ofIO (stageBump stage? ticket index)

/-- Dump the ring's live records once, oldest first, as single-line records. -/
private def StageInstrument.dump (instrument? : Option StageInstrument) : IO Unit := do
  match instrument? with
  | none => pure ()
  | some inst =>
      let nextSequence ← stageAtomicLoad inst.nextSequence
      let filled := if nextSequence < stageRingCapacity then nextSequence else stageRingCapacity
      let oldest := if nextSequence <= stageRingCapacity then 1 else nextSequence - stageRingCapacity + 1
      let mut lines : Array String := #[]
      for offset in List.range filled do
        let seq := oldest + offset
        let slot := (seq - 1) % stageRingCapacity
        let base := slot * stageSlotStride
        let mut values : Array Nat := #[]
        for index in List.range stageSlotStride do
          values := values.push (← stageReadCell inst.cells (base + index))
        let field : Nat → Nat := fun index => (values[index]?).getD 0
        if field stageIndexTicket == seq then
          let line :=
            s!"h2-stage request={field stageIndexRequestId} connection={field stageIndexConnectionId} stream={field stageIndexStreamId} accept={field stageIndexAccept} read={field stageIndexRead} decode={field stageIndexDecode} stream-open={field stageIndexStreamOpen} handler-start={field stageIndexHandlerStart} handler-done={field stageIndexHandlerDone} response-encode={field stageIndexResponseEncode} write-complete={field stageIndexWriteComplete} spawns={field stageIndexSpawnCrossings} channel={field stageIndexChannelCrossings} outcome-awaits={field stageIndexOutcomeAwaits} locks={field stageIndexLocks} waits={field stageIndexWaits} wake-alls={field stageIndexWakeAlls} owner-stops={field stageIndexOwnerStops} targeted-wakes={field stageIndexTargetedWakes} ring={field stageIndexRing} sync-handlers={field stageIndexSyncHandlers} deferred-handlers={field stageIndexDeferredHandlers}"
          lines := lines.push line
      let content := if lines.isEmpty then "" else String.intercalate "\n" lines.toList ++ "\n"
      IO.FS.writeFile ⟨inst.path⟩ content

/-! ## The pinned owner-lane helpers -/

/-- A `partial` definition needs an inhabitant for its nonterminating fallback, and the pinned
effect is opaque to `Nonempty` synthesis. A failed pinned computation inhabits every pinned type;
the fallback is reached only when the recursion it guards does not terminate. -/
private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

/-- Run one synchronous `IO` action directly in the current compiled-machine step: the action runs
inline on the owner lane, and an `IO.Error` it raises is delivered to the machine's failure channel
instead of escaping the step. The connection's owner-lane bookkeeping awaits its synchronous work
through this in-step form, with no stop registration, machine crossing, or carrier wake. -/
private instance {α : Type} : LeanIn.Async.Machine.Awaitable Unit (IO α) α where
  await := fun _ action resume fail => do
    let outcome : Except IO.Error α ←
      try pure (.ok (← action)) catch error => pure (.error error)
    match outcome with
    | .ok value => resume value
    | .error error => fail error

/-- The foreign-safe owner-lane push a compiled pinned body uses as the operation context's source
route. -/
private def ownerPush (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← (LeanIn.Runtime.PinnedConn.route pc).admissionPush item
    pure ()

/-- The mailbox connection's event channel. An inline connection creates none. -/
private def requireEvents (connection : ConnectionRuntime) :
    IO (LeanIn.Task.Sync.Channel ServerEvent) := do
  match connection.events with
  | some events => pure events
  | none => throw (IO.userError
      "HttpServerLeanin.serveH2: the mailbox connection has no event channel")

/-- Cooperatively yield the connection's owner lane so other executor work (including an
off-owner sink producer whose completion was just published) can run before the owner writes more
frames. The yield settles through one owner-lane continuation with no wake. -/
private def pinnedYield (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let result : LeanIn.Runtime.PinnedConn.LeafResult Unit ←
    LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => resume (.value ())
  match result with
  | .value _ => pure ()
  | .error _ => pure ()
  | .abort _ => pure ()

/-- Await one asynchronous operation through the connection's reusable owner-lane handoff and
return its value on the owner lane. The operation runs under an operation context built from the
connection's owner-lane route with the connection's strict owner push; this path is taken only by
deferred work (a bounded ring offer or wait, a prefetch pull), never by the inline synchronous
handler or attested fast path. -/
private def pinnedAwaitTask {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (stage? : Option StageConnection) (ticket : Nat)
    (op : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α := do
  let route := LeanIn.Runtime.PinnedConn.route pc
  let push := ownerPush pc
  if ticket != 0 then do
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexOwnerStops)
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexRing)
  let result : LeanIn.Runtime.PinnedConn.LeafResult α ←
    LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
      let cancel ← LeanIn.Task.Cancel.new
      let ctx := route.opCtx cancel push
      op.step (fun value _ => resume (.value value)) ctx
  if ticket != 0 then
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexTargetedWakes)
  match result with
  | .value value => pure value
  | .error error => throw error
  | .abort error => throw error

/-- Run one blocking-pool action through `BlockingPool.spawnBlockingDirect` and return its outcome
as a value on the owner lane. The job uses the connection-local blocking context whose shared route
is the connection's owner push, so its completion is enqueued directly as an owner-lane
continuation; the bounded connection-local await handoff suspends the pinned loop while the pool
job runs off the owner lane. A pool submission refusal and an action throw both travel as `.error`
values. -/
private def pinnedBlockingDirect {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (stage? : Option StageConnection) (ticket : Nat)
    (action : IO α) : LeanIn.Runtime.Pinned (Except IO.Error α) := do
  if ticket != 0 then do
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexOwnerStops)
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexRing)
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexOutcomeAwaits)
  let result : LeanIn.Runtime.PinnedConn.LeafResult (Except IO.Error α) ←
    LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
      try
        LeanIn.Runtime.spawnBlockingDirect connection.pool connection.blockingCtx
          action (fun outcome _ctx => resume (.value outcome))
      catch error =>
        resume (.value (.error error))
  if ticket != 0 then
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexTargetedWakes)
  match result with
  | .value outcome => pure outcome
  | .error error => throw error
  | .abort error => throw error

/-- Run one blocking-pool action on the pool and continue on the executor's shared worker route
via `BlockingPool.spawnBlockingDirect`, using the calling worker computation's own context. A pool
submission failure becomes an `.error` value. No `Task.Join`, `Task.Task`, fresh cancel token,
`Hooks` witness or `spawnBlockingE` pump is allocated. -/
private def blockingDirectAsync {α : Type} (pool : LeanIn.Runtime.BlockingPool)
    (action : IO α) : LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => do
    try
      LeanIn.Runtime.spawnBlockingDirect pool ctx action k
    catch error => k (.error error) ctx⟩

/-- The text of one carrier network error, without re-classifying it. -/
private def netMessage (error : LeanIn.Net.Error) : String :=
  match error with
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- One direct connection read's outcome: raw octets or a terminal detail text (`none` is a clean
end-of-stream). -/
private inductive DirectConnectionEvent where
  | bytes (chunk : ByteArray)
  | eof (detail : Option String)

/-- The inline connection's next read on its owner lane through its `ConnectionIo` byte seam. Under
the raw inline mode the seam preserves the `PinnedConn.state` snapshot, the eager
`PinnedConn.recvOnDeliverRoute` fast path, the controlled `PinnedConn.recvWithPinned` path, and
their terminal detail texts; under server TLS the seam reads plaintext while feeding and draining
ciphertext on the same owner lane. -/
private def readInlineConnectionPinned (connection : ConnectionRuntime) :
    LeanIn.Runtime.Pinned DirectConnectionEvent := do
  let outcome ← ConnectionIo.recv connection.io connection.clock connection.readControls
  LeanIn.Runtime.PinnedConn.liftIO (stageNoteRead connection.stage?)
  match outcome with
  | .data bytes => pure (.bytes bytes)
  | .endOfStream => pure (.eof none)
  | .expired => pure (.eof (some "the HTTP/2 connection read expired"))
  | .failed (.transport error) => pure (.eof (some (netMessage error)))
  | .failed (.tls failure) =>
      pure (.eof (some s!"server TLS read failed: {reprStr failure}"))

/-- Send one event into the connection's bounded targeted event handoff (`LaneHandoff.Mpsc`) from
an owner-lane pinned computation: a non-blocking offer on the common path, parking through the
bounded owner-lane handoff only when the ring is full. The ring's attached strict owner push
delivers the targeted owner wake. This ring stays `LaneHandoff.Mpsc` because it is shared by
concurrent off-owner sink producers and owner-lane reader/pump producers with multi-waiter
full-queue backpressure; the single-producer/single-owner `StreamJob` is not a drop-in for it. -/
private def eventRingSendPinned (pc : LeanIn.Runtime.PinnedConn)
    (events : LeanIn.Runtime.LaneHandoff.Mpsc) (event : ServerEvent) :
    LeanIn.Runtime.Pinned Bool := do
  let outcome : LeanIn.Runtime.LaneHandoff.OfferOutcome ←
    LeanIn.Runtime.PinnedConn.liftIO
      (BaseIO.toIO (LeanIn.Runtime.LaneHandoff.Mpsc.tryOffer events event))
  match outcome with
  | .accepted => pure true
  | .closed => pure false
  | .full =>
      let offered ← pinnedAwaitTask pc none 0
        (LeanIn.Runtime.LaneHandoff.Mpsc.offer events event)
      pure (match offered with
        | .accepted => true
        | _ => false)

/-- Receive one event from the connection's bounded targeted event handoff on the owner lane: take
one queued event, or await the attached owner wake when the ring is empty. -/
private partial def recvEventRingPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (events : LeanIn.Runtime.LaneHandoff.Mpsc) :
    LeanIn.Runtime.Pinned (Option ServerEvent) := do
  let batch : LeanIn.Runtime.LaneHandoff.BatchOutcome ServerEvent ←
    LeanIn.Runtime.PinnedConn.liftIO
      (LeanIn.Runtime.LaneHandoff.Mpsc.takeDataBatch
        (α := ServerEvent) events 1)
  match batch with
  | .batch items =>
      match items with
      | [event] =>
          let _ ← LeanIn.Runtime.PinnedConn.liftIO
            (LeanIn.Runtime.LaneHandoff.Mpsc.settleInFlight events 1)
          LeanIn.Runtime.PinnedConn.liftIO (stageNoteRead connection.stage?)
          pure (some event)
      | _ => recvEventRingPinned pc connection events
  | .closed =>
      LeanIn.Runtime.PinnedConn.liftIO (stageNoteRead connection.stage?)
      pure none
  | .empty =>
      let ready ← pinnedAwaitTask pc none 0
        (LeanIn.Runtime.LaneHandoff.Mpsc.awaitOwner events)
      match ready with
      | .work => recvEventRingPinned pc connection events
      | .sealed =>
          LeanIn.Runtime.PinnedConn.liftIO (stageNoteRead connection.stage?)
          pure none
      | .closed =>
          LeanIn.Runtime.PinnedConn.liftIO (stageNoteRead connection.stage?)
          pure none

/-- The inline connection's owner-lane reader child for the targeted event handoff mode: reads
one chunk directly on the owner lane with the route's read controls, offers it as a connection
event, and recurses only after a data chunk was delivered. -/
private partial def inlineReaderLoopPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime)
    (events : LeanIn.Runtime.LaneHandoff.Mpsc) : LeanIn.Runtime.Pinned Unit := do
  let read ← readInlineConnectionPinned connection
  let event : ServerEvent :=
    match read with
    | .bytes chunk => .bytes chunk
    | .eof detail => .eof detail
  let terminal : Bool :=
    match read with
    | .bytes _ => Bool.false
    | .eof _ => Bool.true
  let sent ← eventRingSendPinned pc events event
  match sent with
  | Bool.true =>
      match terminal with
      | Bool.false => inlineReaderLoopPinned pc connection events
      | Bool.true => pure ()
  | Bool.false => pure ()

/-- The event-send closure one sink wake uses: mailbox sink wakes send on the connection event
channel; inline sink wakes offer into the connection's bounded targeted handoff ring. -/
private def inlineRingEventSend (ring : LeanIn.Runtime.LaneHandoff.Mpsc)
    (event : ServerEvent) :
    LeanIn.Task.Async LeanIn.Task.Sync.SendResult := do
  let outcome ← LeanIn.Runtime.LaneHandoff.Mpsc.offer ring event
  pure (match outcome with
    | .accepted => .sent
    | _ => .closed)

/-- Run one compiled pinned-body machine through the connection's owner-lane route: the machine's
done and fail channels settle the route body, and a transport abort is left to the route's own
closed settlement, matching the outbound HTTP/2 dispatcher's park step. -/
private def runPinnedMachine {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (start : LeanIn.Runtime.PinnedConn → LeanIn.Task.Local →
      LeanIn.Async.CompletionOf IO.Error α → LeanIn.Async.AbortDestination → IO Unit) :
    LeanIn.Runtime.Pinned (Except IO.Error α) := do
  let route := LeanIn.Runtime.PinnedConn.route pc
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Task.EAsync IO.Error α :=
    fun pc' =>
      ⟨fun k ctx => do
        start pc' ctx.«local»
          ({ done := fun value => k (.ok value) ctx,
             fail := fun error => k (.error error) ctx } :
            LeanIn.Async.CompletionOf IO.Error α)
          (fun _ => pure ())
      ⟩
  route.run body

/-- The pinned-body machine for one event receive: awaits the event channel receive through the
connection route's owner-lane machine-await and notes the monotonic read instant after the
receive. -/
private async def recvEventMachine (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (events? : Option (LeanIn.Task.Sync.Channel ServerEvent))
    (stage? : Option StageConnection) : Option ServerEvent := do
  let _unused := pc
  match events? with
  | none => return none
  | some events =>
      let result : LeanIn.Task.Sync.RecvResult ServerEvent :=
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Sync.Channel.recv events))
      stageNoteRead stage?
      match result with
      | .value event => return (some event)
      | .closed => return none
      | .empty => return none

/-- The handshake's next connection event for the mailbox selection, which awaits the connection
reader child's event channel; the inline selection reads its handshake directly on the owner lane
through the pinned reader helper. -/
private async def recvHandshakeEventMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) : Option ServerEvent := do
  let _unused := pc
  let event? : Option ServerEvent :=
    await (recvEventMachine.run pc connection.push connection.events connection.stage?)
  return event?

/-- The compiled pinned-body machine for the connection reader: awaits one controlled receive
through the connection route's owner-lane machine-await using `PinnedConn.recvWith?` with the
route's clock and per-call controls, maps its typed outcome to an event, sends the event through
the same owner-lane await, and recurses only after a data chunk was delivered. -/
private async def readerLoopMachine (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) : Unit := do
  let outcome : Except LeanIn.Net.Error (Option (Option ByteArray)) :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.recvWith? pc clock controls))
  let event : ServerEvent :=
    match outcome with
    | .ok (some (some bytes)) => .bytes bytes
    | .ok (some none) => .eof none
    | .ok none => .eof (some "the HTTP/2 connection read expired")
    | .error .deadline => .eof (some "the HTTP/2 connection read expired")
    | .error .cancelled => .eof (some "the HTTP/2 connection read was stopped")
    | .error .closed => .eof (some "the HTTP/2 connection is closed")
    | .error (.io message) => .eof (some message)
    | .error other => .eof (some (netMessage other))
  let terminal : Bool :=
    match outcome with
    | .ok (some (some _)) => Bool.false
    | _ => Bool.true
  let result : LeanIn.Task.Sync.SendResult :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Sync.Channel.send events event))
  match result with
  | .sent =>
      match terminal with
      | Bool.false => recurse
      | Bool.true => return ()
  | .closed => return ()
  | .full => return ()

/-! ## The body cursor -/

/-- The compiled machine that drains every buffered message from a mailbox whose stream has ended:
repeats the channel receive until the mailbox reports closed, counting each receive as a route
channel crossing.

Mapping note: the recursive `EAsync` do-block over
`EAsync.ofAsync (Channel.recv mailbox)` is replaced by a compiled machine whose channel receive is
awaited through `LeanIn.Async.awaitOp` on the supplied shared push; the recursion is the machine's
own `recurse`, the only receiver of the per-stream mailbox is unchanged, and the queue is consumed
until `.closed`. -/
private async def drainMailboxMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (stage? : Option StageConnection) (ticket : Nat)
    (mailbox : LeanIn.Task.Sync.Channel StreamMessage) : Unit := do
  let _unused := u
  stageBump stage? ticket stageIndexChannelCrossings
  let received : LeanIn.Task.Sync.RecvResult StreamMessage :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Sync.Channel.recv mailbox))
  match received with
  | .value _ => recurse
  | .closed => return ()
  | .empty => return ()

private async def bodyCursorBodyMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (stage? : Option StageConnection) (ticket : Nat)
    (cursor : BodyCursor) (offset : Nat) (bytes : ByteArray) (endStream : Bool) :
    H2BodyRead := do
  let _unused := u
  let reset' : Bool :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO cursor.reset.get))
  match reset' with
  | Bool.true =>
      let _drained : Unit :=
        await (drainMailboxMachine.run () push stage? ticket cursor.mailbox)
      let _finished : Unit :=
        await (LeanIn.Async.awaitOp push
          (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
      let _failed : Unit :=
        await (LeanIn.Async.awaitOp push
          (LeanIn.Task.Async.ofIO (cursor.failure.set (some resetDetail))))
      return (.error resetDetail)
  | Bool.false =>
      let expected : Nat :=
        await (LeanIn.Async.awaitOp push
          (LeanIn.Task.Async.ofIO cursor.expectedOffset.get))
      match offset == expected with
      | Bool.false =>
          let detail : String :=
            s!"the request body chunk at offset {offset} does not continue the previous chunk at {expected}"
          let _failed : Unit :=
            await (LeanIn.Async.awaitOp push
              (LeanIn.Task.Async.ofIO (cursor.failure.set (some detail))))
          return (.error detail)
      | Bool.true =>
          let _advanced : Unit :=
            await (LeanIn.Async.awaitOp push
              (LeanIn.Task.Async.ofIO
                (cursor.expectedOffset.set (expected + bytes.size))))
          match endStream with
          | Bool.true =>
              let _finished : Unit :=
                await (LeanIn.Async.awaitOp push
                  (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
              stageBump stage? ticket stageIndexChannelCrossings
              let delivered : LeanIn.Task.Sync.SendResult :=
                await (LeanIn.Async.awaitOp push
                  (LeanIn.Task.Sync.Channel.send cursor.events
                    (.bodyConsumed cursor.streamId bytes.size)))
              match delivered with
              | .closed =>
                  return (.error "the HTTP/2 connection ended")
              | _ => return (.piece offset bytes endStream)
          | Bool.false =>
              stageBump stage? ticket stageIndexChannelCrossings
              let delivered : LeanIn.Task.Sync.SendResult :=
                await (LeanIn.Async.awaitOp push
                  (LeanIn.Task.Sync.Channel.send cursor.events
                    (.bodyConsumed cursor.streamId bytes.size)))
              match delivered with
              | .closed =>
                  return (.error "the HTTP/2 connection ended")
              | _ => return (.piece offset bytes endStream)

private async def bodyCursorTrailersMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (stage? : Option StageConnection) (ticket : Nat)
    (cursor : BodyCursor) (trailers : Array Http.Header) : H2BodyRead := do
  let _unused := u
  let reset' : Bool :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO cursor.reset.get))
  match reset' with
  | Bool.true =>
      let _drained : Unit :=
        await (drainMailboxMachine.run () push stage? ticket cursor.mailbox)
      let _finished : Unit :=
        await (LeanIn.Async.awaitOp push
          (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
      let _failed : Unit :=
        await (LeanIn.Async.awaitOp push
          (LeanIn.Task.Async.ofIO (cursor.failure.set (some resetDetail))))
      return (.error resetDetail)
  | Bool.false =>
      let _finished : Unit :=
        await (LeanIn.Async.awaitOp push
          (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
      return (.trailers trailers)

/-- One pull from the request body cursor: the stream mailbox's single receiving computation.
Mapping note: the `EAsync` do-block over `cursor.failure.get`/`finished`/`reset`/`expectedOffset`
IO lifts, `EAsync.ofAsync (Channel.recv cursor.mailbox)`, and `EAsync.ofAsync (Channel.send
cursor.events (.bodyConsumed …))` is replaced by a compiled machine `bodyCursorNextMachine`: the
ref reads and writes are awaited as synchronous `Async.ofIO` ops on the cursor's shared push, the
mailbox receive and event-channel send are awaited as channel operations, and the reset drain calls
`drainMailboxMachine` as a machine call. Cursor contiguity, the reset observation, the finished and
failure flags, and the `.closed` event-channel failure text are preserved exactly. -/
private async def bodyCursorNextMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (stage? : Option StageConnection) (ticket : Nat)
    (cursor : BodyCursor) : H2BodyRead := do
  let _unused := u
  let failure : Option String :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO cursor.failure.get))
  match failure with
  | some detail => return (.error detail)
  | none =>
      let finished : Bool :=
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO cursor.finished.get))
      match finished with
      | Bool.true => return .end
      | Bool.false =>
          match cursor.initialEndStream with
          | Bool.true =>
              let _finished : Unit :=
                await (LeanIn.Async.awaitOp push
                  (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
              return .end
          | Bool.false =>
              let reset : Bool :=
                await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO cursor.reset.get))
              match reset with
              | Bool.true =>
                  let _drained : Unit :=
                    await (drainMailboxMachine.run () push stage? ticket cursor.mailbox)
                  let _finished : Unit :=
                    await (LeanIn.Async.awaitOp push
                      (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
                  let _failed : Unit :=
                    await (LeanIn.Async.awaitOp push
                      (LeanIn.Task.Async.ofIO (cursor.failure.set (some resetDetail))))
                  return (.error resetDetail)
              | Bool.false =>
                  stageBump stage? ticket stageIndexChannelCrossings
                  let received : LeanIn.Task.Sync.RecvResult StreamMessage :=
                    await (LeanIn.Async.awaitOp push
                      (LeanIn.Task.Sync.Channel.recv cursor.mailbox))
                  match received with
                  | .value (.body offset bytes endStream) =>
                      let read : H2BodyRead :=
                        await (bodyCursorBodyMachine.run () push stage? ticket cursor
                          offset bytes endStream)
                      return read
                  | .value (.trailers trailers) =>
                      let read : H2BodyRead :=
                        await (bodyCursorTrailersMachine.run () push stage? ticket cursor trailers)
                      return read
                  | .value (.work _) =>
                      let detail : String :=
                        "the request body cursor received a stream work item"
                      let _failed : Unit :=
                        await (LeanIn.Async.awaitOp push
                          (LeanIn.Task.Async.ofIO (cursor.failure.set (some detail))))
                      return (.error detail)
                  | .closed =>
                      let wasReset : Bool :=
                        await (LeanIn.Async.awaitOp push
                          (LeanIn.Task.Async.ofIO cursor.reset.get))
                      let _finished : Unit :=
                        await (LeanIn.Async.awaitOp push
                          (LeanIn.Task.Async.ofIO (cursor.finished.set true)))
                      match wasReset with
                      | Bool.true =>
                          let _failed : Unit :=
                            await (LeanIn.Async.awaitOp push
                              (LeanIn.Task.Async.ofIO (cursor.failure.set (some resetDetail))))
                          return (.error resetDetail)
                      | Bool.false =>
                          let detail : String :=
                            "the request body ended before the request side closed"
                          let _failed : Unit :=
                            await (LeanIn.Async.awaitOp push
                              (LeanIn.Task.Async.ofIO (cursor.failure.set (some detail))))
                          return (.error detail)
                  | .empty =>
                      let detail : String :=
                        "the request body mailbox was empty while the stream is open"
                      let _failed : Unit :=
                        await (LeanIn.Async.awaitOp push
                          (LeanIn.Task.Async.ofIO (cursor.failure.set (some detail))))
                      return (.error detail)

private def BodyCursor.next (cursor : BodyCursor) :
    LeanIn.Task.EAsync IO.Error H2BodyRead :=
  bodyCursorNextMachine () cursor.push cursor.stage? cursor.stageTicket cursor

/-! ## The inline body cursor -/

/-- A request body cursor over the pieces the owner buffered for an inline stream. The handler
runs only after the request side is complete, so every pull reads the owner-buffered pieces
without a channel; receive credit for these octets was reported when the owner buffered them.
A cursor with a request body owns one unpublished owner-thread progress cell created when the
cursor is created, and the stream's owner-lane entry holds that same cell so a reset remains
observable after the entry is retired or the connection fails; an `initialEndStream` cursor
holds no cell and reports `.end` directly. -/
private inductive InlineCursorHandle where
  | endStream
  | live (stateCell : LeanIn.Runtime.OwnerLaneCell InlineCursorState)

private structure InlineBodyCursor where
  handle : InlineCursorHandle
  pieces : Array InlinePiece
  trailersOption : Option (Array Http.Header)
  stageTicket : Nat
  ownerTid : UInt64
  push : LeanIn.Task.Item → BaseIO Unit
  live : LeanIn.Runtime.AtomicUInt64

private def makeInlineBodyCursor (handle : InlineCursorHandle)
    (pieces : Array InlinePiece) (trailersOption : Option (Array Http.Header))
    (stageTicket : Nat) (ownerTid : UInt64)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (live : LeanIn.Runtime.AtomicUInt64) : InlineBodyCursor :=
  { handle := handle, pieces := pieces, trailersOption := trailersOption,
    stageTicket := stageTicket, ownerTid := ownerTid, push := push, live := live }

/-- Mark a live cursor's reset flag in its owner-thread cell. -/
private def markInlineCursorReset (cursorCell : LeanIn.Runtime.OwnerLaneCell InlineCursorState) :
    IO Unit := do
  let cursorState ← LeanIn.Runtime.OwnerLaneCell.get cursorCell
  LeanIn.Runtime.OwnerLaneCell.set cursorCell { cursorState with reset := true }

/-- One pull from the inline request body cursor, over its unpublished owner-thread cell. The
contiguity check, error detail strings, reset observation, trailers and finished/failure
precedence match the mailbox cursor: a recorded failure survives teardown, a finished cursor
reports `.end`, and then a reset reports the reset detail. -/
private def inlineBodyCursorNextIO (cursor : InlineBodyCursor)
    (cursorCell : LeanIn.Runtime.OwnerLaneCell InlineCursorState) : IO H2BodyRead := do
  let cursorState ← LeanIn.Runtime.OwnerLaneCell.get cursorCell
  let store (state : InlineCursorState) : IO Unit :=
    LeanIn.Runtime.OwnerLaneCell.set cursorCell state
  match cursorState.failure with
  | some detail => pure (.error detail)
  | none =>
      match cursorState.finished with
      | Bool.true => pure .end
      | Bool.false =>
          match cursorState.reset with
          | Bool.true =>
              store { cursorState with finished := true, failure := some resetDetail }
              pure (.error resetDetail)
          | Bool.false =>
              match cursor.pieces[cursorState.index]? with
              | some piece =>
                  match piece.offset == cursorState.expectedOffset with
                  | Bool.false =>
                      let detail : String :=
                        s!"the request body chunk at offset {piece.offset} does not continue the previous chunk at {cursorState.expectedOffset}"
                      store { cursorState with failure := some detail }
                      pure (.error detail)
                  | Bool.true =>
                      let nextState : InlineCursorState :=
                        { cursorState with
                          expectedOffset := cursorState.expectedOffset + piece.bytes.size
                          index := cursorState.index + 1
                          finished := cursorState.finished || piece.endStream }
                      store nextState
                      pure (.piece piece.offset piece.bytes piece.endStream)
              | none =>
                  match cursor.trailersOption with
                  | some trailers =>
                      store { cursorState with finished := true }
                      pure (.trailers trailers)
                  | none =>
                      let detail : String :=
                        "the request body ended before the request side closed"
                      store { cursorState with failure := some detail }
                      pure (.error detail)

/-- One cursor pull: on the connection owner thread it runs the cursor cell step inline with no
await; a pull invoked off the owner thread enqueues one owner-lane item that performs the cursor
cell step and continues the handler on the owner lane, so the owner-thread cursor cell is never
touched off-owner. A pull after the connection's owner cells were torn down reports the closed
connection without touching a destroyed cell. -/
private def InlineBodyCursor.next (cursor : InlineBodyCursor) :
    LeanIn.Task.EAsync IO.Error H2BodyRead :=
  match cursor.handle with
  | .endStream => pure .end
  | .live cursorCell =>
      ⟨fun k ctx => do
        if (← LeanIn.Runtime.AtomicUInt64.loadAcquire cursor.live) == 0 then
          k (.error (.userError "the HTTP/2 connection is closed")) ctx
        else
          let tid ← IO.getTID
          if tid == cursor.ownerTid then
            let outcome : Except IO.Error H2BodyRead ←
              try pure (.ok (← inlineBodyCursorNextIO cursor cursorCell))
              catch error => pure (.error error)
            k outcome ctx
          else
            let item : LeanIn.Task.Item :=
              LeanIn.Task.Item.ofDeferred ctx fun ctx' => do
                if (← LeanIn.Runtime.AtomicUInt64.loadAcquire cursor.live) == 0 then
                  k (.error (.userError "the HTTP/2 connection is closed")) ctx'
                else
                  let outcome : Except IO.Error H2BodyRead ←
                    try pure (.ok (← inlineBodyCursorNextIO cursor cursorCell))
                    catch error => pure (.error error)
                  k outcome ctx'
            BaseIO.toIO (cursor.push item)⟩

/-! ## Attested eager response sources -/

/-- The exact fixed bytes a response body source strictly attests and declares, when its
attestation and declared length agree (`eagerBytes? = some bytes` and `length = some len` with
`len == bytes.size`); any other source takes no attested path. -/
private def attestedEagerBytes? (source : Http.BodySource) : Option ByteArray :=
  match source.eagerBytes?, source.length with
  | some bytes, some length => if length == bytes.size then some bytes else none
  | _, _ => none

/-- The attested eager bytes an eligible response may deliver through the response fast path, when
the strict attestation is at most `h2InlineResponseBufferLimit` octets and the response carries no
`Trailer` header field (matched ASCII-case-insensitively); shared by the inline owner-lane
delivery and the mailbox response batch. Callers exclude head-only and non-final responses; any
other response keeps the generic or prefetch delivery path. -/
private def attestedResponseBytes? (response : Http.Server.Response)
    (source : Http.BodySource) : Option ByteArray :=
  match attestedEagerBytes? source with
  | some bytes =>
      let hasTrailer : Bool :=
        response.headers.any fun header => header.nameEq "trailer"
      if bytes.size <= h2InlineResponseBufferLimit && !hasTrailer then
        some bytes
      else
        none
  | none => none

/-! ## Response delivery from a stream worker -/

/-- Send one response event if the stream has not been reset. Returns whether the event channel
accepted it. -/
private def sendResponseEvent (_streamId : UInt32) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (reset : IO.Ref Bool) (event : ServerEvent)
    (stage? : Option StageConnection) (ticket : Nat) : LeanIn.Task.Async Bool := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure false
  else
    let headStamp :=
      match event with
      | .responseHead _ _ _ _ => true
      | .responseBatch _ _ _ _ => true
      | _ => false
    if headStamp then
      stageRecordAsync stage? ticket stageIndexResponseEncode
    stageBumpAsync stage? ticket stageIndexChannelCrossings
    let delivered ← LeanIn.Task.Sync.Channel.send events event
    pure (delivered == .sent)

/-- Pull a response body source on the route's blocking pool and send each non-empty body chunk
to the owner lane immediately as a non-final response chunk, then one empty final chunk at the
source's end (or, for a trailer-bearing response, a response trailers event instead of the empty
final chunk). The pump is credit-aware and bounded: before pulling a piece and after every chunk
it sends, it requests response pending credit from the owner through
`ServerEvent.responseCreditRequest` and awaits the owner's grant on the per-stream capacity-1
credit channel, so it never pulls while credit is zero and never sends a chunk larger than the
granted credit. A source piece larger than the granted credit is sliced across successive grants.
Zero-sized pieces are not written as non-final frames, matching the prefetch and attested
framing; the empty final chunk needs no credit. A reset closes the credit channel and sets the
reset flag, so a blocked credit wait returns and the pump stops before requesting another pull or
sending another chunk.
Mapping note: the body pull is the compiled `pumpBodyMachine`; its blocking-pool pull and event
sends are awaited through `LeanIn.Async.awaitOp` on the route's shared push, preserving the
immediate non-final DATA, the empty final END_STREAM chunk, the reset checks before and after
each pull and before each send, and the source-error and pool-error failure events. -/
private async def pumpBodyMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (streamId : UInt32) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (creditChannel : LeanIn.Task.Sync.Channel Nat)
    (reset : IO.Ref Bool) (pool : LeanIn.Runtime.BlockingPool)
    (hooks : LeanIn.Runtime.Hooks) (reader : Http.BodyReader)
    (stage? : Option StageConnection) (ticket : Nat)
    (trailers : Array Http.Header) (credit : Nat) (pending : ByteArray) : Unit := do
  let _unused := u
  let wasReset : Bool :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO reset.get))
  match wasReset with
  | Bool.true => return ()
  | Bool.false =>
      match credit == 0 with
      | Bool.true =>
          let stillReset : Bool :=
            await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO reset.get))
          match stillReset with
          | Bool.true => return ()
          | Bool.false =>
              let requested : LeanIn.Task.Sync.SendResult :=
                await (LeanIn.Async.awaitOp push
                  (LeanIn.Task.Sync.Channel.send events (.responseCreditRequest streamId)))
              match requested with
              | .closed => return ()
              | .full => return ()
              | .sent =>
                  let received : LeanIn.Task.Sync.RecvResult Nat :=
                    await (LeanIn.Async.awaitOp push
                      (LeanIn.Task.Sync.Channel.recv creditChannel))
                  match received with
                  | .closed => return ()
                  | .empty => return ()
                  | .value granted =>
                      let afterCreditReset : Bool :=
                        await (LeanIn.Async.awaitOp push
                          (LeanIn.Task.Async.ofIO reset.get))
                      match afterCreditReset with
                      | Bool.true => return ()
                      | Bool.false =>
                          let credit := granted
                          recurse
      | Bool.false =>
          match pending.isEmpty with
          | Bool.false =>
              let chunkSize := min pending.size credit
              let chunk := pending.extract 0 chunkSize
              let rest := pending.extract chunkSize pending.size
              let sent : Bool :=
                await (LeanIn.Async.awaitOp push
                  (sendResponseEvent streamId events reset
                    (.responseChunk streamId chunk false) stage? ticket))
              match sent with
              | Bool.false => return ()
              | Bool.true =>
                  let credit := 0
                  let pending := rest
                  recurse
          | Bool.true =>
              let _bumped : Unit :=
                await (LeanIn.Async.awaitOp push
                  (stageBumpAsync stage? ticket stageIndexSpawnCrossings))
              let pulled : Except IO.Error Http.BodyRead :=
                await (LeanIn.Async.awaitOp push
                  (LeanIn.Runtime.spawnBlockingE pool hooks reader.next))
              let afterReset : Bool :=
                await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO reset.get))
              match afterReset with
              | Bool.true => return ()
              | Bool.false =>
                  match pulled with
                  | .error error =>
                      let _sent : Bool :=
                        await (LeanIn.Async.awaitOp push
                          (sendResponseEvent streamId events reset
                            (.responseFailed streamId (toString error) true) stage? ticket))
                      return ()
                  | .ok (.error detail) =>
                      let _sent : Bool :=
                        await (LeanIn.Async.awaitOp push
                          (sendResponseEvent streamId events reset
                            (.responseFailed streamId detail true) stage? ticket))
                      return ()
                  | .ok .end =>
                      let finalEvent : ServerEvent :=
                        if trailers.isEmpty then
                          .responseChunk streamId ByteArray.empty true
                        else
                          .responseTrailers streamId trailers
                      let _sent : Bool :=
                        await (LeanIn.Async.awaitOp push
                          (sendResponseEvent streamId events reset finalEvent stage? ticket))
                      return ()
                  | .ok (.piece piece) =>
                      let pending := piece
                      recurse

/-- Send a handler's response to the owner lane: an eligible attested eager response sends one
response batch event carrying its status, headers and attested bytes, with no source open and no
blocking-pool hop; any other response sends the response head, then the body source's pieces
pulled on the route's blocking pool. A request method HEAD or a bodyless status sends the head
with `END_STREAM` and never opens the source. A trailer-bearing response skips the attested fast
path, sends its body DATA without `END_STREAM` and sends a response trailers event after the body
completes; a bodyless response with trailers sends the head without `END_STREAM` followed by the
trailers event. A head-only response with nonempty trailers fails before any response byte as a
stream-local failure.
Mapping note: response delivery is the compiled `deliverResponseMachine`, which sends the batch
event for an eligible attested source and otherwise opens the body source and pumps its pieces
through `pumpBodyMachine`; both blocking-pool awaits go through `LeanIn.Async.awaitOp` on the
route's shared push, preserving the status refusals, the head-only paths and the reset suppression
around the source open. -/
private async def deliverResponseMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (streamId : UInt32) (method : Http.Method)
    (response : H2Response) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (creditChannel : LeanIn.Task.Sync.Channel Nat)
    (reset : IO.Ref Bool) (pool : LeanIn.Runtime.BlockingPool)
    (hooks : LeanIn.Runtime.Hooks) (stage? : Option StageConnection) (ticket : Nat) :
    Unit := do
  let _unused := u
  let wasReset : Bool :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO reset.get))
  match wasReset with
  | Bool.true => return ()
  | Bool.false =>
      let head : Http.Server.Response := response.head
      let trailers : Array Http.Header := response.trailers
      let outside : Bool :=
        head.status.code < 100 || head.status.code > 999
      match outside with
      | Bool.true =>
          let _sent : Bool :=
            await (LeanIn.Async.awaitOp push
              (sendResponseEvent streamId events reset
                (.responseFailed streamId
                  s!"the response status {head.status.code} is outside 100 through 999"
                  false) stage? ticket))
          return ()
      | Bool.false =>
          match head.status.isInformational with
          | Bool.true =>
              let _sent : Bool :=
                await (LeanIn.Async.awaitOp push
                  (sendResponseEvent streamId events reset
                    (.responseFailed streamId
                      s!"the response status {head.status.code} is informational; this route writes one final response"
                      false) stage? ticket))
              return ()
          | Bool.false =>
              let headOnly :=
                method == .head || head.status.isNoBody || head.status.code == 205
              match headOnly && !trailers.isEmpty with
              | Bool.true =>
                  let _sent : Bool :=
                    await (LeanIn.Async.awaitOp push
                      (sendResponseEvent streamId events reset
                        (.responseFailed streamId
                          "a head-only response cannot carry response trailers" false)
                        stage? ticket))
                  return ()
              | Bool.false =>
                  match head.body with
                  | none =>
                      if trailers.isEmpty then
                        let _sent : Bool :=
                          await (LeanIn.Async.awaitOp push
                            (sendResponseEvent streamId events reset
                              (.responseHead streamId head.status head.headers true)
                              stage? ticket))
                        return ()
                      else
                        let sent : Bool :=
                          await (LeanIn.Async.awaitOp push
                            (sendResponseEvent streamId events reset
                              (.responseHead streamId head.status head.headers false)
                              stage? ticket))
                        match sent with
                        | Bool.false => return ()
                        | Bool.true =>
                            let _sent : Bool :=
                              await (LeanIn.Async.awaitOp push
                                (sendResponseEvent streamId events reset
                                  (.responseTrailers streamId trailers) stage? ticket))
                            return ()
                  | some source0 =>
                      let source : Http.BodySource := source0
                      match headOnly with
                      | Bool.true =>
                          let _sent : Bool :=
                            await (LeanIn.Async.awaitOp push
                              (sendResponseEvent streamId events reset
                                (.responseHead streamId head.status head.headers true)
                                stage? ticket))
                          return ()
                      | Bool.false =>
                          let attested? : Option ByteArray :=
                            if trailers.isEmpty then
                              attestedResponseBytes? head source
                            else
                              none
                          if attested?.isSome then
                              let bytes : ByteArray := attested?.getD ByteArray.empty
                              let _sent : Bool :=
                                await (LeanIn.Async.awaitOp push
                                  (sendResponseEvent streamId events reset
                                    (.responseBatch streamId head.status head.headers bytes)
                                    stage? ticket))
                              return ()
                          else
                              let sent : Bool :=
                                await (LeanIn.Async.awaitOp push
                                  (sendResponseEvent streamId events reset
                                    (.responseHead streamId head.status head.headers false)
                                    stage? ticket))
                              match sent with
                              | Bool.true =>
                                  let _bumped : Unit :=
                                    await (LeanIn.Async.awaitOp push
                                      (stageBumpAsync stage? ticket stageIndexSpawnCrossings))
                                  let opened : Except IO.Error Http.BodyReader :=
                                    await (LeanIn.Async.awaitOp push
                                      (LeanIn.Runtime.spawnBlockingE pool hooks source.openReader))
                                  let afterReset : Bool :=
                                    await (LeanIn.Async.awaitOp push
                                      (LeanIn.Task.Async.ofIO reset.get))
                                  match afterReset with
                                  | Bool.true => return ()
                                  | Bool.false =>
                                      match opened with
                                      | .error error =>
                                          let _sent : Bool :=
                                            await (LeanIn.Async.awaitOp push
                                              (sendResponseEvent streamId events reset
                                                (.responseFailed streamId (toString error) true)
                                                stage? ticket))
                                          return ()
                                      | .ok reader =>
                                          let _pumped : Unit :=
                                            await (pumpBodyMachine.run () push streamId events
                                              creditChannel reset pool hooks reader stage? ticket
                                              trailers 0 ByteArray.empty)
                                          return ()
                              | Bool.false => return ()

/-- Run one stream's handler work item: call the handler closure over its request head and body
cursor, then deliver its response to the owner lane. A handler failure before any response byte is
reported as a stream-local response failure for the owner to reset that stream; a reset
suppresses the response. It calls the compiled `deliverResponseMachine` for the response and
keeps the work item's `Task.Async Unit` shape. -/
private def runHandlerWork (streamId : UInt32)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (routeHandler : H2Request → LeanIn.Task.EAsync IO.Error H2Response)
    (head : Http.H2.Server.RequestHead) (body : H2BodyReader)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (creditChannel : LeanIn.Task.Sync.Channel Nat) (reset : IO.Ref Bool)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (stage? : Option StageConnection) (ticket : Nat) :
    LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure ()
  else do
    let request : H2Request := { streamId := streamId, head := head, body := body }
    stageRecordAsync stage? ticket stageIndexHandlerStart
    stageBumpAsync stage? ticket stageIndexOutcomeAwaits
    let outcome : Except IO.Error H2Response ← routeHandler request
    stageRecordAsync stage? ticket stageIndexHandlerDone
    if ← LeanIn.Task.Async.ofIO reset.get then
      pure ()
    else
      match outcome with
      | .error error => do
          let _ ← sendResponseEvent streamId events reset
            (.responseFailed streamId (toString error) false) stage? ticket
          pure ()
      | .ok response =>
          let delivered : Except IO.Error Unit ←
            deliverResponseMachine () push streamId head.method response events creditChannel
              reset pool hooks stage? ticket
          match delivered with
          | .ok () => pure ()
          | .error error => LeanIn.Task.Async.ofIO (throw error)

/-- The validated shape of one streaming response plan head. -/
private inductive H2PlanShape where
  | headOnly
  | streaming

/-- Pre-byte validation for a streaming response plan: status range, no informational final
response, head-only trailer refusal, and the HTTP/2 trailer field policy (no pseudo-header or
connection-specific fields) so a bad plan fails stream-locally before its response head commits. -/
private def classifyH2StreamingPlan (streamId : UInt32) (method : Http.Method)
    (head : Http.Server.StreamingResponseHead) (trailers : Array Http.Header) :
    Except String H2PlanShape := do
  if head.status.code < 100 || head.status.code > 999 then
    throw s!"the response status {head.status.code} is outside 100 through 999"
  if head.status.isInformational then
    throw s!"the response status {head.status.code} is informational; this route writes one final response"
  let headOnly := method == .head || head.status.isNoBody || head.status.code == 205
  if headOnly && !trailers.isEmpty then
    throw "a head-only response cannot carry response trailers"
  for header in trailers do
    match header.name.toList with
    | ':' :: _ =>
        throw s!"stream {streamId} response trailers carried pseudo-header field {header.name}"
    | _ => pure ()
    if header.nameEq "connection" || header.nameEq "keep-alive"
        || header.nameEq "proxy-connection" || header.nameEq "transfer-encoding"
        || header.nameEq "upgrade" || header.nameEq "te" then
      throw s!"stream {streamId} response trailers carried connection-specific field {header.name}"
    match header.validate with
    | .error _ =>
        throw s!"stream {streamId} response trailers carried invalid field {header.name}"
    | .ok () => pure ()
  if headOnly then pure .headOnly else pure .streaming

/-- Run one streaming-sink route's mailbox handler work: call the plan handler, deliver a finite
response through the existing delivery machine unchanged, or validate and send the streaming plan
head and producer for the owner lane to commit and start. -/
private def runSinkHandlerWork (streamId : UInt32)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (routeHandler : H2Request → LeanIn.Task.EAsync IO.Error H2ResponsePlanResult)
    (head : Http.H2.Server.RequestHead) (body : H2BodyReader)
    (events : LeanIn.Task.Sync.Channel ServerEvent)
    (creditChannel : LeanIn.Task.Sync.Channel Nat) (reset : IO.Ref Bool)
    (pool : LeanIn.Runtime.BlockingPool) (hooks : LeanIn.Runtime.Hooks)
    (stage? : Option StageConnection) (ticket : Nat) :
    LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    pure ()
  else do
    let request : H2Request := { streamId := streamId, head := head, body := body }
    stageRecordAsync stage? ticket stageIndexHandlerStart
    stageBumpAsync stage? ticket stageIndexOutcomeAwaits
    let outcome : Except IO.Error H2ResponsePlanResult ← routeHandler request
    stageRecordAsync stage? ticket stageIndexHandlerDone
    if ← LeanIn.Task.Async.ofIO reset.get then
      pure ()
    else
      match outcome with
      | .error error => do
          let _ ← sendResponseEvent streamId events reset
            (.responseFailed streamId (toString error) false) stage? ticket
          pure ()
      | .ok result =>
          match result with
          | .finite response =>
              let delivered : Except IO.Error Unit ←
                deliverResponseMachine () push streamId head.method response events
                  creditChannel reset pool hooks stage? ticket
              match delivered with
              | .ok () => pure ()
              | .error error => LeanIn.Task.Async.ofIO (throw error)
          | .streaming streamHead plan =>
              match classifyH2StreamingPlan streamId head.method streamHead plan.trailers with
              | .error detail => do
                  let _ ← sendResponseEvent streamId events reset
                    (.responseFailed streamId detail false) stage? ticket
                  pure ()
              | .ok .headOnly => do
                  let _ ← sendResponseEvent streamId events reset
                    (.responseHead streamId streamHead.status streamHead.headers true)
                    stage? ticket
                  pure ()
              | .ok .streaming => do
                  let _ ← sendResponseEvent streamId events reset
                    (.responseStreamHead streamId streamHead.status streamHead.headers
                      plan.trailers plan.produce) stage? ticket
                  pure ()

/-- Consume every buffered message of a mailbox that is already closed. -/
private partial def drainClosedMailbox (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (stage? : Option StageConnection) (ticket : Nat) :
    LeanIn.Task.Async Unit := do
  stageBumpAsync stage? ticket stageIndexChannelCrossings
  match ← LeanIn.Task.Sync.Channel.recv mailbox with
  | .value _ => drainClosedMailbox mailbox stage? ticket
  | .closed => pure ()
  | .empty => pure ()

/-- Drain the messages of a stream whose handler work has finished: request body pieces still
arriving after an early response are consumed and reported so receive credit returns, until the
stream's mailbox closes or its reset flag stops the loop. -/
private partial def drainAfterWork (streamId : UInt32)
    (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (reset : IO.Ref Bool) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (stage? : Option StageConnection) (ticket : Nat) :
    LeanIn.Task.Async Unit := do
  if ← LeanIn.Task.Async.ofIO reset.get then
    drainClosedMailbox mailbox stage? ticket
  else do
    stageBumpAsync stage? ticket stageIndexChannelCrossings
    match ← LeanIn.Task.Sync.Channel.recv mailbox with
    | .value message =>
        match message with
        | .body _ bytes _ =>
            if bytes.size > 0 then do
              stageBumpAsync stage? ticket stageIndexChannelCrossings
              let _ ← LeanIn.Task.Sync.Channel.send events
                (.bodyConsumed streamId bytes.size)
              pure ()
            else pure ()
            drainAfterWork streamId mailbox reset events stage? ticket
        | _ => drainAfterWork streamId mailbox reset events stage? ticket
    | .closed => pure ()
    | .empty => pure ()

/-- One stream's single receiving computation: receive the mailbox's work item, run it through
the dispatch seam's `MailboxJob` class, then keep consuming later request messages until the
stream closes. A work item queued behind a reset is not started; the mailbox is drained instead.
Mapping note: the receiver is the compiled `streamWorkerMachine`; its mailbox receive, reset
read, work-item run and drains are awaited through `LeanIn.Async.awaitOp` on the route's shared
push, and `recurse` keeps the single receiver looping until the mailbox closes. -/
private async def streamWorkerMachine (u : Unit)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (streamId : UInt32) (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (reset : IO.Ref Bool) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (stage? : Option StageConnection) (ticket : Nat) : Unit := do
  let _unused := u
  let _bumped : Unit :=
    await (LeanIn.Async.awaitOp push
      (stageBumpAsync stage? ticket stageIndexChannelCrossings))
  let received : LeanIn.Task.Sync.RecvResult StreamMessage :=
    await (LeanIn.Async.awaitOp push (LeanIn.Task.Sync.Channel.recv mailbox))
  match received with
  | .value (.work item0) =>
      let job : H2WorkItem := item0
      let wasReset : Bool :=
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO reset.get))
      match wasReset with
      | Bool.true =>
          let _drained : Unit :=
            await (LeanIn.Async.awaitOp push (drainClosedMailbox mailbox stage? ticket))
          return ()
      | Bool.false =>
          let _ran : Unit :=
            await (LeanIn.Async.awaitOp push (Dispatch.MailboxJob.run job))
          let _drained : Unit :=
            await (LeanIn.Async.awaitOp push
              (drainAfterWork streamId mailbox reset events stage? ticket))
          return ()
  | .value _ =>
      let wasReset : Bool :=
        await (LeanIn.Async.awaitOp push (LeanIn.Task.Async.ofIO reset.get))
      match wasReset with
      | Bool.true =>
          let _drained : Unit :=
            await (LeanIn.Async.awaitOp push (drainClosedMailbox mailbox stage? ticket))
          return ()
      | Bool.false => recurse
  | .closed => return ()
  | .empty => return ()

/-- The plain `Task.Async` receiver of a bodyful `.mailbox` stream when owner-lane handler
execution is opted in: the same receive-work-run-drain loop as `streamWorkerMachine`, interpreted
in a plain async computation spawned through `connection.spawnWorker` so the handler inherits the
firing worker's owner-lane identity instead of the compiled machine's ownerless await context. -/
private partial def streamWorkerOwnerLane
    (streamId : UInt32) (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (reset : IO.Ref Bool) (events : LeanIn.Task.Sync.Channel ServerEvent)
    (stage? : Option StageConnection) (ticket : Nat) : LeanIn.Task.Async Unit := do
  let _bumped ← stageBumpAsync stage? ticket stageIndexChannelCrossings
  match ← LeanIn.Task.Sync.Channel.recv mailbox with
  | .value (.work item0) =>
      let job : H2WorkItem := item0
      let wasReset ← LeanIn.Task.Async.ofIO reset.get
      match wasReset with
      | Bool.true =>
          let _drained ← drainClosedMailbox mailbox stage? ticket
          pure ()
      | Bool.false =>
          let _ran ← Dispatch.MailboxJob.run job
          let _drained ← drainAfterWork streamId mailbox reset events stage? ticket
          pure ()
  | .value _ =>
      let wasReset ← LeanIn.Task.Async.ofIO reset.get
      match wasReset with
      | Bool.true =>
          let _drained ← drainClosedMailbox mailbox stage? ticket
          pure ()
      | Bool.false => streamWorkerOwnerLane streamId mailbox reset events stage? ticket
  | .closed => pure ()
  | .empty => pure ()

/-! ## Owner-side stream bookkeeping -/

private def findRuntime (streamsRef : IO.Ref (Array StreamRuntime)) (streamId : UInt32) :
    IO (Option StreamRuntime) := do
  let streams ← streamsRef.get
  pure (streams.findSome? fun runtime =>
    if runtime.streamId == streamId then some runtime else none)

/-- The application-supplied local context installed for one active stream, if any. -/
private def streamLocalIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO (Option LeanIn.Task.Local) := do
  match connection.dispatch with
  | .mailbox =>
      match ← findRuntime connection.streamsRef streamId with
      | some runtime => pure runtime.local?
      | none => pure none
  | .inline =>
      let state ← LeanIn.Runtime.OwnerLaneCell.get connection.inlineStateCell
      pure ((state.streams[streamId]?).bind fun runtime => runtime.local?)

/-- The constant request body reader of a bodyless mailbox stream: every pull reports `.end` and it
holds no cursor state or refs. -/
private def bodylessBodyReader : H2BodyReader :=
  { next := (pure H2BodyRead.end : LeanIn.Task.EAsync IO.Error H2BodyRead) }

/-- Find one active streaming-sink runtime on the owner lane. -/
private def findSinkRuntimeIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO (Option H2SinkStreamRuntime) := do
  let runtimes ← connection.sinkStreamsRef.get
  pure (runtimes.findSome? fun runtime =>
    if runtime.streamId == streamId then some runtime else none)

/-- Complete one sink operation slot and settle its capacity-1 job permit. -/
private def finishSinkOpIO (runtime : H2SinkStreamRuntime)
    (completion : LeanIn.Task.Slot Http.Server.ResponseSinkStatus)
    (status : Http.Server.ResponseSinkStatus) : IO Unit := do
  let _ ← LeanIn.Task.Slot.complete completion status
  let _ ← LeanIn.Runtime.StreamJob.settle runtime.job 1
  pure ()

/-- Complete and clear the runtime's pending operation, settling its job permit; reports whether
one was pending. -/
private def finishSinkPendingIO (runtime : H2SinkStreamRuntime)
    (status : Http.Server.ResponseSinkStatus) : IO Bool := do
  let pending? ← runtime.pending.get
  runtime.pending.set none
  match pending? with
  | some pending => do
      finishSinkOpIO runtime pending.completion status
      pure true
  | none => pure false

/-- Close one sink runtime: mark it closed, resolve its pending operation `.closed` and settle its
job permit, and on an abort also cancel the job and cancel the producer task (unless a pending
sink operation was just completed `.closed`, in which case the producer's continuation observes
that closure before stopping). A normal retirement after end keeps the producer call's completion
path intact. -/
private def closeSinkRuntimeIO (connection : ConnectionRuntime)
    (runtime : H2SinkStreamRuntime) (aborted : Bool) : IO Unit := do
  runtime.closed.set true
  if aborted then runtime.aborted.set true
  let hadPending ← finishSinkPendingIO runtime .closed
  if aborted then
    let _ ← LeanIn.Runtime.StreamJob.cancel runtime.job
    if !hadPending then
      match ← runtime.producer.get with
      | some task =>
          LeanIn.Task.Task.cancel task connection.sharedPush
            (.error (.userError "the HTTP/2 stream retired before the streaming producer finished"))
      | none => pure ()
    else
      pure ()
  else
    pure ()

/-- Close and remove one stream's streaming-sink runtime. -/
private def closeSinkStreamIO (connection : ConnectionRuntime) (streamId : UInt32)
    (aborted : Bool) : IO Unit := do
  match ← findSinkRuntimeIO connection streamId with
  | none => pure ()
  | some runtime =>
      closeSinkRuntimeIO connection runtime aborted
      connection.sinkStreamsRef.modify fun runtimes =>
        runtimes.filter fun entry => entry.streamId != streamId

/-- The off-owner streaming producer wrapper: run the plan's producer, auto-end with the plan's
trailers when it returns normally without having ended, and report a non-cancelled producer failure
as the existing post-head connection-level failure event. -/
private def runSinkProducerTask (runtime : H2SinkStreamRuntime) (sink : H2ResponseSink)
    (producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit) :
    LeanIn.Task.Async Unit := do
  let outcome : Except IO.Error Unit ← producer sink
  match outcome with
  | .ok () =>
      let aborted ← LeanIn.Task.Async.ofIO (H2ResponseSink.isAborted sink)
      if aborted then
        pure ()
      else do
        let endOutcome : Except IO.Error Http.Server.ResponseSinkStatus ←
          H2ResponseSink.end sink
        pure ()
  | .error error =>
      let aborted ← LeanIn.Task.Async.ofIO (H2ResponseSink.isAborted sink)
      if aborted then
        pure ()
      else do
        let _ ← H2ResponseSink.reportPostHeadFailure sink (toString error)
        pure ()

/-- Install one stream's sink runtime and spawn its off-owner producer task. -/
private def installSinkStreamIO (connection : ConnectionRuntime) (streamId : UInt32)
    (trailers : Array Http.Header)
    (producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit) : IO Unit := do
  let local? ← streamLocalIO connection streamId
  let job ← LeanIn.Runtime.StreamJob.new 1
  let closed ← IO.mkRef false
  let aborted ← IO.mkRef false
  let pending ← IO.mkRef (none : Option H2SinkPending)
  let producerRef ← IO.mkRef (none : Option (LeanIn.Task.Task (Except IO.Error Unit)))
  let wake : H2SinkWake ←
    match connection.dispatch with
    | .inline =>
        let state ← LeanIn.Runtime.OwnerLaneCell.get connection.inlineStateCell
        match state.eventsRing with
        | some ring =>
            pure
              { notify := fun _ => inlineRingEventSend ring (.sinkReady streamId)
                fail := fun detail =>
                  inlineRingEventSend ring (.responseFailed streamId detail true) }
        | none => throw (IO.userError
            "HttpServerLeanin.serveH2: the inline connection has no targeted event handoff")
    | .mailbox =>
        let events ← requireEvents connection
        pure
          { notify := fun _ =>
              LeanIn.Task.Sync.Channel.send events (.sinkReady streamId)
            fail := fun detail =>
              LeanIn.Task.Sync.Channel.send events
                (.responseFailed streamId detail true) }
  let impl : H2ResponseSinkImpl :=
    { streamId := streamId, job := job, closed := closed, aborted := aborted, wake := wake }
  let sink := H2ResponseSink.ofImpl impl
  let runtime : H2SinkStreamRuntime :=
    { streamId := streamId, job := job, closed := closed, aborted := aborted,
      pending := pending, trailers := trailers, producer := producerRef }
  connection.sinkStreamsRef.modify fun runtimes => runtimes.push runtime
  let producerWork : LeanIn.Task.Async Unit :=
    match local? with
    | some localContext =>
        LeanIn.Task.Async.withLocal localContext (runSinkProducerTask runtime sink producer)
    | none => runSinkProducerTask runtime sink producer
  let task ← connection.spawnWorkerHandle
    (LeanIn.Task.EAsync.ofAsync producerWork)
  producerRef.set (some task)
  pure ()

/-- Create one bodyless request stream's direct worker task: no per-stream mailbox channel, no
channel work item, no pending queue and no close drain are created. The handler runs off the owner
lane with the constant `.end` body reader and its response is delivered by the existing response
machine; the owner defers the one `spawnWorker` call to the complete-frame-batch delivery flush so
a reset in the same batch retires the stream before its handler starts. -/
private def openBodylessStreamIO (connection : ConnectionRuntime)
    (streamId : UInt32) (head : Http.H2.Server.RequestHead) (ticket : Nat)
    (local? : Option LeanIn.Task.Local) : IO Unit := do
  let events ← requireEvents connection
  let reset ← IO.mkRef false
  let creditChannel ← LeanIn.Task.Sync.Channel.new Nat 1
  let creditWaiting ← IO.mkRef false
  let baseWork : LeanIn.Task.Async Unit :=
    match connection.sinkHandler? with
    | some sinkHandler =>
        runSinkHandlerWork streamId connection.sharedPush sinkHandler head bodylessBodyReader
          events creditChannel reset connection.pool connection.hooks
          connection.stage? ticket
    | none =>
        runHandlerWork streamId connection.sharedPush connection.handler head bodylessBodyReader
          events creditChannel reset connection.pool connection.hooks connection.stage?
          ticket
  let work : LeanIn.Task.Async Unit :=
    match local? with
    | some localContext => LeanIn.Task.Async.withLocal localContext baseWork
    | none => baseWork
  let spawned ← IO.mkRef false
  let runtime : StreamRuntime :=
    .bodyless streamId reset creditChannel creditWaiting ticket work spawned local?
  connection.streamsRef.modify fun streams => streams.push runtime
  stageRecord connection.stage? ticket stageIndexStreamOpen
  pure ()

/-- Create one request stream under `.mailbox`: a head without `END_STREAM` creates the bounded
mailbox, body cursor and work item, offers the work item through the mailbox with `trySend` only,
and spawns the single worker that receives from it; a head with `END_STREAM` creates the bodyless
direct-worker runtime instead. The per-stream receiver is the compiled `streamWorkerMachine`,
started on the route's shared executor; its returned task handle keeps the ordinary join and
withdrawal surface and is discarded as before. -/
private def openStreamIO (connection : ConnectionRuntime)
    (streamId : UInt32) (head : Http.H2.Server.RequestHead) (endStream : Bool) : IO Unit := do
  let streamsRef := connection.streamsRef
  let stage? := connection.stage?
  match ← findRuntime streamsRef streamId with
  | some _ =>
      throw (IO.userError
        s!"HttpServerLeanin.serveH2: stream {streamId} already has a dispatcher")
  | none => pure ()
  let local? ← telemetryRegisterIO connection streamId head
  let push := connection.sharedPush
  let ticket ← match stage? with
    | none => pure 0
    | some stage =>
        let decodeNs ← IO.monoNanosNow
        let readNs ← LeanIn.Runtime.OwnerLaneCell.get stage.readNs
        stage.instrument.sampleRequest stage.connectionId streamId.toNat
          stage.acceptNs readNs decodeNs decodeNs
  let events ← requireEvents connection
  match endStream with
  | Bool.true =>
      openBodylessStreamIO connection streamId head ticket local?
  | Bool.false =>
      let mailbox ← LeanIn.Task.Sync.Channel.new StreamMessage streamMailboxCapacity
      let reset ← IO.mkRef false
      let expectedOffset ← IO.mkRef (0 : Nat)
      let finished ← IO.mkRef false
      let failure ← IO.mkRef (none : Option String)
      let cursor : BodyCursor :=
        { streamId := streamId, mailbox := mailbox, events := events, reset := reset
          initialEndStream := endStream, expectedOffset := expectedOffset, finished := finished
          failure := failure, push := push, stage? := stage?, stageTicket := ticket }
      let body : H2BodyReader := { next := cursor.next }
      let creditChannel ← LeanIn.Task.Sync.Channel.new Nat 1
      let creditWaiting ← IO.mkRef false
      let baseWork : LeanIn.Task.Async Unit :=
        match connection.sinkHandler? with
        | some sinkHandler =>
            runSinkHandlerWork streamId push sinkHandler head body events
              creditChannel reset connection.pool connection.hooks stage? ticket
        | none =>
            runHandlerWork streamId push connection.handler head body events
              creditChannel reset connection.pool connection.hooks stage? ticket
      let work : LeanIn.Task.Async Unit :=
        match local? with
        | some localContext => LeanIn.Task.Async.withLocal localContext baseWork
        | none => baseWork
      let item : H2WorkItem := { streamId := streamId, head := head, run := work }
      -- The work item starts in the owner's pending queue; the next delivery opportunity for this
      -- stream or the end of the current complete-frame batch offers it with `trySend`. A reset
      -- before any offer retires the stream with only the mailbox close, so its receiver never
      -- starts the handler.
      let pending ← IO.mkRef ([StreamMessage.work item] : List StreamMessage)
      let runtime : StreamRuntime :=
        .bodyful streamId mailbox reset pending creditChannel creditWaiting ticket local?
      streamsRef.modify fun streams => streams.push runtime
      match connection.liveOwnerHandler with
      | Bool.true =>
          connection.spawnWorker
            (LeanIn.Task.EAsync.ofAsync
              (streamWorkerOwnerLane streamId mailbox reset events stage? ticket))
      | Bool.false =>
          connection.spawnWorker
            (streamWorkerMachine () push streamId mailbox reset events stage? ticket)
      stageBump stage? ticket stageIndexSpawnCrossings
      stageRecord stage? ticket stageIndexStreamOpen
      pure ()

/-- Offer one bodyful stream's pending queue from the front with the channel's non-blocking
`trySend`, preserving order and looping until the mailbox reports `full`, the queue is empty, or the
mailbox is closed. The owner never parks on a mailbox. -/
private def flushPendingIO (push : LeanIn.Task.Item → BaseIO Unit)
    (stage? : Option StageConnection) (mailbox : LeanIn.Task.Sync.Channel StreamMessage)
    (pending : IO.Ref (List StreamMessage)) (stageTicket : Nat) : IO Unit := do
  let mut more := true
  while more do
    let pendingList ← pending.get
    match pendingList with
    | [] => more := false
    | message :: rest =>
        stageBump stage? stageTicket stageIndexChannelCrossings
        match ← LeanIn.Task.Sync.Channel.trySend mailbox message push with
        | .sent => pending.set rest
        | .full => more := false
        | .closed =>
            pending.set []
            more := false

/-- Offer one stream message: append it to a bodyful stream's pending queue in order, then re-offer
the queue's head immediately with `trySend` until the mailbox is full or the queue is empty. A
closed mailbox drops the queue with the stream; a bodyless stream has no body message queue, so a
message for it is ignored. The owner never parks on a mailbox. -/
private def deliverMessageIO (push : LeanIn.Task.Item → BaseIO Unit)
    (streamsRef : IO.Ref (Array StreamRuntime)) (stage? : Option StageConnection)
    (streamId : UInt32) (message : StreamMessage) : IO Unit := do
  match ← findRuntime streamsRef streamId with
  | none => pure ()
  | some runtime =>
      match runtime with
      | .bodyful _ mailbox _ pending _ _ stageTicket _ =>
          pending.modify fun pendingList => pendingList ++ [message]
          flushPendingIO push stage? mailbox pending stageTicket
      | .bodyless .. => pure ()

/-- Re-offer every bodyful stream's pending head against its mailbox with `trySend`, preserving
order and looping until the mailbox is full or the queue is empty, and spawn each bodyless stream's
deferred direct worker task once when its reset flag is clear. -/
private def retryPendingIO (connection : ConnectionRuntime) : IO Unit := do
  let streams ← connection.streamsRef.get
  for runtime in streams do
    match runtime with
    | .bodyful _ mailbox _ pending _ _ stageTicket _ =>
        flushPendingIO connection.sharedPush connection.stage? mailbox pending stageTicket
    | .bodyless _ reset _ _ stageTicket work spawned _ =>
        if ← spawned.get then
          pure ()
        else if ← reset.get then
          pure ()
        else do
            spawned.set true
            connection.spawnWorker (LeanIn.Task.EAsync.ofAsync work)
            stageBump connection.stage? stageTicket stageIndexSpawnCrossings

/-- The response credit gate of stream `streamId` under the selected dispatch: its capacity-1
credit channel and owner-lane waiting flag, if the stream is still active. -/
private def findCreditGateIO (connection : ConnectionRuntime) (streamId : UInt32) :
    IO (Option (LeanIn.Task.Sync.Channel Nat × IO.Ref Bool)) := do
  match connection.dispatch with
  | .mailbox =>
      match ← findRuntime connection.streamsRef streamId with
      | some (.bodyful _ _ _ _ credit waiting _ _) => pure (some (credit, waiting))
      | some (.bodyless _ _ credit waiting _ _ _ _) => pure (some (credit, waiting))
      | none => pure none
  | .inline => pure none

/-- Grant pending response credit to every stream whose pump has asked for it and whose
`State.responseCredit` is now positive, using the non-blocking `trySend` so the owner never parks
on a stream's credit channel. A stream whose credit is still zero stays waiting until a response
step or frame drains enough buffered response bytes to release credit. -/
private def flushWaitingCreditsIO (connection : ConnectionRuntime)
    (state : Http.H2.Server.State) : IO Unit := do
  let grant (streamId : UInt32) (credit : LeanIn.Task.Sync.Channel Nat)
      (waiting : IO.Ref Bool) : IO Unit := do
    if ← waiting.get then
      let allowance := Http.H2.Server.State.responseCredit state streamId
      if allowance > 0 then
        match ← LeanIn.Task.Sync.Channel.trySend credit allowance connection.sharedPush with
        | .sent => waiting.set false
        | .full => pure ()
        | .closed => waiting.set false
  match connection.dispatch with
  | .mailbox =>
      let streams ← connection.streamsRef.get
      for runtime in streams do
        match runtime with
        | .bodyful streamId _ _ _ credit waiting _ _ =>
            grant streamId credit waiting
        | .bodyless streamId _ credit waiting _ _ _ _ =>
            grant streamId credit waiting
  | .inline => pure ()

/-- Handle one response pump's credit request: record the stream as waiting and grant whatever
its stream's current `State.responseCredit` allows. -/
private def handleCreditRequestIO (connection : ConnectionRuntime)
    (state : Http.H2.Server.State) (streamId : UInt32) : IO Unit := do
  match ← findCreditGateIO connection streamId with
  | none => pure ()
  | some (_, waiting) =>
      waiting.set true
      flushWaitingCreditsIO connection state

/-- Close one stream's runtime. For a bodyful stream a reset sets its reset flag before closing the
mailbox so its single receiver stops without starting queued work and drains every buffered message
with the stream; for a bodyless stream a reset sets its reset flag and removes the runtime without
spawning its deferred worker task. -/
private def closeStreamIO (streamsRef : IO.Ref (Array StreamRuntime)) (streamId : UInt32)
    (isReset : Bool) : IO Unit := do
  let streams ← streamsRef.get
  match streams.findSome? fun runtime =>
      if runtime.streamId == streamId then some runtime else none with
  | none => pure ()
  | some runtime =>
      match runtime with
      | .bodyful _ mailbox reset pending credit creditWaiting _ _ =>
          if isReset then
            reset.set true
          creditWaiting.set false
          pending.set []
          streamsRef.modify fun streams =>
            streams.filter fun runtime => runtime.streamId != streamId
          LeanIn.Task.Sync.Channel.close mailbox
          LeanIn.Task.Sync.Channel.close credit
      | .bodyless _ reset credit creditWaiting _ _ _ _ =>
          if isReset then
            reset.set true
          creditWaiting.set false
          streamsRef.modify fun streams =>
            streams.filter fun runtime => runtime.streamId != streamId
          LeanIn.Task.Sync.Channel.close credit

/-- Create one request stream under inline dispatch: no per-stream mailbox channel, no spawned
worker computation, and no work item offered through a channel. A bodyless request is ready for
the owner lane to run its handler as soon as its head is delivered; a request with a body is ready
once the request side is complete. -/
private def openInlineStreamIO (connection : ConnectionRuntime)
    (streamId : UInt32) (head : Http.H2.Server.RequestHead) (endStream : Bool) : IO Unit := do
  let cell := connection.inlineStateCell
  let state ← LeanIn.Runtime.OwnerLaneCell.get cell
  if (state.streams[streamId]?).isSome then
    throw (IO.userError
      s!"HttpServerLeanin.serveH2: stream {streamId} already has a dispatcher")
  let local? ← telemetryRegisterIO connection streamId head
  let stage? := connection.stage?
  let ticket ← match stage? with
    | none => pure 0
    | some stage =>
        let decodeNs ← IO.monoNanosNow
        let readNs ← LeanIn.Runtime.OwnerLaneCell.get stage.readNs
        stage.instrument.sampleRequest stage.connectionId streamId.toNat
          stage.acceptNs readNs decodeNs decodeNs
  let runtime : InlineRuntime :=
    { streamId := streamId, head := head, initialEndStream := endStream,
      reset := false, pieces := #[], trailers := none, ready := endStream,
      cursorCell? := none, pump := none, stageTicket := ticket, local? := local? }
  let streams := state.streams.insert streamId runtime
  let readyQueue :=
    if endStream then state.readyQueue.push streamId else state.readyQueue
  LeanIn.Runtime.OwnerLaneCell.set cell { state with streams := streams, readyQueue := readyQueue }
  stageRecord stage? ticket stageIndexStreamOpen

/-- Buffer one request-body piece on the owner lane for an inline stream's owner-lane state and
record its octets for the owner to report as consumed to the pure core. -/
private def deliverInlineBodyIO (connection : ConnectionRuntime) (streamId : UInt32)
    (offset : Nat) (bytes : ByteArray) (endStream : Bool) : IO Unit := do
  let cell := connection.inlineStateCell
  let current ← LeanIn.Runtime.OwnerLaneCell.get cell
  match current.streams[streamId]? with
  | none => pure ()
  | some runtime =>
      let becameReady := !runtime.ready && endStream
      let streams := current.streams.insert streamId
        { runtime with
          pieces := runtime.pieces.push
            { offset := offset, bytes := bytes, endStream := endStream }
          ready := runtime.ready || endStream }
      let consumed :=
        if bytes.size > 0 then current.consumed.push (streamId, bytes.size)
        else current.consumed
      let readyQueue :=
        if becameReady then current.readyQueue.push streamId else current.readyQueue
      LeanIn.Runtime.OwnerLaneCell.set cell
        { current with streams := streams, consumed := consumed, readyQueue := readyQueue }

/-- Buffer a trailing-headers block on the owner lane for an inline stream and mark the request
side complete. -/
private def deliverInlineTrailersIO (connection : ConnectionRuntime) (streamId : UInt32)
    (trailers : Array Http.Header) : IO Unit := do
  let cell := connection.inlineStateCell
  let current ← LeanIn.Runtime.OwnerLaneCell.get cell
  match current.streams[streamId]? with
  | none => pure ()
  | some runtime =>
      let becameReady := !runtime.ready
      let streams := current.streams.insert streamId
        { runtime with trailers := some trailers, ready := true }
      let readyQueue :=
        if becameReady then current.readyQueue.push streamId else current.readyQueue
      LeanIn.Runtime.OwnerLaneCell.set cell
        { current with streams := streams, readyQueue := readyQueue }

/-- Retire one inline stream through the owner-lane inline state. A reset marks the live body
cursor's reset flag before the stream entry is dropped so the cursor observes the reset; every
retirement drops the stream entry and destroys the cursor's owner-thread cell on the owner thread. -/
private def closeInlineStreamIO (connection : ConnectionRuntime) (streamId : UInt32)
    (isReset : Bool) : IO Unit := do
  let cell := connection.inlineStateCell
  let current ← LeanIn.Runtime.OwnerLaneCell.get cell
  match current.streams[streamId]? with
  | none => pure ()
  | some runtime =>
      if isReset then
        match runtime.cursorCell? with
        | some cursorCell => markInlineCursorReset cursorCell
        | none => pure ()
      match runtime.cursorCell? with
      | some cursorCell => LeanIn.Runtime.OwnerLaneCell.destroy cursorCell
      | none => pure ()
      LeanIn.Runtime.OwnerLaneCell.set cell
        { current with
          streams := current.streams.erase streamId,
          cursorCells := current.cursorCells.erase streamId }

/-- One unit of inline work the owner lane takes: a buffered request-body consumption report or a
ready inline stream's handler with its owner-buffered body cursor. -/
private inductive InlineWork where
  | credit (streamId : UInt32) (octets : Nat)
  | ready (streamId : UInt32) (head : Http.H2.Server.RequestHead)
      (cursor : InlineBodyCursor) (local? : Option LeanIn.Task.Local)
  | none

/-- Take one unit of inline work, preferring buffered body-consumption reports in frame order over
a ready stream's handler. The queue heads advance without copying; a ready stream is marked as no
longer ready so a deferred failure is not retried as a fresh stream run; a stream already reset is
retired and skipped. Lookup and settle are owner-local map operations on the unpublished state cell. -/
private partial def takeInlineWorkIO (connection : ConnectionRuntime) : IO InlineWork := do
  let cell := connection.inlineStateCell
  let state ← LeanIn.Runtime.OwnerLaneCell.get cell
  if h : state.consumedHead < state.consumed.size then
    let credit := state.consumed[state.consumedHead]
    let nextState : InlineState :=
      if state.consumedHead + 1 >= state.consumed.size then
        { state with consumed := #[], consumedHead := 0 }
      else
        { state with consumedHead := state.consumedHead + 1 }
    LeanIn.Runtime.OwnerLaneCell.set cell nextState
    pure (.credit credit.1 credit.2)
  else if h2 : state.readyHead < state.readyQueue.size then
    let streamId := state.readyQueue[state.readyHead]
    let nextState : InlineState :=
      if state.readyHead + 1 >= state.readyQueue.size then
        { state with readyQueue := #[], readyHead := 0 }
      else
        { state with readyHead := state.readyHead + 1 }
    match state.streams[streamId]? with
    | none =>
        LeanIn.Runtime.OwnerLaneCell.set cell nextState
        takeInlineWorkIO connection
    | some runtime =>
        if runtime.reset then do
          LeanIn.Runtime.OwnerLaneCell.set cell nextState
          closeInlineStreamIO connection streamId true
          takeInlineWorkIO connection
        else
          match runtime.initialEndStream with
          | Bool.true =>
              let streams := state.streams.insert streamId
                { runtime with ready := false }
              LeanIn.Runtime.OwnerLaneCell.set cell { nextState with streams := streams }
              let cursor :=
                makeInlineBodyCursor .endStream runtime.pieces runtime.trailers
                  runtime.stageTicket connection.ownerTid connection.push connection.handlerLive
              pure (.ready runtime.streamId runtime.head cursor runtime.local?)
          | Bool.false =>
              let cursorCell ← LeanIn.Runtime.OwnerLaneCell.new InlineCursorState.initial
              let streams := state.streams.insert streamId
                { runtime with ready := false, cursorCell? := some cursorCell }
              let cursorCells := nextState.cursorCells.insert streamId cursorCell
              LeanIn.Runtime.OwnerLaneCell.set cell
                { nextState with streams := streams, cursorCells := cursorCells }
              let cursor :=
                makeInlineBodyCursor (.live cursorCell) runtime.pieces runtime.trailers
                  runtime.stageTicket connection.ownerTid connection.push connection.handlerLive
              pure (.ready runtime.streamId runtime.head cursor runtime.local?)
  else
    pure .none

/-- The result of gathering one contiguous `.writeFrame` run: encoded chunks, the remaining
actions, and the per-stream response DATA payload octets the encoded chunks carry; or the chunks
encoded before the first frame the codec refused, that refusal, and the DATA octets those chunks
carry. -/
private inductive WriteBatch where
  | ok (chunks : Array ByteArray) (rest : List Http.H2.Server.Action)
      (data : Array (UInt32 × Nat))
  | malformed (chunks : Array ByteArray) (error : Http.H2.Server.ServerError)
      (data : Array (UInt32 × Nat))

private instance : Inhabited WriteBatch := ⟨.ok #[] [] #[]⟩

/-- A typed view of one encoded write batch for callers that suspend between encoding and writing. -/
private structure WriteBatchView where
  chunks : Array ByteArray
  rest : List Http.H2.Server.Action
  data : Array (UInt32 × Nat)
  error? : Option Http.H2.Server.ServerError

private def writeBatchView : WriteBatch → WriteBatchView
  | .ok chunks rest data =>
      { chunks := chunks, rest := rest, data := data, error? := none }
  | .malformed chunks error data =>
      { chunks := chunks, rest := [], data := data, error? := some error }

/-- Encode the contiguous `.writeFrame` actions at the head of `actions` into one write batch,
stopping at the first non-write action or the first frame the codec refuses, and collecting the
response DATA payload size for each successfully encoded stream DATA frame. -/
private partial def encodeWriteBatch (state : Http.H2.Server.State)
    (actions : List Http.H2.Server.Action) (chunks : Array ByteArray := #[])
    (data : Array (UInt32 × Nat) := #[]) : WriteBatch :=
  match actions with
  | [] => .ok chunks [] data
  | action :: rest =>
      match action with
      | .writeFrame frame =>
          let maxFrame := Http.H2.Server.State.maxSendFrameSize state
          match Http.H2.Codec.encode frame maxFrame with
          | .error error =>
              .malformed chunks (.invalidEvent
                s!"the server core emitted a frame the codec refused: {reprStr error}") data
          | .ok bytes =>
              let data :=
                match frame.frameType with
                | .data =>
                    if frame.streamId == 0 then data
                    else data.push (frame.streamId, frame.payload.size)
                | _ => data
              encodeWriteBatch state rest (chunks.push bytes) data
      | _ => .ok chunks actions data

/-- Submit one coalesced write batch from the compiled connection machine: an empty batch is an
explicit `.ok ()`, one chunk awaits `PinnedConn.sendAsync`, and several chunks go out as one
`PinnedConn.sendAllAsync` submission in program order. The machine awaits the operation through
the connection route's owner-lane machine-await and maps a `LeanIn.Net.Error` to its readable
carrier detail, so the write completes before the protocol machine advances. -/
private async def writeChunksMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (chunks : Array ByteArray) :
    Except IO.Error Unit := do
  match chunks.size with
  | 0 => return (.ok ())
  | 1 =>
      let outcome : Except LeanIn.Net.Error Unit :=
        await (LeanIn.Async.awaitOp connection.push
          (LeanIn.Runtime.PinnedConn.sendAsync pc chunks[0]!))
      match outcome with
      | .ok () => return (.ok ())
      | .error error => return (.error (.userError (netMessage error)))
  | _ =>
      let outcome : Except LeanIn.Net.Error Unit :=
        await (LeanIn.Async.awaitOp connection.push
          (LeanIn.Runtime.PinnedConn.sendAllAsync pc chunks))
      match outcome with
      | .ok () => return (.ok ())
      | .error error => return (.error (.userError (netMessage error)))

/-- Deliver one stream head through the selected dispatch policy. -/
private def dispatchHeadIO (connection : ConnectionRuntime) (streamId : UInt32)
    (head : Http.H2.Server.RequestHead) (endStream : Bool) : IO Unit := do
  match connection.dispatch with
  | .mailbox => openStreamIO connection streamId head endStream
  | .inline => openInlineStreamIO connection streamId head endStream

/-- Deliver one request-body piece through the selected dispatch policy. -/
private def dispatchBodyIO (connection : ConnectionRuntime) (streamId : UInt32)
    (offset : Nat) (bytes : ByteArray) (endStream : Bool) : IO Unit := do
  match connection.dispatch with
  | .mailbox =>
      deliverMessageIO connection.sharedPush connection.streamsRef connection.stage?
        streamId (.body offset bytes endStream)
  | .inline => deliverInlineBodyIO connection streamId offset bytes endStream

/-- Deliver one trailers block through the selected dispatch policy. -/
private def dispatchTrailersIO (connection : ConnectionRuntime) (streamId : UInt32)
    (trailers : Array Http.Header) : IO Unit := do
  match connection.dispatch with
  | .mailbox =>
      deliverMessageIO connection.sharedPush connection.streamsRef connection.stage?
        streamId (.trailers trailers)
  | .inline => deliverInlineTrailersIO connection streamId trailers

/-- Retire one stream through the selected dispatch policy. -/
private def publishStreamIO (connection : ConnectionRuntime) (streamId : UInt32)
    (isReset : Bool) : IO Unit := do
  match connection.dispatch with
  | .mailbox => closeStreamIO connection.streamsRef streamId isReset
  | .inline => closeInlineStreamIO connection streamId isReset
  closeSinkStreamIO connection streamId isReset

/-- Apply one core action list's effects and writes: contiguous `.writeFrame` actions coalesce into
one write batch submitted with `PinnedConn.sendAsync` (one chunk) or `PinnedConn.sendAllAsync`
(several chunks), and the delivery actions run in step on the owner lane. Returns the failure that
ends the connection, or `none` when the whole list completed. -/
private async def performActionsMachine (u : Unit)
    (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (actions : List Http.H2.Server.Action) :
    Option Http.H2.Server.ServerError := do
  let _unused := u
  match actions with
  | [] => return none
  | action :: _ =>
      match action with
      | .writeFrame _ =>
          let view : WriteBatchView := writeBatchView (encodeWriteBatch state actions)
          match view.error?.isSome with
          | Bool.true =>
              if view.chunks.isEmpty then return view.error?
              else
                let sent : Except IO.Error Unit :=
                  await (writeChunksMachine.run pc connection view.chunks)
                match sent with
                | .error writeError =>
                    return (some (.transport (.writeFailed (toString writeError))))
                | .ok () =>
                    let _recorded : Unit :=
                      await (LeanIn.Async.Machine.awaitOp ()
                        (telemetryAddResponseDataIO connection view.data))
                    return view.error?
          | Bool.false =>
              let sent : Except IO.Error Unit :=
                await (writeChunksMachine.run pc connection view.chunks)
              match sent with
              | .ok () =>
                  let _recorded : Unit :=
                    await (LeanIn.Async.Machine.awaitOp ()
                      (telemetryAddResponseDataIO connection view.data))
                  let actions : List Http.H2.Server.Action := view.rest
                  recurse
              | .error writeError =>
                  return (some (.transport (.writeFailed (toString writeError))))
      | .deliverHead streamId0 head endStream =>
          let streamId : UInt32 := streamId0
          try
            let _dispatched : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (dispatchHeadIO connection streamId head endStream))
            let actions : List Http.H2.Server.Action := actions.tail
            recurse
          catch error =>
            return (some (.invalidEvent
              s!"could not dispatch stream {streamId}: {toString error}"))
      | .deliverBody streamId0 offset bytes endStream =>
          let streamId : UInt32 := streamId0
          let bodyOctets : Nat := bytes.size
          try
            let _delivered : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (dispatchBodyIO connection streamId offset bytes endStream))
            let _counted : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (telemetryAddRequestBytesIO connection streamId bodyOctets))
            let actions : List Http.H2.Server.Action := actions.tail
            recurse
          catch error =>
            return (some (.invalidEvent
              s!"could not deliver body octets for stream {streamId}: {toString error}"))
      | .deliverTrailers streamId0 trailers =>
          let streamId : UInt32 := streamId0
          try
            let _delivered : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (dispatchTrailersIO connection streamId trailers))
            let actions : List Http.H2.Server.Action := actions.tail
            recurse
          catch error =>
            return (some (.invalidEvent
              s!"could not deliver trailers for stream {streamId}: {toString error}"))
      | .publish streamId0 outcome =>
          let streamId : UInt32 := streamId0
          let publishOutcome : Except Http.H2.Server.ServerError Unit := outcome
          let isReset :=
            match publishOutcome with
            | .error _ => true
            | .ok () => false
          try
            let _published : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (publishStreamIO connection streamId isReset))
            let _finalized : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (finalizeTelemetryPublishIO connection streamId publishOutcome))
            let actions : List Http.H2.Server.Action := actions.tail
            recurse
          catch error =>
            return (some (.invalidEvent
              s!"could not retire stream {streamId}: {toString error}"))

/-- Map one byte-seam write failure on the inline TLS path to the `IO.Error` the protocol loop's
write-failure reporting carries. -/
private def connectionWriteError (failure : ConnectionFailure) : IO.Error :=
  match failure with
  | .transport error => .userError (netMessage error)
  | .tls failure => .userError s!"server TLS write failed: {reprStr failure}"

/-- Submit one coalesced write batch from a Pinned owner-lane step through the connection's byte
seam: an empty batch is an explicit `.ok ()`, one chunk goes out with one send, and several chunks
go out as one batched send in program order. The raw inline mode preserves the existing
`PinnedConn.send`/`PinnedConn.sendAll` owner-lane verbs, eager prefixes, fallbacks and exact error
outcomes; the TLS mode writes plaintext into the per-connection session and drains ciphertext on
the same owner lane. -/
private def writeChunksPinned (io : ConnectionIo)
    (chunks : Array ByteArray) : LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  match chunks.size with
  | 0 => pure (.ok ())
  | 1 =>
      match ← ConnectionIo.send io chunks[0]! with
      | .sent => pure (.ok ())
      | .failed failure => pure (.error (connectionWriteError failure))
      | .failedRaw error => pure (.error error)
  | _ =>
      match ← ConnectionIo.sendAll io chunks with
      | .sent => pure (.ok ())
      | .failed failure => pure (.error (connectionWriteError failure))
      | .failedRaw error => pure (.error error)

/-- Apply one core action list's effects and writes from a Pinned owner-lane step: contiguous
`.writeFrame` actions coalesce into one write batch submitted through `writeChunksPinned`, and
the delivery actions run in step through `PinnedConn.liftIO`. Returns the failure that ends the
connection, or `none` when the whole list completed. -/
private partial def performActionsPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (actions : List Http.H2.Server.Action) :
    LeanIn.Runtime.Pinned (Option Http.H2.Server.ServerError) := do
  match actions with
  | [] => pure none
  | action :: rest =>
      match action with
      | .writeFrame _ =>
          match encodeWriteBatch state actions with
          | .ok chunks rest data =>
              let sent ← writeChunksPinned connection.io chunks
              match sent with
              | .ok () =>
                  let _ ← LeanIn.Runtime.PinnedConn.liftIO
                    (telemetryAddResponseDataIO connection data)
                  performActionsPinned pc connection state rest
              | .error error =>
                  pure (some (.transport (.writeFailed (toString error))))
          | .malformed chunks error data =>
              match chunks.isEmpty with
              | Bool.true => pure (some error)
              | Bool.false =>
                  let sent ← writeChunksPinned connection.io chunks
                  match sent with
                  | .error error =>
                      pure (some (.transport (.writeFailed (toString error))))
                  | .ok () =>
                      let _ ← LeanIn.Runtime.PinnedConn.liftIO
                        (telemetryAddResponseDataIO connection data)
                      pure (some error)
      | .deliverHead streamId head endStream =>
          let dispatched : Except IO.Error Unit ←
            try
              let _ ← LeanIn.Runtime.PinnedConn.liftIO
                (dispatchHeadIO connection streamId head endStream)
              pure (.ok ())
            catch error => pure (.error error)
          match dispatched with
          | .ok () => performActionsPinned pc connection state rest
          | .error error => pure (some (.invalidEvent
              s!"could not dispatch stream {streamId}: {toString error}"))
      | .deliverBody streamId offset bytes endStream =>
          let delivered : Except IO.Error Unit ←
            try
              let _ ← LeanIn.Runtime.PinnedConn.liftIO
                (dispatchBodyIO connection streamId offset bytes endStream)
              let _ ← LeanIn.Runtime.PinnedConn.liftIO
                (telemetryAddRequestBytesIO connection streamId bytes.size)
              pure (.ok ())
            catch error => pure (.error error)
          match delivered with
          | .ok () => performActionsPinned pc connection state rest
          | .error error => pure (some (.invalidEvent
              s!"could not deliver body octets for stream {streamId}: {toString error}"))
      | .deliverTrailers streamId trailers =>
          let delivered : Except IO.Error Unit ←
            try
              let _ ← LeanIn.Runtime.PinnedConn.liftIO
                (dispatchTrailersIO connection streamId trailers)
              pure (.ok ())
            catch error => pure (.error error)
          match delivered with
          | .ok () => performActionsPinned pc connection state rest
          | .error error => pure (some (.invalidEvent
              s!"could not deliver trailers for stream {streamId}: {toString error}"))
      | .publish streamId outcome =>
          let isReset :=
            match outcome with
            | .error _ => true
            | .ok () => false
          let published : Except IO.Error Unit ←
            try
              let _ ← LeanIn.Runtime.PinnedConn.liftIO
                (publishStreamIO connection streamId isReset)
              let _ ← LeanIn.Runtime.PinnedConn.liftIO
                (finalizeTelemetryPublishIO connection streamId outcome)
              pure (.ok ())
            catch error => pure (.error error)
          match published with
          | .ok () => performActionsPinned pc connection state rest
          | .error error => pure (some (.invalidEvent
              s!"could not retire stream {streamId}: {toString error}"))

/-- What handling one stream-local failure did: the stream was reset and retired (with its next
core state), the reset must wait for an open header block to finish, or the attempt failed at the
connection level. -/
private inductive StreamFailureOutcome where
  | handled (state : Http.H2.Server.State)
  | deferred
  | failed (error : Http.H2.Server.ServerError)

/-- End one stream on a pre-response-byte handler, body or response-policy failure: write
RST_STREAM carrying `INTERNAL_ERROR` for that stream, write no response byte, retire the stream
through the pure core's received-reset transition (returning its withheld connection credit and
closing its mailbox with the reset flag set), and report `H2Failure.stream streamId detail` to the
caller's `onFailure` callback. The connection keeps serving its other streams. A reset raised
while a fragmented header block is open is deferred until that block completes, because RFC 9113
§6.2 forbids interleaving another frame between HEADERS and CONTINUATION. -/
private async def handleStreamFailureMachine (u : Unit)
    (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (streamId : UInt32) (detail : String) : StreamFailureOutcome := do
  let _unused := u
  if !Http.H2.Server.State.streamActive state streamId then
    let _reported : Unit :=
      await (LeanIn.Async.Machine.awaitOp ()
        (connection.onFailure (.stream streamId detail)))
    return (.handled state)
  else
    let rst : Http.H2.Codec.Frame := streamResetFrame streamId internalErrorCode
    match Http.H2.Server.step state (.frame rst) with
    | .error (.protocol (.unexpectedFrame .rstStream _)) => return .deferred
    | .error error => return (.failed error)
    | .ok stepped =>
        let nextState : Http.H2.Server.State := stepped.1
        let actions : Array Http.H2.Server.Action := stepped.2
        let _marked : Unit :=
          await (LeanIn.Async.Machine.awaitOp ()
            (telemetryMarkHandlerFailureIO connection streamId))
        let failure? : Option Http.H2.Server.ServerError :=
          await (performActionsMachine.run () pc connection nextState
            (.writeFrame rst :: actions.toList))
        match failure? with
        | some error => return (.failed error)
        | .none =>
            let _reported : Unit :=
              await (LeanIn.Async.Machine.awaitOp ()
                (connection.onFailure (.stream streamId detail)))
            return (.handled nextState)

/-- What retrying the deferred stream failures produced: the core state and still-queued
deferred entries, or the connection-level failure with the entries queued at that point. -/
private inductive FlushOutcome where
  | ok (state : Http.H2.Server.State) (deferred : Array (UInt32 × String))
  | failed (error : Http.H2.Server.ServerError) (deferred : Array (UInt32 × String))

/-- Retry every deferred stream failure in order. A failure still blocked by an open header block
stays queued; a handled one advances the core state and reports its stream-scoped callback. -/
private async def flushDeferredFailuresMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (deferred : Array (UInt32 × String)) : FlushOutcome := do
  let _unused := pc
  match deferred[0]? with
  | .none => return (.ok state deferred)
  | some entry =>
      let streamId : UInt32 := entry.1
      let detail : String := entry.2
      let rest : Array (UInt32 × String) := deferred.extract 1 deferred.size
      let outcome : StreamFailureOutcome :=
        await (handleStreamFailureMachine.run () pc connection state streamId detail)
      match outcome with
      | .deferred => return (.ok state deferred)
      | .failed error => return (.failed error deferred)
      | .handled nextState =>
          let state := nextState
          let deferred := rest
          recurse

/-- What stepping one response or credit event through the pure core did. -/
private inductive InlineProgress where
  | done (state : Http.H2.Server.State)
  | failed (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError)

/-- What delivering one inline handler's response did: the route wrote the whole response, the
handler's response head failed the route's response policy before any response byte (stream-local),
or a response body source failed after the head started (connection-level). -/
private inductive InlineResponseOutcome where
  | done (state : Http.H2.Server.State)
  | streamFailure (detail : String)
  | connectionFailure (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError)

/-- What one blocking-pool drain of an eligible inline response body source produced: the
collected non-empty pieces up to the declared length or an early end, an overrun with the open
reader and the oversized piece for streaming fallback, or a failure detail with the non-empty
pieces already collected. Zero-sized pieces are never stored, keeping the accumulated metadata
bounded by the declared octet count. -/
private inductive InlinePrefetch where
  | complete (pieces : Array ByteArray)
  | overrun (pieces : Array ByteArray) (reader : Http.BodyReader) (held : ByteArray)
  | failed (detail : String) (pieces : Array ByteArray)

/-- Pull pieces from an open response body reader until exactly `remaining` more octets have been
collected, without a terminal pull once the declared length is reached. A piece that exceeds the
declared length is returned unbuffered with the open reader; an end before the length is success
with the non-empty pieces collected; a source exception or `.error` returns its detail with the
non-empty pieces collected before the failure. Zero-sized pieces are dropped from the collected
list (they produce no wire action), so a source yielding many empty pieces cannot grow the
accumulator. -/
private partial def drainInlineResponseExact (reader : Http.BodyReader) (remaining : Nat)
    (collected : Array ByteArray) : IO InlinePrefetch := do
  let pulled : Except IO.Error Http.BodyRead ←
    try pure (.ok (← reader.next)) catch error => pure (.error error)
  match pulled with
  | .error error => pure (.failed (toString error) collected)
  | .ok (.error detail) => pure (.failed detail collected)
  | .ok .end => pure (.complete collected)
  | .ok (.piece piece) =>
      if piece.size == 0 then
        drainInlineResponseExact reader remaining collected
      else if piece.size <= remaining then
        let collected := collected.push piece
        let remaining := remaining - piece.size
        if remaining == 0 then pure (.complete collected)
        else drainInlineResponseExact reader remaining collected
      else pure (.overrun collected reader piece)

/-- Drain an open response body reader declared zero octets long to its end, never storing its
zero-sized pieces, and returning the first non-empty piece unbuffered as an overrun. A source that
ends after only zero-sized pieces completes with an empty collected list. -/
private partial def drainInlineResponseZero (reader : Http.BodyReader) :
    IO InlinePrefetch := do
  let pulled : Except IO.Error Http.BodyRead ←
    try pure (.ok (← reader.next)) catch error => pure (.error error)
  match pulled with
  | .error error => pure (.failed (toString error) #[])
  | .ok (.error detail) => pure (.failed detail #[])
  | .ok .end => pure (.complete #[])
  | .ok (.piece piece) =>
      if piece.size == 0 then drainInlineResponseZero reader
      else pure (.overrun #[] reader piece)

/-- Open one eligible inline response body source and pull it in the single blocking-pool action:
a positive declared length stops at exactly that octet count without a terminal pull, a zero
length drains to its end, and an overrun returns the open reader and the oversized piece for the
streaming pump. -/
private def prefetchInlineResponseSource (source : Http.BodySource) (length : Nat) :
    IO InlinePrefetch := do
  let opened : Except IO.Error Http.BodyReader ←
    try pure (.ok (← source.openReader)) catch error => pure (.error error)
  match opened with
  | .error error => pure (.failed (toString error) #[])
  | .ok reader =>
      if length == 0 then drainInlineResponseZero reader
      else drainInlineResponseExact reader length #[]

/-- The declared body length an inline response body source not taking the attested path is
eligible to prefetch, or `none` when the response keeps the streaming delivery machine: an
unknown length, a length above `h2InlineResponseBufferLimit`, or a `Trailer` header field (matched
ASCII-case-insensitively). The caller also requires the route's `inlineResponsePrefetch` option
to be `true` before taking this prefetch path; an attested eager source takes the owner-lane
attested path independently of the option. -/
private def inlineFastResponseLength? (response : Http.Server.Response)
    (source : Http.BodySource) : Option Nat :=
  match source.length with
  | some length =>
      let hasTrailer : Bool :=
        response.headers.any fun header => header.nameEq "trailer"
      if length <= h2InlineResponseBufferLimit && !hasTrailer then
        some length
      else
        none
  | none => none

/-- The outcome of stepping a batch of inline response events through the pure core without
performing actions: the last accepted state, the ordered actions accepted so far, and the first
step refusal when one event was refused. -/
private structure InlineEventBatch where
  state : Http.H2.Server.State
  actions : List Http.H2.Server.Action
  error? : Option Http.H2.Server.ServerError

/-- Step each event through the pure server core in order, accumulating its actions without
performing them until the list ends or an event is refused. Actions collect in reverse order with
one list cons per action and are reversed once on return, preserving their original order. A
refusal keeps the last accepted state and every action accepted before the refused event. -/
private def stepInlineEventBatch (state : Http.H2.Server.State)
    (events : List Http.H2.Server.Event)
    (revActions : List Http.H2.Server.Action := []) : InlineEventBatch :=
  match events with
  | [] => { state := state, actions := revActions.reverse, error? := none }
  | event :: rest =>
      match Http.H2.Server.step state event with
      | .error error =>
          { state := state, actions := revActions.reverse, error? := some error }
      | .ok stepped =>
          let revActions :=
            stepped.2.foldl (fun acc action => action :: acc) revActions
          stepInlineEventBatch stepped.1 rest revActions

/-- Step a list of inline response events through the pure core on the owner lane, then perform
every action the accepted steps produced once in order so contiguous frame writes coalesce into
one write batch. A core step refusal still performs the earlier accepted actions before returning
the refusal; a write failure of the batch wins over a later step refusal. -/
private async def performInlineEventBatchMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (events : List Http.H2.Server.Event) :
    Http.H2.Server.State × Option Http.H2.Server.ServerError := do
  let _unused := pc
  let batch := stepInlineEventBatch state events
  let nextState : Http.H2.Server.State := batch.state
  let actions : List Http.H2.Server.Action := batch.actions
  let stepError? : Option Http.H2.Server.ServerError := batch.error?
  let failure? : Option Http.H2.Server.ServerError :=
    await (performActionsMachine.run () pc connection nextState actions)
  match failure? with
  | some error => return (nextState, some error)
  | .none =>
      match stepError? with
      | some error => return (nextState, some error)
      | .none => return (nextState, none)

/-- The response-chunk events for a complete inline fast-path body: every collected non-empty
piece in order as a non-final chunk, followed by one empty final chunk. An empty collected list
frames as just that one empty final chunk. -/
private def inlineCompleteChunkEvents (streamId : UInt32) (pieces : Array ByteArray) :
    List Http.H2.Server.Event :=
  (pieces.toList.filter (fun piece => !piece.isEmpty)).map
      (fun piece => .responseChunk streamId piece false)
    ++ [.responseChunk streamId ByteArray.empty true]

/-- The response-chunk events for collected inline pieces that are all non-final, used for a
prefetch failure or an overrun fallback after the head has started. -/
private def inlineNonFinalChunkEvents (streamId : UInt32) (pieces : Array ByteArray) :
    List Http.H2.Server.Event :=
  (pieces.toList.filter (fun piece => !piece.isEmpty)).map
    fun piece => .responseChunk streamId piece false

/-- Step one inline response or consumption event through the pure server core and perform its
actions on the owner lane. -/
private async def stepInlineServerEventMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (event : Http.H2.Server.Event) :
    Http.H2.Server.State × Option Http.H2.Server.ServerError := do
  let _unused := pc
  match Http.H2.Server.step state event with
  | .error error => return (state, some error)
  | .ok stepped =>
      let nextState : Http.H2.Server.State := stepped.1
      let actions : Array Http.H2.Server.Action := stepped.2
      let failure? : Option Http.H2.Server.ServerError :=
        await (performActionsMachine.run () pc connection nextState actions.toList)
      match failure? with
      | some error => return (nextState, some error)
      | .none => return (nextState, none)

/-- What advancing one or all pending sink operations produced. -/
private inductive H2SinkProgress where
  | done (state : Http.H2.Server.State)
  | failed (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError)

/-- Lift one sink-runtime IO action into the error-value task layer. -/
private def h2SinkIO {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Advance one stream's pending `ready` or `write` operation against the current response
credit. A write loops over chunks while credit remains, emitting each non-final DATA chunk
immediately through the owner-lane step and performing its actions, and leaves the remaining
bytes pending when credit reaches zero. -/
private partial def progressSinkPendingAsync (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (runtime : H2SinkStreamRuntime)
    (state : Http.H2.Server.State) : LeanIn.Task.EAsync IO.Error H2SinkProgress := do
  let closed ← h2SinkIO runtime.closed.get
  let pending? ← h2SinkIO runtime.pending.get
  match pending? with
  | none => pure (.done state)
  | some (.waitClosed _) => pure (.done state)
  | some pending =>
      if closed then do
        h2SinkIO (runtime.pending.set none)
        h2SinkIO (finishSinkOpIO runtime pending.completion .closed)
        pure (.done state)
      else
        match pending with
        | .ready completion =>
            let credit := Http.H2.Server.State.responseCredit state runtime.streamId
            if credit == 0 then
              pure (.done state)
            else do
              h2SinkIO (runtime.pending.set none)
              h2SinkIO (finishSinkOpIO runtime completion .ok)
              pure (.done state)
        | .write completion remaining =>
            if remaining.isEmpty then do
              h2SinkIO (runtime.pending.set none)
              h2SinkIO (finishSinkOpIO runtime completion .ok)
              pure (.done state)
            else
              let credit := Http.H2.Server.State.responseCredit state runtime.streamId
              if credit == 0 then
                pure (.done state)
              else
                let chunkSize := min remaining.size credit
                let chunk := remaining.extract 0 chunkSize
                let rest := remaining.extract chunkSize remaining.size
                let stepped ← stepInlineServerEventMachine pc connection state
                  (.responseChunk runtime.streamId chunk false)
                let nextState := stepped.1
                match stepped.2 with
                | some error => do
                    h2SinkIO (runtime.pending.set none)
                    h2SinkIO (finishSinkOpIO runtime completion .closed)
                    pure (.failed nextState error)
                | none =>
                    if rest.isEmpty then do
                      h2SinkIO (runtime.pending.set none)
                      h2SinkIO (finishSinkOpIO runtime completion .ok)
                      pure (.done nextState)
                    else do
                      h2SinkIO (runtime.pending.set (some (.write completion rest)))
                      progressSinkPendingAsync pc connection runtime nextState
        | .waitClosed _ => pure (.done state)

/-- Process the stream's submitted sink operation from its capacity-1 job queue: immediate
`status`/`end` operations, or an unresolved `ready`/`write`/`waitClosed` operation held in the
runtime and advanced against credit. -/
private def processSinkReadyAsync (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (runtime : H2SinkStreamRuntime)
    (state : Http.H2.Server.State) : LeanIn.Task.EAsync IO.Error H2SinkProgress := do
  let pending? ← h2SinkIO runtime.pending.get
  match pending? with
  | some _ => pure (.done state)
  | none =>
      let batch ← h2SinkIO (LeanIn.Runtime.StreamJob.takeBatch runtime.job 1)
      match batch with
      | .empty => pure (.done state)
      | .closed =>
          let closed ← h2SinkIO runtime.closed.get
          if !closed then h2SinkIO (runtime.closed.set true) else pure ()
          pure (.done state)
      | .batch items =>
          match items with
          | [] => pure (.done state)
          | op :: _ =>
              let closed ← h2SinkIO runtime.closed.get
              match op with
              | .status completion => do
                  h2SinkIO (finishSinkOpIO runtime completion
                    (if closed then .closed else .ok))
                  pure (.done state)
              | .ready completion =>
                  if closed then do
                    h2SinkIO (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else do
                    h2SinkIO (runtime.pending.set (some (.ready completion)))
                    progressSinkPendingAsync pc connection runtime state
              | .write completion bytes =>
                  if closed then do
                    h2SinkIO (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else if bytes.isEmpty then do
                    h2SinkIO (finishSinkOpIO runtime completion .ok)
                    pure (.done state)
                  else do
                    h2SinkIO (runtime.pending.set (some (.write completion bytes)))
                    progressSinkPendingAsync pc connection runtime state
              | .end completion =>
                  if closed then do
                    h2SinkIO (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else do
                    let endEvent : Http.H2.Server.Event :=
                      if runtime.trailers.isEmpty then
                        .responseChunk runtime.streamId ByteArray.empty true
                      else
                        .responseTrailers runtime.streamId runtime.trailers
                    let stepped ← stepInlineServerEventMachine pc connection state endEvent
                    match stepped.2 with
                    | some error => do
                        h2SinkIO (finishSinkOpIO runtime completion .closed)
                        pure (.failed stepped.1 error)
                    | none => do
                        h2SinkIO (runtime.closed.set true)
                        h2SinkIO (finishSinkOpIO runtime completion .ok)
                        let _ ← h2SinkIO (LeanIn.Runtime.StreamJob.cancel runtime.job)
                        pure (.done stepped.1)
              | .waitClosed completion =>
                  if closed then do
                    h2SinkIO (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else do
                    h2SinkIO (runtime.pending.set (some (.waitClosed completion)))
                    pure (.done state)

/-- Advance every sink runtime with a pending `ready` or `write` operation in array order. -/
private partial def progressAllSinkFrom (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (runtimes : Array H2SinkStreamRuntime)
    (index : Nat) (state : Http.H2.Server.State) :
    LeanIn.Task.EAsync IO.Error H2SinkProgress := do
  if h : index < runtimes.size then
    let runtime := runtimes[index]
    let pending? ← h2SinkIO runtime.pending.get
    match pending? with
    | none => progressAllSinkFrom pc connection runtimes (index + 1) state
    | some (.waitClosed _) => progressAllSinkFrom pc connection runtimes (index + 1) state
    | some _ =>
        let progressed ← progressSinkPendingAsync pc connection runtime state
        match progressed with
        | .failed failedState error => pure (.failed failedState error)
        | .done nextState => progressAllSinkFrom pc connection runtimes (index + 1) nextState
  else
    pure (.done state)

private def progressAllSinkAsync (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State) :
    LeanIn.Task.EAsync IO.Error H2SinkProgress := do
  let runtimes ← h2SinkIO connection.sinkStreamsRef.get
  progressAllSinkFrom pc connection runtimes 0 state


/-- Create the connection's bounded targeted event handoff ring (`LaneHandoff.Mpsc`) on first
off-owner need and spawn its owner-lane reader child. A connection whose inline handlers and
responses complete on the owner lane never creates a ring or reader child. The ring carries
owner-lane reader bytes/eof, owner-lane response-pump completion wakes and concurrent off-owner
inline sink `sinkReady`/`responseFailed` notifications with multi-waiter full-queue backpressure;
because `StreamJob` is single-producer/single-owner with one parked producer and no equivalent
multi-producer full-queue handoff, this ring is not replaced with `StreamJob` under v0.34.1. -/
private def ensureInlineEventsPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) :
    LeanIn.Runtime.Pinned LeanIn.Runtime.LaneHandoff.Mpsc := do
  let cell := connection.inlineStateCell
  let state ← LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.OwnerLaneCell.get cell)
  match state.eventsRing with
  | some ring => pure ring
  | none =>
      let ring ← LeanIn.Runtime.PinnedConn.liftIO
        (LeanIn.Runtime.LaneHandoff.Mpsc.new eventChannelCapacity 1)
      let target := LeanIn.Runtime.LaneHandoff.WakeTarget.owner
        ((LeanIn.Runtime.PinnedConn.route pc).admissionPush)
        (fun _ => pure ())
      LeanIn.Runtime.PinnedConn.liftIO
        (LeanIn.Runtime.LaneHandoff.Mpsc.attachOwner ring target)
      LeanIn.Runtime.PinnedConn.liftIO do
        let current ← LeanIn.Runtime.OwnerLaneCell.get cell
        LeanIn.Runtime.OwnerLaneCell.set cell { current with eventsRing := some ring }
      let _ ← LeanIn.Runtime.Pinned.spawn (inlineReaderLoopPinned pc connection ring)
      pure ring

/-- Save or clear one inline stream's owner-lane response pump state. -/
private def saveInlinePumpIO (connection : ConnectionRuntime) (streamId : UInt32)
    (pump? : Option InlinePumpState) : IO Unit := do
  let cell := connection.inlineStateCell
  let state ← LeanIn.Runtime.OwnerLaneCell.get cell
  match state.streams[streamId]? with
  | none => pure ()
  | some runtime =>
      let updated : InlineRuntime := { runtime with pump := pump? }
      LeanIn.Runtime.OwnerLaneCell.set cell
        { state with streams := state.streams.insert streamId updated }

private def updateInlinePumpIO (connection : ConnectionRuntime) (streamId : UInt32)
    (f : InlinePumpState → InlinePumpState) : IO Unit := do
  let cell := connection.inlineStateCell
  let state ← LeanIn.Runtime.OwnerLaneCell.get cell
  match state.streams[streamId]? with
  | none => pure ()
  | some runtime =>
      match runtime.pump with
      | none => pure ()
      | some pump =>
          let updatedPump : InlinePumpState := f pump
          let updatedRuntime : InlineRuntime :=
            { runtime with pump := some updatedPump }
          LeanIn.Runtime.OwnerLaneCell.set cell
            { state with streams := state.streams.insert streamId updatedRuntime }

/-- Schedule one inline response pump's blocking-pool job whose completion returns to the
connection owner lane, updates the pump state and offers one targeted owner wake into the
connection's bounded event handoff. -/
private def scheduleInlinePumpJobPinned {α : Type} (connection : ConnectionRuntime)
    (streamId : UInt32) (ticket : Nat) (ring : LeanIn.Runtime.LaneHandoff.Mpsc)
    (job : IO α) (store : Except IO.Error α → IO Unit) :
    LeanIn.Runtime.Pinned Unit := do
  let stage? := connection.stage?
  if ticket != 0 then
    LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexOutcomeAwaits)
  let cont (result : Except IO.Error α) (ctx : LeanIn.Task.Ctx) : IO Unit := do
    if (← LeanIn.Runtime.AtomicUInt64.loadAcquire connection.handlerLive) == 0 then
      pure ()
    else
      let tid ← IO.getTID
      if tid != connection.ownerTid then
        pure ()
      else do
        try store result catch _ => pure ()
        if ticket != 0 then do
          stageBump stage? ticket stageIndexRing
          stageBump stage? ticket stageIndexTargetedWakes
        let wakeEvent : ServerEvent := .inlinePumpWake streamId
        let wake : LeanIn.Task.Async Unit := do
          let _ ← LeanIn.Runtime.LaneHandoff.Mpsc.offer ring wakeEvent
          pure ()
        wake.step (fun _ _ => pure ()) ctx
  try
    LeanIn.Runtime.PinnedConn.liftIO
      (LeanIn.Runtime.spawnBlockingDirect connection.pool connection.blockingCtx job cont)
  catch error =>
    LeanIn.Runtime.PinnedConn.liftIO (cont (.error error) connection.blockingCtx)

/-- Step one inline response or consumption event through the pure server core and perform its
actions on the owner lane. -/
private def stepInlineServerEventPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (event : Http.H2.Server.Event) :
    LeanIn.Runtime.Pinned (Http.H2.Server.State × Option Http.H2.Server.ServerError) := do
  match Http.H2.Server.step state event with
  | .error error => pure (state, some error)
  | .ok stepped =>
      let nextState : Http.H2.Server.State := stepped.1
      let actions : Array Http.H2.Server.Action := stepped.2
      let failure? ← performActionsPinned pc connection nextState actions.toList
      match failure? with
      | some error => pure (nextState, some error)
      | .none => pure (nextState, none)

/-- Advance one inline stream's owner-lane response pump until it starts one blocking-pool job,
waits for response credit, finishes its response, or fails. -/
private partial def advanceInlinePumpPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (streamId : UInt32) :
    LeanIn.Runtime.Pinned (Except Http.H2.Server.ServerError Http.H2.Server.State) := do
  let cell := connection.inlineStateCell
  let current ← LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.OwnerLaneCell.get cell)
  match current.streams[streamId]? with
  | none => pure (.ok state)
  | some runtime =>
      match runtime.pump with
      | none => pure (.ok state)
      | some pump =>
          match pump.openResultOpt with
          | some result => do
              match result with
              | .error error => do
                  LeanIn.Runtime.PinnedConn.liftIO
                    (saveInlinePumpIO connection streamId none)
                  pure (.error (.invalidEvent (toString error)))
              | .ok reader => do
                  LeanIn.Runtime.PinnedConn.liftIO
                    (saveInlinePumpIO connection streamId
                      (some { pump with openResultOpt := none, reader := some reader }))
                  advanceInlinePumpPinned pc connection state streamId
          | none =>
              match pump.pullResultOpt with
              | some result => do
                  match result with
                  | .error error => do
                      LeanIn.Runtime.PinnedConn.liftIO
                        (saveInlinePumpIO connection streamId none)
                      pure (.error (.invalidEvent (toString error)))
                  | .ok (.error detail) => do
                      LeanIn.Runtime.PinnedConn.liftIO
                        (saveInlinePumpIO connection streamId none)
                      pure (.error (.invalidEvent detail))
                  | .ok .end => do
                      let trailers := pump.trailers
                      LeanIn.Runtime.PinnedConn.liftIO
                        (saveInlinePumpIO connection streamId none)
                      let finalEvent : Http.H2.Server.Event :=
                        if trailers.isEmpty then
                          .responseChunk streamId ByteArray.empty true
                        else
                          .responseTrailers streamId trailers
                      let stepped ← stepInlineServerEventPinned pc connection state finalEvent
                      match stepped.2 with
                      | some error => pure (.error error)
                      | none => pure (.ok stepped.1)
                  | .ok (.piece piece) => do
                      let nextPump : InlinePumpState :=
                        { source := pump.source, reader := pump.reader,
                          opening := pump.opening, pulling := false,
                          openResultOpt := pump.openResultOpt, pullResultOpt := none,
                          trailers := pump.trailers, credit := pump.credit,
                          pendingBytes := piece }
                      LeanIn.Runtime.PinnedConn.liftIO
                        (saveInlinePumpIO connection streamId (some nextPump))
                      advanceInlinePumpPinned pc connection state streamId
              | none =>
                  if !pump.pendingBytes.isEmpty then
                    if pump.credit == 0 then
                      let allowance :=
                        Http.H2.Server.State.responseCredit state streamId
                      if allowance == 0 then do
                        LeanIn.Runtime.PinnedConn.liftIO
                          (saveInlinePumpIO connection streamId (some pump))
                        pure (.ok state)
                      else do
                        LeanIn.Runtime.PinnedConn.liftIO
                          (saveInlinePumpIO connection streamId
                            (some { pump with credit := allowance }))
                        advanceInlinePumpPinned pc connection state streamId
                    else
                      let chunkSize := min pump.pendingBytes.size pump.credit
                      let chunk := pump.pendingBytes.extract 0 chunkSize
                      let rest := pump.pendingBytes.extract chunkSize pump.pendingBytes.size
                      let nextPump : InlinePumpState :=
                        { source := pump.source, reader := pump.reader,
                          opening := pump.opening, pulling := pump.pulling,
                          openResultOpt := pump.openResultOpt,
                          pullResultOpt := pump.pullResultOpt,
                          trailers := pump.trailers, credit := 0,
                          pendingBytes := rest }
                      LeanIn.Runtime.PinnedConn.liftIO
                        (saveInlinePumpIO connection streamId (some nextPump))
                      let stepped ← stepInlineServerEventPinned pc connection state
                        (.responseChunk streamId chunk false)
                      match stepped.2 with
                      | some error => pure (.error error)
                      | none => advanceInlinePumpPinned pc connection stepped.1 streamId
                  else
                    if pump.credit == 0 then
                      let allowance :=
                        Http.H2.Server.State.responseCredit state streamId
                      if allowance == 0 then do
                        LeanIn.Runtime.PinnedConn.liftIO
                          (saveInlinePumpIO connection streamId (some pump))
                        pure (.ok state)
                      else do
                        LeanIn.Runtime.PinnedConn.liftIO
                          (saveInlinePumpIO connection streamId
                            (some { pump with credit := allowance }))
                        advanceInlinePumpPinned pc connection state streamId
                    else
                      match pump.reader with
                      | none =>
                          if pump.opening then
                            pure (.ok state)
                          else do
                            let ring ← ensureInlineEventsPinned pc connection
                            LeanIn.Runtime.PinnedConn.liftIO
                              (saveInlinePumpIO connection streamId
                                (some { pump with opening := true }))
                            let storeOpen : Except IO.Error Http.BodyReader → IO Unit :=
                              fun result =>
                                updateInlinePumpIO connection streamId fun pump' =>
                                  { pump' with
                                    opening := false,
                                    openResultOpt := some result }
                            scheduleInlinePumpJobPinned connection streamId
                              runtime.stageTicket ring pump.source.openReader storeOpen
                            pure (.ok state)
                      | some reader =>
                          if pump.pulling then
                            pure (.ok state)
                          else do
                            let ring ← ensureInlineEventsPinned pc connection
                            LeanIn.Runtime.PinnedConn.liftIO
                              (saveInlinePumpIO connection streamId
                                (some { pump with pulling := true }))
                            let storePull :
                                Except IO.Error Http.BodyRead → IO Unit :=
                              fun result =>
                                updateInlinePumpIO connection streamId fun pump' =>
                                  { pump' with
                                    pulling := false,
                                    pullResultOpt := some result }
                            scheduleInlinePumpJobPinned connection streamId
                              runtime.stageTicket ring reader.next storePull
                            pure (.ok state)

private partial def advanceInlinePumpsFromPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (ids : List UInt32)
    (state : Http.H2.Server.State) :
    LeanIn.Runtime.Pinned (Except Http.H2.Server.ServerError Http.H2.Server.State) := do
  match ids with
  | [] => pure (.ok state)
  | streamId :: rest =>
      match ← advanceInlinePumpPinned pc connection state streamId with
      | .error error => pure (.error error)
      | .ok nextState => advanceInlinePumpsFromPinned pc connection rest nextState

/-- Advance every active inline response pump against the current core state and its response
credit. -/
private def advanceInlinePumpsPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State) :
    LeanIn.Runtime.Pinned (Except Http.H2.Server.ServerError Http.H2.Server.State) := do
  let cell := connection.inlineStateCell
  let current ← LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.OwnerLaneCell.get cell)
  let ids := (current.streams.toList.map fun entry => entry.1).mergeSort (· < ·)
  advanceInlinePumpsFromPinned pc connection ids state

/-- Step each event through the pure server core and perform every accumulated action once, so
contiguous frame writes coalesce into one write batch. -/
private def performEventBatchPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (events : List Http.H2.Server.Event) :
    LeanIn.Runtime.Pinned (Http.H2.Server.State × Option Http.H2.Server.ServerError) := do
  let batch := stepInlineEventBatch state events
  let nextState : Http.H2.Server.State := batch.state
  let actions : List Http.H2.Server.Action := batch.actions
  let stepError? : Option Http.H2.Server.ServerError := batch.error?
  let failure? ← performActionsPinned pc connection nextState actions
  match failure? with
  | some error => pure (nextState, some error)
  | .none =>
      match stepError? with
      | some error => pure (nextState, some error)
      | .none => pure (nextState, none)

/-- Advance one stream's pending sink `ready` or `write` operation on a Pinned owner step against
the current response credit. -/
private partial def progressSinkPendingPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (runtime : H2SinkStreamRuntime)
    (state : Http.H2.Server.State) :
    LeanIn.Runtime.Pinned H2SinkProgress := do
  let closed ← LeanIn.Runtime.PinnedConn.liftIO runtime.closed.get
  let pending? ← LeanIn.Runtime.PinnedConn.liftIO runtime.pending.get
  match pending? with
  | none => pure (.done state)
  | some (.waitClosed _) => pure (.done state)
  | some pending =>
      if closed then do
        LeanIn.Runtime.PinnedConn.liftIO (runtime.pending.set none)
        LeanIn.Runtime.PinnedConn.liftIO (finishSinkOpIO runtime pending.completion .closed)
        pure (.done state)
      else
        match pending with
        | .ready completion =>
            let credit := Http.H2.Server.State.responseCredit state runtime.streamId
            if credit == 0 then
              pure (.done state)
            else do
              LeanIn.Runtime.PinnedConn.liftIO (runtime.pending.set none)
              LeanIn.Runtime.PinnedConn.liftIO (finishSinkOpIO runtime completion .ok)
              pure (.done state)
        | .write completion remaining =>
            if remaining.isEmpty then do
              LeanIn.Runtime.PinnedConn.liftIO (runtime.pending.set none)
              LeanIn.Runtime.PinnedConn.liftIO (finishSinkOpIO runtime completion .ok)
              pure (.done state)
            else
              let credit := Http.H2.Server.State.responseCredit state runtime.streamId
              if credit == 0 then
                pure (.done state)
              else
                let chunkSize := min remaining.size credit
                let chunk := remaining.extract 0 chunkSize
                let rest := remaining.extract chunkSize remaining.size
                let stepped ← stepInlineServerEventPinned pc connection state
                  (.responseChunk runtime.streamId chunk false)
                match stepped.2 with
                | some error => do
                    LeanIn.Runtime.PinnedConn.liftIO (runtime.pending.set none)
                    LeanIn.Runtime.PinnedConn.liftIO
                      (finishSinkOpIO runtime completion .closed)
                    pure (.failed stepped.1 error)
                | none =>
                    if rest.isEmpty then do
                      LeanIn.Runtime.PinnedConn.liftIO (runtime.pending.set none)
                      LeanIn.Runtime.PinnedConn.liftIO
                        (finishSinkOpIO runtime completion .ok)
                      pure (.done stepped.1)
                    else do
                      LeanIn.Runtime.PinnedConn.liftIO
                        (runtime.pending.set (some (.write completion rest)))
                      progressSinkPendingPinned pc connection runtime stepped.1
        | .waitClosed _ => pure (.done state)

/-- Process one stream's submitted sink operation on a Pinned owner step. -/
private def processSinkReadyPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (runtime : H2SinkStreamRuntime)
    (state : Http.H2.Server.State) :
    LeanIn.Runtime.Pinned H2SinkProgress := do
  let pending? ← LeanIn.Runtime.PinnedConn.liftIO runtime.pending.get
  match pending? with
  | some _ => pure (.done state)
  | none =>
      let batch ← LeanIn.Runtime.PinnedConn.liftIO
        (LeanIn.Runtime.StreamJob.takeBatch runtime.job 1)
      match batch with
      | .empty => pure (.done state)
      | .closed =>
          let closed ← LeanIn.Runtime.PinnedConn.liftIO runtime.closed.get
          if !closed then
            LeanIn.Runtime.PinnedConn.liftIO (runtime.closed.set true)
          else pure ()
          pure (.done state)
      | .batch items =>
          match items with
          | [] => pure (.done state)
          | op :: _ =>
              let closed ← LeanIn.Runtime.PinnedConn.liftIO runtime.closed.get
              match op with
              | .status completion => do
                  LeanIn.Runtime.PinnedConn.liftIO
                    (finishSinkOpIO runtime completion (if closed then .closed else .ok))
                  pure (.done state)
              | .ready completion =>
                  if closed then do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (runtime.pending.set (some (.ready completion)))
                    progressSinkPendingPinned pc connection runtime state
              | .write completion bytes =>
                  if closed then do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else if bytes.isEmpty then do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (finishSinkOpIO runtime completion .ok)
                    pure (.done state)
                  else do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (runtime.pending.set (some (.write completion bytes)))
                    progressSinkPendingPinned pc connection runtime state
              | .end completion =>
                  if closed then do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else do
                    let endEvent : Http.H2.Server.Event :=
                      if runtime.trailers.isEmpty then
                        .responseChunk runtime.streamId ByteArray.empty true
                      else
                        .responseTrailers runtime.streamId runtime.trailers
                    let stepped ← stepInlineServerEventPinned pc connection state endEvent
                    match stepped.2 with
                    | some error => do
                        LeanIn.Runtime.PinnedConn.liftIO
                          (finishSinkOpIO runtime completion .closed)
                        pure (.failed stepped.1 error)
                    | none => do
                        LeanIn.Runtime.PinnedConn.liftIO (runtime.closed.set true)
                        LeanIn.Runtime.PinnedConn.liftIO
                          (finishSinkOpIO runtime completion .ok)
                        let _ ← LeanIn.Runtime.PinnedConn.liftIO
                          (LeanIn.Runtime.StreamJob.cancel runtime.job)
                        pure (.done stepped.1)
              | .waitClosed completion =>
                  if closed then do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (finishSinkOpIO runtime completion .closed)
                    pure (.done state)
                  else do
                    LeanIn.Runtime.PinnedConn.liftIO
                      (runtime.pending.set (some (.waitClosed completion)))
                    pure (.done state)

private partial def progressAllSinkFromPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (runtimes : Array H2SinkStreamRuntime)
    (index : Nat) (state : Http.H2.Server.State) :
    LeanIn.Runtime.Pinned H2SinkProgress := do
  if h : index < runtimes.size then
    let runtime := runtimes[index]
    let pending? ← LeanIn.Runtime.PinnedConn.liftIO runtime.pending.get
    match pending? with
    | none => progressAllSinkFromPinned pc connection runtimes (index + 1) state
    | some (.waitClosed _) =>
        progressAllSinkFromPinned pc connection runtimes (index + 1) state
    | some _ =>
        let progressed ← progressSinkPendingPinned pc connection runtime state
        match progressed with
        | .failed failedState error => pure (.failed failedState error)
        | .done nextState =>
            progressAllSinkFromPinned pc connection runtimes (index + 1) nextState
  else
    pure (.done state)

private def progressAllSinkPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State) :
    LeanIn.Runtime.Pinned H2SinkProgress := do
  let runtimes ← LeanIn.Runtime.PinnedConn.liftIO connection.sinkStreamsRef.get
  progressAllSinkFromPinned pc connection runtimes 0 state

/-- Deliver an eligible inline response on the owner lane through the bounded buffered prefetch
path: one blocking-pool action opens the source and pulls it to the declared length (or early
end), then the owner steps the response head and collected pieces through the pure core as one
action batch. An overrun emits the collected pieces and the held piece as non-final chunks and
installs the owner-lane streaming pump for the open reader. -/
private def deliverInlineFastResponsePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (ticket : Nat)
    (state : Http.H2.Server.State) (streamId : UInt32)
    (response : Http.Server.Response) (source : Http.BodySource) (expected : Nat) :
    LeanIn.Runtime.Pinned InlineProgress := do
  LeanIn.Runtime.PinnedConn.liftIO
    (stageRecord connection.stage? ticket stageIndexResponseEncode)
  let prefetched : Except IO.Error InlinePrefetch ←
    pinnedBlockingDirect pc connection connection.stage? ticket
      (prefetchInlineResponseSource source expected)
  match prefetched with
  | .error error =>
      let failureDetail : String := toString error
      let events : List Http.H2.Server.Event :=
        [.responseHead streamId response.status response.headers false]
      let stepped ← performEventBatchPinned pc connection state events
      match stepped.2 with
      | some stepError => pure (.failed stepped.1 stepError)
      | .none => pure (.failed stepped.1 (.invalidEvent failureDetail))
  | .ok (.complete pieces) =>
      let events : List Http.H2.Server.Event :=
        .responseHead streamId response.status response.headers false
          :: inlineCompleteChunkEvents streamId pieces
      let stepped ← performEventBatchPinned pc connection state events
      match stepped.2 with
      | some error => pure (.failed stepped.1 error)
      | .none => pure (.done stepped.1)
  | .ok (.failed detail pieces) =>
      let events : List Http.H2.Server.Event :=
        .responseHead streamId response.status response.headers false
          :: inlineNonFinalChunkEvents streamId pieces
      let stepped ← performEventBatchPinned pc connection state events
      match stepped.2 with
      | some error => pure (.failed stepped.1 error)
      | .none => pure (.failed stepped.1 (.invalidEvent detail))
  | .ok (.overrun pieces reader held) =>
      let events : List Http.H2.Server.Event :=
        .responseHead streamId response.status response.headers false
          :: (inlineNonFinalChunkEvents streamId pieces
            ++ inlineNonFinalChunkEvents streamId #[held])
      let stepped ← performEventBatchPinned pc connection state events
      match stepped.2 with
      | some error => pure (.failed stepped.1 error)
      | .none =>
          let _ ← ensureInlineEventsPinned pc connection
          let pump : InlinePumpState :=
            { source := source, reader := some reader, trailers := #[] }
          LeanIn.Runtime.PinnedConn.liftIO
            (saveInlinePumpIO connection streamId (some pump))
          pure (.done stepped.1)

/-- Deliver one inline handler's response on the owner lane with the route's response policy: the
same status validation, HEAD/no-body/205 handling, bodyless head, attested fast path, prefetch
path and generic streaming path as the base route's inline delivery. The generic path installs
the owner-lane response pump and the connection's targeted event handoff, so the owner keeps
reading frames and observes peer resets while a source pull is pending. -/
private def deliverInlineResponsePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (ticket : Nat)
    (state : Http.H2.Server.State) (streamId : UInt32)
    (method : Http.Method) (response : H2Response) : LeanIn.Runtime.Pinned InlineResponseOutcome := do
  let head : Http.Server.Response := response.head
  let trailers : Array Http.Header := response.trailers
  match head.status.code < 100 || head.status.code > 999 with
  | Bool.true =>
      pure (.streamFailure
        s!"the response status {head.status.code} is outside 100 through 999")
  | Bool.false =>
      match head.status.isInformational with
      | Bool.true =>
          pure (.streamFailure
            s!"the response status {head.status.code} is informational; this route writes one final response")
      | Bool.false =>
          let headOnly :=
            method == .head || head.status.isNoBody || head.status.code == 205
          match headOnly && !trailers.isEmpty with
          | Bool.true =>
              pure (.streamFailure
                "a head-only response cannot carry response trailers")
          | Bool.false =>
              LeanIn.Runtime.PinnedConn.liftIO
                (telemetryRecordStatusIO connection streamId head.status)
              match head.body with
              | .none =>
                  if trailers.isEmpty then
                    LeanIn.Runtime.PinnedConn.liftIO
                      (stageRecord connection.stage? ticket stageIndexResponseEncode)
                    let stepped ← stepInlineServerEventPinned pc connection state
                      (.responseHead streamId head.status head.headers true)
                    match stepped.2 with
                    | some error => pure (.connectionFailure stepped.1 error)
                    | .none =>
                        LeanIn.Runtime.PinnedConn.liftIO
                          (stageRecord connection.stage? ticket stageIndexWriteComplete)
                        pure (.done stepped.1)
                  else
                    LeanIn.Runtime.PinnedConn.liftIO
                      (stageRecord connection.stage? ticket stageIndexResponseEncode)
                    let events : List Http.H2.Server.Event :=
                      [.responseHead streamId head.status head.headers false,
                        .responseTrailers streamId trailers]
                    let stepped ← performEventBatchPinned pc connection state events
                    match stepped.2 with
                    | some error => pure (.connectionFailure stepped.1 error)
                    | .none =>
                        LeanIn.Runtime.PinnedConn.liftIO
                          (stageRecord connection.stage? ticket stageIndexWriteComplete)
                        pure (.done stepped.1)
              | some source0 =>
                  let source : Http.BodySource := source0
                  match headOnly with
                  | Bool.true =>
                      LeanIn.Runtime.PinnedConn.liftIO
                        (stageRecord connection.stage? ticket stageIndexResponseEncode)
                      let stepped ← stepInlineServerEventPinned pc connection state
                        (.responseHead streamId head.status head.headers true)
                      match stepped.2 with
                      | some error => pure (.connectionFailure stepped.1 error)
                      | .none =>
                          LeanIn.Runtime.PinnedConn.liftIO
                            (stageRecord connection.stage? ticket stageIndexWriteComplete)
                          pure (.done stepped.1)
                  | Bool.false =>
                      match (if trailers.isEmpty then
                          attestedResponseBytes? head source else none) with
                      | some bytes =>
                          LeanIn.Runtime.PinnedConn.liftIO
                            (stageRecord connection.stage? ticket stageIndexResponseEncode)
                          let events : List Http.H2.Server.Event :=
                            .responseHead streamId head.status head.headers false
                              :: inlineCompleteChunkEvents streamId #[bytes]
                          let stepped ← performEventBatchPinned pc connection state events
                          match stepped.2 with
                          | some error => pure (.connectionFailure stepped.1 error)
                          | .none =>
                              LeanIn.Runtime.PinnedConn.liftIO
                                (stageRecord connection.stage? ticket stageIndexWriteComplete)
                              pure (.done stepped.1)
                      | .none =>
                          let fastLength? : Option Nat :=
                            if trailers.isEmpty then
                              match connection.inlineResponsePrefetch with
                              | Bool.true => inlineFastResponseLength? head source
                              | Bool.false => none
                            else
                              none
                          match fastLength? with
                          | some expected =>
                              let fast ← deliverInlineFastResponsePinned pc connection ticket
                                state streamId head source expected
                              match fast with
                              | .done finalState =>
                                  LeanIn.Runtime.PinnedConn.liftIO
                                    (stageRecord connection.stage? ticket stageIndexWriteComplete)
                                  pure (.done finalState)
                              | .failed finalState error =>
                                  pure (.connectionFailure finalState error)
                          | .none =>
                              LeanIn.Runtime.PinnedConn.liftIO
                                (stageRecord connection.stage? ticket stageIndexResponseEncode)
                              let stepped ← stepInlineServerEventPinned pc connection state
                                (.responseHead streamId head.status head.headers false)
                              match stepped.2 with
                              | some error => pure (.connectionFailure stepped.1 error)
                              | .none =>
                                  let _ ← ensureInlineEventsPinned pc connection
                                  let pump : InlinePumpState :=
                                    { source := source, trailers := trailers }
                                  LeanIn.Runtime.PinnedConn.liftIO
                                    (saveInlinePumpIO connection streamId (some pump))
                                  pure (.done stepped.1)

/-- What running one ready inline stream's handler did: its response was delivered, its
pre-response-byte handler or response-policy failure must be handled as a stream-local failure, or
its response delivery failed at the connection level. -/
private inductive InlineRunResult where
  | done (state : Http.H2.Server.State)
  | streamFailure (streamId : UInt32) (detail : String) (state : Http.H2.Server.State)
  | failed (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError)

/-- End one stream on a pre-response-byte handler, body or response-policy failure on a Pinned
inline owner step. -/
private def handleStreamFailurePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (streamId : UInt32) (detail : String) :
    LeanIn.Runtime.Pinned StreamFailureOutcome := do
  if !Http.H2.Server.State.streamActive state streamId then
    let _ ← LeanIn.Runtime.PinnedConn.liftIO
      (connection.onFailure (.stream streamId detail))
    pure (.handled state)
  else
    let rst : Http.H2.Codec.Frame := streamResetFrame streamId internalErrorCode
    match Http.H2.Server.step state (.frame rst) with
    | .error (.protocol (.unexpectedFrame .rstStream _)) => pure .deferred
    | .error error => pure (.failed error)
    | .ok stepped =>
        let nextState : Http.H2.Server.State := stepped.1
        let actions : Array Http.H2.Server.Action := stepped.2
        let _ ← LeanIn.Runtime.PinnedConn.liftIO
          (telemetryMarkHandlerFailureIO connection streamId)
        let failure? ← performActionsPinned pc connection nextState
          (.writeFrame rst :: actions.toList)
        match failure? with
        | some error => pure (.failed error)
        | .none =>
            let _ ← LeanIn.Runtime.PinnedConn.liftIO
              (connection.onFailure (.stream streamId detail))
            pure (.handled nextState)

/-- Apply one inline handler completion on the connection owner thread: it stages the result for
the synchronous completion path or, when the handler has suspended, clears the handoff cell and
invokes the stored owner-lane resume callback exactly once. The live word is checked first so a
late completion after the connection's owner cells were destroyed does not touch a destroyed cell. -/
private def applyInlineHandlerCompletion (connection : ConnectionRuntime)
    (stage? : Option StageConnection) (ticket : Nat)
    (result : Except IO.Error H2ResponsePlanResult) : IO Unit := do
  if (← LeanIn.Runtime.AtomicUInt64.loadAcquire connection.handlerLive) == 0 then
    pure ()
  else
    let cell := connection.inlineHandlerCell
    let state ← LeanIn.Runtime.OwnerLaneCell.get cell
    match state with
    | .pending =>
        LeanIn.Runtime.OwnerLaneCell.set cell (.completed result)
    | .waiting resume =>
        LeanIn.Runtime.OwnerLaneCell.set cell .idle
        stageBump stage? ticket stageIndexTargetedWakes
        resume (.value result)
    | .completed _ => pure ()
    | .idle => pure ()

/-- Deliver one inline handler completion on the connection's owner lane. -/
private def finishInlineHandler (connection : ConnectionRuntime)
    (stage? : Option StageConnection) (ticket : Nat)
    (result : Except IO.Error H2ResponsePlanResult) : IO Unit := do
  let tid ← IO.getTID
  if tid == connection.ownerTid then
    applyInlineHandlerCompletion connection stage? ticket result
  else
    if (← LeanIn.Runtime.AtomicUInt64.loadAcquire connection.handlerLive) == 0 then
      pure ()
    else
      let item : LeanIn.Task.Item :=
        LeanIn.Task.Item.ofAction
          (applyInlineHandlerCompletion connection stage? ticket result)
      BaseIO.toIO (connection.push item)

/-- The handler action for either route shape: the streaming-plan handler when one is installed,
otherwise the finite handler adapted to a finite plan result. -/
private def inlineHandlerAction (connection : ConnectionRuntime)
    (request : H2Request) :
    LeanIn.Task.EAsync IO.Error H2ResponsePlanResult :=
  match connection.sinkHandler? with
  | some sinkHandler => sinkHandler request
  | none =>
      ⟨fun k ctx =>
        (connection.handler request).step
          (fun result ctx' =>
            k (match result with
              | .ok response => .ok (.finite response)
              | .error error => .error error)
            ctx')
          ctx⟩

/-- Await a suspended inline handler's completion on the owner lane through the connection-local
bounded handoff. -/
private def awaitInlineHandlerDeferred (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (stage? : Option StageConnection) (ticket : Nat) :
    LeanIn.Runtime.Pinned (Except IO.Error H2ResponsePlanResult) := do
  let cell := connection.inlineHandlerCell
  LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexOwnerStops)
  let result : LeanIn.Runtime.PinnedConn.LeafResult
      (Except IO.Error H2ResponsePlanResult) ←
    LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
      let state ← LeanIn.Runtime.OwnerLaneCell.get cell
      match state with
      | .pending =>
          LeanIn.Runtime.OwnerLaneCell.set cell (.waiting resume)
          stageBump stage? ticket stageIndexRing
      | .completed outcome =>
          LeanIn.Runtime.OwnerLaneCell.set cell .idle
          stageBump stage? ticket stageIndexTargetedWakes
          resume (.value outcome)
      | .waiting _ =>
          throw (IO.userError
            "HttpServerLeanin.serveH2: inline handler handoff already waiting")
      | .idle =>
          throw (IO.userError "HttpServerLeanin.serveH2: inline handler handoff idle")
  match result with
  | .value outcome => pure outcome
  | .error error => throw error
  | .abort error => throw error

/-- Run one inline handler as a direct synchronous first step on the owner lane under the
connection-local context built from the connection route, with the stream's application-supplied
local installed on the step context and on the pinned environment for its scope. A synchronous
completion continues immediately with no deferred handoff; only a suspending first step awaits
completion through the connection-local bounded handoff, preserving within-connection handler
serialization. -/
private def runInlineHandlerPinnedCore (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (request : H2Request) (ticket : Nat)
    (local? : Option LeanIn.Task.Local) :
    LeanIn.Runtime.Pinned (Except IO.Error H2ResponsePlanResult) := do
  let stage? := connection.stage?
  let cell := connection.inlineHandlerCell
  let handlerCtx : LeanIn.Task.Ctx :=
    match local? with
    | some localContext => { connection.handlerCtx with «local» := localContext }
    | none => connection.handlerCtx
  LeanIn.Runtime.PinnedConn.liftIO (stageRecord stage? ticket stageIndexHandlerStart)
  let syncOutcome? : Option (Except IO.Error H2ResponsePlanResult) ←
    LeanIn.Runtime.PinnedConn.liftIO do
      LeanIn.Runtime.OwnerLaneCell.set cell .pending
      try
        (inlineHandlerAction connection request).step
          (fun result _ctx => finishInlineHandler connection stage? ticket result)
          handlerCtx
        let state ← LeanIn.Runtime.OwnerLaneCell.get cell
        match state with
        | .completed result =>
            LeanIn.Runtime.OwnerLaneCell.set cell .idle
            pure (some result)
        | .pending => pure none
        | .waiting _ => pure none
        | .idle => pure none
      catch error =>
        LeanIn.Runtime.OwnerLaneCell.set cell .idle
        throw error
  match syncOutcome? with
  | some result =>
      LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexSyncHandlers)
      LeanIn.Runtime.PinnedConn.liftIO (stageRecord stage? ticket stageIndexHandlerDone)
      pure result
  | none =>
      LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexDeferredHandlers)
      LeanIn.Runtime.PinnedConn.liftIO (stageBump stage? ticket stageIndexOutcomeAwaits)
      let outcome ← awaitInlineHandlerDeferred pc connection stage? ticket
      LeanIn.Runtime.PinnedConn.liftIO (stageRecord stage? ticket stageIndexHandlerDone)
      pure outcome

private def runInlineHandlerPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (request : H2Request) (ticket : Nat)
    (local? : Option LeanIn.Task.Local) :
    LeanIn.Runtime.Pinned (Except IO.Error H2ResponsePlanResult) :=
  match local? with
  | none => runInlineHandlerPinnedCore pc connection request ticket none
  | some localContext =>
      LeanIn.Runtime.Pinned.withLocal localContext
        (runInlineHandlerPinnedCore pc connection request ticket (some localContext))

/-- Run one ready inline stream's handler on the connection's owner lane and deliver its response:
a finite response through the inline response policy, or a streaming plan validated pre-byte,
committed and started with its off-owner producer. -/
private def runReadyInlineHandlerPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (streamId : UInt32) (head : Http.H2.Server.RequestHead)
    (cursor : InlineBodyCursor) (local? : Option LeanIn.Task.Local) :
    LeanIn.Runtime.Pinned InlineRunResult := do
  let request : H2Request :=
    { streamId := streamId, head := head, body := { next := cursor.next } }
  let outcome ← runInlineHandlerPinned pc connection request cursor.stageTicket local?
  match outcome with
  | .error error =>
      pure (.streamFailure streamId (toString error) state)
  | .ok result =>
      match result with
      | .finite response =>
          let delivered ← deliverInlineResponsePinned pc connection cursor.stageTicket state
            streamId head.method response
          match delivered with
          | .done nextState => pure (.done nextState)
          | .streamFailure detail =>
              pure (.streamFailure streamId detail state)
          | .connectionFailure nextState error => pure (.failed nextState error)
      | .streaming streamHead plan =>
          match classifyH2StreamingPlan streamId head.method streamHead plan.trailers with
          | .error detail => pure (.streamFailure streamId detail state)
          | .ok shape =>
              LeanIn.Runtime.PinnedConn.liftIO
                (telemetryRecordStatusIO connection streamId streamHead.status)
              match shape with
              | .headOnly =>
                  let stepped ← stepInlineServerEventPinned pc connection state
                    (.responseHead streamId streamHead.status streamHead.headers true)
                  match stepped.2 with
                  | some error => pure (.failed stepped.1 error)
                  | .none => pure (.done stepped.1)
              | .streaming =>
                  let stepped ← stepInlineServerEventPinned pc connection state
                    (.responseHead streamId streamHead.status streamHead.headers false)
                  match stepped.2 with
                  | some error => pure (.failed stepped.1 error)
                  | .none =>
                      match Http.H2.Server.State.streamActive stepped.1 streamId with
                      | Bool.true =>
                          let _ ← ensureInlineEventsPinned pc connection
                          LeanIn.Runtime.PinnedConn.liftIO
                            (installSinkStreamIO connection streamId plan.trailers plan.produce)
                          LeanIn.Runtime.PinnedConn.liftIO
                            (flushWaitingCreditsIO connection stepped.1)
                          pure (.done stepped.1)
                      | Bool.false => pure (.done stepped.1)

/-- What draining the inline work produced: the core state and deferred stream failures, or the
connection-level failure and the deferred entries queued at that point. -/
private inductive InlineDrainOutcome where
  | done (state : Http.H2.Server.State) (deferred : Array (UInt32 × String))
  | failed (state : Http.H2.Server.State) (deferred : Array (UInt32 × String))
      (error : Http.H2.Server.ServerError)

/-- Apply the inline stream bookkeeping on the owner lane: report buffered request-body octets as
consumed to the pure core, then run every ready inline stream's handler on the owner lane in
arrival order, each completing (or resuming through its bounded handoff) before the next starts. -/
private partial def drainInlinePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (deferred : Array (UInt32 × String)) :
    LeanIn.Runtime.Pinned InlineDrainOutcome := do
  let work : InlineWork ← LeanIn.Runtime.PinnedConn.liftIO
    (takeInlineWorkIO connection)
  match work with
  | .credit streamId octets =>
      match Http.H2.Server.step state (.bodyConsumed streamId octets) with
      | .error error => pure (.failed state deferred error)
      | .ok stepped =>
          let failure? ← performActionsPinned pc connection stepped.1 stepped.2.toList
          match failure? with
          | some error => pure (.failed stepped.1 deferred error)
          | .none => drainInlinePinned pc connection stepped.1 deferred
  | .ready streamId head cursor local? =>
      let runResult ← runReadyInlineHandlerPinned pc connection state streamId head cursor local?
      match runResult with
      | .done nextState => drainInlinePinned pc connection nextState deferred
      | .failed failedState error => pure (.failed failedState deferred error)
      | .streamFailure failedStreamId detail failureState =>
          let handled ← handleStreamFailurePinned pc connection failureState failedStreamId detail
          match handled with
          | .deferred =>
              drainInlinePinned pc connection failureState
                (deferred.push (failedStreamId, detail))
          | .failed error => pure (.failed failureState deferred error)
          | .handled nextState =>
              drainInlinePinned pc connection nextState deferred
  | .none => pure (.done state deferred)

/-! ## Handshake and frame loop -/

private inductive FrameParse where
  | incomplete
  | malformed (error : Http.H2.Codec.FrameError)
  | ok (frame : Http.H2.Codec.Frame) (consumed : Nat)

/-- Decode one complete frame from the start of `buffer`, refusing an incomplete header or payload
as `.incomplete` and a structural refusal or oversized frame as `.malformed`. -/
private def parseOneFrame (buffer : ByteArray) (maxFrameSize : Nat) : FrameParse :=
  match Http.H2.Codec.decodeHeader buffer 0 with
  | .error .incompleteHeader => .incomplete
  | .error error => .malformed error
  | .ok header =>
      if header.length > maxFrameSize then
        .malformed (.frameTooLarge header.length maxFrameSize)
      else if buffer.size < 9 + header.length then
        .incomplete
      else
        match Http.H2.Codec.decode buffer 0 maxFrameSize with
        | .error error => .malformed error
        | .ok (frame, consumed) => .ok frame consumed

/-- Encode the handshake answer frames, collecting chunks until the first encode refusal. -/
private partial def answerFrameChunks (frames : List Http.H2.Codec.Frame)
    (chunks : Array ByteArray := #[]) : Array ByteArray × Option IO.Error :=
  match frames with
  | [] => (chunks, none)
  | frame :: rest =>
      match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
      | .error error =>
          (chunks, some (.userError
            s!"cannot encode the HTTP/2 handshake answer: {reprStr error}"))
      | .ok bytes => answerFrameChunks rest (chunks.push bytes)

/-- Encode and write the server's handshake answer frames as one coalesced write, preserving the
sequential encode refusal as the error when a frame cannot be encoded. -/
private async def sendAnswerFramesMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (frames : List Http.H2.Codec.Frame) :
    Except IO.Error Unit := do
  let _unused := pc
  let batch := answerFrameChunks frames
  let chunks : Array ByteArray := batch.1
  let encodeError? : Option IO.Error := batch.2
  if chunks.isEmpty then
    match encodeError? with
    | some error => return (.error error)
    | .none => return (.ok ())
  else do
    let sent : Except IO.Error Unit :=
      await (writeChunksMachine.run pc connection chunks)
    match sent with
    | .error error => return (.error error)
    | .ok () =>
        match encodeError? with
        | some error => return (.error error)
        | .none => return (.ok ())

private def handshakeEofError (detail : Option String) :
    Http.H2.Server.ServerError :=
  .transport (match detail with
    | .none => .closed
    | some text => .readFailed text)

/-- Append newly read octets to a connection buffer, returning the chunk itself when the buffer is
empty and the buffer itself when the chunk is empty. -/
private def appendBytes (buffer chunk : ByteArray) : ByteArray :=
  if buffer.isEmpty then chunk
  else if chunk.isEmpty then buffer
  else buffer ++ chunk

/-- Drop the decoded prefix of a connection buffer without copying when nothing or the whole
buffer was consumed. -/
private def dropConsumedBytes (buffer : ByteArray) (consumed : Nat) : ByteArray :=
  if consumed == 0 then buffer
  else if consumed >= buffer.size then ByteArray.empty
  else buffer.extract consumed buffer.size

/-- Read the client's 24-octet connection preface and initial SETTINGS frame from the connection's
reader-child event channel, validate them through `acceptClientHandshake`, and write the server's
SETTINGS and the SETTINGS acknowledgement from the compiled connection machine. Returns the
initial client settings and the octets already read past the handshake, or the typed
connection-level failure that ends the connection. -/
private async def readHandshakeMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime)
    (serverSettings : Http.H2.ServerSettings) (buffer : ByteArray) :
    Except Http.H2.Server.ServerError
      (Http.H2.Server.ClientSettings × ByteArray) := do
  let _unused := pc
  if buffer.size < 24 then
    let received : Option ServerEvent :=
      await (recvHandshakeEventMachine.run pc connection)
    match received with
    | some (.bytes chunk) =>
        let buffer := appendBytes buffer chunk
        recurse
    | some (.eof detail) => return (.error (handshakeEofError detail))
    | some _ => return (.error (.invalidEvent
        "the connection handshake received an event that was not raw connection octets"))
    | .none => return (.error (.transport .closed))
  else do
    let preface : ByteArray :=
      if buffer.size == 24 then buffer else buffer.extract 0 24
    match Http.H2.Server.validateClientPreface preface with
    | .error error => return (.error error)
    | .ok () =>
        let after : ByteArray :=
          if buffer.size == 24 then ByteArray.empty else buffer.extract 24 buffer.size
        match parseOneFrame after serverSettings.maxFrameSize with
        | .incomplete =>
            let received : Option ServerEvent :=
              await (recvHandshakeEventMachine.run pc connection)
            match received with
            | some (.bytes chunk) =>
                let buffer := appendBytes buffer chunk
                recurse
            | some (.eof detail) => return (.error (handshakeEofError detail))
            | some _ => return (.error (.invalidEvent
                "the connection handshake received an event that was not raw connection octets"))
            | .none => return (.error (.transport .closed))
        | .malformed error => return (.error (.protocol (.malformedFrame error)))
        | .ok frame consumed =>
            let frameValue : Http.H2.Codec.Frame := frame
            let consumedCount : Nat := consumed
            match Http.H2.Server.acceptClientHandshake serverSettings preface frameValue with
            | .error error => return (.error error)
            | .ok accepted =>
                let client : Http.H2.Server.ClientSettings := accepted.1
                let answer : Array Http.H2.Codec.Frame := accepted.2
                let sent : Except IO.Error Unit :=
                  await (sendAnswerFramesMachine.run pc connection answer.toList)
                match sent with
                | .error error =>
                    return (.error (.transport (.writeFailed (toString error))))
                | .ok () =>
                    return (.ok (client, dropConsumedBytes after consumedCount))

/-- Encode and write the server's handshake answer frames from a Pinned owner step. -/
private def sendAnswerFramesPinned (connection : ConnectionRuntime)
    (frames : List Http.H2.Codec.Frame) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let batch := answerFrameChunks frames
  let chunks : Array ByteArray := batch.1
  let encodeError? : Option IO.Error := batch.2
  if chunks.isEmpty then
    match encodeError? with
    | some error => pure (.error error)
    | .none => pure (.ok ())
  else do
    let sent ← writeChunksPinned connection.io chunks
    match sent with
    | .error error => pure (.error error)
    | .ok () =>
        match encodeError? with
        | some error => pure (.error error)
        | .none => pure (.ok ())

/-- Read the client's 24-octet connection preface and initial SETTINGS frame through the inline
route's direct owner-lane reads, validate them through `acceptClientHandshake`, and write the
server's SETTINGS and SETTINGS acknowledgement from the owner-lane step. -/
private partial def readHandshakePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime)
    (serverSettings : Http.H2.ServerSettings) (buffer : ByteArray) :
    LeanIn.Runtime.Pinned (Except Http.H2.Server.ServerError
      (Http.H2.Server.ClientSettings × ByteArray)) := do
  if buffer.size < 24 then
    let received ← readInlineConnectionPinned connection
    match received with
    | .bytes chunk =>
        readHandshakePinned pc connection serverSettings (appendBytes buffer chunk)
    | .eof detail => pure (.error (handshakeEofError detail))
  else do
    let preface : ByteArray :=
      if buffer.size == 24 then buffer else buffer.extract 0 24
    match Http.H2.Server.validateClientPreface preface with
    | .error error => pure (.error error)
    | .ok () =>
        let after : ByteArray :=
          if buffer.size == 24 then ByteArray.empty else buffer.extract 24 buffer.size
        match parseOneFrame after serverSettings.maxFrameSize with
        | .incomplete =>
            let received ← readInlineConnectionPinned connection
            match received with
            | .bytes chunk =>
                readHandshakePinned pc connection serverSettings (appendBytes buffer chunk)
            | .eof detail => pure (.error (handshakeEofError detail))
        | .malformed error => pure (.error (.protocol (.malformedFrame error)))
        | .ok frame consumed =>
            let frameValue : Http.H2.Codec.Frame := frame
            let consumedCount : Nat := consumed
            match Http.H2.Server.acceptClientHandshake serverSettings preface frameValue with
            | .error error => pure (.error error)
            | .ok accepted =>
                let client : Http.H2.Server.ClientSettings := accepted.1
                let answer : Array Http.H2.Codec.Frame := accepted.2
                let sent ← sendAnswerFramesPinned connection answer.toList
                match sent with
                | .error error =>
                    pure (.error (.transport (.writeFailed (toString error))))
                | .ok () =>
                    pure (.ok (client, dropConsumedBytes after consumedCount))

/-- What scanning the owner's byte buffer for frames produced: no complete frame yet with the
remaining partial buffer, or the typed connection failure and the state it applies to. -/
private inductive FrameProgress where
  | needMore (state : Http.H2.Server.State) (buffer : ByteArray)
  | failed (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError)

/-- Process every complete frame in `buffer` in wire order through `step`, performing each
step's actions before reading the next frame. -/
private async def processFramesMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (buffer : ByteArray) : FrameProgress := do
  let _unused := pc
  let maxFrame := Http.H2.Server.State.maxReceiveFrameSize state
  match parseOneFrame buffer maxFrame with
  | .incomplete =>
      -- The batch of complete frames is drained: offer every bodyful stream's queued work item and
      -- pending deliveries in order and spawn every bodyless stream's deferred direct worker task
      -- before waiting for more connection input. Inline dispatch creates no per-stream mailbox,
      -- so there is no pending queue to re-offer.
      match connection.dispatch with
      | .mailbox =>
          retryPendingIO connection
      | .inline => pure ()
      flushWaitingCreditsIO connection state
      return (.needMore state buffer)
  | .malformed error => return (.failed state (.protocol (.malformedFrame error)))
  | .ok frame consumed =>
      let rest : ByteArray := dropConsumedBytes buffer consumed
      match Http.H2.Server.step state (.frame frame) with
      | .error error =>
          let _refused : Unit :=
            await (LeanIn.Async.awaitOp connection.push
              (LeanIn.Task.Async.ofIO
                (handleFrameStepRefusalTelemetryIO connection state frame error)))
          return (.failed state error)
      | .ok stepped =>
          let nextState : Http.H2.Server.State := stepped.1
          let actions : Array Http.H2.Server.Action := stepped.2
          let failure? : Option Http.H2.Server.ServerError :=
            await (performActionsMachine.run () pc connection nextState actions.toList)
          match failure? with
          | some error => return (.failed nextState error)
          | .none =>
              flushWaitingCreditsIO connection nextState
              let sunk : Except IO.Error H2SinkProgress :=
                await (LeanIn.Async.awaitOp connection.push
                  (progressAllSinkAsync pc connection nextState))
              match sunk with
              | .error error =>
                  return (.failed nextState (.invalidEvent (toString error)))
              | .ok progressed =>
                  match progressed with
                  | .failed failedState error => return (.failed failedState error)
                  | .done sunkState =>
                      flushWaitingCreditsIO connection sunkState
                      let state := sunkState
                      let buffer := rest
                      recurse

/-- Process every complete frame in `buffer` in wire order on a Pinned inline owner step,
performing each step's actions and advancing sink pending operations before reading the next
frame. -/
private partial def processFramesPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (buffer : ByteArray) :
    LeanIn.Runtime.Pinned FrameProgress := do
  let maxFrame := Http.H2.Server.State.maxReceiveFrameSize state
  match parseOneFrame buffer maxFrame with
  | .incomplete => pure (.needMore state buffer)
  | .malformed error => pure (.failed state (.protocol (.malformedFrame error)))
  | .ok frame consumed =>
      let rest : ByteArray := dropConsumedBytes buffer consumed
      match Http.H2.Server.step state (.frame frame) with
      | .error error => do
          LeanIn.Runtime.PinnedConn.liftIO
            (handleFrameStepRefusalTelemetryIO connection state frame error)
          pure (.failed state error)
      | .ok stepped =>
          let nextState : Http.H2.Server.State := stepped.1
          let actions : Array Http.H2.Server.Action := stepped.2
          let failure? ← performActionsPinned pc connection nextState actions.toList
          match failure? with
          | some error => pure (.failed nextState error)
          | .none =>
              let sunk ← progressAllSinkPinned pc connection nextState
              match sunk with
              | .failed failedState error => pure (.failed failedState error)
              | .done sunkState =>
                  match connection.sinkHandler? with
                  | some _ => pinnedYield pc
                  | none => pure ()
                  processFramesPinned pc connection sunkState rest

/-- Write a GOAWAY frame for a connection-level failure as a best-effort last frame: the carrier
may already be closed, and a carrier write failure is swallowed because the connection is ending.
The write goes through the compiled connection machine's awaited send so FIFO ordering with
earlier frames holds, and it completes before the connection closes. -/
private async def writeGoAwayBestEffortMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (error : Http.H2.Server.ServerError) : Unit := do
  let _unused := pc
  match Http.H2.Codec.encode (goAwayFrame state error) Http.H2.Codec.defaultMaxFrameSize with
  | .error _ => return ()
  | .ok bytes =>
      let _outcome : Except IO.Error Unit :=
        await (writeChunksMachine.run pc connection #[bytes])
      return ()

/-- Owner-lane teardown on a connection-level failure: set every active mailbox stream's reset
flag, clear pending mailboxes and close every bodyful stream's mailbox, drop every deferred
bodyless worker task with its runtime, mark every live inline cursor reset and destroy its
owner-thread cell, clear inline state, close the mailbox event channel when present, and close
every sink runtime. -/
private def finishFailureBookkeepingIO (connection : ConnectionRuntime) : IO Unit := do
  let streams ← connection.streamsRef.get
  for runtime in streams do
    match runtime with
    | .bodyful _ mailbox reset pending credit creditWaiting _ _ =>
        reset.set true
        creditWaiting.set false
        pending.set []
        LeanIn.Task.Sync.Channel.close mailbox
        LeanIn.Task.Sync.Channel.close credit
    | .bodyless _ reset credit creditWaiting _ _ _ _ =>
        reset.set true
        creditWaiting.set false
        LeanIn.Task.Sync.Channel.close credit
  connection.streamsRef.set #[]
  let inlineCell := connection.inlineStateCell
  let inline ← LeanIn.Runtime.OwnerLaneCell.get inlineCell
  for cursorCell in inline.cursorCells.values do
    markInlineCursorReset cursorCell
    LeanIn.Runtime.OwnerLaneCell.destroy cursorCell
  LeanIn.Runtime.OwnerLaneCell.set inlineCell {}
  let sinks ← connection.sinkStreamsRef.get
  for runtime in sinks do
    closeSinkRuntimeIO connection runtime true
  connection.sinkStreamsRef.set #[]
  match connection.events with
  | some events => LeanIn.Task.Sync.Channel.close events
  | none => pure ()

/-- Report a connection-level failure through the required callback: one stream-scoped row per
`failAll` stream outcome (carrying a deferred stream failure's own detail when that stream already
failed locally) followed by one connection-scoped row. -/
private def finishFailureCallbacksIO (connection : ConnectionRuntime)
    (outcomes : Array (UInt32 × Except Http.H2.Server.ServerError Unit))
    (deferred : Array (UInt32 × String)) (error : Http.H2.Server.ServerError) : IO Unit := do
  for entry in outcomes do
    match entry.2 with
    | .error streamError =>
        let detail :=
          match deferred.findSome? fun pending =>
              if pending.1 == entry.1 then some pending.2 else none with
          | some detail => detail
          | .none => describeServerError streamError
        connection.onFailure (.stream entry.1 detail)
    | .ok () => pure ()
  connection.onFailure (.connection (describeServerError error))

/-- Stop a mailbox connection on a connection-level failure: write a GOAWAY carrying the failure's
mapped RFC 9113 error code before anything closes (best effort, because the carrier may already be
gone), apply the pure core's `failAll`, close every active bodyful stream's mailbox with its reset
flag set so its single receiver drains and stops, set every active bodyless stream's reset flag
and drop its deferred worker task, close the event channel, and surface every failure through the
required `onFailure` callback: one `H2Failure.stream` per active stream's `failAll` outcome
(carrying a deferred stream failure's own detail when that stream already failed locally) and one
`H2Failure.connection` for the connection-level failure. No frame is written after the GOAWAY. -/
private async def finishFailureMachine (u : Unit)
    (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (error : Http.H2.Server.ServerError)
    (deferred : Array (UInt32 × String)) : Unit := do
  let _unused := u
  let _goAway : Unit :=
    await (writeGoAwayBestEffortMachine.run pc connection state error)
  let failedResult :
      Http.H2.Server.State × Array (UInt32 × Except Http.H2.Server.ServerError Unit) :=
    Http.H2.Server.failAll state error
  let outcomes : Array (UInt32 × Except Http.H2.Server.ServerError Unit) :=
    failedResult.2
  let _bookkeeping : Unit :=
    await (LeanIn.Async.Machine.awaitOp ()
      (finishFailureBookkeepingIO connection))
  let _telemetry : Unit :=
    await (LeanIn.Async.Machine.awaitOp ()
      (finishFailureTelemetryIO connection outcomes error))
  let _callbacks : Unit :=
    await (LeanIn.Async.Machine.awaitOp ()
      (finishFailureCallbacksIO connection outcomes deferred error))
  return ()

/-- Write a GOAWAY frame for a connection-level failure from a Pinned inline owner step as a
best-effort last frame; a carrier write failure is swallowed because the connection is ending. -/
private def writeGoAwayBestEffortPinned (io : ConnectionIo)
    (state : Http.H2.Server.State) (error : Http.H2.Server.ServerError) :
    LeanIn.Runtime.Pinned Unit := do
  match Http.H2.Codec.encode (goAwayFrame state error) Http.H2.Codec.defaultMaxFrameSize with
  | .error _ => pure ()
  | .ok bytes =>
      let _ ← writeChunksPinned io #[bytes]
      pure ()

/-- Stop an inline connection on a connection-level failure from a Pinned owner step: write the
GOAWAY best-effort, apply the pure core's `failAll`, run the failure bookkeeping and callbacks,
and return. -/
private def finishFailurePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (error : Http.H2.Server.ServerError)
    (deferred : Array (UInt32 × String)) :
    LeanIn.Runtime.Pinned Unit := do
  writeGoAwayBestEffortPinned connection.io state error
  let failedResult :
      Http.H2.Server.State × Array (UInt32 × Except Http.H2.Server.ServerError Unit) :=
    Http.H2.Server.failAll state error
  LeanIn.Runtime.PinnedConn.liftIO (finishFailureBookkeepingIO connection)
  LeanIn.Runtime.PinnedConn.liftIO
    (finishFailureTelemetryIO connection failedResult.2 error)
  LeanIn.Runtime.PinnedConn.liftIO
    (finishFailureCallbacksIO connection failedResult.2 deferred error)
  pure ()

/-- Record the owner-lane channel receive for one request event and the write-completion instant
for one response event that the owner has just written. -/
private def stageNoteOwnerEvent (stage? : Option StageConnection)
    (streamsRef : IO.Ref (Array StreamRuntime))
    (inlineStateCell : LeanIn.Runtime.OwnerLaneCell InlineState)
    (event : ServerEvent) : IO Unit := do
  match stage? with
  | none => pure ()
  | some _ =>
      let streamId? : Option UInt32 :=
        match event with
        | .responseHead streamId _ _ _ => some streamId
        | .responseChunk streamId _ _ => some streamId
        | .responseTrailers streamId _ => some streamId
        | .responseBatch streamId _ _ _ => some streamId
        | .bodyConsumed streamId _ => some streamId
        | _ => none
      match streamId? with
      | none => pure ()
      | some streamId =>
          let streams ← streamsRef.get
          let ticket? : Option Nat := streams.findSome? fun runtime =>
            if runtime.streamId == streamId then
              if runtime.stageTicket == 0 then none else some runtime.stageTicket
            else none
          let inline ← LeanIn.Runtime.OwnerLaneCell.get inlineStateCell
          let ticket? : Option Nat := match ticket? with
            | some ticket => some ticket
            | none =>
                match inline.streams[streamId]? with
                | some runtime =>
                    if runtime.stageTicket == 0 then none else some runtime.stageTicket
                | none => none
          match ticket? with
          | none => pure ()
          | some ticket =>
              stageBump stage? ticket stageIndexChannelCrossings
              match event with
              | .responseHead _ _ _ _ =>
                  stageRecord stage? ticket stageIndexWriteComplete
              | .responseChunk _ _ _ =>
                  stageRecord stage? ticket stageIndexWriteComplete
              | .responseTrailers _ _ =>
                  stageRecord stage? ticket stageIndexWriteComplete
              | .responseBatch _ _ _ _ =>
                  stageRecord stage? ticket stageIndexWriteComplete
              | _ => pure ()

/-- What handling one connection event did: the connection ended after its failure teardown, or
the loop continues with the next core state, buffer and deferred failures. -/
private inductive LoopStep where
  | finish
  | continue (state : Http.H2.Server.State) (buffer : ByteArray)
      (deferred : Array (UInt32 × String))

/-- Wait for the next connection event and apply it to the protocol: EOF and stop events finish
the connection with the typed transport failure; handler events step the pure core and perform
the resulting actions; a deferred stream failure advances the state through its reset and its
retry path. -/
private async def connectionEventMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (remaining : ByteArray) (deferred : Array (UInt32 × String)) : LoopStep := do
  let _unused := pc
  flushWaitingCreditsIO connection state
  let event? : Option ServerEvent :=
    await (recvEventMachine.run pc connection.push connection.events connection.stage?)
  match event? with
  | .none =>
      await (finishFailureMachine.run () pc connection state (.transport .closed) deferred)
      return .finish
  | some (.bytes chunk) =>
      return (.continue state (appendBytes remaining chunk) deferred)
  | some (.eof eofDetail) =>
      let detail : Option String := eofDetail
      let error : Http.H2.Server.ServerError :=
        .transport (match detail with
          | .none => .closed
          | some text => .readFailed text)
      await (finishFailureMachine.run () pc connection state error deferred)
      return .finish
  | some eventValue =>
      let event : ServerEvent := eventValue
      match event with
      | .responseStreamHead headStreamId headStatus headHeaders headTrailers producer0 =>
          let streamId : UInt32 := headStreamId
          let status : Http.Status := headStatus
          let headers : Array Http.Header := headHeaders
          let trailers : Array Http.Header := headTrailers
          let producer : H2ResponseSink → LeanIn.Task.EAsync IO.Error Unit := producer0
          let _status : Unit :=
            await (LeanIn.Async.awaitOp connection.push
              (LeanIn.Task.Async.ofIO
                (telemetryRecordStatusIO connection streamId status)))
          let stepped : Http.H2.Server.State × Option Http.H2.Server.ServerError :=
            await (stepInlineServerEventMachine.run pc connection state
              (.responseHead streamId status headers false))
          match stepped.2 with
          | some error =>
              await (finishFailureMachine.run () pc connection stepped.1 error deferred)
              return .finish
          | .none =>
              match Http.H2.Server.State.streamActive stepped.1 streamId with
              | Bool.true =>
                  let _installed : Unit :=
                    await (LeanIn.Async.awaitOp connection.push
                      (LeanIn.Task.Async.ofIO
                        (installSinkStreamIO connection streamId trailers producer)))
                  flushWaitingCreditsIO connection stepped.1
                  return (.continue stepped.1 remaining deferred)
              | Bool.false =>
                  return (.continue stepped.1 remaining deferred)
      | .sinkReady readyStreamId =>
          let streamId : UInt32 := readyStreamId
          let found : Option H2SinkStreamRuntime :=
            await (LeanIn.Async.awaitOp connection.push
              (LeanIn.Task.Async.ofIO (findSinkRuntimeIO connection streamId)))
          match found with
          | none => return (.continue state remaining deferred)
          | some runtime =>
              let progressed : Except IO.Error H2SinkProgress :=
                await (LeanIn.Async.awaitOp connection.push
                  (processSinkReadyAsync pc connection runtime state))
              match progressed with
              | .error error =>
                  await (finishFailureMachine.run () pc connection state
                    (.invalidEvent (toString error)) deferred)
                  return .finish
              | .ok result =>
                  match result with
                  | .failed failedState error =>
                      await (finishFailureMachine.run () pc connection failedState error deferred)
                      return .finish
                  | .done nextState =>
                      flushWaitingCreditsIO connection nextState
                      return (.continue nextState remaining deferred)
      | .responseFailed failedStreamId failedDetail false =>
          let streamId : UInt32 := failedStreamId
          let detail : String := failedDetail
          let handled : StreamFailureOutcome :=
            await (handleStreamFailureMachine.run () pc connection state streamId detail)
          match handled with
          | .deferred =>
              retryPendingIO connection
              return (.continue state remaining (deferred.push (streamId, detail)))
          | .failed error =>
              await (finishFailureMachine.run () pc connection state error deferred)
              return .finish
          | .handled nextState =>
              retryPendingIO connection
              flushWaitingCreditsIO connection nextState
              return (.continue nextState remaining deferred)
      | .responseCreditRequest requestStreamId =>
          let streamId : UInt32 := requestStreamId
          handleCreditRequestIO connection state streamId
          return (.continue state remaining deferred)
      | .responseBatch batchStreamId batchStatus batchHeaders batchBody =>
          let streamId : UInt32 := batchStreamId
          let status : Http.Status := batchStatus
          let headers : Array Http.Header := batchHeaders
          let body : ByteArray := batchBody
          let _status : Unit :=
            await (LeanIn.Async.awaitOp connection.push
              (LeanIn.Task.Async.ofIO
                (telemetryRecordStatusIO connection streamId status)))
          let batchEvents : List Http.H2.Server.Event :=
            .responseHead streamId status headers false
              :: inlineCompleteChunkEvents streamId #[body]
          let stepped : Http.H2.Server.State × Option Http.H2.Server.ServerError :=
            await (performInlineEventBatchMachine.run pc connection state batchEvents)
          let nextState : Http.H2.Server.State := stepped.1
          let error? : Option Http.H2.Server.ServerError := stepped.2
          match error? with
          | some error =>
              await (finishFailureMachine.run () pc connection nextState error deferred)
              return .finish
          | .none =>
              retryPendingIO connection
              flushWaitingCreditsIO connection nextState
              stageNoteOwnerEvent connection.stage? connection.streamsRef
                connection.inlineStateCell event
              return (.continue nextState remaining deferred)
      | _ =>
          match event with
          | .responseHead statusStreamId status _ _ =>
              let _status : Unit :=
                await (LeanIn.Async.awaitOp connection.push
                  (LeanIn.Task.Async.ofIO
                    (telemetryRecordStatusIO connection statusStreamId status)))
              pure ()
          | _ => pure ()
          let decoded : Except Http.H2.Server.ServerError Http.H2.Server.Event :=
            match event with
            | .bodyConsumed streamId octets => .ok (.bodyConsumed streamId octets)
            | .responseHead streamId status headers endStream =>
                .ok (.responseHead streamId status headers endStream)
            | .responseChunk streamId piece last =>
                .ok (.responseChunk streamId piece last)
            | .responseTrailers streamId trailers =>
                .ok (.responseTrailers streamId trailers)
            | .responseBatch _ _ _ _ =>
                .error (.invalidEvent "the response batch event reached the handler dispatch")
            | .responseFailed _ detail true => .error (.invalidEvent detail)
            | .responseCreditRequest _ =>
                .error (.invalidEvent
                  "the response credit request event reached the handler dispatch")
            | .responseStreamHead _ _ _ _ _ =>
                .error (.invalidEvent
                  "the response stream head event reached the handler dispatch")
            | .sinkReady _ =>
                .error (.invalidEvent
                  "the sink-ready event reached the handler dispatch")
            | .inlinePumpWake _ =>
                .error (.invalidEvent
                  "the inline pump wake event reached the handler dispatch")
            | .bytes _ => .error (.invalidEvent "the byte event reached the handler dispatch")
            | .eof _ => .error (.invalidEvent
                "the end-of-stream event reached the handler dispatch")
            | .responseFailed _ _ false => .error (.invalidEvent
                "the pre-byte failure event reached the handler dispatch")
          match decoded with
          | .error error =>
              await (finishFailureMachine.run () pc connection state error deferred)
              return .finish
          | .ok serverEvent =>
              match Http.H2.Server.step state serverEvent with
              | .error error =>
                  await (finishFailureMachine.run () pc connection state error deferred)
                  return .finish
              | .ok stepped =>
                  let nextState : Http.H2.Server.State := stepped.1
                  let actions : Array Http.H2.Server.Action := stepped.2
                  let failure? : Option Http.H2.Server.ServerError :=
                    await (performActionsMachine.run () pc connection nextState actions.toList)
                  match failure? with
                  | some error =>
                      await (finishFailureMachine.run () pc connection nextState error deferred)
                      return .finish
                  | .none =>
                      retryPendingIO connection
                      flushWaitingCreditsIO connection nextState
                      stageNoteOwnerEvent connection.stage? connection.streamsRef
                        connection.inlineStateCell event
                      return (.continue nextState remaining deferred)

/-- Retry every deferred stream failure in order on a Pinned inline owner step. -/
private partial def flushDeferredFailuresPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (deferred : Array (UInt32 × String)) :
    LeanIn.Runtime.Pinned FlushOutcome := do
  match deferred[0]? with
  | .none => pure (.ok state deferred)
  | some entry =>
      let streamId : UInt32 := entry.1
      let detail : String := entry.2
      let rest : Array (UInt32 × String) := deferred.extract 1 deferred.size
      let outcome ← handleStreamFailurePinned pc connection state streamId detail
      match outcome with
      | .deferred => pure (.ok state deferred)
      | .failed error => pure (.failed error deferred)
      | .handled nextState =>
          flushDeferredFailuresPinned pc connection nextState rest

/-- Apply one inline connection event from the targeted handoff on a Pinned owner step. -/
private def connectionEventPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (remaining : ByteArray) (deferred : Array (UInt32 × String))
    (event : ServerEvent) :
    LeanIn.Runtime.Pinned LoopStep := do
  match event with
  | .inlinePumpWake _streamId =>
      match ← advanceInlinePumpsPinned pc connection state with
      | .error error =>
          finishFailurePinned pc connection state error deferred
          pure .finish
      | .ok nextState => pure (.continue nextState remaining deferred)
  | .responseFailed failedStreamId failedDetail false =>
      let handled ← handleStreamFailurePinned pc connection state failedStreamId failedDetail
      match handled with
      | .deferred =>
          pure (.continue state remaining (deferred.push (failedStreamId, failedDetail)))
      | .failed error =>
          finishFailurePinned pc connection state error deferred
          pure .finish
      | .handled nextState =>
          pure (.continue nextState remaining deferred)
  | .responseFailed _ detail true =>
      finishFailurePinned pc connection state (.invalidEvent detail) deferred
      pure .finish
  | .sinkReady readyStreamId =>
      let found ← LeanIn.Runtime.PinnedConn.liftIO
        (findSinkRuntimeIO connection readyStreamId)
      match found with
      | none => pure (.continue state remaining deferred)
      | some runtime =>
          let progressed ← processSinkReadyPinned pc connection runtime state
          match progressed with
          | .failed failedState error =>
              finishFailurePinned pc connection failedState error deferred
              pure .finish
          | .done nextState =>
              LeanIn.Runtime.PinnedConn.liftIO
                (flushWaitingCreditsIO connection nextState)
              pure (.continue nextState remaining deferred)
  | .responseStreamHead headStreamId headStatus headHeaders headTrailers producer =>
      LeanIn.Runtime.PinnedConn.liftIO
        (telemetryRecordStatusIO connection headStreamId headStatus)
      let stepped ← stepInlineServerEventPinned pc connection state
        (.responseHead headStreamId headStatus headHeaders false)
      match stepped.2 with
      | some error =>
          finishFailurePinned pc connection stepped.1 error deferred
          pure .finish
      | .none =>
          match Http.H2.Server.State.streamActive stepped.1 headStreamId with
          | Bool.true =>
              let _ ← ensureInlineEventsPinned pc connection
              LeanIn.Runtime.PinnedConn.liftIO
                (installSinkStreamIO connection headStreamId headTrailers producer)
              LeanIn.Runtime.PinnedConn.liftIO
                (flushWaitingCreditsIO connection stepped.1)
              pure (.continue stepped.1 remaining deferred)
          | Bool.false => pure (.continue stepped.1 remaining deferred)
  | .responseCreditRequest streamId =>
      LeanIn.Runtime.PinnedConn.liftIO
        (handleCreditRequestIO connection state streamId)
      pure (.continue state remaining deferred)
  | .responseBatch batchStreamId batchStatus batchHeaders batchBody =>
      LeanIn.Runtime.PinnedConn.liftIO
        (telemetryRecordStatusIO connection batchStreamId batchStatus)
      let batchEvents : List Http.H2.Server.Event :=
        .responseHead batchStreamId batchStatus batchHeaders false
          :: inlineCompleteChunkEvents batchStreamId #[batchBody]
      let stepped ← performEventBatchPinned pc connection state batchEvents
      match stepped.2 with
      | some error =>
          finishFailurePinned pc connection stepped.1 error deferred
          pure .finish
      | .none =>
          LeanIn.Runtime.PinnedConn.liftIO
            (stageNoteOwnerEvent connection.stage? connection.streamsRef
              connection.inlineStateCell event)
          pure (.continue stepped.1 remaining deferred)
  | .bodyConsumed streamId octets =>
      let stepped ← stepInlineServerEventPinned pc connection state
        (.bodyConsumed streamId octets)
      match stepped.2 with
      | some error =>
          finishFailurePinned pc connection stepped.1 error deferred
          pure .finish
      | .none => pure (.continue stepped.1 remaining deferred)
  | .responseHead streamId status headers endStream =>
      LeanIn.Runtime.PinnedConn.liftIO
        (telemetryRecordStatusIO connection streamId status)
      let stepped ← stepInlineServerEventPinned pc connection state
        (.responseHead streamId status headers endStream)
      match stepped.2 with
      | some error =>
          finishFailurePinned pc connection stepped.1 error deferred
          pure .finish
      | .none =>
          LeanIn.Runtime.PinnedConn.liftIO
            (stageNoteOwnerEvent connection.stage? connection.streamsRef
              connection.inlineStateCell event)
          pure (.continue stepped.1 remaining deferred)
  | .responseChunk streamId piece last =>
      let stepped ← stepInlineServerEventPinned pc connection state
        (.responseChunk streamId piece last)
      match stepped.2 with
      | some error =>
          finishFailurePinned pc connection stepped.1 error deferred
          pure .finish
      | .none =>
          LeanIn.Runtime.PinnedConn.liftIO
            (stageNoteOwnerEvent connection.stage? connection.streamsRef
              connection.inlineStateCell event)
          pure (.continue stepped.1 remaining deferred)
  | .responseTrailers streamId trailers =>
      let stepped ← stepInlineServerEventPinned pc connection state
        (.responseTrailers streamId trailers)
      match stepped.2 with
      | some error =>
          finishFailurePinned pc connection stepped.1 error deferred
          pure .finish
      | .none =>
          LeanIn.Runtime.PinnedConn.liftIO
            (stageNoteOwnerEvent connection.stage? connection.streamsRef
              connection.inlineStateCell event)
          pure (.continue stepped.1 remaining deferred)
  | .bytes _ =>
      finishFailurePinned pc connection state
        (.invalidEvent "the byte event reached the inline event handler") deferred
      pure .finish
  | .eof _ =>
      finishFailurePinned pc connection state
        (.invalidEvent "the end-of-stream event reached the inline event handler") deferred
      pure .finish

/-- The inline connection's Pinned owner-lane protocol loop: process complete frames, drain ready
inline handlers, advance owner-lane response pumps, and wait for the next direct read when the
connection has no off-owner work, or for the next targeted `LaneHandoff.Mpsc` handoff event
(socket bytes or an off-owner completion) once its ring exists. Direct reads go through the
`PinnedConn.state` snapshot plus the v0.30 eager `recvOnDeliverRoute` / `recvWithPinned` paths;
the handler-deferred and pump completion handoffs use the bounded connection-local await path, not
a `StreamJob` queue. -/
private partial def inlineConnectionLoopPinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (buffer : ByteArray) (deferred : Array (UInt32 × String)) :
    LeanIn.Runtime.Pinned Unit := do
  let progress ← processFramesPinned pc connection state buffer
  match progress with
  | .failed failedState failureError =>
      finishFailurePinned pc connection failedState failureError deferred
  | .needMore currentState remaining =>
      let flushed ← flushDeferredFailuresPinned pc connection currentState deferred
      match flushed with
      | .failed flushError flushDeferred =>
          finishFailurePinned pc connection currentState flushError flushDeferred
      | .ok flushedState flushedDeferred =>
          let drained ← drainInlinePinned pc connection flushedState flushedDeferred
          match drained with
          | .failed drainedState drainedDeferred drainedError =>
              finishFailurePinned pc connection drainedState drainedError drainedDeferred
          | .done drainedState drainedDeferred =>
              let advanced ← advanceInlinePumpsPinned pc connection drainedState
              match advanced with
              | .error advancedError =>
                  finishFailurePinned pc connection drainedState advancedError drainedDeferred
              | .ok advancedState =>
                  let inline ← LeanIn.Runtime.PinnedConn.liftIO
                    (LeanIn.Runtime.OwnerLaneCell.get connection.inlineStateCell)
                  match inline.eventsRing with
                  | none =>
                      let read ← readInlineConnectionPinned connection
                      match read with
                      | .bytes chunk =>
                          inlineConnectionLoopPinned pc connection advancedState
                            (appendBytes remaining chunk) drainedDeferred
                      | .eof eofDetail =>
                          let error : Http.H2.Server.ServerError :=
                            .transport (match eofDetail with
                              | none => .closed
                              | some text => .readFailed text)
                          finishFailurePinned pc connection advancedState error drainedDeferred
                  | some events =>
                      let event? ← recvEventRingPinned pc connection events
                      match event? with
                      | none =>
                          finishFailurePinned pc connection advancedState
                            (.transport .closed) drainedDeferred
                      | some (.bytes chunk) =>
                          inlineConnectionLoopPinned pc connection advancedState
                            (appendBytes remaining chunk) drainedDeferred
                      | some (.eof eofDetail) =>
                          let error : Http.H2.Server.ServerError :=
                            .transport (match eofDetail with
                              | none => .closed
                              | some text => .readFailed text)
                          finishFailurePinned pc connection advancedState error drainedDeferred
                      | some event =>
                          let step ← connectionEventPinned pc connection advancedState remaining
                            drainedDeferred event
                          match step with
                          | .finish => pure ()
                          | .continue nextState nextBuffer nextDeferred =>
                              inlineConnectionLoopPinned pc connection nextState nextBuffer
                                nextDeferred

/-- The inline connection's one long-lived Pinned computation: read and validate the client
handshake directly on the owner lane and run the inline protocol loop. -/
private def inlineConnectionCorePinned (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime)
    (serverSettings : Http.H2.ServerSettings) :
    LeanIn.Runtime.Pinned Unit := do
  let handshake ← readHandshakePinned pc connection serverSettings connection.initialPrefix
  match handshake with
  | .error error =>
      let state : Http.H2.Server.State :=
        Http.H2.Server.initialState serverSettings {}
      finishFailurePinned pc connection state error #[]
  | .ok accepted =>
      let client : Http.H2.Server.ClientSettings := accepted.1
      let rest : ByteArray := accepted.2
      let state : Http.H2.Server.State :=
        Http.H2.Server.initialState serverSettings client
      inlineConnectionLoopPinned pc connection state rest #[]

/-- What preparing the owner-lane event wait produced for the selected dispatch: the state and
deferred failures to continue with, or the connection-level failure with the entries queued at
that point. -/
private inductive EventWaitReady where
  | ready (state : Http.H2.Server.State) (deferred : Array (UInt32 × String))
  | failed (state : Http.H2.Server.State) (deferred : Array (UInt32 × String))
      (error : Http.H2.Server.ServerError)

/-- Run the dispatch-selected owner-lane work before waiting for the next connection event: under
`.inline`, drain buffered request-body credits and every ready inline handler on the owner lane;
under `.mailbox`, there is no owner-lane handler work to drain. -/
private async def prepareEventWaitMachine (u : Unit)
    (pc : LeanIn.Runtime.PinnedConn) (connection : ConnectionRuntime)
    (state : Http.H2.Server.State) (deferred : Array (UInt32 × String)) :
    EventWaitReady := do
  let _unused := u
  return (.ready state deferred)

/-- The mailbox connection's compiled owner-lane protocol loop: scan the buffer, wait for the next
event when no frame is complete, apply handler events through the pure core, and perform every
returned action. Inline connections run their Pinned owner-lane loop instead. -/
private async def connectionLoopMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime) (state : Http.H2.Server.State)
    (buffer : ByteArray) (deferred : Array (UInt32 × String)) : Unit := do
  let _unused := pc
  let progress : FrameProgress :=
    await (processFramesMachine.run pc connection state buffer)
  match progress with
  | .failed failureStateValue failureErrorValue =>
      let failedState : Http.H2.Server.State := failureStateValue
      let failureError : Http.H2.Server.ServerError := failureErrorValue
      await (finishFailureMachine.run () pc connection failedState failureError deferred)
      return ()
  | .needMore currentStateValue remainingValue =>
      let currentState : Http.H2.Server.State := currentStateValue
      let remaining : ByteArray := remainingValue
      let flushed : FlushOutcome :=
        await (flushDeferredFailuresMachine.run pc connection currentState deferred)
      match flushed with
      | .failed flushErrorValue flushDeferredValue =>
          let flushError : Http.H2.Server.ServerError := flushErrorValue
          let flushDeferred : Array (UInt32 × String) := flushDeferredValue
          await (finishFailureMachine.run () pc connection currentState flushError flushDeferred)
          return ()
      | .ok flushedStateValue flushedDeferredValue =>
          let flushedState : Http.H2.Server.State := flushedStateValue
          let flushedDeferred : Array (UInt32 × String) := flushedDeferredValue
          let prepared : EventWaitReady :=
            await (prepareEventWaitMachine.run () pc connection flushedState flushedDeferred)
          match prepared with
          | .failed preparedState preparedDeferred preparedError =>
              await (finishFailureMachine.run () pc connection preparedState preparedError
                preparedDeferred)
              return ()
          | .ready preparedState preparedDeferred =>
              let step : LoopStep :=
                await (connectionEventMachine.run pc connection preparedState remaining
                  preparedDeferred)
              match step with
              | .finish => return ()
              | .continue nextState nextBuffer nextDeferred =>
                  let state := nextState
                  let buffer := nextBuffer
                  let deferred := nextDeferred
                  recurse

/-- The mailbox connection's one long-lived compiled machine: spawn the connection reader as a
compiled child on the owner lane, read and validate the client handshake from the reader's event
channel, and run the mailbox owner-lane protocol loop. Inline connections run the Pinned
`inlineConnectionCorePinned` instead. -/
private async def connectionMachine (pc : LeanIn.Runtime.PinnedConn)
    (connection : ConnectionRuntime)
    (serverSettings : Http.H2.ServerSettings)
    (events : LeanIn.Task.Sync.Channel ServerEvent) : Unit := do
  let _readerCell : LeanIn.Runtime.RawCell (Except IO.Error Unit) :=
    await (readerLoopMachine.spawn connection.push pc connection.push events
      connection.clock connection.readControls)
  let handshake : Except Http.H2.Server.ServerError
      (Http.H2.Server.ClientSettings × ByteArray) :=
    await (readHandshakeMachine.run pc connection serverSettings connection.initialPrefix)
  match handshake with
  | .error error =>
      let state : Http.H2.Server.State :=
        Http.H2.Server.initialState serverSettings {}
      await (finishFailureMachine.run () pc connection state error #[])
      return ()
  | .ok accepted =>
      let client : Http.H2.Server.ClientSettings := accepted.1
      let rest : ByteArray := accepted.2
      let state : Http.H2.Server.State :=
        Http.H2.Server.initialState serverSettings client
      await (connectionLoopMachine.run pc connection state rest #[])
      return ()

/-- Serve one accepted HTTP/2 connection's protocol loop on its owner lane over an established
`ConnectionIo` byte seam, returning the loop outcome after its cleanup. The raw inline mode passes
the existing owner-lane verbs through `ConnectionIo.rawInline`; the TLS route passes its
per-connection session seam. -/
private def serveConnectionRuntime {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context)
    (handler? : Option (H2TrailerStreamingHandler Context))
    (sinkHandler? : Option (H2ResponsePlanHandler Context))
    (onFailure : H2Failure → IO Unit) (options : H2Options)
    (liveOwnerHandler : Bool)
    (pc : LeanIn.Runtime.PinnedConn)
    (hooks : LeanIn.Runtime.Hooks)
    (stage? : Option StageConnection)
    (io : ConnectionIo)
    (clock : LeanIn.Runtime.Clock)
    (readControls : LeanIn.Runtime.PinnedRecvControls)
    (initialPrefix : ByteArray := ByteArray.empty) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let boundOutcome ← (LeanIn.Runtime.PinnedConn.route pc).run
    (fun pc' => (pure pc' : LeanIn.Task.EAsync IO.Error LeanIn.Runtime.PinnedConn))
  let boundPc ← match boundOutcome with
    | .ok boundPc => pure boundPc
    | .error error => throw error
  let events? : Option (LeanIn.Task.Sync.Channel ServerEvent) ←
    match options.dispatch with
    | .mailbox =>
        let events ← LeanIn.Runtime.PinnedConn.liftIO
          (LeanIn.Task.Sync.Channel.new ServerEvent eventChannelCapacity)
        pure (some events)
    | .inline => pure none
  let streamsRef ← LeanIn.Runtime.PinnedConn.liftIO
    (IO.mkRef (#[] : Array StreamRuntime))
  let inlineStateCell ← LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.OwnerLaneCell.new ({} : InlineState))
  let inlineHandlerCell ← LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.OwnerLaneCell.new InlineHandlerState.idle)
  let sinkStreamsRef ← LeanIn.Runtime.PinnedConn.liftIO
    (IO.mkRef (#[] : Array H2SinkStreamRuntime))
  let ownerTid ← LeanIn.Runtime.PinnedConn.liftIO (IO.getTID : IO UInt64)
  let push := ownerPush boundPc
  let blockingCtx ← LeanIn.Runtime.PinnedConn.liftIO
    ((LeanIn.Runtime.PinnedConn.route boundPc).newOpCtx push)
  let handlerLive ← LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.AtomicUInt64.new 0)
  LeanIn.Runtime.PinnedConn.liftIO
    (LeanIn.Runtime.AtomicUInt64.storeRelease handlerLive 1)
  let handlerCancel ← LeanIn.Runtime.PinnedConn.liftIO LeanIn.Task.Cancel.new
  let handlerCtx := (LeanIn.Runtime.PinnedConn.route boundPc).opCtx handlerCancel push
  let sharedPush := LeanIn.Runtime.sharedPush executor
  let routeHandler : H2Request → LeanIn.Task.EAsync IO.Error H2Response :=
    match handler? with
    | some handler => fun request => handler context request
    | none => fun _ =>
        (pure { head := { status := { code := 500 } } } :
          LeanIn.Task.EAsync IO.Error H2Response)
  let routeSinkHandler? : Option (H2Request → LeanIn.Task.EAsync IO.Error H2ResponsePlanResult) :=
    match sinkHandler? with
    | some sinkHandler => some (fun request => sinkHandler context request)
    | none => none
  let spawnWorkerHandle : LeanIn.Task.Async (Except IO.Error Unit) →
      IO (LeanIn.Task.Task (Except IO.Error Unit)) :=
    fun work => LeanIn.Runtime.spawnShared executor work
  let spawnWorker : LeanIn.Task.Async (Except IO.Error Unit) → IO Unit :=
    fun work => do
      let _ ← spawnWorkerHandle work
      pure ()
  let telemetryTable ← LeanIn.Runtime.PinnedConn.liftIO
    (Std.Mutex.new ({} : Std.HashMap UInt32 H2StreamTelemetryState))
  let connection : ConnectionRuntime :=
    { handler := routeHandler, sinkHandler? := routeSinkHandler?,
      pool := pool, hooks := hooks, dispatch := options.dispatch, io := io
      initialPrefix := initialPrefix
      inlineResponsePrefetch :=
        options.dispatch == .inline && options.inlineResponsePrefetch
      liveOwnerHandler := liveOwnerHandler
      events := events?, streamsRef := streamsRef,
      inlineStateCell := inlineStateCell, inlineHandlerCell := inlineHandlerCell,
      sinkStreamsRef := sinkStreamsRef,
      handlerCtx := handlerCtx, blockingCtx := blockingCtx,
      ownerTid := ownerTid, handlerLive := handlerLive,
      stage? := stage?, onFailure := onFailure,
      telemetry := options.telemetry,
      routeTemplateResolver := options.routeTemplate,
      streamLocalFactory := options.streamLocal,
      serverTelemetry := options.serverTelemetry,
      telemetryTable := telemetryTable,
      clock := clock, readControls := readControls
      push := push, sharedPush := sharedPush, spawnWorker := spawnWorker,
      spawnWorkerHandle := spawnWorkerHandle }
  let cleanup : IO Unit := do
    LeanIn.Runtime.AtomicUInt64.storeRelease handlerLive 0
    let inline ← LeanIn.Runtime.OwnerLaneCell.get inlineStateCell
    for cursorCell in inline.cursorCells.values do
      LeanIn.Runtime.OwnerLaneCell.destroy cursorCell
    match inline.eventsRing with
    | some ring => LeanIn.Runtime.LaneHandoff.Mpsc.destroy ring
    | none => pure ()
    LeanIn.Runtime.OwnerLaneCell.destroy inlineStateCell
    LeanIn.Runtime.OwnerLaneCell.destroy inlineHandlerCell
    match stage? with
    | some stage => LeanIn.Runtime.OwnerLaneCell.destroy stage.readNs
    | none => pure ()
    finalizeResidualTelemetryIO connection
  let closeSinks : IO Unit := do
    match connection.sinkHandler? with
    | some _ =>
        let sinks ← connection.sinkStreamsRef.get
        if !sinks.isEmpty then do
          for runtime in sinks do
            closeSinkRuntimeIO connection runtime true
          connection.sinkStreamsRef.set #[]
    | none => pure ()
  match options.dispatch with
  | .inline =>
      let outcome : Except IO.Error Unit ←
        try
          let _ ← inlineConnectionCorePinned boundPc connection options.serverSettings
          pure (.ok ())
        catch error => pure (.error error)
      match outcome with
      | .ok () =>
          LeanIn.Runtime.PinnedConn.liftIO cleanup
          pure (.ok ())
      | .error error => do
          LeanIn.Runtime.PinnedConn.liftIO closeSinks
          LeanIn.Runtime.PinnedConn.liftIO cleanup
          pure (.error error)
  | .mailbox =>
      let events ← LeanIn.Runtime.PinnedConn.liftIO (requireEvents connection)
      let run : LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
        runPinnedMachine pc (fun pc' taskLocal done abort =>
          connectionMachine.runWithAbort pc' taskLocal connection options.serverSettings
            events done abort)
      let outcome ← run
      match outcome with
      | .ok () =>
          LeanIn.Runtime.PinnedConn.liftIO cleanup
          pure (.ok ())
      | .error error => do
          LeanIn.Runtime.PinnedConn.liftIO closeSinks
          LeanIn.Runtime.PinnedConn.liftIO cleanup
          pure (.error error)

/-- Serve one accepted HTTP/2 connection on its owner lane: create the connection's bookkeeping
state and launch its one long-lived machine through the connection route. An inline connection
creates no event channel; it runs the Pinned inline core with direct owner-lane reads and a
lazily created targeted event handoff only when off-owner work needs one. -/
private def serveConnectionWithHandlers {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context)
    (handler? : Option (H2TrailerStreamingHandler Context))
    (sinkHandler? : Option (H2ResponsePlanHandler Context))
    (onFailure : H2Failure → IO Unit) (options : H2Options)
    (liveOwnerHandler : Bool)
    (onAccepted? : Option (Option Nat → IO Unit))
    (instrument? : Option StageInstrument)
    (pc : LeanIn.Runtime.PinnedConn)
    (initialPrefix : ByteArray := ByteArray.empty) : LeanIn.Runtime.Pinned Unit := do
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      LeanIn.Runtime.PinnedConn.liftIO (observe loop?)
  let (hooks, stage?) ← LeanIn.Runtime.PinnedConn.liftIO do
    let hooks ← LeanIn.Runtime.Hooks.new
    match instrument? with
    | none => pure (hooks, (none : Option StageConnection))
    | some instrument =>
        let stage ← instrument.beginConnection
        pure (hooks, some stage)
  let clock := options.readControls.clock?.getD (LeanIn.Runtime.Clock.live hooks)
  let readControls : LeanIn.Runtime.PinnedRecvControls :=
    { size := 65536
      deadline := options.readControls.readDeadline?
      stop := options.readControls.stop? }
  let controlledReads :=
    options.readControls.clock?.isSome ||
      options.readControls.readDeadline?.isSome ||
      options.readControls.stop?.isSome
  let io := ConnectionIo.rawInline pc controlledReads
  match ← serveConnectionRuntime executor pool context handler? sinkHandler? onFailure options
      liveOwnerHandler pc hooks stage? io clock readControls initialPrefix with
  | .ok () => pure ()
  | .error error => throw error

/-- Serve one already-handshaken HTTP/2-over-TLS connection's inline protocol core on its owner
lane: run the shared H2 connection runtime over the TLS seam, send the write-half shutdown on
normal completion, and return the typed seam failure for the caller to report. -/
private def serveEstablishedTlsH2 {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context)
    (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (pc : LeanIn.Runtime.PinnedConn)
    (hooks : LeanIn.Runtime.Hooks)
    (stage? : Option StageConnection)
    (io : ConnectionIo)
    (clock : LeanIn.Runtime.Clock)
    (readControls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except IO.Error (Option ServerTlsFailure)) := do
  match ← serveConnectionRuntime executor pool context (some handler) none onFailure
      options false pc hooks stage? io clock readControls with
  | .ok () =>
      match ← ConnectionIo.shutdown io with
      | .ok () => pure (.ok (← ConnectionIo.takeFailure? io))
      | .error failure =>
          let recorded? ← ConnectionIo.takeFailure? io
          pure (.ok (some (recorded?.getD
            (match failure with
              | .transport error => .transport error
              | .tls failure => failure))))
  | .error error =>
      let recorded? ← ConnectionIo.takeFailure? io
      match recorded? with
      | some failure => pure (.ok (some failure))
      | none => pure (.error error)

/-- Internal: serve one already-handshaken HTTP/2-over-TLS streaming-sink connection's inline
protocol core on its owner lane: run the shared H2 connection runtime with the streaming-sink
handler shape over the TLS seam, send the write-half shutdown on normal completion, and return the
typed seam failure for the caller to report. `options` (dispatch, read controls, legacy telemetry,
route template, stream-local factory and `serverTelemetry`) and `onFailure` are forwarded unchanged;
no stage instrument is created. -/
def serveEstablishedTlsH2Sink {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context)
    (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (pc : LeanIn.Runtime.PinnedConn)
    (hooks : LeanIn.Runtime.Hooks)
    (io : ConnectionIo)
    (clock : LeanIn.Runtime.Clock)
    (readControls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except IO.Error (Option ServerTlsFailure)) := do
  match ← serveConnectionRuntime executor pool context none (some handler) onFailure
      options false pc hooks none io clock readControls with
  | .ok () =>
      match ← ConnectionIo.shutdown io with
      | .ok () => pure (.ok (← ConnectionIo.takeFailure? io))
      | .error failure =>
          let recorded? ← ConnectionIo.takeFailure? io
          pure (.ok (some (recorded?.getD
            (match failure with
              | .transport error => .transport error
              | .tls failure => failure))))
  | .error error =>
      let recorded? ← ConnectionIo.takeFailure? io
      match recorded? with
      | some failure => pure (.ok (some failure))
      | none => pure (.error error)

/-- Serve one accepted HTTP/2-over-TLS connection on its owner lane: create the per-connection
server session through the byte seam, run the handshake under `handshakeDeadline?` and the route's
read controls, require the selected ALPN protocol to be `h2`, run the same inline H2 protocol core
over the TLS seam, send the write-half shutdown on normal completion, free the session on every
path, and report at most one typed TLS failure through `onTlsFailure`. A refusal or failure stays
connection-local, so the route keeps accepting and sibling connections continue. -/
private def serveTlsConnection {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context)
    (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (tlsContext : ServerTlsContext)
    (options : H2Options)
    (instrument? : Option StageInstrument)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let (hooks, stage?) ← LeanIn.Runtime.PinnedConn.liftIO do
    let hooks ← LeanIn.Runtime.Hooks.new
    match instrument? with
    | none => pure (hooks, (none : Option StageConnection))
    | some instrument =>
        let stage ← instrument.beginConnection
        pure (hooks, some stage)
  let clock := options.readControls.clock?.getD (LeanIn.Runtime.Clock.live hooks)
  let readControls : LeanIn.Runtime.PinnedRecvControls :=
    { size := 65536
      deadline := options.readControls.readDeadline?
      stop := options.readControls.stop? }
  let dropStage : LeanIn.Runtime.Pinned Unit :=
    match stage? with
    | some stage =>
        LeanIn.Runtime.PinnedConn.liftIO
          (LeanIn.Runtime.OwnerLaneCell.destroy stage.readNs)
    | none => pure ()
  match ← ConnectionIo.acceptTls tlsContext pc clock readControls with
  | .error failure =>
      dropStage
      LeanIn.Runtime.PinnedConn.liftIO (onTlsFailure failure)
  | .ok io =>
      let outcome : Except IO.Error (Option ServerTlsFailure) ←
        try
          match ← ConnectionIo.handshake io clock readControls
              (ServerTlsContext.handshakeDeadline? tlsContext) with
          | .error failure => pure (.ok (some failure))
          | .ok () =>
              let selected ← ConnectionIo.selectedAlpn io
              if selected != some "h2" then
                pure (.ok (some (.unsupportedAlpn selected)))
              else
                serveEstablishedTlsH2 executor pool context handler onFailure options pc hooks
                  stage? io clock readControls
        catch error =>
          pure (.error error)
      ConnectionIo.free io
      dropStage
      match outcome with
      | .ok none => pure ()
      | .ok (some failure) =>
          LeanIn.Runtime.PinnedConn.liftIO (onTlsFailure failure)
      | .error error => throw error

/-- Serve one accepted HTTP/2 connection with the trailer-aware handler shape. -/
private def serveConnection {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context) (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit) (options : H2Options)
    (onAccepted? : Option (Option Nat → IO Unit))
    (instrument? : Option StageInstrument)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit :=
  serveConnectionWithHandlers executor pool context (some handler) none onFailure options false
    onAccepted? instrument? pc

/-- Serve one accepted HTTP/2 connection with the streaming response-plan handler shape. -/
private def serveConnectionSink {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context) (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit) (options : H2Options)
    (liveOwnerHandler : Bool)
    (onAccepted? : Option (Option Nat → IO Unit))
    (instrument? : Option StageInstrument)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit :=
  serveConnectionWithHandlers executor pool context none (some handler) onFailure options
    liveOwnerHandler onAccepted? instrument? pc

/-- Internal: serve one already-accepted HTTP/2 streaming-sink connection whose initial protocol
bytes are supplied in `initialPrefix`, consumed in wire order before any socket read on both
`.inline` and `.mailbox` dispatch. The unified route observes `onAccepted?` itself before protocol
selection, so this bridge suppresses it, runs no stage instrument, and forwards `options`
(including dispatch, read controls, legacy telemetry, route template, stream-local factory and
`serverTelemetry`) and `onFailure` to the shared connection runtime. -/
def serveUnifiedConnectionSink {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context) (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit) (options : H2Options)
    (liveOwnerHandler : Bool)
    (initialPrefix : ByteArray)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit :=
  serveConnectionWithHandlers executor pool context none (some handler) onFailure options
    liveOwnerHandler none none pc initialPrefix

/-- Serve one accepted HTTP/2-over-TLS connection with the trailer-aware handler shape. -/
private def serveTlsConnectionWithHandler {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (context : Context) (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit) (onTlsFailure : ServerTlsFailure → IO Unit)
    (tlsContext : ServerTlsContext) (options : H2Options)
    (instrument? : Option StageInstrument)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit :=
  serveTlsConnection executor pool context handler onFailure onTlsFailure tlsContext options
    instrument? pc

end H2Internal

/-- The H2 routes' response-source blocking-pool width: bounded at 16 so more than four
independent long-lived streaming responses each keep a pool worker for their source open and pull
while siblings progress; H1 routes keep their own width. -/
private def serveH2SharedPoolWidth : Nat := 16

/-- Run one H2 pinned group-carrier route with the H2-owned blocking pool: create the route's
hooks and blocking pool at `serveH2SharedPoolWidth`, start `LeanIn.Runtime.serveGroupCarriers`
with `count?`, `forceHandoff` and `announce` passed through unchanged, shut the pool down once the
group returns, and shut it down before rethrowing a failing group start. The inner outcome is the
group route's typed result unchanged. -/
private def serveH2GroupCarriersPinned {cap : Nat}
    (executor : LeanIn.Runtime.Executor cap) (p : Nat)
    (address : Std.Net.SocketAddress) (count? : Option Nat) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (body : LeanIn.Runtime.BlockingPool → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new serveH2SharedPoolWidth
  try
    let result ← LeanIn.Runtime.serveGroupCarriers executor hooks p address count?
      forceHandoff announce (body pool)
    pool.shutdownAndWait
    pure result
  catch error => do
    pool.shutdownAndWait
    throw error

namespace H2Internal

/-- Internal: run one unified group-carrier route over the H2-owned width-16 blocking pool: create
the route's hooks and pool, start one `LeanIn.Runtime.serveGroupCarriers` listener passing
`count?`, `forceHandoff` and `announce` through unchanged, deliver the pool and each accepted
connection to `body`, and shut the pool down once the group returns or rethrow after shutting it
down when the group start fails. No stage instrument is created or dumped. -/
def serveUnifiedGroup {cap : Nat}
    (executor : LeanIn.Runtime.Executor cap) (p : Nat)
    (address : Std.Net.SocketAddress) (count? : Option Nat) (forceHandoff : Bool)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
    (body : LeanIn.Runtime.BlockingPool → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2GroupCarriersPinned executor p address count? forceHandoff announce body

end H2Internal

/-- Shared group-route internals for the trailer-aware and existing HTTP/2 entry points: start and
dump the stage instrument, run `serveH2GroupCarriersPinned` with the H2 response-source pool, and
serve each accepted connection with the trailer-aware handler shape. The existing
`H2StreamingHandler` routes adapt their handler through `adaptH2StreamingHandler`; the
trailer-aware routes pass theirs directly. -/
private def serveH2CarrierGroupPinnedStreamingWith {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let instrument ← H2Internal.StageInstrument.start
  let result ←
    try
      serveH2GroupCarriersPinned executor p address count? forceHandoff announce (fun pool pc =>
        H2Internal.serveConnection executor pool handlerContext handler onFailure options
          onAccepted? instrument pc)
    catch error =>
      H2Internal.StageInstrument.dump instrument
      throw error
  H2Internal.StageInstrument.dump instrument
  pure result

/-- Serve HTTP/2 on LeanIn's pinned group-carrier route. The group binds `address` on `p`
carriers of `executor`, and every accepted connection is a `PinnedConn` body owned by the loop
that accepted it. One connection owns the HTTP/2 protocol on its owner lane, answering the
client's connection preface and initial SETTINGS with the server's SETTINGS and SETTINGS
acknowledgement and reading frames in wire order through the pure `Http.H2.Server` core. Under
`.mailbox` a long-lived compiled connection machine, reader child and event channel run the loop
and write batches through awaited `PinnedConn.sendAsync`/`PinnedConn.sendAllAsync`; under
`.inline` a Pinned-native owner-lane loop reads directly with `PinnedConn.recvOnDeliverRoute`
(or `PinnedConn.recvWithPinned` only for caller read controls) and writes batches through
`PinnedConn.send`/`PinnedConn.sendAll`. Only the owner writes.
`options.dispatch` selects how each request stream's handler work runs. Under the default
`.mailbox`, a bodyful request stream's handler work is offered to that stream's bounded mailbox as
an `H2WorkItem` implementing `Dispatch.MailboxJob`, with a single receiving computation per
stream; the owner offers with `trySend` only, and a stalled worker's stream withholds its receive
credit instead of parking the owner. A bodyless request stream (head with `END_STREAM`) takes a
direct worker task instead: no per-stream mailbox channel, work item, pending queue or close drain
is created, its body reader constantly reports `.end`, and the owner spawns that one worker task at
the complete-frame-batch delivery flush so a reset in the same batch retires the stream before its
handler starts, keeping the handler off the owner lane and concurrent across bodyless streams.
Under `.inline`, no per-stream mailbox channel, per-stream handler worker
computation, or channel work item is created: the owner buffers the request body on its lane
(reporting each buffered piece as consumed) and, once the request side is complete —
immediately for a bodyless request — runs the handler computation on the connection's owner lane,
so the next inline stream's handler starts only after the previous one returns. Request body
pieces carry the core's cumulative stream offsets and the body cursor asserts contiguity. A
response body source's IO work runs on the route's H2 blocking pool (width `serveH2SharedPoolWidth`
= 16, so more than four concurrent long-lived streaming responses progress) under both selections
except for an eligible attested eager response, which an inline route delivers directly from its
attested bytes on the owner lane and a mailbox route hands to the owner lane as one response
batch event stepped through the pure core as one action batch, with no reader open and no
blocking-pool hop on either selection. The `.mailbox` selection spawns one connection reader
child on the owner lane that feeds connection octets and off-owner work events through the
connection's event channel. The `.inline` selection reads directly on the owner lane and creates
no event channel or reader child on the fixed/eager path; a non-fast streaming response's body
pump runs on the owner lane with `BlockingPool.spawnBlockingDirect` continuations returning to
the owner lane, and the connection lazily creates one bounded targeted event handoff ring with an
owner-lane reader child only when an off-owner completion (or an inline sink producer wake)
needs one, so the owner keeps processing frames and observes a peer reset or GOAWAY during a
live response and drops the pump. On v0.34.1 the inline reader takes a point-in-time
`PinnedConn.state` snapshot and reads through the eager `PinnedConn.recvOnDeliverRoute`
(no-controls default) or `PinnedConn.recvWithPinned` (caller controls), each with its unchanged
fallback; `PinnedConn.readEvent` is not used for the default read because its fallback delegates
to `recvAsync`'s private mutex/condvar arbiter. The lazy handoff ring remains
`LaneHandoff.Mpsc` because it carries concurrent off-owner sink notifications plus owner-lane
reader/pump events with multi-waiter bounded backpressure, which the single-producer/single-owner
`StreamJob` does not provide; the existing per-stream `StreamJob` sink-operation queue is
unchanged. Mailbox native-ring/`StreamJob` adoption and the #302/#298/#316 mailbox and general
runtime residuals remain deferred, and the mailbox route keeps its existing
channel/task/spawn machinery. Every streaming response pump on either selection is
credit-aware and bounded: the owner computes the grant from
`Http.H2.Server.State.responseCredit` (bounded by
`Http.H2.Server.maxResponsePendingBytes`), so a zero or slow window backpressures the source at
the pending bound and a WINDOW_UPDATE or SETTINGS change that drains buffered bytes re-grants the
waiting pump. A mailbox pump requests response pending credit from the owner before pulling and
after every DATA chunk and blocks on its per-stream credit channel while credit is zero; an
inline pump slices on the owner lane with no per-stream credit channel. Reset, stream retirement,
GOAWAY and connection failure stop a pump with no further pull or send; the empty final DATA
chunk needs no credit, and the attested and prefetch fast paths stay one bounded action batch
without a credit request.

Failure policy: a handler or response-policy failure before any response byte is stream-local: it
resets only that stream with `RST_STREAM(INTERNAL_ERROR)` and writes no response bytes for it
while the connection keeps serving its other streams, whereas a body-source failure after the
response head has started is connection-level, not stream-local. A failure after a response
byte was produced, a malformed or oversized header block, a flow-control or frame refusal, or any
other connection-inconsistent event ends the connection: the route writes a GOAWAY carrying the
failure's mapped RFC 9113 error code before closing, applies `failAll` so each active bodyful
stream's mailbox is closed and drained, each active bodyless stream is marked reset and its
deferred worker task dropped, and each inline stream's pump is dropped, its cursor marked reset
and its owner-thread cursor cell destroyed, its runtime cleared, and a mailbox event channel is
closed or an inline targeted handoff ring is destroyed.
Every failure reaches the
required `onFailure` callback:
a stream-scoped `H2Failure.stream streamId detail` for
a stream-local failure and for each active stream's `failAll` outcome, and one
`H2Failure.connection detail` for the connection-level failure. On an inline route, a response body
source that strictly attests its exact eager bytes (`eagerBytes?` present and its declared
`length` equal to those bytes' size), at most `h2InlineResponseBufferLimit` octets long, on a
non-head-only response carrying no `Trailer` header field is delivered directly from those
attested bytes on the owner lane regardless of `inlineResponsePrefetch`, with no reader open and
no blocking-pool hop; its head and body chunk events are stepped through the pure core as one
action batch and framed in one write batch where flow control allows. Otherwise inline response
delivery streams by default: with `inlineResponsePrefetch := false` (the default) an inline
response body source that does not take the attested path writes HEADERS on the owner lane before
installing an owner-lane response pump that opens and pulls the source on the route's blocking
pool through owner-targeted `BlockingPool.spawnBlockingDirect` continuations to its terminal
`.end`, slices each piece under the current response buffer credit, and frames every non-empty
piece immediately as non-final DATA then the trailers or empty final chunk; a peer RST_STREAM or
GOAWAY processed by the owner retires the stream and drops the pump with no further DATA.
With `inlineResponsePrefetch := true` under `.inline` or the inline routes, such a body source
with an exact declared length at most `h2InlineResponseBufferLimit` and no `Trailer` header field
is drained in one blocking-pool action and its head and body are framed in one write batch where
flow control allows; an overrun frames the head, the collected pieces and the oversized piece as
non-final chunks in that batch and then installs the owner-lane streaming pump for the open
reader.
Head-only and bodyless responses send
the head with `END_STREAM` and never open the source; larger, unknown-length and trailer-bearing
inline responses keep the streaming machine, and a moved attestation whose declared length
disagrees with its eager bytes follows the non-attested inline path with its declared length. On
`.mailbox` dispatch, a response body source meeting the same strict attested
eligibility on a non-head-only final response is sent from the stream's worker to the owner lane
as one response batch event carrying the status, headers and attested bytes, and the owner steps
its head, its non-final body chunk and one empty final body chunk (just the empty final chunk for
empty bytes) through the pure core as one action batch, with no reader open and no blocking-pool
hop, so HEADERS/CONTINUATION and DATA
frames coalesce where flow control allows; non-attested mailbox responses keep the streaming
machine and ignore `inlineResponsePrefetch`. The route
is h2c only, with no admission bound; `handlerContext` is the caller's own value, `count?`,
`forceHandoff` and `announce` are the group startup controls `serveH1CarrierGroupPinnedStreaming` exposes. When `onAccepted?` is `some observe`,
each accepted connection calls public `PinnedConn.acceptedLoopId?` once on its owner lane and
passes the result to `observe` before that connection is served; `none` performs no observation
call. -/
def serveH2CarrierGroupPinnedStreaming {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingWith executor handlerContext p address
    (adaptH2StreamingHandler handler) onFailure options count? forceHandoff announce onAccepted?

/-- Serve HTTP/2 on LeanIn's pinned group-carrier route with a trailer-aware handler
(`H2TrailerStreamingHandler`). Every option, parameter, dispatch behavior, credit bound, failure
policy and callback is that of `serveH2CarrierGroupPinnedStreaming`; the difference is the
handler's `H2Response` return value, whose nonempty `trailers` are sent through the owner event
path (`ServerEvent.responseTrailers`) after the response body completes and framed by the pure
core as a trailing HEADERS block with `END_STREAM`, after all buffered body DATA drains under flow
control. A trailer-bearing response skips the attested and prefetch fast paths and uses the
generic streaming or bodyless-head path; a head-only response (HEAD method, a no-body status, or
205) with nonempty trailers fails before any response byte as a stream-local failure; a
trailer-free `H2Response` behaves exactly like `serveH2CarrierGroupPinnedStreaming`. -/
def serveH2CarrierGroupPinnedStreamingTrailers {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingWith executor handlerContext p address handler onFailure
    options count? forceHandoff announce onAccepted?

/-- Deprecated alias of `serveH2CarrierGroupPinnedStreaming`. -/
@[deprecated "use HttpServerLeanin.serveH2CarrierGroupPinnedStreaming" (since := "2026-12-20")]
def serveH2 {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreaming executor handlerContext p address handler onFailure
    options count? forceHandoff announce onAccepted?

/-- Shared inline group-route internals: fixed `.inline` dispatch over the trailer-aware handler
shape, with the inline options forwarded unchanged. -/
private def serveH2CarrierGroupPinnedStreamingInlineWith {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingWith executor handlerContext p address handler onFailure
    { serverSettings := options.serverSettings, dispatch := .inline,
      readControls := options.readControls,
      inlineResponsePrefetch := options.inlineResponsePrefetch,
      telemetry := options.telemetry,
      routeTemplate := options.routeTemplate,
      streamLocal := options.streamLocal,
      serverTelemetry := options.serverTelemetry }
    count? forceHandoff announce onAccepted?

/-- Serve HTTP/2 on LeanIn's pinned group-carrier route with a fixed inline handler dispatch: the
`h2-carrier-group-pinned-streaming-inline` serving shape. The group accepts on `p` carriers of `executor`, so every accepted
connection is a `PinnedConn` body owned by the loop that accepted it, and the route's handler
dispatch is fixed `.inline`: no per-stream mailbox channel, per-stream handler worker computation,
or channel work item is created, the connection's owner lane buffers the request body and runs
each stream's handler first step itself, and within one connection the next inline stream's
handler starts only after the previous one returns (a suspended handler uses the connection-local
bounded owner-lane handoff); a non-fast streaming response's owner-lane body pump pulls its source
through blocking-pool continuations that return to the owner lane, so the owner observes peer
resets during a live response and >4 concurrent long-lived streaming responses progress on the
width-16 H2 blocking pool. The fixed/eager inline path creates no event channel or reader child;
an inline connection lazily creates one bounded targeted event handoff ring (`LaneHandoff.Mpsc`,
not `StreamJob`, because the ring serves concurrent off-owner sink wake and owner-lane reader
events with multi-waiter backpressure) and owner-lane reader only when an off-owner completion or
sink producer wake needs one. Inline reads take a zero-lock `PinnedConn.state` snapshot and use
the v0.30 eager `PinnedConn.recvOnDeliverRoute` (default) or `PinnedConn.recvWithPinned`
(caller-controlled) with their unchanged fallbacks; `PinnedConn.readEvent` is not used for the
default read. The route is
`serveH2CarrierGroupPinnedStreaming` with `dispatch := .inline`;
`H2InlineOptions` carries the advertised `serverSettings`, the connection reader's
`readControls`, the `inlineResponsePrefetch` fast-path opt-in for non-attested response body
sources (an eligible attested eager response is delivered directly on the owner lane regardless of
the option; `false` streams other non-head-only body sources, `true` prefetches eligible body
sources not taking the attested path), and the inert-by-default telemetry seam: `telemetry`,
`routeTemplate`, `streamLocal` and the additive start/complete `serverTelemetry`, forwarded
unchanged from `H2InlineOptions` into the connection
route, so a mailbox dispatch is unrepresentable. Connection
machine, reader, writer, body
cursors, failure policy, blocking-pool response sources, stage instrument, and the `count?`,
`forceHandoff` and `announce` group startup controls are those of `serveH2CarrierGroupPinnedStreaming` unchanged, and
`onAccepted?` carries the same optional accepted-connection observation. -/
def serveH2CarrierGroupPinnedStreamingInline {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingInlineWith executor handlerContext p address
    (adaptH2StreamingHandler handler) onFailure options count? forceHandoff announce
    onAccepted?

/-- Serve HTTP/2 with a fixed inline handler dispatch and a trailer-aware handler
(`H2TrailerStreamingHandler`). Every option, parameter, inline dispatch behavior, handler-start
serialization, credit bound and failure policy is that of
`serveH2CarrierGroupPinnedStreamingInline`; the handler's `H2Response.trailers`, when nonempty, are
sent through the owner event path after the body completes (or after the head for a bodyless
response) and framed by the pure core as a trailing HEADERS block with `END_STREAM`, after
buffered body DATA drains under flow control. A trailer-bearing response skips the attested and
prefetch fast paths and uses the owner-lane streaming pump (`BlockingPool.spawnBlockingDirect`
continuations returning to the owner) or bodyless-head path; a
head-only response with nonempty trailers is a pre-byte stream-local failure; a trailer-free
`H2Response` behaves exactly like `serveH2CarrierGroupPinnedStreamingInline`. -/
def serveH2CarrierGroupPinnedStreamingInlineTrailers {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingInlineWith executor handlerContext p address handler
    onFailure options count? forceHandoff announce onAccepted?

/-- Serve HTTP/2 over server-side TLS on LeanIn's pinned group-carrier route with the fixed inline
owner-lane dispatch and streaming handler shape. Before any bind the route refuses a released
context and a configured ALPN list that cannot serve only `h2` (`alpn` must be exactly `#["h2"]`
under `.require`) with `.refused .setup none`, without mutating the context. Each accepted
connection creates its own `Tls.Server.Session` through the owner-lane byte seam, runs the
handshake under `handshakeDeadline?` and the route's `readControls`, requires the selected ALPN
protocol to be `h2` (any other selection reports `.unsupportedAlpn` and closes only that
connection), and serves the same preface/SETTINGS, framing, multiplexed streams, flow control,
reset, GOAWAY, handler dispatch, response streaming and `H2Failure` callback semantics as
`serveH2CarrierGroupPinnedStreamingInline` over the TLS seam. Normal connection end sends the TLS
write-half shutdown and drains `close_notify` before the pinned body returns; a peer `close_notify`
is a clean end, while a transport end without one or a record read/write failure reports the typed
`ServerTlsFailure` once through `onTlsFailure` while preserving the `H2Failure` callback semantics.
Every per-connection handshake, ALPN, read, write and transport failure is contained to that
connection, frees its session on the owner lane, and leaves the route and its siblings serving. -/
def serveTlsH2CarrierGroupPinnedStreaming {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)) := do
  if ← ServerTlsContext.isReleased tlsContext then
    pure (.error (.refused .setup none))
  else
    let alpn := ServerTlsContext.alpn tlsContext
    let policy := ServerTlsContext.alpnPolicy tlsContext
    if alpn != #["h2"] || policy != .require then
      pure (.error (.refused .setup none))
    else do
      let routeOptions : H2Options :=
        { serverSettings := options.serverSettings, dispatch := .inline,
          readControls := options.readControls,
          inlineResponsePrefetch := options.inlineResponsePrefetch,
          telemetry := options.telemetry,
          routeTemplate := options.routeTemplate,
          streamLocal := options.streamLocal,
          serverTelemetry := options.serverTelemetry }
      let instrument ← H2Internal.StageInstrument.start
      let result ←
        try
          serveH2GroupCarriersPinned executor p address count? forceHandoff announce
            (fun pool pc =>
              H2Internal.serveTlsConnectionWithHandler executor pool handlerContext
                (adaptH2StreamingHandler handler) onFailure onTlsFailure tlsContext routeOptions
                instrument pc)
        catch error =>
          H2Internal.StageInstrument.dump instrument
          throw error
      H2Internal.StageInstrument.dump instrument
      pure (.ok result)

/-- Serve one accepted connection of the unified TLS listener on its owner lane: create the
per-connection `Tls.Server.Session` through the byte seam, run the handshake under the context's
deadline and the route's controls, map the selected ALPN protocol to its branch — `h2` runs the
inline H2 core, `http/1.1` or no protocol under `.allowNone` runs the upgrade-capable H1 core —
report any other selection as `.unsupportedAlpn`, free the session on every path, and report one
typed failure once through `onTlsFailure`. A failure stays connection-local, so sibling
connections and accept serving continue. -/
private def serveTlsUnifiedConnection {cap : Nat} {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (pool : LeanIn.Runtime.BlockingPool)
    (h1Context : H1Context) (h2Context : H2Context)
    (h1Handler : PinnedStreamingUpgradeHandler H1Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (h2Handler : H2StreamingHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions)
    (requestLimits : RequestLimits)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (routeReadControls : ReadControls)
    (instrument? : Option H2Internal.StageInstrument)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let hooks ← LeanIn.Runtime.PinnedConn.liftIO LeanIn.Runtime.Hooks.new
  let clock := routeReadControls.clock?.getD (LeanIn.Runtime.Clock.live hooks)
  let readControls : LeanIn.Runtime.PinnedRecvControls :=
    { size := 65536
      deadline := routeReadControls.readDeadline?
      stop := routeReadControls.stop? }
  let h2RouteOptions : H2Options :=
    { serverSettings := options.serverSettings, dispatch := .inline,
      readControls := options.readControls,
      inlineResponsePrefetch := options.inlineResponsePrefetch,
      telemetry := options.telemetry,
      routeTemplate := options.routeTemplate,
      streamLocal := options.streamLocal,
      serverTelemetry := options.serverTelemetry }
  let serveH1 : ConnectionIo → LeanIn.Runtime.Pinned (Option ServerTlsFailure) :=
    fun io => TlsInternal.serveTlsH1UpgradeSelected pool clock readControls requestLimits
      h1Context h1Handler onRefusal io
  match ← ConnectionIo.acceptTls tlsContext pc clock readControls with
  | .error failure =>
      LeanIn.Runtime.PinnedConn.liftIO (onTlsFailure failure)
  | .ok io =>
      let outcome : Except IO.Error (Option ServerTlsFailure) ←
        try
          match ← ConnectionIo.handshake io clock readControls
              (ServerTlsContext.handshakeDeadline? tlsContext) with
          | .error failure => pure (.ok (some failure))
          | .ok () =>
              let selected ← ConnectionIo.selectedAlpn io
              match selected with
              | some "h2" =>
                  let (h2Hooks, h2Stage?) ← LeanIn.Runtime.PinnedConn.liftIO do
                    let hooks ← LeanIn.Runtime.Hooks.new
                    match instrument? with
                    | none => pure (hooks, (none : Option H2Internal.StageConnection))
                    | some instrument =>
                        let stage ← instrument.beginConnection
                        pure (hooks, some stage)
                  let h2Clock := options.readControls.clock?.getD
                    (LeanIn.Runtime.Clock.live h2Hooks)
                  let h2ReadControls : LeanIn.Runtime.PinnedRecvControls :=
                    { size := 65536
                      deadline := options.readControls.readDeadline?
                      stop := options.readControls.stop? }
                  let result ←
                    try
                      H2Internal.serveEstablishedTlsH2 executor pool h2Context
                        (adaptH2StreamingHandler h2Handler) onFailure h2RouteOptions pc h2Hooks
                        h2Stage? io h2Clock h2ReadControls
                    catch error => do
                      match h2Stage? with
                      | some stage =>
                          LeanIn.Runtime.PinnedConn.liftIO
                            (LeanIn.Runtime.OwnerLaneCell.destroy stage.readNs)
                      | none => pure ()
                      throw error
                  match h2Stage? with
                  | some stage =>
                      LeanIn.Runtime.PinnedConn.liftIO
                        (LeanIn.Runtime.OwnerLaneCell.destroy stage.readNs)
                  | none => pure ()
                  pure result
              | some "http/1.1" => pure (.ok (← serveH1 io))
              | none =>
                  if ServerTlsContext.alpnPolicy tlsContext == .allowNone then
                    pure (.ok (← serveH1 io))
                  else
                    pure (.ok (some (.unsupportedAlpn none)))
              | some other =>
                  pure (.ok (some (.unsupportedAlpn (some other))))
        catch error =>
          pure (.error error)
      ConnectionIo.free io
      match outcome with
      | .ok none => pure ()
      | .ok (some failure) =>
          LeanIn.Runtime.PinnedConn.liftIO (onTlsFailure failure)
      | .error error => throw error

/-- Serve HTTP/1 with upgrade handover and HTTP/2 over one shared server-side TLS context on
LeanIn's pinned group-carrier route, choosing the branch by the handshake's selected ALPN
protocol. Before any bind the route refuses a released context and a configured ALPN list that is
empty or contains an entry outside `["h2", "http/1.1"]` with `.refused .setup none`, without
mutating the context. Each accepted connection creates its own `Tls.Server.Session` on that
connection's owner lane and runs the handshake under `handshakeDeadline?` and `readControls`; a
selected `h2` runs the inline HTTP/2 protocol core with `h2Handler` and `onFailure` (using
`options` including its `readControls`), a selected `http/1.1` or no protocol under `.allowNone`
runs the upgrade-capable HTTP/1 core with `h1Handler`, `onRefusal` and `requestLimits`, and any
other selection reports `ServerTlsFailure.unsupportedAlpn` and closes only that connection.
Normal completion sends the TLS write-half shutdown and drains `close_notify`; every
handshake, ALPN, read, write and transport failure is reported once through the required
`onTlsFailure`, frees the session, and leaves the route and its siblings serving. `h1Context`
and `h2Context` are the caller's own values for the two handlers; the route takes no
`ServerContext`. -/
def serveTlsCarrierGroupPinned {cap : Nat} {H1Context : Type} {H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Context : H1Context) (h2Context : H2Context)
    (p : Nat) (address : Std.Net.SocketAddress)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (h1Handler : PinnedStreamingUpgradeHandler H1Context (UpgradeChannel cap))
    (onRefusal : HandoverRefusal → IO Unit)
    (h2Handler : H2StreamingHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (requestLimits : RequestLimits := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {}) :
    IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)) := do
  if ← ServerTlsContext.isReleased tlsContext then
    pure (.error (.refused .setup none))
  else
    let alpn := ServerTlsContext.alpn tlsContext
    let compatible :=
      !alpn.isEmpty && alpn.all (fun entry => entry == "h2" || entry == "http/1.1")
    if !compatible then
      pure (.error (.refused .setup none))
    else do
      let instrument ← H2Internal.StageInstrument.start
      let result ←
        try
          serveH2GroupCarriersPinned executor p address count? forceHandoff announce
            (fun pool pc =>
              serveTlsUnifiedConnection executor pool h1Context h2Context h1Handler onRefusal
                h2Handler onFailure options requestLimits tlsContext onTlsFailure readControls
                instrument pc)
        catch error =>
          H2Internal.StageInstrument.dump instrument
          throw error
      H2Internal.StageInstrument.dump instrument
      pure (.ok result)

/-- Deprecated alias of `serveH2CarrierGroupPinnedStreamingInline`. -/
@[deprecated "use HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline" (since := "2026-12-20")]
def serveH2Inline {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingInline executor handlerContext p address handler onFailure
    options count? forceHandoff announce onAccepted?

/-- Shared single-pinned-route internals over the trailer-aware handler shape: own and shut down
the H2 response-source pool at `serveH2SharedPoolWidth`, read the stage instrument, and serve each
connection through `H2Internal.serveConnection` with fixed `.inline` dispatch. -/
private def serveH2SinglePinnedStreamingWith {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) := do
  let instrument ← H2Internal.StageInstrument.start
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new serveH2SharedPoolWidth
  let internalOptions : H2Options :=
    { serverSettings := options.serverSettings, dispatch := .inline,
      readControls := options.readControls,
      inlineResponsePrefetch := options.inlineResponsePrefetch,
      telemetry := options.telemetry,
      routeTemplate := options.routeTemplate,
      streamLocal := options.streamLocal,
      serverTelemetry := options.serverTelemetry }
  let result ←
    try
      let result ← LeanIn.Runtime.servePinned loop executor hooks address count? announce
        (fun pc => H2Internal.serveConnection executor pool handlerContext handler onFailure
          internalOptions none instrument pc)
      pool.shutdownAndWait
      pure result
    catch error => do
      pool.shutdownAndWait
      H2Internal.StageInstrument.dump instrument
      throw error
  H2Internal.StageInstrument.dump instrument
  pure result

/-- Serve h2c HTTP/2 on the caller's own carrier loop through LeanIn's public
`Runtime.servePinned`: one caller-owned `CarrierLoop` accept with `count?`, `announce`
and close-once rollback in the runtime; every accepted `PinnedConn` gets a non-blocking
`PinnedConn → Pinned Unit` body on the accepting worker's owner lane with pinned delivery
installed. The connection core is `serveH2CarrierGroupPinnedStreaming`'s unchanged with fixed `.inline` stream dispatch,
and the attested eager response delivery and `H2InlineOptions.inlineResponsePrefetch` fast path
behave exactly as on `serveH2CarrierGroupPinnedStreamingInline`; the route owns and shuts down its response-source blocking
pool at `serveH2SharedPoolWidth` (16) and reads the diagnostic `H2_STAGE_INSTRUMENT` exactly as
`serveH2CarrierGroupPinnedStreaming` does. Returns the
runtime's typed
refusal/failure result unchanged. -/
def serveH2SinglePinnedStreaming {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) :=
  serveH2SinglePinnedStreamingWith loop executor handlerContext address
    (adaptH2StreamingHandler handler) onFailure options count? announce

/-- Serve h2c HTTP/2 on the caller's own carrier loop with a trailer-aware handler
(`H2TrailerStreamingHandler`). Every option, parameter, fixed `.inline` dispatch behavior,
response fast-path rule and failure result is that of `serveH2SinglePinnedStreaming`; the
handler's `H2Response.trailers`, when nonempty, are sent through the owner event path after the
body completes (or after the head for a bodyless response) and framed by the pure core as a
trailing HEADERS block with `END_STREAM`, after buffered body DATA drains under flow control. A
trailer-bearing response skips the attested and prefetch fast paths and uses the owner-lane
streaming pump (`BlockingPool.spawnBlockingDirect` continuations returning to the owner) or
bodyless-head path; a head-only response with nonempty trailers is a pre-byte
stream-local failure; a trailer-free `H2Response` behaves exactly like
`serveH2SinglePinnedStreaming`. -/
def serveH2SinglePinnedStreamingTrailers {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : H2TrailerStreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) :=
  serveH2SinglePinnedStreamingWith loop executor handlerContext address handler onFailure
    options count? announce

/-- Deprecated alias of `serveH2SinglePinnedStreaming`. -/
@[deprecated "use HttpServerLeanin.serveH2SinglePinnedStreaming" (since := "2026-12-20")]
def serveH2Shared {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : H2StreamingHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) :=
  serveH2SinglePinnedStreaming loop executor handlerContext address handler onFailure
    options count? announce

/-- Shared group-route internals for the H2 streaming-sink handler shape. -/
private def serveH2CarrierGroupPinnedStreamingSinkWith {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (ownerLaneHandler : Bool := false) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let instrument ← H2Internal.StageInstrument.start
  let result ←
    try
      serveH2GroupCarriersPinned executor p address count? forceHandoff announce (fun pool pc =>
        H2Internal.serveConnectionSink executor pool handlerContext handler onFailure options
          ownerLaneHandler onAccepted? instrument pc)
    catch error =>
      H2Internal.StageInstrument.dump instrument
      throw error
  H2Internal.StageInstrument.dump instrument
  pure result

/-- Serve HTTP/2 streaming response plans on LeanIn's pinned group-carrier route. Every option,
parameter, dispatch selection, request path, failure callback and startup control is that of
`serveH2CarrierGroupPinnedStreaming`, with the handler returning an `H2ResponsePlanResult`: a
`.finite` response is delivered exactly as the existing route delivers its response, while a
`.streaming` plan validates its status/head-only/trailer policy before any response byte, commits
and flushes its response head without `END_STREAM` for a body, and runs its producer off-owner on
the route's shared executor through the stream's capacity-1 `StreamJob` sink queue and the
existing credit, reset and retirement paths. Head-only plans send `END_STREAM` and never run the
 producer; nonempty trailers on a head-only plan fail stream-locally before the head. Streaming
 plans never touch the blocking pool. With `ownerLaneHandler := true`, a bodyful `.mailbox`
 request stream's handler work runs in a plain `Task.Async` mailbox receiver spawned through the
 route's worker spawn, so the handler inherits the firing worker's owner-lane identity; the default
 `false` keeps the compiled mailbox receiver path unchanged. -/
def serveH2CarrierGroupPinnedStreamingSink {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (ownerLaneHandler : Bool := false) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingSinkWith executor handlerContext p address handler onFailure
    options count? forceHandoff announce onAccepted? ownerLaneHandler

/-- Serve HTTP/2 streaming response plans on LeanIn's pinned group-carrier route with fixed
`.inline` dispatch and `H2InlineOptions`. The handler, plan validation, finite delegation,
streaming producer dispatch off-owner and failure policy are
`serveH2CarrierGroupPinnedStreamingSink`'s; mailbox dispatch is unrepresentable. -/
def serveH2CarrierGroupPinnedStreamingInlineSink {cap : Nat} {Context : Type}
    (executor : LeanIn.Runtime.Executor cap) (handlerContext : Context) (p : Nat)
    (address : Std.Net.SocketAddress) (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) :=
  serveH2CarrierGroupPinnedStreamingSinkWith executor handlerContext p address handler onFailure
    { serverSettings := options.serverSettings, dispatch := .inline,
      readControls := options.readControls,
      inlineResponsePrefetch := options.inlineResponsePrefetch,
      telemetry := options.telemetry,
      routeTemplate := options.routeTemplate,
      streamLocal := options.streamLocal,
      serverTelemetry := options.serverTelemetry }
    count? forceHandoff announce onAccepted?

/-- Shared single-pinned-route internals for the H2 streaming-sink handler shape: fixed `.inline`
dispatch, the H2 response-source pool for finite responses, and the stage instrument. -/
private def serveH2SinglePinnedStreamingSinkWith {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) := do
  let instrument ← H2Internal.StageInstrument.start
  let hooks ← LeanIn.Runtime.Hooks.new
  let pool ← LeanIn.Runtime.BlockingPool.new serveH2SharedPoolWidth
  let internalOptions : H2Options :=
    { serverSettings := options.serverSettings, dispatch := .inline,
      readControls := options.readControls,
      inlineResponsePrefetch := options.inlineResponsePrefetch,
      telemetry := options.telemetry,
      routeTemplate := options.routeTemplate,
      streamLocal := options.streamLocal,
      serverTelemetry := options.serverTelemetry }
  let result ←
    try
      let result ← LeanIn.Runtime.servePinned loop executor hooks address count? announce
        (fun pc => H2Internal.serveConnectionSink executor pool handlerContext handler onFailure
          internalOptions false none instrument pc)
      pool.shutdownAndWait
      pure result
    catch error => do
      pool.shutdownAndWait
      H2Internal.StageInstrument.dump instrument
      throw error
  H2Internal.StageInstrument.dump instrument
  pure result

/-- Serve h2c HTTP/2 streaming response plans on the caller's own carrier loop with fixed
`.inline` dispatch and `H2InlineOptions`. Every parameter, option, finite response path,
streaming plan policy, failure result and stage instrument is `serveH2SinglePinnedStreaming`'s,
with the handler returning `H2ResponsePlanResult` and streaming producers dispatched off-owner
through the stream's capacity-1 sink queue. -/
def serveH2SinglePinnedStreamingSink {cap : Nat} {Context : Type}
    (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (handlerContext : Context)
    (address : Std.Net.SocketAddress)
    (handler : H2ResponsePlanHandler Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (count? : Option Nat := none)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ()) :
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit) :=
  serveH2SinglePinnedStreamingSinkWith loop executor handlerContext address handler onFailure
    options count? announce

end HttpServerLeanin

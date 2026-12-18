/-
  The outbound HTTP/2 dispatcher over one long-lived pinned connection.

  This module adds a client-side dispatcher beside the owner-lane routes in
  `TransportLeanin.H2.Carrier` and `TransportLeanin.H2.Pool`. One pinned connection is opened
  with `LeanIn.Runtime.connectPinned`; the connect is issued either on the carrier loop's owning
  thread inside `LeanIn.Runtime.withCarrierLoop`, which homes the session on worker 0's lane, or
  as a task on a driven lane of the caller's executor, which homes the session on the issuing
  task's own lane. The connection's body is the session's lifetime loop: it performs the h2c
  prior-knowledge handshake, sends and receives HTTP/2 frames through the pure `Http.H2` core, and
  returns only when the session is closed or the connection is lost, closing the connection when
  it returns.

  ## Dispatcher lane, wake path and loop

  The lane loop runs inside `connectPinned`'s body, homed on the lane that issued the connect:
  worker 0 for a session opened by the carrier loop's owning thread, or the issuing task's own
  normalized worker index for a session opened from a driven lane. The root task is pushed onto
  that lane's pinned queue, and every wake the session raises pushes to that same lane rather
  than to worker 0 unconditionally. Commands cross to the lane through a bounded
  `LeanIn.Runtime.LaneHandoff.Mpsc` data ring (capacity 64) carrying every open, streamed-body
  and signal command in one FIFO; its control ring is unused. The connection attaches a
  wake registration with `PinnedConn.attachWake` on the connection's owner lane and gives the
  queue that registration's strict target with `Mpsc.attachOwner`. The lane takes queued commands
  with `Mpsc.takeDataBatch` and accounts each processed batch with `Mpsc.settleInFlight`. When it
  has no buffered complete frame and no queued command it parks on a `LeanIn.Runtime.select` over
  the connection read cell and a wake cell, awaited through the connection route's machine-await
  (`PinnedConn.route`), which delivers the resumed lane step on that lane and registers the parked
  await under the connection's owner stop, so a stop while parked aborts the await once with the
  route's closed settlement error and a late cell completion runs no lane continuation:

  * the read arm admits at most one controlled `PinnedConn.recvWith?` at a time under the
    caller's `Controls` (`clock`, `stop` and read deadline), run by a spawned pinned child that
    resolves a caller-owned `Join` cell through the connection's owner-lane push before it
    returns, so a wake-win never discards a completed read's bytes. Across iterations the lane
    retains the outstanding read's cell and selects on that same cell until the read resolves; no
    second read is admitted while one is outstanding, so a parked losing read is never reticketed
    and no bytes are dropped;
  * the wake arm observes a wake `Join` cell resolved by a bridge that awaits `Mpsc.awaitOwner`
    on the owner lane. The bridge is started only when the current wake cell is unresolved and no
    bridge is active, and the lane replaces the cell with a fresh one only after the wake arm
    observes it and drains queued commands before parking again, so an offered or closed command
    wakes the lane without lost or prematurely consumed wake.

  `Session.openStream` is callable from any thread. It validates and HPACK-encodes the request
  (`withoutIndexing`, so no connection-wide dynamic-table state is touched before the lane), adds
  the stream's completion latch to the session's live set, and offers the command to the bounded
  mailbox without blocking: a full or closed mailbox returns a typed refusal. It returns a
  per-stream `StreamHandle`; `StreamHandle.await` yields the stream's own typed outcome.

  ## The lane never blocks on application work

  The lane executes only framing and protocol work: it feeds complete frames to the pure core,
  writes the core's frame actions, and records the core's raw stream completions. A stream's
  completion is signalled through its latch's wake path, which resumes an awaiting thread on that
  thread's own route; response assembly (`resultToResponse`) and failure classification run in
  `StreamHandle.await` on the awaiting thread, never on the lane. A stream whose caller has not
  awaited its handle keeps only its latch; a stream whose consumer is stalled blocks only that
  consumer. The lane's raw completions for an iteration are delivered after that iteration's
  buffered frames and actions are processed, so an awaited stream's completion cannot stop the
  loop driver before the rest of the received frames have been processed. On close or connection
  loss the lane returns from its loop and the connection episode's teardown step fails every
  remaining live stream and resolves the session exit, without the lane waiting for application
  work to finish.

  ## Driver discipline

  The dispatcher lane is a task on the session's executor worker that issued the connect: worker 0
  for a session opened by the carrier loop's owning thread, or the issuing task's own lane for a
  session opened from a driven lane. Lane k is progressed by its carrier's shift, so condvar waits
  from threads off lane k (including the loop-owning thread) make progress while the carrier drives
  the lane.

  `Outbound.connect` has two placements. On the carrier loop's owning thread inside
  `Runtime.withCarrierLoop` it issues the connect on worker 0's lane and returns once the h2c
  handshake has completed. From any driven lane of the same executor it issues the connect on the
  issuing task's own lane and returns as soon as the root task is accepted there, before the
  handshake; the handshake's outcome surfaces only through the session's typed surfaces
  (`Session.close`'s note, typed `openStream` refusals after a failed handshake, and per-handle
  failures). In both placements the connection and lane stay alive until `Session.close` or
  connection loss.

  A task mid-step on lane k must not synchronously await a result that only lane k's progress can
  produce, because the lane progresses only through its carrier's shift. Any thread off lane k
  (the loop-owning thread or another thread) makes progress through the condvar path while the
  carrier drives the lane. `StreamHandle.await`, `DuplexHandle.await`, `DuplexHandle.read?` and
  `Session.close` drive the loop themselves when called from the loop's owning thread (the thread
  inside `Runtime.withCarrierLoop`): `StreamHandle.await` and `DuplexHandle.await` park a completion
  wait on the handle's latch, `DuplexHandle.read?` parks a queue wait on the duplex queue's wake
  cell (a `runOn` program the loop driver pumps while the lane's read and wake arms run), and
  `Session.close` parks on the session's exit while the loop driver finishes teardown. On any
  other thread `StreamHandle.await`/`DuplexHandle.await` wait on the handle's latch condvar,
  `DuplexHandle.read?` waits on the duplex queue's condvar, and `Session.close` waits on the
  session's exit condvar; the carrier must be driven concurrently for the lane to progress (for
  example by the loop's owning thread awaiting another handle or closing the session), and
  `Session.openStream`/`Session.openStreamDuplex` only enqueue and never need the lane to be
  running.

  ## Credit bounds, body sources and the credit wake

  Request DATA is framed and debited by the pure `Http.H2.Multiplexer` core: buffered body bytes
  beyond the peer's granted connection and stream send credit stay in the core and are framed only
  when `WINDOW_UPDATE` or a SETTINGS change grants credit, so the dispatcher never writes DATA
  beyond granted credit; every outbound DATA frame is one of the core's frame actions. Response
  DATA is accumulated by the core and its receive credit returned as the core consumes it.

  A request body may be buffered (`Request.body`) or streamed from the caller's `BodySource`. For a
  streamed body, `Session.openStream` opens HEADERS without END_STREAM and carries the source's
  declared length when it has one (the `content-length` field when the caller did not supply one,
  and the core's declared-length accounting). The octets stay in the caller's source: one body
  worker per stream runs off the lane (a dedicated thread, since a source may block on file or
  network IO) and pulls one piece at a time. The lane admits the stream only after the core has
  written its HEADERS and the stream is active, so no pull precedes the HEADERS write. After the
  worker offers a piece through the mailbox it records the offered octets and waits for the lane
  to report those same octets written on the wire before pulling the next piece; the writer is the
  lane's `pinnedSend` of the core's DATA action. Only the one piece in flight is held by the
  dispatcher, and the rest of the body waits in the caller's `BodySource`. The lane feeds each
  offered piece into the pure core as `bodyChunk`, and the source's end or failure as `bodyEnd` or
  `bodyFailed`, keeping octet order and END_STREAM placement the core's. A source failure ends the
  stream typed through the core's own transition, and a stream retirement or connection teardown
  marks the stream's body gate finished so the worker makes no further source pulls; a refused
  `openStream` spawns no worker and pulls nothing.

  The lane never busy-waits or parks on a full send window. Withheld body work resumes when a
  `WINDOW_UPDATE` or SETTINGS frame arrives on the connection read arm: the pure core frames the
  now-credit-permitted DATA in the same iteration, the lane writes it and signals the stream's
  body gate with the written octet count, and the woken worker pulls the next piece and offers it
  through the mailbox, whose wake cell the lane's wake arm awaits. A credit wake is therefore an
  off-lane gate signal followed by a wake-arm command, with no timer or poll.

  This route's public surface is one request to one response per stream, and the handle's `await`
  returns the assembled `Http.Response` (version major 2, trailers not represented) or a typed
  `StreamFailure`. `StreamHandle.cancel` and `StreamHandle.deadline` deliver caller-signalled
  per-stream cancellation: each enqueues its command on the bounded mailbox without blocking (a
  full or closed mailbox returns `StreamFailure.refused` or `StreamFailure.connectionLost`),
  finishes the stream's body gate so a streamed request worker stops pulling, and returns `.ok ()`.
  The lane feeds the pure core's `Event.cancel` or `Event.deadline` for that handle's stream, so
  the core writes one `RST_STREAM` carrying the CANCEL code (8) on that stream alone and the
  handle's `await` reports `StreamFailure.cancelled` or `StreamFailure.deadline`; sibling streams
  are untouched, and a signal on an already-completed stream is ignored with `await` still
  returning the stream's terminal outcome. A connection loss fails every live stream
  with a typed outcome and ends the connection through the `connectPinned` `.lost` arm:
  connection-level causes — end of input, a read-arm or socket failure, a peer GOAWAY, a write-arm
  failure ending the connection, or teardown after an observed loss — fail every live stream with
  `StreamFailure.connectionLost` carrying the cause detail, while a stream-scoped refusal keeps the
  adapter's existing failure mapping (that stream's protocol or compression refusal is
  `StreamFailure.transport` with `Error.receiveFailed`, a request refusal is
  `StreamFailure.refused`, and a cancelled or deadline signal keeps its own constructor).
  `Session.close` reports a connection-level loss as `some Error.receiveFailed` carrying the cause
  detail on its clean/lost distinction, and later `Session.openStream` calls refuse typed once the
  mailbox closes. The per-stream request/body plumbing stays package-internal so a later
  full-duplex surface can extend this module without changing these public types.

  `Session.openStreamDuplex` returns a `DuplexHandle` for a request whose body streams while the
  response body is delivered incrementally: `DuplexHandle.read?` yields `.data` pieces of response
  DATA octets as the lane observes them off the wire, while the request `BodySource` keeps
  pulling under its credit discipline, and `DuplexHandle.await` returns the assembled authoritative
  `Http.Response` once the core retires the stream. The lane publishes each response DATA frame's
  application payload (padding stripped) to the stream's queue after that iteration's frames are
  processed, non-blockingly beside the completion latches, and ends the queue when the stream
  retires so `read?` returns `none` after the queued pieces are drained. The decoded response head
  is not available before retirement: the pure core publishes it only at retirement, so `read?`
  is DATA-level only and the status and headers arrive through `await`. The body `await` returns
  is the core's authoritative assembly, byte-identical to the delivered pieces plus any the
  reader did not consume.

  `Session.openSubscription` opens one subscription stream from any thread with the same request
  validation, non-blocking mailbox offer, body gate and streamed request-body path as
  `Session.openStream`. The subscription's response DATA application payloads are routed by the
  dispatcher's stream binding to a per-subscription delivery queue, and one dedicated per-
  subscription worker pulls that queue in wire order and calls the caller's `onMessage` callback
  per payload. The worker never runs on the connection lane and never signals it; a throwing
  callback stops only that subscription's worker and exits, leaving the stream's lifecycle and
  sibling subscriptions untouched. `SubscriptionHandle` is an opaque token over the embedded
  stream handle: `await` reports the assembled authoritative `Response` at retirement, and
  `cancel` and `deadline` ride the stream handle's signal behavior unchanged. This seam is
  transport-flavored scope: operation routing is keyed on the dispatcher's stream binding, it
  carries no GraphQL protocol semantics and no wire-level operation id, and the profile layer
  belongs upstream of this package.

  `SubscriptionHandle.complete` is the orderly client-side close. For a subscription opened with a
  streamed `Request.bodySource`, it finishes the stream's body gate so the body worker stops
  pulling and offers the core's existing `bodyEnd` command through the bounded mailbox, so the
  request side ends through the core's END_STREAM stream lifecycle and the stream retires when the
  peer completes its response side; `await` then reports the assembled response and the delivery
  queue ends. Acceptance returns `.ok ()`, a full mailbox returns `StreamFailure.refused` and a
  closed mailbox `StreamFailure.connectionLost`, mirroring the caller-signalled stream commands.
  For a bodyless or buffered request the whole request side is already submitted to the core (a
  buffered body is framed as credit allows), so `complete` returns `.ok ()` as a benign no-op
  without a mailbox round-trip and offers nothing; the wire-visible END_STREAM, when the body
  has one, comes from the core's own framing discipline. `complete` is idempotent: a
  second call on an already-completed or retired subscription returns `.ok ()` and offers nothing,
  and signaling a stream whose binding is gone does not error. The invalid arm is peer-initiated
  and maps through the existing typed vocabulary: a peer reset or protocol refusal retires the
  stream as `StreamFailure.transport` carrying the route's rendered refusal detail, and connection
  loss retires it as `StreamFailure.connectionLost`; caller `cancel` and `deadline` keep their
  typed constructors and wire behavior.

  `connectRedirecting` is the redirect-following route over an outbound HTTP/2 session. It is
  exchange-shaped and owns every session it opens: it is owner-thread-only, called on the carrier
  loop's owning thread inside `LeanIn.Runtime.withCarrierLoop`, because its synchronous stream
  awaits cannot run from a mid-step driven lane; it connects an initial session to the supplied
  address on worker 0's lane, sends the initial request, and closes every session it opened before
  returning the final response or a typed `RedirectFailure`.
  The initial request may carry a streamed `BodySource`, which the route wraps privately so a
  pull delivering body octets is observed while the wrapper preserves the source's length and
  order. A followable redirect response's `Location` is resolved as an RFC 3986 reference against
  the request's URL and decided by `Http.Policy.Redirect.decide` against the caller's `Limits`
  (ten redirects by default). The policy's `sameOrigin` origin rule (scheme and host compared
  without case, effective ports with implicit HTTP 80 and HTTPS 443) chooses the session for a
  followed hop: a same-origin hop opens a new stream on the same session using the policy's next
  request, while a cross-authority hop resolves the destination authority through
  `Config.resolver` (with the HTTP/2 route's `http`-only and 1..65535 port rules) and opens a new
  session to the resolved address on the same owner lane before sending the next stream there.
  Every followed hop sends the policy's next request unmodified, so the shared policy owns the
  hop's credential stripping (`Authorization`, `Cookie`, `Proxy-Authorization` on a cross-origin
  hop), `Host` removal on every hop (the request fields derive `:authority` from the destination
  URL), framing-field removal when the body is dropped, and the method, body and `bodySource`
  adjustment the status prescribes: 301 and 302 replay a `POST` as a bodiless `GET`, 303 becomes a
  bodiless `GET` with `HEAD` kept, and 307 and 308 preserve method, body and source. A redirect
  that would preserve a request body source whose pull already delivered body octets is not
  followed: the started source cannot be replayed, so the redirect response is returned as it is
  and the trace records `RedirectTraceResult.blocked` with the resolved destination. A redirect
  that drops the body is still followed, and the dropped source is never reopened. The hop cap
  returns the last redirect response as-is when it is exhausted. A non-followable status
  or a followable response with no `Location` is returned as-is without reading `Location`, an
  unrepresentable `Location` reports `RedirectFailure.unsupportedLocation` carrying the raw value,
  and a resolver, scheme, port or connect refusal on a cross-authority hop reports
  `RedirectFailure.stream (.transport …)` with the adapter's error class, before any second
  request is sent on that hop. The additive `onTrace` callback receives `RedirectTrace` events in
  h/1.1 order: one `attempt` event per hop numbered from one on every hop, and a `redirect` event
  after resolution and decision and before the next hop is sent or the terminal return, carrying
  the raw `Location` and the `RedirectTraceResult` the route took there. Each session's close
  note is diagnostic only: a complete response wins over any close note from the sessions the
  route closes on its way out.

  This module is imported directly (`import TransportLeanin.H2.Outbound`); the package facade does
  not re-export it.
-/
import Http.H2
import Http.Policy.Redirect
import Http.Value
import LeanIn.Async
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.LaneHandoff.Mpsc
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Sched.Executor
import LeanIn.Sched.LaneProvenance
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error

namespace TransportLeanin.H2.Outbound

open Http

/-! ## Failure vocabulary -/

/-- Why a dispatcher stream produced no response. -/
inductive StreamFailure where
  /-- A carrier or HTTP/2 failure for this stream, carried on the adapter's error channel. -/
  | transport (error : Error)
  /-- The dispatcher's connection ended before this stream produced a response. -/
  | connectionLost (detail : String)
  /-- The stream was cancelled by its handle. -/
  | cancelled
  /-- The stream reached its deadline. -/
  | deadline
  /-- The stream was refused locally before it was submitted. -/
  | refused (detail : String)
  deriving Repr, BEq

/-- Why the redirect-following route produced no final response. -/
inductive RedirectFailure where
  /-- A hop's stream could not produce a response, carried on the dispatcher's stream-failure
  channel. Connect, scheme, port and resolver refusals and the owner-thread precondition arrive
  here as `StreamFailure.transport` carrying the adapter's error class (`Error.connectFailed`,
  `Error.resolveFailed` or `Error.invalidUrl`), and a local stream refusal arrives as
  `StreamFailure.refused`. -/
  | stream (failure : StreamFailure)
  /-- A followable redirect response's `Location` value is not representable by the shared `Url`
  model. The raw header value is preserved so the caller can report it. -/
  | unsupportedLocation (reference : String)
deriving Repr, BEq

/-- What the redirect route did with the `Location` of a followable redirect response. A
representable value names the `Url` the route resolved; the decision is the redirect policy's
outcome for it, except for `blocked`, which reports a resolved destination the route refuses to
follow after the request body has started. -/
inductive RedirectTraceResult where
  /-- The `Location` resolved to `destination`, where the policy decided `decision`. -/
  | resolved (destination : Url) (decision : Http.Policy.Redirect.Decision)
  /-- The `Location` is not representable by the shared `Url` model, so no destination exists. -/
  | unsupported
  /-- The `Location` resolved to `destination`, but following it would replay a request body
  whose source has already started. The redirect response is returned as it is, with no further
  request. -/
  | blocked (destination : Url)

/-- One step of a redirect-following exchange, reported to the route's `onTrace` callback in the
order the steps occur. A redirect event exists only for a followable response's `Location`; its
resolved destination is what the route decided against, while its reported `Location` stays the
raw value the peer sent. -/
inductive RedirectTrace where
  /-- One stream attempt returned `outcome` for `request`. `number` starts at one for each hop's
  request and restarts for each redirect hop. -/
  | attempt (request : Request) (number : Nat) (outcome : Except StreamFailure Response)
  /-- `response` to `request` carried a followable status and the raw `location`, and `result` is
  what the route did with it. -/
  | redirect (request : Request) (response : Response) (location : String)
      (result : RedirectTraceResult)

/-- The text of a thrown `IO.Error`. -/
private def causeText : IO.Error → String
  | .userError message => message
  | other => toString other

/-- Map one connect refusal onto the adapter's error channel. -/
private def connectFailureError : LeanIn.Runtime.Io.ConnectFailure → Error
  | .timedOut => .connectFailed "connect: the deadline expired"
  | .failed message => .connectFailed message
  | .local message => .connectFailed s!"connect: {message}"

/-- The text of one carrier network error, without re-classifying it. -/
private def netMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- A name-resolution or host-connect refusal, classified on the adapter's error channel. A
resolver refusal stays `resolveFailed`; every other connect or deadline refusal is
`connectFailed`. -/
private def netFailure (operation : String) : LeanIn.Net.Error → Error
  | .dns message => .resolveFailed message
  | .deadline => .connectFailed s!"{operation}: the deadline expired"
  | .cancelled => .connectFailed s!"{operation}: {netMessage .cancelled}"
  | .connect message => .connectFailed message
  | error => .connectFailed s!"{operation}: {netMessage error}"

/-- The adapter class for one HTTP/2 carrier failure. -/
private def transportErrorToError : Http.H2.TransportError → Error
  | .writeFailed detail => .sendFailed detail
  | .readFailed detail => .receiveFailed detail
  | .closed => .receiveFailed "the HTTP/2 connection closed"

/-- Map one HTTP/2 exchange refusal onto the stream-failure vocabulary. -/
private def streamFailureOfExchangeError : Http.H2.ExchangeError → StreamFailure
  | .transport error =>
      match error with
      | .closed => .connectionLost "the HTTP/2 connection closed"
      | other => .transport (transportErrorToError other)
  | .protocol error => .transport (.receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}")
  | .hpack error => .transport (.receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}")
  | .unsupportedRequest detail => .refused detail

/-- Map one terminal HTTP/2 stream failure onto the stream-failure vocabulary. -/
private def streamFailureOfStreamError : Http.H2.StreamError → StreamFailure
  | .transport error =>
      match error with
      | .closed => .connectionLost "the HTTP/2 connection closed"
      | .readFailed detail => .connectionLost detail
      | other => .transport (transportErrorToError other)
  | .protocol error => .transport (.receiveFailed s!"HTTP/2 protocol refusal: {reprStr error}")
  | .hpack error => .transport (.receiveFailed s!"HTTP/2 header-compression refusal: {reprStr error}")
  | .unsupportedRequest detail => .refused detail
  | .cancelled => .cancelled
  | .deadline => .deadline

/-- The one-line detail a connection-ending stream error carries. -/
private def streamErrorText : Http.H2.StreamError → String
  | .transport error =>
      match error with
      | .writeFailed detail => s!"writing to the HTTP/2 connection failed: {detail}"
      | .readFailed detail => detail
      | .closed => "the HTTP/2 connection closed"
  | .protocol error => s!"HTTP/2 protocol refusal: {reprStr error}"
  | .hpack error => s!"HTTP/2 header-compression refusal: {reprStr error}"
  | .unsupportedRequest detail => detail
  | .cancelled => "the stream was cancelled"
  | .deadline => "the stream reached its deadline"

/-- The typed classification of one connection-ending episode: the outcome every live stream
receives and the adapter error `Session.close` reports. -/
private structure Loss where
  /-- The outcome a live stream that produced no response receives. -/
  streamFailure : StreamFailure
  /-- The error `Session.close` reports for the lost connection. -/
  error : Error

/-- Classify a connection that ended without a response: every stream reports the cause detail on
`StreamFailure.connectionLost`, and close reports the carrier read failure. -/
private def connectionLostLoss (detail : String) : Loss :=
  { streamFailure := .connectionLost detail
    error := .receiveFailed detail }

/-- Classify a connection-level error that ended the lane: the cause is the connection's, so every
live stream receives `StreamFailure.connectionLost` carrying the cause detail even when the pure
core classified the cause as a protocol or transport value. -/
private def connectionLossOfError (error : Http.H2.StreamError) : Loss :=
  connectionLostLoss (streamErrorText error)

/-- Classify a connection episode whose `.lost` arm carried an unrecorded cause. -/
private def lostCauseLoss (cause : IO.Error) : Loss :=
  connectionLostLoss (causeText cause)

/-- Assemble the whole response a handle reports from a completed HTTP/2 result.
`Http.Response` has no trailer field, so `result.trailers` are not represented. -/
private def resultToResponse (result : Http.H2.Result) : Response :=
  { version := { major := 2, minor := none }
    status := result.status
    headers := result.headers
    body := result.body }

/-- One stream's raw completion, recorded by the lane and resolved into the public outcome by the
awaiting thread. The lane records only what the pure core produced; response assembly and failure
classification run in `StreamHandle.await`, never on the connection lane. -/
private inductive Completion where
  /-- The pure core retired the stream with this outcome. -/
  | settled (outcome : Except Http.H2.StreamError Http.H2.Result)
  /-- The request was refused before the core submitted a stream. -/
  | exchangeRefused (error : Http.H2.ExchangeError)
  /-- The connection or session ended before the stream produced a response, classified by the
  episode's loss mapping. -/
  | failed (failure : StreamFailure)

/-- Resolve one raw completion into the public typed outcome. Runs on the awaiting thread. -/
private def completionToOutcome : Completion → Except StreamFailure Response
  | .settled (.ok result) => .ok (resultToResponse result)
  | .settled (.error error) => .error (streamFailureOfStreamError error)
  | .exchangeRefused error => .error (streamFailureOfExchangeError error)
  | .failed failure => .error failure

/-! ## Completion latch -/

/-- One one-shot outcome cell with both a `Join` for the owner-await driver and a condvar for a
waiting non-owner thread. -/
private structure Latch (α : Type) where
  state : Std.Mutex (Option α)
  ready : Std.Condvar
  cell : LeanIn.Task.Join α
  token : LeanIn.Task.Cancel
  push : LeanIn.Task.Item → BaseIO Unit

namespace Latch

private def new {α : Type} (push : LeanIn.Task.Item → BaseIO Unit) : IO (Latch α) := do
  pure { state := ← Std.Mutex.new (none : Option α)
         ready := ← Std.Condvar.new
         cell := ← LeanIn.Task.Join.new
         token := ← LeanIn.Task.Cancel.new
         push }

/-- Publish the first outcome; a later publication is ignored. -/
private def publish {α : Type} (latch : Latch α) (value : α) : IO Unit := do
  let first ← latch.state.atomically do
    match ← get with
    | some _ => pure false
    | none =>
        set (some value)
        pure true
  if first then
    let _ ← LeanIn.Task.Join.resolveFirst? latch.cell latch.push value
    latch.ready.notifyAll

private def peek {α : Type} (latch : Latch α) : IO (Option α) :=
  latch.state.atomically do pure (← get)

private def awaitBlocking {α : Type} (latch : Latch α) : IO α :=
  latch.state.atomicallyOnce latch.ready
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => pure value
      | none => throw (IO.userError
          "TransportLeanin.H2.Outbound: a completion latch woke with no outcome published"))

private def awaitAsync {α : Type} (latch : Latch α) : LeanIn.Task.Async α :=
  LeanIn.Task.Async.await (⟨latch.cell, latch.token⟩ : LeanIn.Task.Task α)

end Latch

/-! ## Pinned helpers -/

/-- A `partial` definition needs an inhabitant for its nonterminating fallback; a failed pinned
computation inhabits every pinned type. -/
private instance : Inhabited (LeanIn.Runtime.Pinned α) :=
  ⟨LeanIn.Runtime.Pinned.fail default⟩

/-- Run one `IO` action on the connection's owner lane and resume the pinned step there. -/
private def ownerIO {α : Type} (pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
    LeanIn.Runtime.Pinned α := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let outcome : Except IO.Error α ←
      try pure (.ok (← action)) catch error => pure (.error error)
    resume (match outcome with
      | .ok value => .value value
      | .error error => .error error)
  match result with
  | .value value => pure value
  | .error error => throw error
  | .abort error => throw error

/-- Send bytes on the pinned connection and keep a failure as a value. -/
private def pinnedSend (pc : LeanIn.Runtime.PinnedConn) (bytes : ByteArray) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
  LeanIn.Runtime.Pinned.handle
    (show LeanIn.Runtime.Pinned (Except IO.Error Unit) from do
      LeanIn.Runtime.PinnedConn.send pc bytes
      pure (.ok ()))
    (fun error => pure (.error error))

/-- The foreign-safe owner-lane push a compiled pinned body uses as the operation context's source
route. -/
private def ownerPush (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← (LeanIn.Runtime.PinnedConn.route pc).admissionPush item
    pure ()

/-- Run one compiled pinned-body machine through the connection's owner-lane route: the machine's
done and fail channels settle the route body, and a transport abort is left to the route's own
closed settlement. -/
private def runPinnedMachine {α : Type} (pc : LeanIn.Runtime.PinnedConn)
    (start : LeanIn.Runtime.PinnedConn → LeanIn.Async.CompletionOf IO.Error α →
      LeanIn.Async.AbortDestination → IO Unit) :
    LeanIn.Runtime.Pinned (Except IO.Error α) := do
  let route := LeanIn.Runtime.PinnedConn.route pc
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Task.EAsync IO.Error α :=
    fun pc' =>
      ⟨fun k ctx => do
        start pc'
          ({ done := fun value => k (.ok value) ctx,
             fail := fun error => k (.error error) ctx } :
            LeanIn.Async.CompletionOf IO.Error α)
          (fun _ => pure ())
      ⟩
  route.run body

/-- The pinned-body machine for one controlled receive: awaits `PinnedConn.recvWith?` through the
connection route's owner-lane machine-await and returns its typed outcome unchanged. -/
private async def recvWithMachine (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    Except LeanIn.Net.Error (Option (Option ByteArray)) := do
  let outcome : Except LeanIn.Net.Error (Option (Option ByteArray)) :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.PinnedConn.recvWith? pc clock controls))
  return outcome

/-- Receive up to `controls.size` bytes on the pinned connection under the per-call controls and
keep the typed outcome. The receive runs as the compiled pinned-body machine `recvWithMachine`
through the connection route's owner-lane machine-await; the route's closed settlement is
reported as `.error .closed` and any other route placement failure as `.error (.io ...)`. -/
private def pinnedRecvWith? (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except LeanIn.Net.Error (Option (Option ByteArray))) := do
  match ← runPinnedMachine pc (fun pc' done abort =>
      recvWithMachine.runWithAbort pc' (ownerPush pc') clock controls done abort) with
  | .ok outcome => pure outcome
  | .error routeError =>
      if toString routeError ==
          toString (LeanIn.Runtime.PinnedConn.route pc).closedError then
        pure (.error .closed)
      else
        pure (.error (.io (toString routeError)))

/-! ## Command mailbox -/

/-- One command a cross-thread `openStream` or an off-lane body worker hands to the lane. The
request header block is already HPACK-encoded and the handle's completion is registered in the
session's live set by its id. A streamed body arrives as `bodyChunk` (one non-empty piece, never
the declared final piece: the core's `bodyEnd` ends the upload), `bodyEnd`, or `bodyFailed`. -/
private inductive Command where
  | open (handleId : Nat) (block : ByteArray) (endStream : Bool) (body : ByteArray)
      (declared : Option Nat)
  | bodyChunk (handleId : Nat) (piece : ByteArray)
  | bodyEnd (handleId : Nat)
  | bodyFailed (handleId : Nat) (detail : String)
  | cancel (handleId : Nat)
  | deadline (handleId : Nat)

private inductive OfferResult where
  | sent
  | full
  | closed

/-- One dedicated worker thread's local async driver: the queued continuation steps and the
condition variable its thread parks on while no step is queued. -/
private structure LocalDriver where
  pending : Std.Mutex (List LeanIn.Task.Item)
  ready : Std.Condvar
  cancel : LeanIn.Task.Cancel
  push : LeanIn.Task.Item → BaseIO Unit

namespace LocalDriver

private def new : IO LocalDriver := do
  let pending ← Std.Mutex.new ([] : List LeanIn.Task.Item)
  let ready ← Std.Condvar.new
  let cancel ← LeanIn.Task.Cancel.new
  let push : LeanIn.Task.Item → BaseIO Unit := fun item => do
    pending.atomically do
      modify fun items => items ++ [item]
    ready.notifyAll
  pure { pending := pending, ready := ready, cancel := cancel, push := push }

private partial def loop {α : Type} (driver : LocalDriver)
    (result : LeanIn.Task.Join α) : IO α := do
  match ← LeanIn.Task.Join.value? result with
  | some value => pure value
  | none =>
      let item ← driver.pending.atomicallyOnce driver.ready
        (pred := do return !(← get).isEmpty)
        (k := do
          let items ← get
          match items with
          | item :: rest =>
              set rest
              return item
          | [] =>
              throw (IO.userError
                "TransportLeanin.H2.Outbound: local async driver woke with no queued step"))
      item.fire
      loop driver result

/-- Run one `Task.Async` computation on this driver's thread until it completes, executing its
queued continuation items there and parking the thread while none is queued. -/
private def run {α : Type} (driver : LocalDriver) (op : LeanIn.Task.Async α) : IO α := do
  let result ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join α))
  let ctx := LeanIn.Task.Ctx.unbound driver.cancel driver.push
  op.step (fun value _ => do
    let _ ← LeanIn.Task.Join.resolveFirst? result driver.push value
    pure ()) ctx
  loop driver result

end LocalDriver

/-- The data ring carries every command in one FIFO at the dispatcher's bounded capacity; the
control ring exists only because the queue shape requires one and is unused. -/
private def commandMailboxCapacity : Nat := 64
private def commandMailboxControlCapacity : Nat := 1

/-- The lane's bounded command mailbox over `LeanIn.Runtime.LaneHandoff.Mpsc`. Producers offer
commands into the shared data ring; the connection owner lane drains them, and the attached
pinned-connection wake route wakes that lane through the queue's durable arm/wake protocol. -/
private structure CommandMailbox where
  queue : LeanIn.Runtime.LaneHandoff.Mpsc

namespace CommandMailbox

private def new : IO CommandMailbox := do
  let queue ← LeanIn.Runtime.LaneHandoff.Mpsc.new
    commandMailboxCapacity commandMailboxControlCapacity
  pure { queue := queue }

/-- Offer one command without blocking: `.accepted` maps to `.sent`, and `.full` or `.closed`
to the existing refusal outcomes. An owed owner wake is pushed by the queue through its attached
strict wake target. -/
private def offer (mailbox : CommandMailbox) (command : Command) : IO OfferResult := do
  match ← LeanIn.Runtime.LaneHandoff.Mpsc.tryOffer mailbox.queue command with
  | .accepted => pure .sent
  | .full => pure .full
  | .closed => pure .closed

/-- Take every queued command in FIFO order and report whether the mailbox is closed. -/
private def takeBatch (mailbox : CommandMailbox) : IO (List Command × Bool) := do
  match ← LeanIn.Runtime.LaneHandoff.Mpsc.takeDataBatch (α := Command) mailbox.queue
      commandMailboxCapacity with
  | .batch commands => pure (commands, false)
  | .empty => pure ([], false)
  | .closed => pure ([], true)

/-- Account one processed command batch against the queue's in-flight count. -/
private def settle (mailbox : CommandMailbox) (count : Nat) : IO Unit := do
  let _ ← LeanIn.Runtime.LaneHandoff.Mpsc.settleInFlight mailbox.queue count
  pure ()

/-- Close the mailbox idempotently: destroy the queue so later offers are refused closed,
accepted-but-unprocessed commands are released, the lane wakes, and a body worker parked in the
blocking offer settles closed. -/
private def close (mailbox : CommandMailbox) : IO Unit :=
  LeanIn.Runtime.LaneHandoff.Mpsc.destroy mailbox.queue

/-- Offer one command, waiting for room when the mailbox is full. Used only by an off-lane body
worker, whose offer may wait on a bounded mailbox; `openStream` keeps the non-blocking `offer`
and its `.full` refusal. The blocking offer runs `Mpsc.offer` on the worker thread's local async
driver so the worker thread parks and no carrier blocks. Returns `false` when the mailbox is
closed. -/
private partial def offerWaiting (driver : LocalDriver) (mailbox : CommandMailbox)
    (command : Command) : IO Bool := do
  match ← driver.run (LeanIn.Runtime.LaneHandoff.Mpsc.offer mailbox.queue command) with
  | .accepted => pure true
  | .closed => pure false
  | .full => offerWaiting driver mailbox command

end CommandMailbox

/-! ## Lane wake bridge -/

/-- The lane's wake cell and the one owner-wake await that can resolve it. The lane selects over
`cell`; when the cell is unresolved and no await is active, one `Mpsc.awaitOwner` await runs on
the owner lane and resolves the cell through the lane push. The lane replaces the cell only after
its wake arm observes the resolved cell and drains queued commands before parking again, so a
wake is never lost or consumed ahead of a drain. -/
private structure WakeState where
  cell : LeanIn.Task.Join Unit
  active : Bool := false
  token : Option LeanIn.Task.Cancel := none

private structure WakeBridge where
  state : Std.Mutex WakeState

namespace WakeBridge

private def new : IO WakeBridge := do
  let cell ← LeanIn.Task.Join.new
  let state ← Std.Mutex.new ({ cell := cell } : WakeState)
  pure { state := state }

/-- The wake cell the lane's select waits on. -/
private def cell (bridge : WakeBridge) : IO (LeanIn.Task.Join Unit) :=
  bridge.state.atomically do pure (← get).cell

/-- Claim the right to start one owner-wake await for the current cell when no await is active
and the cell is unresolved, returning that cell and a fresh cancellation token. -/
private def begin (bridge : WakeBridge) :
    IO (Option (LeanIn.Task.Join Unit × LeanIn.Task.Cancel)) := do
  let (active, currentCell) ← bridge.state.atomically do
    let st ← get
    pure (st.active, st.cell)
  if active then
    pure none
  else
    match ← LeanIn.Task.Join.value? currentCell with
    | some _ => pure none
    | none =>
        let token ← LeanIn.Task.Cancel.new
        let claimed ← bridge.state.atomically do
          let st ← get
          if st.active then pure false
          else
            set { st with active := true, token := some token }
            pure true
        if claimed then pure (some (currentCell, token)) else pure none

/-- Record that the await carrying `token` finished after it resolved its cell. -/
private def finish (bridge : WakeBridge) (token : LeanIn.Task.Cancel) : IO Unit :=
  bridge.state.atomically do
    let st ← get
    match st.token with
    | some current =>
        if LeanIn.Task.Cancel.id current == LeanIn.Task.Cancel.id token then
          set { st with active := false, token := none }
    | none => pure ()

/-- Replace the observed wake cell with a fresh one for the next park, retiring any token still
attached to the old cell. -/
private def reset (bridge : WakeBridge) : IO Unit := do
  let fresh ← LeanIn.Task.Join.new
  let token? ← bridge.state.atomically do
    let st ← get
    set { st with cell := fresh, active := false, token := none }
    pure st.token
  match token? with
  | some token => BaseIO.toIO token.set
  | none => pure ()

/-- Retire the bridge when the lane ends: cancel a parked await and leave no live token. -/
private def close (bridge : WakeBridge) : IO Unit := do
  let token? ← bridge.state.atomically do
    let st ← get
    set { st with active := false, token := none }
    pure st.token
  match token? with
  | some token => BaseIO.toIO token.set
  | none => pure ()

end WakeBridge

/-! ## Body pull gate -/

/-- The per-stream coordination between the lane and one off-lane body worker. `admitted` is set
once the core has written the stream's HEADERS and the stream is active, so no source pull
precedes the HEADERS write. `offered` counts octets the worker has handed to the lane and
`written` counts octets the lane has written from the core's DATA actions; the worker pulls the
next piece only when `written >= offered`, so at most one piece is in flight beyond the wire.
`finished` is set when the stream retires or the connection tears down, stopping all pulls. -/
private structure BodyGateState where
  admitted : Bool := false
  finished : Bool := false
  offered : Nat := 0
  written : Nat := 0

private structure BodyGate where
  state : Std.Mutex BodyGateState
  ready : Std.Condvar

namespace BodyGate

private def new : IO BodyGate := do
  pure { state := ← Std.Mutex.new ({} : BodyGateState), ready := ← Std.Condvar.new }

/-- Mark the stream admitted on the wire and wake a waiting worker. -/
private def admit (gate : BodyGate) : IO Unit := do
  gate.state.atomically do
    let st ← get
    if !st.finished && !st.admitted then
      set { st with admitted := true }
  gate.ready.notifyAll

/-- Mark the stream or connection finished and wake a waiting worker so it stops pulling. -/
private def finish (gate : BodyGate) : IO Unit := do
  gate.state.atomically do
    let st ← get
    if !st.finished then
      set { st with finished := true }
  gate.ready.notifyAll

private def isFinished (gate : BodyGate) : IO Bool :=
  gate.state.atomically do pure (← get).finished

/-- Record octets the lane has written for this stream from the core's DATA actions. -/
private def noteWritten (gate : BodyGate) (octets : Nat) : IO Unit := do
  gate.state.atomically do
    let st ← get
    if !st.finished then
      set { st with written := st.written + octets }
  gate.ready.notifyAll

/-- Record octets the worker has handed to the lane. -/
private def noteOffered (gate : BodyGate) (octets : Nat) : IO Unit :=
  gate.state.atomically do
    let st ← get
    set { st with offered := st.offered + octets }

/-- Wait until the worker may pull: the stream is admitted and every previously offered octet has
left the wire, or the stream is finished. Returns `false` when the stream finished. -/
private def waitReady (gate : BodyGate) : IO Bool :=
  gate.state.atomicallyOnce gate.ready
    (pred := do
      let st ← get
      return st.finished || (st.admitted && st.written >= st.offered))
    (k := do
      let st ← get
      return !st.finished)

end BodyGate

/-! ## Duplex response queue -/

/-- One duplex stream's response-piece queue: the DATA pieces the lane has published, in wire
order, and whether the stream has ended. `wake` is the `Join` cell a loop-owning reader awaits,
resolved on each publication and replaced when the reader empties the queue, mirroring the
command mailbox's wake discipline. -/
private structure DuplexState where
  front : List Http.StreamPiece := []
  back : List Http.StreamPiece := []
  ended : Bool := false
  wake : LeanIn.Task.Join Unit

private structure DuplexQueue where
  state : Std.Mutex DuplexState
  ready : Std.Condvar
  push : LeanIn.Task.Item → BaseIO Unit
  isOwner : IO Bool
  awaitOnOwner : LeanIn.Task.Join Unit → IO Unit

private inductive QueueStep where
  | piece (piece : Http.StreamPiece)
  | ended
  | wait (wake : LeanIn.Task.Join Unit)

namespace DuplexQueue

private def new (push : LeanIn.Task.Item → BaseIO Unit) (isOwner : IO Bool)
    (awaitOnOwner : LeanIn.Task.Join Unit → IO Unit) : IO DuplexQueue := do
  let wake ← LeanIn.Task.Join.new
  pure { state := ← Std.Mutex.new ({ wake := wake } : DuplexState)
         ready := ← Std.Condvar.new
         push, isOwner, awaitOnOwner }

/-- Publish one response piece without blocking the lane: append it to the queue and resolve the
queue's current wake cell. A queue that has already ended ignores the piece. -/
private def append (queue : DuplexQueue) (piece : Http.StreamPiece) : IO Unit := do
  let wake? ← queue.state.atomically do
    let st ← get
    if st.ended then
      pure none
    else
      set { st with back := piece :: st.back }
      pure (some st.wake)
  match wake? with
  | none => pure ()
  | some wake =>
      let _ ← LeanIn.Task.Join.resolveFirst? wake queue.push ()
      queue.ready.notifyAll

/-- End the queue: no further piece will be published and a waiting reader wakes to drain what is
queued and observe `none`. Idempotent. -/
private def finish (queue : DuplexQueue) : IO Unit := do
  let wake? ← queue.state.atomically do
    let st ← get
    if st.ended then
      pure none
    else
      set { st with ended := true }
      pure (some st.wake)
  match wake? with
  | none => pure ()
  | some wake =>
      let _ ← LeanIn.Task.Join.resolveFirst? wake queue.push ()
      queue.ready.notifyAll

/-- Take the next queued piece without waiting, or report that the queue ended or that the
reader must wait on the returned wake cell. When the reader empties a live queue the wake cell
is replaced so a later append resolves a fresh cell. -/
private def takeOrWait (queue : DuplexQueue) : IO QueueStep := do
  queue.state.atomically do
    let st ← get
    match st.front with
    | piece :: rest =>
        let st' := { st with front := rest }
        if rest.isEmpty && st.back.isEmpty && !st.ended then
          let fresh ← LeanIn.Task.Join.new
          set { st' with wake := fresh }
        else
          set st'
        pure (.piece piece)
    | [] =>
        match st.back with
        | [] =>
            if st.ended then pure .ended else pure (.wait st.wake)
        | _ =>
            match st.back.reverse with
            | [] =>
                if st.ended then pure .ended else pure (.wait st.wake)
            | piece :: rest =>
                let st' := { st with front := rest, back := [] }
                if rest.isEmpty && !st.ended then
                  let fresh ← LeanIn.Task.Join.new
                  set { st' with wake := fresh }
                else
                  set st'
                pure (.piece piece)

/-- Pull one response piece. Called on the carrier loop's owning thread, a wait parks on the
queue's wake cell through the loop driver (`awaitOnOwner`); called on any other thread, it waits
on the queue's condvar while the session's lane is driven — by its carrier's shift for a
driven-lane session, or by the loop-owning thread's `runOn` for a session opened on the owning
thread. A completed stream returns `none` once the pieces already queued have been drained. -/
private partial def readPiece (queue : DuplexQueue) : IO (Option Http.StreamPiece) := do
  match ← queue.takeOrWait with
  | .piece piece => pure (some piece)
  | .ended => pure none
  | .wait wake =>
      if ← queue.isOwner then
        queue.awaitOnOwner wake
      else
        queue.state.atomicallyOnce queue.ready
          (pred := do
            let st ← get
            return st.ended || !st.front.isEmpty || !st.back.isEmpty)
          (k := pure ())
      readPiece queue

private def read? (queue : DuplexQueue) : IO (Option Http.StreamPiece) :=
  readPiece queue

end DuplexQueue

/-! ## Session core state -/

/-- One stream's completion latch: the raw completion recorded by the lane, with a `Join` for the
owner-await driver and a condvar for a waiting non-owner thread. -/
private abbrev StreamLatch := Latch Completion

/-- The shared session resources: the bounded command mailbox, the lane wake bridge, the live
stream latches keyed by handle id, the body gates of streamed-body streams keyed by handle id, the
final raw completions and typed loss of a failing connection episode, and the session's lane push
and await token. -/
private structure Core where
  mailbox : CommandMailbox
  wake : WakeBridge
  live : Std.Mutex (List (Nat × StreamLatch))
  gates : Std.Mutex (List (Nat × BodyGate))
  duplexes : Std.Mutex (List (Nat × DuplexQueue))
  pendingPieces : IO.Ref (List (DuplexQueue × ByteArray))
  nextId : IO.Ref Nat
  push : LeanIn.Task.Item → BaseIO Unit
  cancelToken : LeanIn.Task.Cancel
  finalPending : Std.Mutex (List (Nat × Completion))
  loss : Std.Mutex (Option Loss)
  clock : LeanIn.Runtime.Clock
  stop : LeanIn.Task.Task Unit
  readDeadline : Option Std.Time.Millisecond.Offset
  deadlineAt : Option Nat

private def removeLiveEntry
    (live : Std.Mutex (List (Nat × StreamLatch)))
    (handleId : Nat) : IO Unit :=
  live.atomically do
    modify fun entries => entries.filter fun entry => entry.1 != handleId

namespace Core

private def takeLive (core : Core) (handleId : Nat) :
    IO (Option StreamLatch) :=
  core.live.atomically do
    let entries ← get
    match entries.findSome? (fun entry => if entry.1 == handleId then some entry.2 else none) with
    | none => pure none
    | some latch =>
        set (entries.filter fun entry => entry.1 != handleId)
        pure (some latch)

/-- Associate one streamed-body stream's gate with its handle id. -/
private def addGate (core : Core) (handleId : Nat) (gate : BodyGate) : IO Unit :=
  core.gates.atomically do
    modify fun entries => entries ++ [(handleId, gate)]

private def findGate? (core : Core) (handleId : Nat) : IO (Option BodyGate) :=
  core.gates.atomically do
    pure ((← get).findSome? fun entry => if entry.1 == handleId then some entry.2 else none)

/-- Mark a stream's body gate finished and drop it from the table. A later completion for the same
handle finds no gate. -/
private def finishGate (core : Core) (handleId : Nat) : IO Unit := do
  let gate? ← core.gates.atomically do
    let entries ← get
    let found := entries.findSome? fun entry => if entry.1 == handleId then some entry.2 else none
    set (entries.filter fun entry => entry.1 != handleId)
    pure found
  match gate? with
  | some gate => gate.finish
  | none => pure ()

/-- Admit a stream's body gate once the core has written its HEADERS and the stream is active. -/
private def admitGate (core : Core) (handleId : Nat) : IO Unit := do
  match ← core.findGate? handleId with
  | some gate => gate.admit
  | none => pure ()

/-- Admit every body gate whose stream is active in `state`, after the lane has processed the
commands and frames that may have written a queued stream's HEADERS or admitted it. -/
private def admitGatesFor (core : Core) (state : Http.H2.Multiplexer.State)
    (active : List (UInt32 × Nat)) : IO Unit := do
  let gates ← core.gates.atomically do pure (← get)
  for gateEntry in gates do
    match active.findSome?
        (fun bound => if bound.2 == gateEntry.1 then some bound.1 else none) with
    | some streamId =>
        if Http.H2.Multiplexer.State.streamActive state streamId then
          gateEntry.2.admit
    | none => pure ()

/-- Associate one duplex stream's response-piece queue with its handle id. -/
private def addDuplex (core : Core) (handleId : Nat) (queue : DuplexQueue) : IO Unit :=
  core.duplexes.atomically do
    modify fun entries => entries ++ [(handleId, queue)]

private def findDuplex? (core : Core) (handleId : Nat) : IO (Option DuplexQueue) :=
  core.duplexes.atomically do
    pure ((← get).findSome? fun entry => if entry.1 == handleId then some entry.2 else none)

/-- End a duplex stream's queue and drop it from the table. A later completion for the same
handle finds no queue. -/
private def finishDuplex (core : Core) (handleId : Nat) : IO Unit := do
  let queue? ← core.duplexes.atomically do
    let entries ← get
    let found := entries.findSome? fun entry => if entry.1 == handleId then some entry.2 else none
    set (entries.filter fun entry => entry.1 != handleId)
    pure found
  match queue? with
  | some queue => queue.finish
  | none => pure ()

/-- Stage one response DATA payload for a duplex handle. The lane delivers staged pieces after
the iteration's frames are processed; a non-duplex stream's handle id has no queue and stages
nothing. -/
private def recordPiece (core : Core) (handleId : Nat) (bytes : ByteArray) : IO Unit := do
  match ← core.findDuplex? handleId with
  | none => pure ()
  | some queue =>
      core.pendingPieces.modify fun pending => pending ++ [(queue, bytes)]

private def takePieces (core : Core) : IO (List (DuplexQueue × ByteArray)) :=
  core.pendingPieces.modifyGet fun pending => (pending, [])

/-- Deliver the iteration's staged response pieces to their duplex queues. Called before
`deliverCompletions` so a DATA frame carrying END_STREAM publishes its octets before the same
iteration's completion ends the queue. -/
private def deliverPieces (_core : Core) (pieces : List (DuplexQueue × ByteArray)) : IO Unit := do
  for entry in pieces do
    entry.1.append (.data entry.2)

/-- Record `octets` of DATA the lane has written for `handleId`'s stream, waking the body worker
once all offered octets have left the wire. A buffered-body stream has no gate and is a no-op. -/
private def noteWritten (core : Core) (handleId : Nat) (octets : Nat) : IO Unit := do
  if octets == 0 then
    pure ()
  else
    match ← core.findGate? handleId with
    | some gate => gate.noteWritten octets
    | none => pure ()

/-- Record one completion for a live stream, consuming its live-set entry. The latch's wake path
signals the waiter; the waiter's continuation runs on its own thread, never on the lane. -/
private def publishCompletion (core : Core) (handleId : Nat) (completion : Completion) :
    IO Unit := do
  -- End the duplex queue before the completion becomes visible, so a caller that reads after
  -- `await` returns observes the ended queue rather than blocking on a wake that never comes.
  core.finishDuplex handleId
  match ← core.takeLive handleId with
  | some latch => latch.publish completion
  | none => pure ()
  core.finishGate handleId

/-- Deliver a batch of raw stream completions to their latches. Called after the lane's protocol
work for an iteration has finished, so a completion never stops the driver before the lane has
processed the rest of the buffered frames. -/
private def deliverCompletions (core : Core) (completions : List (Nat × Completion)) :
    IO Unit := do
  for entry in completions do
    core.publishCompletion entry.1 entry.2

/-- Hold raw completions produced on a failing connection path until the connection episode's
teardown step publishes them, so the lane does not wake an awaiter before its own teardown. -/
private def recordFinalPending (core : Core) (completions : List (Nat × Completion)) :
    IO Unit :=
  core.finalPending.atomically do
    modify fun pending => pending ++ completions

private def takeFinalPending (core : Core) : IO (List (Nat × Completion)) :=
  core.finalPending.atomically do
    let pending ← get
    set ([] : List (Nat × Completion))
    pure pending

/-- Record the first typed classification of a failing connection episode. A later classification
does not replace it. -/
private def recordLoss (core : Core) (loss : Loss) : IO Unit :=
  core.loss.atomically do
    let current ← get
    if current.isNone then
      set (some loss)

private def takeLoss (core : Core) : IO (Option Loss) :=
  core.loss.atomically do
    let loss ← get
    set (none : Option Loss)
    pure loss

/-- Fail every live stream not already retired by a per-stream outcome, publishing its typed
failure so the awaiting thread classifies nothing on the lane. -/
private def failLive (core : Core) (failure : StreamFailure) : IO Unit := do
  let entries ← core.live.atomically do
    let entries ← get
    set ([] : List (Nat × StreamLatch))
    pure entries
  for entry in entries do
    core.finishDuplex entry.1
    entry.2.publish (.failed failure)
    core.finishGate entry.1

end Core

/-- The relative bound for one connection read: the caller's `readDeadline` reduced by the
whole-millisecond remainder of `deadlineAt` on the session clock, floored. A boundary already at
or past the absolute instant, or a reduced bound of zero, is `.error .deadline` and fails the
read before it is submitted. -/
private def effectiveRecvDeadline (core : Core) :
    IO (Except LeanIn.Net.Error (Option Std.Time.Millisecond.Offset)) := do
  let absolute : Except LeanIn.Net.Error (Option Std.Time.Millisecond.Offset) ←
    match core.deadlineAt with
    | none => pure (.ok none)
    | some instant =>
        let now ← core.clock.now
        if now >= instant then
          pure (.error .deadline)
        else
          let remaining := (instant - now) / 1000000
          if remaining == 0 then
            pure (.error .deadline)
          else
            pure (.ok (some (Std.Time.Millisecond.Offset.ofNat remaining)))
  match absolute with
  | .error error => pure (.error error)
  | .ok absoluteDeadline =>
      let deadline : Option Std.Time.Millisecond.Offset :=
        match core.readDeadline, absoluteDeadline with
        | none, none => none
        | some relative, none => some relative
        | none, some bound => some bound
        | some relative, some bound =>
            if relative.toInt ≤ bound.toInt then some relative else some bound
      match deadline with
      | none => pure (.ok none)
      | some bound =>
          if bound.toInt ≤ 0 then pure (.error .deadline)
          else pure (.ok (some bound))

/-! ## Frame scanning and the pure-core driver helpers -/

private inductive FrameScan where
  | needMore
  | malformed (error : Http.H2.Codec.FrameError)
  | frame (frame : Http.H2.Codec.Frame) (rest : ByteArray)

private def scanFrame (buffer : ByteArray) : FrameScan :=
  match Http.H2.Codec.decode buffer 0 Http.H2.Codec.defaultMaxFrameSize with
  | .ok (frame, consumed) => .frame frame (buffer.extract consumed buffer.size)
  | .error (.incompleteHeader) => .needMore
  | .error (.incompletePayload _ _) => .needMore
  | .error error => .malformed error

/-- One failure carried out of the lane's protocol processing: the core error, the connection state
at the failure, the active stream bindings and the raw completions already accumulated for this
iteration. The lane records the failAll outcomes and returns the body error so the teardown step
publishes every completion without the lane waking an awaiter ahead of its own teardown. -/
private abbrev LaneError :=
  Http.H2.StreamError × Http.H2.Multiplexer.State × List (UInt32 × Nat) × List (Nat × Completion)

private abbrev LaneResult (α : Type) := Except LaneError α

/-- Map the pure core's `failAll` tokens through the active stream bindings and append them to the
raw completions already accumulated for this iteration. The live streams not mapped here are failed
by the teardown step's `failLive`. -/
private def failAllCompletions (active : List (UInt32 × Nat))
    (pending : List (Nat × Completion)) (state : Http.H2.Multiplexer.State)
    (error : Http.H2.StreamError) : List (Nat × Completion) :=
  let loss := connectionLossOfError error
  let (_, tokens) := Http.H2.Multiplexer.failAll state error
  let step (acc : List (Nat × Completion))
      (entry : UInt32 × Except Http.H2.StreamError Http.H2.Result) :=
    match active.findSome? (fun bound => if bound.1 == entry.1 then some bound.2 else none) with
    | none => acc
    | some handleId => acc ++ [(handleId, .failed loss.streamFailure)]
  tokens.toList.foldl step pending

/-! ## Handshake and lane loop -/

/-- Send the client connection preface and initial SETTINGS. -/
private def sendPreface (pc : LeanIn.Runtime.PinnedConn) :
    LeanIn.Runtime.Pinned (Except Error Unit) := do
  match Http.H2.Codec.Settings.frame Http.H2.clientSettings with
  | .error error =>
      pure (.error (.receiveFailed s!"the client SETTINGS are malformed: {reprStr error}"))
  | .ok settingsFrame =>
      match Http.H2.Codec.encode settingsFrame Http.H2.Codec.defaultMaxFrameSize with
      | .error error =>
          pure (.error (.receiveFailed s!"the client SETTINGS could not be encoded: {reprStr error}"))
      | .ok settingsBytes =>
          match ← pinnedSend pc (Http.H2.connectionPreface ++ settingsBytes) with
          | .error ioError => pure (.error (.sendFailed (causeText ioError)))
          | .ok () => pure (.ok ())

/-- Read the server's initial SETTINGS, validate and acknowledge it, and return the derived
settings beside any octets already read past it. Each connection receive uses the session's
caller-supplied controls and fails a spent read boundary before submitting a read. -/
private partial def readServerSettings (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (buffer : ByteArray) :
    LeanIn.Runtime.Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match scanFrame buffer with
  | .needMore =>
      let deadlineOutcome ← ownerIO pc (effectiveRecvDeadline core)
      match deadlineOutcome with
      | .error _ =>
          pure (.error (.receiveFailed
            "the HTTP/2 server SETTINGS read reached its deadline"))
      | .ok effective =>
          match ← pinnedRecvWith? pc core.clock
              { size := 65536, deadline := effective, stop := some core.stop } with
          | .ok (some (some bytes)) => readServerSettings pc core (buffer ++ bytes)
          | .ok (some none) =>
              pure (.error (.receiveFailed
                "the HTTP/2 connection closed before the server's initial SETTINGS"))
          | .ok none =>
              pure (.error (.receiveFailed
                "the HTTP/2 server SETTINGS read reached its deadline"))
          | .error .deadline =>
              pure (.error (.receiveFailed
                "the HTTP/2 server SETTINGS read reached its deadline"))
          | .error .cancelled =>
              pure (.error (.receiveFailed
                "the HTTP/2 server SETTINGS read was stopped"))
          | .error .closed =>
              pure (.error (.receiveFailed
                "the HTTP/2 connection closed before the server's initial SETTINGS"))
          | .error .busy =>
              pure (.error (.receiveFailed
                "the HTTP/2 server SETTINGS read was refused as busy"))
          | .error (.io message) =>
              pure (.error (.receiveFailed
                s!"reading the HTTP/2 server SETTINGS failed: {message}"))
          | .error (.connect message) =>
              pure (.error (.receiveFailed
                s!"reading the HTTP/2 server SETTINGS failed: {message}"))
          | .error (.dns message) =>
              pure (.error (.receiveFailed
                s!"reading the HTTP/2 server SETTINGS failed: {message}"))
  | .malformed error =>
      pure (.error (.receiveFailed
        s!"the HTTP/2 server frame could not be decoded: {reprStr error}"))
  | .frame frame rest =>
      if frame.frameType == .goAway then
        pure (.error (.receiveFailed
          s!"the HTTP/2 server sent GOAWAY during the handshake: {reprStr (Http.H2.goAwayRefusal frame)}"))
      else if frame.frameType != .settings then
        pure (.error (.receiveFailed
          s!"the HTTP/2 server's first frame was {reprStr frame.frameType}, not SETTINGS"))
      else if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        pure (.error (.receiveFailed
          "the HTTP/2 server's first SETTINGS frame was an acknowledgement"))
      else
        match Http.H2.Codec.Settings.decode frame with
        | .error error =>
            pure (.error (.receiveFailed
              s!"the HTTP/2 server SETTINGS were malformed: {reprStr error}"))
        | .ok settings =>
            match Http.H2.forbiddenSetting? settings with
            | some error =>
                pure (.error (.receiveFailed
                  s!"the HTTP/2 server SETTINGS carried a forbidden setting: {reprStr error}"))
            | none =>
                match Http.H2.Codec.encode Http.H2.Codec.Settings.ackFrame
                    Http.H2.Codec.defaultMaxFrameSize with
                | .error error =>
                    pure (.error (.receiveFailed
                      s!"the SETTINGS acknowledgement could not be encoded: {reprStr error}"))
                | .ok ackBytes =>
                    match ← pinnedSend pc ackBytes with
                    | .error ioError => pure (.error (.sendFailed (causeText ioError)))
                    | .ok () =>
                        pure (.ok
                          ({ maxFrameSize := Http.H2.maxFrameSizeOf settings
                             initialWindowSize := Http.H2.initialWindowSizeOf settings
                             maxConcurrentStreams := Http.H2.maxConcurrentStreamsOf settings },
                           rest))

/-- Perform the h2c prior-knowledge handshake: write the preface and client SETTINGS, read and
acknowledge the server SETTINGS, and return the server's settings with the leftover bytes. -/
private def handshake (pc : LeanIn.Runtime.PinnedConn) (core : Core) :
    LeanIn.Runtime.Pinned (Except Error (Http.H2.ServerSettings × ByteArray)) := do
  match ← sendPreface pc with
  | .error error => pure (.error error)
  | .ok () => readServerSettings pc core ByteArray.empty

/-- One parked lane step's outcome: the read cell settled with its read outcome, or the wake
bridge's cell signalled. -/
private inductive ParkOutcome where
  | read (outcome : Except LeanIn.Net.Error (Option (Option ByteArray)))
  | wake

/-- The pinned-body machine for one lane park: awaits `Runtime.select` over the outstanding read
cell and the wake bridge's cell through the route's owner-lane machine-await, so the resumed lane
step is delivered on the owner lane and a stop while parked aborts the await once with the route's
closed error. -/
private async def parkMachine (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (readCell : LeanIn.Task.Join (Except LeanIn.Net.Error (Option (Option ByteArray))))
    (wakeCell : LeanIn.Task.Join Unit) :
    ParkOutcome := do
  let chosen : ParkOutcome :=
    await (LeanIn.Async.awaitOp push
      (LeanIn.Runtime.select
        (LeanIn.Runtime.SelectArm.cell readCell (fun outcome => ParkOutcome.read outcome))
        [LeanIn.Runtime.SelectArm.cell wakeCell (fun _ => ParkOutcome.wake)]))
  return chosen

/-- Run one park step through the connection's owner-lane route: the machine's done and typed-fail
channels settle the route body, while an owner stop aborts the machine once and the route's own
closed settlement returns the connection's closed error to the lane without running any machine
continuation after the abort. -/
private def parkStep (pc : LeanIn.Runtime.PinnedConn)
    (push : LeanIn.Task.Item → BaseIO Unit)
    (readCell : LeanIn.Task.Join (Except LeanIn.Net.Error (Option (Option ByteArray))))
    (wakeCell : LeanIn.Task.Join Unit)
    (queue : LeanIn.Runtime.LaneHandoff.Mpsc)
    (wake : WakeBridge) :
    LeanIn.Runtime.Pinned (Except IO.Error ParkOutcome) := do
  let route := LeanIn.Runtime.PinnedConn.route pc
  let body : LeanIn.Runtime.PinnedConn → LeanIn.Task.EAsync IO.Error ParkOutcome :=
    fun pc' =>
      ⟨fun k ctx => do
        let bridgeError : Option IO.Error ←
          match ← wake.begin with
          | none => pure none
          | some (cell, token) =>
              let bridgeCtx := (LeanIn.Runtime.PinnedConn.route pc').opCtx token push
              let bridge : LeanIn.Task.Async Unit :=
                ⟨fun resume ctx' =>
                  (LeanIn.Runtime.LaneHandoff.Mpsc.awaitOwner queue).step
                    (fun _ _ => do
                      let _ ← LeanIn.Task.Join.resolveFirst? cell push ()
                      wake.finish token
                      resume () ctx')
                    ctx'⟩
              try
                bridge.step (fun _ _ => pure ()) bridgeCtx
                pure none
              catch error =>
                wake.finish token
                pure (some error)
        match bridgeError with
        | some error => k (.error error) ctx
        | none =>
            parkMachine.runWithAbort pc' push readCell wakeCell
              ({ done := fun outcome => k (.ok outcome) ctx
                 fail := fun error => k (.error error) ctx } :
                LeanIn.Async.CompletionOf IO.Error ParkOutcome)
              (fun _ => pure ())⟩
  route.run body

/-- The outstanding read's producer: one controlled receive whose outcome is resolved into the
caller-owned read cell through the session's lane push before the child returns, so a
wake-win never drops bytes and the same read is never reticketed while it is outstanding. A
spent read boundary resolves the cell with `.error .deadline` without starting a read. -/
private def readChild (pc : LeanIn.Runtime.PinnedConn)
    (readCell : LeanIn.Task.Join (Except LeanIn.Net.Error (Option (Option ByteArray))))
    (core : Core) : LeanIn.Runtime.Pinned Unit := do
  let deadlineOutcome ← ownerIO pc (effectiveRecvDeadline core)
  let outcome : Except LeanIn.Net.Error (Option (Option ByteArray)) ←
    match deadlineOutcome with
    | .error _ => pure (.error .deadline)
    | .ok effective =>
        match ← pinnedRecvWith? pc core.clock
            { size := 65536, deadline := effective, stop := some core.stop } with
        | .ok (some (some bytes)) => pure (.ok (some (some bytes)))
        | .ok (some none) => pure (.ok (some none))
        | .ok none => pure (.error .deadline)
        | .error error => pure (.error error)
  let _ ← ownerIO pc (LeanIn.Task.Join.resolveFirst? readCell core.push outcome)
  pure ()

/-- Encode and send one core frame action. -/
private def writeFrame (pc : LeanIn.Runtime.PinnedConn)
    (state : Http.H2.Multiplexer.State) (frame : Http.H2.Codec.Frame) :
    LeanIn.Runtime.Pinned (Except Http.H2.StreamError Unit) := do
  match Http.H2.Codec.encode frame (Http.H2.Multiplexer.State.maxFrameSize state) with
  | .error error => pure (.error (.protocol (.malformedFrame error)))
  | .ok bytes =>
      match ← pinnedSend pc bytes with
      | .error ioError => pure (.error (.transport (.writeFailed (causeText ioError))))
      | .ok () => pure (.ok ())

/-- Perform the core's actions in order: record raw stream completions and write frames. The
completions stay in the pure pending list until the iteration's protocol work finishes; no
response assembly or latch publication runs inside an action. A written DATA frame records its
payload octets against the stream's body gate, waking an off-lane worker when the previously
offered octets have left the wire. -/
private partial def performActionsList (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (active : List (UInt32 × Nat))
    (pending : List (Nat × Completion)) (actions : List Http.H2.Multiplexer.Action) :
    LeanIn.Runtime.Pinned
      (LaneResult (List (UInt32 × Nat) × List (Nat × Completion))) := do
  match actions with
  | [] => pure (.ok (active, pending))
  | action :: rest =>
      match action with
      | .publish streamId outcome =>
          match active.findSome?
              (fun bound => if bound.1 == streamId then some bound.2 else none) with
          | none => performActionsList pc core state active pending rest
          | some handleId =>
              performActionsList pc core state
                (active.filter fun bound => bound.1 != streamId)
                (pending ++ [(handleId, .settled outcome)]) rest
      | .writeFrame frame =>
          match ← writeFrame pc state frame with
          | .error error => pure (.error (error, state, active, pending))
          | .ok () =>
              if frame.frameType == .data then
                match active.findSome?
                    (fun bound => if bound.1 == frame.streamId then some bound.2 else none) with
                | some handleId =>
                    let _ ← ownerIO pc (core.noteWritten handleId frame.payload.size)
                    pure ()
                | none => pure ()
              performActionsList pc core state active pending rest

private def performActions (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (active : List (UInt32 × Nat))
    (pending : List (Nat × Completion)) (actions : Array Http.H2.Multiplexer.Action) :
    LeanIn.Runtime.Pinned
      (LaneResult (List (UInt32 × Nat) × List (Nat × Completion))) :=
  performActionsList pc core state active pending actions.toList

/-- Process every complete frame in `buffer` in wire order through the pure core, threading the
active stream bindings and the raw completions accumulated for this iteration. -/
private partial def processFrames (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (buffer : ByteArray)
    (active : List (UInt32 × Nat)) (pending : List (Nat × Completion)) :
    LeanIn.Runtime.Pinned
      (LaneResult
        (Http.H2.Multiplexer.State × ByteArray × List (UInt32 × Nat) ×
          List (Nat × Completion))) := do
  match scanFrame buffer with
  | .needMore => pure (.ok (state, buffer, active, pending))
  | .malformed error =>
      let streamError : Http.H2.StreamError := .protocol (.malformedFrame error)
      pure (.error (streamError, state, active, pending))
  | .frame frame rest =>
      let dataTarget? : Option Nat :=
        if frame.frameType == .data then
          active.findSome? (fun bound =>
            if bound.1 == frame.streamId then some bound.2 else none)
        else
          none
      let payloadOutcome : Except Http.H2.Codec.FrameError (Option (Nat × ByteArray)) :=
        match dataTarget? with
        | none => .ok none
        | some handleId =>
            match Http.H2.Codec.applicationPayload? frame with
            | .ok bytes => .ok (some (handleId, bytes))
            | .error error => .error error
      match payloadOutcome with
      | .error error =>
          pure (.error (.protocol (.malformedFrame error), state, active, pending))
      | .ok payload? =>
          match Http.H2.Multiplexer.step state (.frame frame) with
          | .error error => pure (.error (error, state, active, pending))
          | .ok (next, actions) =>
              match ← performActions pc core next active pending actions with
              | .error failure => pure (.error failure)
              | .ok (active', pending') =>
                  match payload? with
                  | some (handleId, bytes) =>
                      if bytes.isEmpty then
                        processFrames pc core next rest active' pending'
                      else do
                        let _ ← ownerIO pc (core.recordPiece handleId bytes)
                        processFrames pc core next rest active' pending'
                  | none =>
                      processFrames pc core next rest active' pending'

/-- Submit one opened stream into the pure core and write its initial actions. Refusals become raw
completions in the pending list, resolved by the awaiting thread. -/
private def processOpen (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State)
    (active : List (UInt32 × Nat)) (pending : List (Nat × Completion))
    (handleId : Nat) (block : ByteArray) (endStream : Bool) (body : ByteArray)
    (declared : Option Nat) :
    LeanIn.Runtime.Pinned
      (LaneResult
        (Http.H2.Multiplexer.State × List (UInt32 × Nat) × List (Nat × Completion))) := do
  match Http.H2.Multiplexer.submitRefusal? state block with
  | some exchangeError =>
      pure (.ok (state, active, pending ++ [(handleId, .exchangeRefused exchangeError)]))
  | none =>
      let streamId := UInt32.ofNat (Http.H2.Multiplexer.State.nextClientStreamId state)
      match Http.H2.Multiplexer.step state (.submit block endStream body declared) with
      | .error error =>
          -- A submission refusal is stream-local; the connection state is unchanged.
          pure (.ok (state, active, pending ++ [(handleId, .settled (.error error))]))
      | .ok (next, actions) =>
          let active' := active ++ [(streamId, handleId)]
          match ← performActions pc core next active' pending actions with
          | .error failure => pure (.error failure)
          | .ok (active'', pending') =>
              -- The core has written the HEADERS action above; only an active (admitted)
              -- stream may start body source pulls.
              if Http.H2.Multiplexer.State.streamActive next streamId then
                let _ ← ownerIO pc (core.admitGate handleId)
                pure (.ok (next, active'', pending'))
              else
                pure (.ok (next, active'', pending'))

/-- Feed one streamed-body command's core event through the pure core for the stream bound to
`handleId`, writing the core's actions. A command for an already retired binding is ignored. -/
private def processBodyCommand (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (active : List (UInt32 × Nat))
    (pending : List (Nat × Completion)) (handleId : Nat)
    (eventFor : UInt32 → Http.H2.Multiplexer.Event) :
    LeanIn.Runtime.Pinned
      (LaneResult
        (Http.H2.Multiplexer.State × List (UInt32 × Nat) × List (Nat × Completion))) := do
  match active.findSome?
      (fun bound => if bound.2 == handleId then some bound.1 else none) with
  | none => pure (.ok (state, active, pending))
  | some streamId =>
      if !Http.H2.Multiplexer.State.streamActive state streamId then
        pure (.ok (state, active, pending))
      else
        match Http.H2.Multiplexer.step state (eventFor streamId) with
        | .error error => pure (.error (error, state, active, pending))
        | .ok (next, actions) =>
            match ← performActions pc core next active pending actions with
            | .error failure => pure (.error failure)
            | .ok (active', pending') => pure (.ok (next, active', pending'))

/-- Feed one caller-delivered signal command through the pure core for the stream bound to
`handleId`, writing the core's actions. A command for a handle that is no longer active-bound is
ignored. The core's own transition retires an active stream with one RST_STREAM carrying the
CANCEL code and retires a queued submission without any wire write; it leaves a retired stream
unchanged. -/
private def processSignalCommand (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (active : List (UInt32 × Nat))
    (pending : List (Nat × Completion)) (handleId : Nat)
    (eventFor : UInt32 → Http.H2.Multiplexer.Event) :
    LeanIn.Runtime.Pinned
      (LaneResult
        (Http.H2.Multiplexer.State × List (UInt32 × Nat) × List (Nat × Completion))) := do
  match active.findSome?
      (fun bound => if bound.2 == handleId then some bound.1 else none) with
  | none => pure (.ok (state, active, pending))
  | some streamId =>
      match Http.H2.Multiplexer.step state (eventFor streamId) with
      | .error error => pure (.error (error, state, active, pending))
      | .ok (next, actions) =>
          match ← performActions pc core next active pending actions with
          | .error failure => pure (.error failure)
          | .ok (active', pending') => pure (.ok (next, active', pending'))

/-- Process queued open, streamed-body and signal commands in FIFO order. -/
private partial def processCommands (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (active : List (UInt32 × Nat))
    (pending : List (Nat × Completion)) (commands : List Command) :
    LeanIn.Runtime.Pinned
      (LaneResult
        (Http.H2.Multiplexer.State × List (UInt32 × Nat) × List (Nat × Completion))) := do
  match commands with
  | [] => pure (.ok (state, active, pending))
  | .open handleId block endStream body declared :: rest =>
      match ← processOpen pc core state active pending handleId block endStream body declared with
      | .error failure => pure (.error failure)
      | .ok (next, active', pending') => processCommands pc core next active' pending' rest
  | .bodyChunk handleId piece :: rest =>
      match ← processBodyCommand pc core state active pending handleId
          (fun streamId => .bodyChunk streamId piece false) with
      | .error failure => pure (.error failure)
      | .ok (next, active', pending') => processCommands pc core next active' pending' rest
  | .bodyEnd handleId :: rest =>
      match ← processBodyCommand pc core state active pending handleId
          (fun streamId => .bodyEnd streamId) with
      | .error failure => pure (.error failure)
      | .ok (next, active', pending') => processCommands pc core next active' pending' rest
  | .bodyFailed handleId detail :: rest =>
      match ← processBodyCommand pc core state active pending handleId
          (fun streamId => .bodyFailed streamId detail) with
      | .error failure => pure (.error failure)
      | .ok (next, active', pending') => processCommands pc core next active' pending' rest
  | .cancel handleId :: rest =>
      match ← processSignalCommand pc core state active pending handleId
          (fun streamId => .cancel streamId) with
      | .error failure => pure (.error failure)
      | .ok (next, active', pending') => processCommands pc core next active' pending' rest
  | .deadline handleId :: rest =>
      match ← processSignalCommand pc core state active pending handleId
          (fun streamId => .deadline streamId) with
      | .error failure => pure (.error failure)
      | .ok (next, active', pending') => processCommands pc core next active' pending' rest

/-- Offer one body worker command to the bounded mailbox, waiting for room when it is full. A
finished gate or a closed mailbox stops the worker without an offer. -/
private partial def offerBodyCommand (core : Core) (gate : BodyGate) (driver : LocalDriver)
    (command : Command) : IO Bool := do
  if ← gate.isFinished then
    pure false
  else
    core.mailbox.offerWaiting driver command

/-- Pull pieces from the caller's body source, one at a time, feeding the lane through the
mailbox. A piece is pulled only after the gate admits the stream and every previously offered
octet has been written by the lane; after offering a piece the worker records its octets and
waits for those octets to leave the wire before pulling again. Octets between pieces stay in the
caller's source. -/
private partial def pullBody (core : Core) (gate : BodyGate) (driver : LocalDriver)
    (handleId : Nat) (reader : Http.BodyReader) : IO Unit := do
  if ← gate.waitReady then
    let observation ← reader.next
    match observation with
    | .piece bytes =>
        if bytes.isEmpty then
          pullBody core gate driver handleId reader
        else
          if ← offerBodyCommand core gate driver (.bodyChunk handleId bytes) then
            gate.noteOffered bytes.size
            pullBody core gate driver handleId reader
          else
            pure ()
    | .end =>
        let _ ← offerBodyCommand core gate driver (.bodyEnd handleId)
        pure ()
    | .error detail =>
        let _ ← offerBodyCommand core gate driver
          (.bodyFailed handleId s!"the request body source failed: {detail}")
        pure ()

/-- The off-lane worker for one streamed request body. It opens the caller's source only after
the lane admits the stream, pulls pieces under the gate's credit rule, and reports an open or
pull failure through the lane's `bodyFailed` event. It never runs on the connection lane. -/
private def bodyWorker (core : Core) (gate : BodyGate) (handleId : Nat)
    (source : Http.BodySource) : IO Unit := do
  let driver ← LocalDriver.new
  try
    if ← gate.waitReady then
      let reader ← source.openReader
      pullBody core gate driver handleId reader
  catch error =>
    let _ ← offerBodyCommand core gate driver
      (.bodyFailed handleId s!"the request body source failed: {toString error}")
    pure ()

/-- End the body after a connection loss: record the episode's typed loss and return the body
error so the teardown step closes the mailbox, fails every remaining live stream with that typed
outcome and reports `.lost` on `connectPinned`. -/
private def connectionLostEnd (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (detail : String) (loss : Loss) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let _ ← ownerIO pc (core.recordLoss loss)
  pure (.error (.userError detail))

/-- The lane's lifetime loop: drain commands, process complete frames through the pure core,
deliver the iteration's raw completions to their latches, and otherwise park on a
`LeanIn.Runtime.select` over the read cell and the wake cell, awaited through the connection
route's machine-await. The lane never blocks on application work: the pure core produces raw
completions, the latch wake path signals the awaiting thread, and teardown happens in the
connection episode's own step. -/
private partial def laneLoop (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (state : Http.H2.Multiplexer.State) (buffer : ByteArray)
    (outstandingRead? :
      Option (LeanIn.Task.Join (Except LeanIn.Net.Error (Option (Option ByteArray)))))
    (active : List (UInt32 × Nat)) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  let (commands, mailboxClosed) ← ownerIO pc core.mailbox.takeBatch
  if mailboxClosed then
    -- The teardown step fails every live stream and closes the episode after the body returns;
    -- the lane itself wakes no awaiter before its teardown has run.
    pure (.ok ())
  else
    let processed ← processCommands pc core state active [] commands
    let _ ← ownerIO pc (core.mailbox.settle commands.length)
    match processed with
    | .error (error, errorState, errorActive, errorPending) =>
        let final := failAllCompletions errorActive errorPending errorState error
        let _ ← ownerIO pc do
          core.recordLoss (connectionLossOfError error)
          core.recordFinalPending final
        pure (.error (.userError (streamErrorText error)))
    | .ok (stateAfterCommands, activeAfterCommands, pendingAfterCommands) =>
        match ← processFrames pc core stateAfterCommands buffer activeAfterCommands
            pendingAfterCommands with
        | .error (error, errorState, errorActive, errorPending) =>
            let final := failAllCompletions errorActive errorPending errorState error
            let _ ← ownerIO pc do
              core.recordLoss (connectionLossOfError error)
              core.recordFinalPending final
            pure (.error (.userError (streamErrorText error)))
        | .ok (state', buffer', active', pending') =>
            let _ ← ownerIO pc do
              let pieces ← core.takePieces
              core.deliverPieces pieces
              if !pending'.isEmpty then core.deliverCompletions pending'
              core.admitGatesFor state' active'
            let wakeCell ← ownerIO pc core.wake.cell
            let readCell ←
              match outstandingRead? with
              | some readCell => pure readCell
              | none =>
                  let readCell ← ownerIO pc
                    (LeanIn.Task.Join.new :
                      IO (LeanIn.Task.Join
                        (Except LeanIn.Net.Error (Option (Option ByteArray)))))
                  let _ ← LeanIn.Runtime.Pinned.spawn (readChild pc readCell core)
                  pure readCell
            match ← parkStep pc core.push readCell wakeCell core.mailbox.queue core.wake with
            | .error routeError =>
                pure (.error routeError)
            | .ok (ParkOutcome.read readOutcome) =>
                match readOutcome with
                | .ok (some (some bytes)) =>
                    laneLoop pc core state' (buffer' ++ bytes) none active'
                | .ok (some none) =>
                    let detail := "the HTTP/2 peer closed the connection"
                    connectionLostEnd pc core detail (connectionLostLoss detail)
                | .ok none =>
                    let detail := "the HTTP/2 connection read reached its deadline"
                    connectionLostEnd pc core detail (connectionLostLoss detail)
                | .error error =>
                    let detail :=
                      match error with
                      | .deadline => "the HTTP/2 connection read reached its deadline"
                      | .cancelled => "the HTTP/2 connection read was stopped"
                      | .closed => "the HTTP/2 connection closed"
                      | .io message =>
                          s!"reading from the HTTP/2 connection failed: {message}"
                      | other =>
                          s!"reading from the HTTP/2 connection failed: {netMessage other}"
                    connectionLostEnd pc core detail (connectionLostLoss detail)
            | .ok ParkOutcome.wake =>
                let _ ← ownerIO pc core.wake.reset
                laneLoop pc core state' buffer' (some readCell) active'

/-- Handshake, publish readiness, then run the lane loop for the connection's lifetime. -/
private def runSession (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (setup : Latch (Except Error Unit)) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  match ← handshake pc core with
  | .error error =>
      let _ ← ownerIO pc do
        core.recordLoss
          { streamFailure := .connectionLost (Error.toString error), error := error }
        setup.publish (.error error)
      pure (.error (.userError (Error.toString error)))
  | .ok (server, rest) =>
      let _ ← ownerIO pc (setup.publish (.ok ()))
      let initial := Http.H2.Multiplexer.initialState server
      laneLoop pc core initial rest none []

/-- The connection body: attach the owner-lane wake registration and mailbox wake route,
handshake, publish readiness, then run the lane loop for the connection's lifetime, retiring the
wake bridge and registration when the loop returns. A connection loss is returned as a body error
so `connectPinned` reports its `.lost` arm; a session close returns normally. -/
private def sessionBody (pc : LeanIn.Runtime.PinnedConn) (core : Core)
    (setup : Latch (Except Error Unit)) :
    LeanIn.Runtime.Pinned (Except IO.Error Unit) := do
  match ← LeanIn.Runtime.PinnedConn.attachWake pc with
  | .refused reason =>
      let detail :=
        s!"the outbound HTTP/2 dispatcher could not attach the connection owner-lane wake route: {reprStr reason}"
      let failure := Error.connectFailed detail
      let _ ← ownerIO pc do
        core.recordLoss
          { streamFailure := .connectionLost detail, error := failure }
        setup.publish (.error failure)
      pure (.error (.userError (Error.toString failure)))
  | .attached registration =>
      let attachment : Except IO.Error Unit ← ownerIO pc do
        try
          LeanIn.Runtime.LaneHandoff.Mpsc.attachOwner core.mailbox.queue
            (LeanIn.Runtime.WakeRegistration.target registration)
          pure (.ok ())
        catch error => pure (.error error)
      match attachment with
      | .error error =>
          let detail :=
            s!"the outbound HTTP/2 dispatcher could not attach the connection owner-lane wake route: {causeText error}"
          let failure := Error.connectFailed detail
          let _ ← ownerIO pc do
            LeanIn.Runtime.WakeRegistration.close registration
            core.recordLoss
              { streamFailure := .connectionLost detail, error := failure }
            setup.publish (.error failure)
          pure (.error (.userError (Error.toString failure)))
      | .ok () =>
          let outcome ←
            try
              runSession pc core setup
            catch error =>
              let _ ← ownerIO pc do
                core.wake.close
                LeanIn.Runtime.WakeRegistration.close registration
              throw error
          let _ ← ownerIO pc do
            core.wake.close
            LeanIn.Runtime.WakeRegistration.close registration
          pure outcome

/-! ## Typed public handles -/

private structure StreamHandleImpl where
  completion : StreamLatch
  core : Core
  handleId : Nat
  isOwner : IO Bool
  awaitOnOwner : StreamLatch → IO Completion

namespace StreamHandle

/-- The operations behind a stream handle, kept in a private spec so the public type has no public
eliminator. -/
private structure Spec where
  ty : Type
  ofImpl : StreamHandleImpl → ty
  toImpl : ty → StreamHandleImpl

private def specImpl : Spec where
  ty := StreamHandleImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end StreamHandle

/-- **One outbound HTTP/2 stream.** A token rather than a record: the completion latch and the
driver closures are the private spec's, so a caller observes the stream through `await`, signals
it with `cancel` or `deadline`, and cannot reach the latch. `await` reports the stream's own
response or its typed failure, and repeated awaits return the same terminal outcome. -/
def StreamHandle : Type := (StreamHandle.spec).ty

namespace StreamHandle

private def ofImpl (impl : StreamHandleImpl) : StreamHandle := (StreamHandle.spec).ofImpl impl

private def toImpl (handle : StreamHandle) : StreamHandleImpl :=
  (StreamHandle.spec).toImpl handle

/-- Wait for this stream's terminal response or typed failure. Called from the carrier loop's
owning thread, this parks a completion wait that the loop driver keeps pumping while the lane's
read and wake arms run; called from any other thread, it waits on the completion latch's condvar
while the session's lane is driven by its carrier's shift (or by the loop-owning thread's driver
for a session opened on the owning thread). The raw completion's response assembly and failure
classification run here, on the awaiting thread, never on the lane. -/
def await (handle : StreamHandle) : IO (Except StreamFailure Response) := do
  let impl := toImpl handle
  let completion ←
    match ← impl.completion.peek with
    | some outcome => pure outcome
    | none =>
        if ← impl.isOwner then
          impl.awaitOnOwner impl.completion
        else
          Latch.awaitBlocking impl.completion
  pure (completionToOutcome completion)

/-- Offer one caller-delivered signal command to the bounded mailbox without blocking. Acceptance
finishes this stream's body gate so a streamed request worker stops pulling; a full or closed
mailbox returns the route's typed refusal, mirroring `openStream`. -/
private def offerSignal (handle : StreamHandle) (command : Command) :
    IO (Except StreamFailure Unit) := do
  let impl := toImpl handle
  match ← impl.core.mailbox.offer command with
  | .sent =>
      impl.core.finishGate impl.handleId
      pure (.ok ())
  | .full =>
      pure (.error (.refused
        "the outbound HTTP/2 dispatcher command mailbox is full"))
  | .closed =>
      pure (.error (.connectionLost
        "the outbound HTTP/2 session is closed"))

/-- Cancel this stream from any thread. The command is offered non-blockingly to the lane's bounded
mailbox; an accepted signal finishes the stream's body gate so a streamed request worker stops
pulling, and the lane feeds the pure core's `Event.cancel` for this handle's stream. The core
writes one `RST_STREAM` carrying the CANCEL code (8) on that stream alone and retires it with
`StreamFailure.cancelled`, so `await` reports `.error .cancelled` and siblings are untouched. A
full or closed mailbox refuses typed with `StreamFailure.refused` or
`StreamFailure.connectionLost`. Signaling an already-completed stream is safe: the lane ignores
the command and `await` keeps returning that stream's terminal outcome. -/
def cancel (handle : StreamHandle) : IO (Except StreamFailure Unit) :=
  offerSignal handle (.cancel (toImpl handle).handleId)

/-- Deliver this stream's deadline signal from any thread. The command is offered non-blockingly
to the lane's bounded mailbox; an accepted signal finishes the stream's body gate so a streamed
request worker stops pulling, and the lane feeds the pure core's `Event.deadline` for this
handle's stream. The core writes one `RST_STREAM` carrying the CANCEL code (8) on that stream
alone and retires it with `StreamFailure.deadline`, so `await` reports `.error .deadline` and
siblings are untouched. A full or closed mailbox refuses typed with `StreamFailure.refused` or
`StreamFailure.connectionLost`. Signaling an already-completed stream is safe: the lane ignores
the command and `await` keeps returning that stream's terminal outcome. -/
def deadline (handle : StreamHandle) : IO (Except StreamFailure Unit) :=
  offerSignal handle (.deadline (toImpl handle).handleId)

end StreamHandle

/-! ## Duplex handle -/

private structure DuplexHandleImpl where
  stream : StreamHandle
  queue : DuplexQueue

namespace DuplexHandle

/-- The operations behind a duplex handle, kept in a private spec so the public type has no
public eliminator. -/
private structure Spec where
  ty : Type
  ofImpl : DuplexHandleImpl → ty
  toImpl : ty → DuplexHandleImpl

private def specImpl : Spec where
  ty := DuplexHandleImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end DuplexHandle

/-- **One outbound HTTP/2 stream whose response body is delivered incrementally.** A token rather
than a record: the completion latch, the duplex response queue and the driver closures are the
private spec's. `read?` yields `.data` pieces of response DATA octets as the lane observes them
off the wire while the request body source keeps pulling, and `await` returns the stream's
assembled authoritative `Response` (or typed `StreamFailure`) at retirement. The decoded response
head is not available before retirement — the pure core publishes it only then — so `read?` is
DATA-level only and the status and headers arrive through `await`. -/
def DuplexHandle : Type := (DuplexHandle.spec).ty

namespace DuplexHandle

private def ofImpl (impl : DuplexHandleImpl) : DuplexHandle :=
  (DuplexHandle.spec).ofImpl impl

private def toImpl (handle : DuplexHandle) : DuplexHandleImpl :=
  (DuplexHandle.spec).toImpl handle

/-- Wait for this stream's terminal assembled response or typed failure, with the same
authoritative outcome and latch semantics as `StreamHandle.await`. The response body is the pure
core's assembly of every response DATA payload — byte-identical to the union of the pieces
`read?` delivered plus any pieces the reader did not consume. -/
def await (handle : DuplexHandle) : IO (Except StreamFailure Response) :=
  StreamHandle.await (toImpl handle).stream

/-- Pull the next response body piece: a `.data` piece carrying one response DATA frame's
application payload as the lane observes it off the wire, or `none` once the stream has completed
and the queued pieces are drained. Response trailers are not represented here; the assembled
`await` result carries the core's authoritative response. Called on the carrier loop's owning
thread, a wait parks a queue wait the loop driver pumps; called from any other thread, it waits on
the queue's condvar while the session's lane is driven — by its carrier's shift for a driven-lane
session, or by the loop-owning thread's `runOn` for a session opened on the owning thread. Safe
before, during, and after the stream's completion; a completed stream with an empty queue returns
`none`. -/
def read? (handle : DuplexHandle) : IO (Option Http.StreamPiece) :=
  DuplexQueue.read? (toImpl handle).queue

end DuplexHandle

/-! ## Subscription delivery worker -/

/-- The dedicated per-subscription delivery worker: pull queued response DATA application
payloads in wire order and call the caller's `onMessage` for each, ending when the queue ends.
It runs on its own thread, never on the connection lane, and never signals the lane. -/
private partial def subscriptionWorker (queue : DuplexQueue)
    (onMessage : ByteArray → IO Unit) : IO Unit := do
  match ← DuplexQueue.read? queue with
  | none => pure ()
  | some piece =>
      match piece with
      | .data bytes =>
          onMessage bytes
          subscriptionWorker queue onMessage
      | .trailers _ =>
          subscriptionWorker queue onMessage

/-- Run one subscription's dedicated worker with its callback failure contained: a throwing
`onMessage` stops this subscription's worker and exits, and the stream's lifecycle, the lane and
sibling subscriptions are unaffected. -/
private def runSubscriptionWorker (queue : DuplexQueue)
    (onMessage : ByteArray → IO Unit) : IO Unit := do
  try
    subscriptionWorker queue onMessage
  catch _ =>
    pure ()

/-! ## Subscription handle -/

private structure SubscriptionHandleImpl where
  stream : StreamHandle
  core : Core
  handleId : Nat

namespace SubscriptionHandle

/-- The operations behind a subscription handle, kept in a private spec so the public type has no
public eliminator. -/
private structure Spec where
  ty : Type
  ofImpl : SubscriptionHandleImpl → ty
  toImpl : ty → SubscriptionHandleImpl

private def specImpl : Spec where
  ty := SubscriptionHandleImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end SubscriptionHandle

/-- **One outbound HTTP/2 subscription stream.** A token rather than a record: the embedded
stream handle's completion latch and the subscription's delivery queue are the private spec's.
`await` returns the stream's assembled authoritative `Response` (or typed `StreamFailure`) at
retirement with the same semantics as `StreamHandle.await`; `complete` is the orderly client-side
close; `cancel` and `deadline` ride the embedded stream handle's caller-delivered signal behavior
unchanged. Response DATA payloads are observed through the caller's `onMessage` callback. -/
def SubscriptionHandle : Type := (SubscriptionHandle.spec).ty

namespace SubscriptionHandle

private def ofImpl (impl : SubscriptionHandleImpl) : SubscriptionHandle :=
  (SubscriptionHandle.spec).ofImpl impl

private def toImpl (handle : SubscriptionHandle) : SubscriptionHandleImpl :=
  (SubscriptionHandle.spec).toImpl handle

/-- Wait for this subscription stream's terminal assembled response or typed failure, with the
same authoritative outcome and latch semantics as `StreamHandle.await`. -/
def await (handle : SubscriptionHandle) : IO (Except StreamFailure Response) :=
  StreamHandle.await (toImpl handle).stream

/-- Orderly client-side close of this subscription. For a subscription opened with a streamed
`Request.bodySource`, this finishes the stream's body gate so the body worker stops pulling and
offers the core's `bodyEnd` command through the bounded mailbox, ending the request side through
the core's END_STREAM stream lifecycle; the stream retires when the peer completes its response
side, `await` reports the assembled response and the delivery queue ends. Acceptance returns
`.ok ()`, a full mailbox returns `StreamFailure.refused` and a closed mailbox
`StreamFailure.connectionLost`, mirroring `StreamHandle.cancel`. For a bodyless or buffered
request the whole request side is already submitted to the core (a buffered body is framed as
credit allows), so `complete` returns `.ok ()` as a benign no-op that offers nothing and without
a mailbox round-trip; the wire-visible END_STREAM, when the body has one, comes from the core's
own framing discipline. Calling `complete` again on an already-completed or retired subscription
returns `.ok ()` and offers nothing, and signaling a stream whose binding is gone does not
error. -/
def complete (handle : SubscriptionHandle) : IO (Except StreamFailure Unit) := do
  let impl := toImpl handle
  match ← impl.core.findGate? impl.handleId with
  | none => pure (.ok ())
  | some _ =>
      match ← impl.core.mailbox.offer (.bodyEnd impl.handleId) with
      | .sent =>
          impl.core.finishGate impl.handleId
          pure (.ok ())
      | .full =>
          pure (.error (.refused
            "the outbound HTTP/2 dispatcher command mailbox is full"))
      | .closed =>
          pure (.error (.connectionLost
            "the outbound HTTP/2 session is closed"))

/-- Cancel this subscription's stream from any thread, with the same command offer, wire signal
and typed outcomes as `StreamHandle.cancel`. -/
def cancel (handle : SubscriptionHandle) : IO (Except StreamFailure Unit) :=
  StreamHandle.cancel (toImpl handle).stream

/-- Deliver this subscription stream's deadline signal from any thread, with the same command
offer, wire signal and typed outcomes as `StreamHandle.deadline`. -/
def deadline (handle : SubscriptionHandle) : IO (Except StreamFailure Unit) :=
  StreamHandle.deadline (toImpl handle).stream

end SubscriptionHandle

/-! ## Session -/

private structure CloseState where
  started : Bool := false
  done : Bool := false
  note : Option Error := none

private inductive CloseDecision where
  | owner
  | waiter
  | done (note : Option Error)

private structure SessionImpl where
  core : Core
  mailbox : CommandMailbox
  live : Std.Mutex (List (Nat × StreamLatch))
  nextId : IO.Ref Nat
  push : LeanIn.Task.Item → BaseIO Unit
  isOwner : IO Bool
  awaitOnOwner : StreamLatch → IO Completion
  awaitWakeOnOwner : LeanIn.Task.Join Unit → IO Unit
  closeLane : IO (Option Error)

namespace Session

/-- The operations behind a session, kept in a private spec so the public type has no public
eliminator: no `casesOn` can reach the connection lane, the command mailbox or the live set. -/
private structure Spec where
  ty : Type
  ofImpl : SessionImpl → ty
  toImpl : ty → SessionImpl

private def specImpl : Spec where
  ty := SessionImpl
  ofImpl := id
  toImpl := id

private opaque spec : Spec := specImpl

end Session

/-- **One outbound HTTP/2 dispatcher session over a single long-lived pinned connection.** A token
rather than a record: the connection lane, its bounded command mailbox and the live stream set are
  the private spec's. Callers open streams from any thread through `Session.openStream` (or
  `Session.openStreamDuplex` for an incremental response body), await each handle through
  `StreamHandle.await`/`DuplexHandle.await`, and end the session through `Session.close`. -/
def Session : Type := (Session.spec).ty

namespace Session

private def ofImpl (impl : SessionImpl) : Session := (Session.spec).ofImpl impl

private def toImpl (session : Session) : SessionImpl := (Session.spec).toImpl session

/-- The internal open shared by `openStream` and `openStreamDuplex`. It validates the request,
encodes its header block, registers the stream's completion latch, offers the open command
non-blockingly, and for a streamed body adds its gate and spawns the off-lane worker. When
`duplex` is set the stream also gains a response-piece queue that the lane publishes response
DATA octets to. -/
private def openStreamInternal (session : Session) (request : Request) (duplex : Bool) :
    IO (Except StreamFailure (StreamHandle × Option DuplexQueue)) := do
  let impl := toImpl session
  match request.bodyConflict? with
  | some detail => pure (.error (.refused detail))
  | none =>
      match Http.H2.validateRequestTarget request with
      | .error error => pure (.error (streamFailureOfExchangeError error))
      | .ok () =>
          let hasSource := request.bodySource.isSome
          let endStream := !hasSource && request.body.isEmpty
          let body := if hasSource then ByteArray.empty else request.body
          let declared :=
            match request.bodySource with
            | some source => source.length
            | none => none
          let fields := Http.H2.requestFields request
          let fields :=
            match declared with
            | some length =>
                if fields.any (fun field => field.name == "content-length".toUTF8) then
                  fields
                else
                  fields.push ⟨"content-length".toUTF8, (toString length).toUTF8⟩
            | none => fields
          let block :=
            (Http.H2.Codec.Hpack.encodeHeaderList fields
              Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
          let latch ← Latch.new (α := Completion) impl.push
          let handleId ← impl.nextId.modifyGet fun n => (n, n + 1)
          impl.live.atomically do
            modify fun entries => entries ++ [(handleId, latch)]
          let queue? ←
            if duplex then
              let queue ←
                DuplexQueue.new impl.push impl.isOwner impl.awaitWakeOnOwner
              impl.core.addDuplex handleId queue
              pure (some queue)
            else
              pure none
          let handleImpl : StreamHandleImpl :=
            { completion := latch
              core := impl.core
              handleId := handleId
              isOwner := impl.isOwner
              awaitOnOwner := impl.awaitOnOwner }
          let abandon : IO Unit := do
            impl.core.finishGate handleId
            impl.core.finishDuplex handleId
            removeLiveEntry impl.live handleId
          match request.bodySource with
          | some source =>
              let gate ← BodyGate.new
              impl.core.addGate handleId gate
              match ← impl.mailbox.offer
                  (.open handleId block endStream body declared) with
              | .sent =>
                  let _ ← IO.asTask (bodyWorker impl.core gate handleId source)
                    _root_.Task.Priority.dedicated
                  pure (.ok (StreamHandle.ofImpl handleImpl, queue?))
              | .full =>
                  abandon
                  pure (.error (.refused
                    "the outbound HTTP/2 dispatcher command mailbox is full"))
              | .closed =>
                  abandon
                  pure (.error (.connectionLost
                    "the outbound HTTP/2 session is closed"))
          | none =>
              match ← impl.mailbox.offer
                  (.open handleId block endStream body declared) with
              | .sent =>
                  pure (.ok (StreamHandle.ofImpl handleImpl, queue?))
              | .full =>
                  abandon
                  pure (.error (.refused
                    "the outbound HTTP/2 dispatcher command mailbox is full"))
              | .closed =>
                  abandon
                  pure (.error (.connectionLost
                    "the outbound HTTP/2 session is closed"))

/-- Open one stream from any thread. The request is validated and its header block encoded on the
calling thread, then the command is offered non-blockingly to the lane's bounded mailbox; a full
or closed mailbox returns a typed refusal and performs no source pull. The returned handle's
`await` yields this stream's own response or typed failure.

A request carries either buffered `Request.body` bytes, or a `Request.bodySource` streamed under
the credit discipline: the stream opens its HEADERS without END_STREAM (carrying the declared
length in `content-length` when the source knows it and the caller supplied no such field), and
one off-lane worker pulls pieces from the source only after the lane has written the HEADERS and
every previously offered piece has left the wire, offering each piece through the mailbox. The
buffered path is unchanged. -/
def openStream (session : Session) (request : Request) :
    IO (Except StreamFailure StreamHandle) := do
  match ← openStreamInternal session request false with
  | .error failure => pure (.error failure)
  | .ok (handle, _) => pure (.ok handle)

/-- Open one stream with an incremental response body from any thread. The open performs the same
request validation, header encoding, non-blocking mailbox offer, body gate and off-lane worker as
`openStream`; the returned `DuplexHandle` additionally exposes `read?` for response DATA octets
observed on the wire while the request `BodySource` streams, and `await` for the assembled
authoritative response at retirement. A refused open performs no source pull and publishes no
piece. -/
def openStreamDuplex (session : Session) (request : Request) :
    IO (Except StreamFailure DuplexHandle) := do
  match ← openStreamInternal session request true with
  | .error failure => pure (.error failure)
  | .ok (handle, queue?) =>
      match queue? with
      | some queue =>
          pure (.ok (DuplexHandle.ofImpl { stream := handle, queue := queue }))
      | none =>
          throw (IO.userError
            "TransportLeanin.H2.Outbound: openStreamDuplex built no response queue")

/-- Open one subscription stream from any thread. The open performs the same request validation,
header encoding, non-blocking mailbox offer, body gate and streamed request-body worker as
`openStream`, and registers a per-subscription delivery queue that the lane publishes response
DATA application payloads to. One dedicated off-lane worker per subscription pulls that queue in
wire order and calls `onMessage` for each payload, ending when the queue ends at stream
retirement or connection teardown. The worker never runs on the connection lane and never signals
it; a throwing `onMessage` is contained to that subscription, whose worker stops and exits while
the lane, the stream's lifecycle and sibling subscriptions are unaffected. A refused open spawns
no worker and publishes nothing. -/
def openSubscription (session : Session) (request : Request)
    (onMessage : ByteArray → IO Unit) :
    IO (Except StreamFailure SubscriptionHandle) := do
  match ← openStreamInternal session request true with
  | .error failure => pure (.error failure)
  | .ok (handle, queue?) =>
      match queue? with
      | some queue =>
          let _ ← IO.asTask (runSubscriptionWorker queue onMessage)
            _root_.Task.Priority.dedicated
          let streamImpl := StreamHandle.toImpl handle
          pure (.ok (SubscriptionHandle.ofImpl
            { stream := handle
              core := streamImpl.core
              handleId := streamImpl.handleId }))
      | none =>
          throw (IO.userError
            "TransportLeanin.H2.Outbound: openSubscription built no delivery queue")

/-- Close the session. The first caller closes the command mailbox, which wakes the lane, waits
for the connection body to return and the connection to close, and reports `none` for a clean
close or `some error` for the first typed failure observed: a lost connection reported as
`Error.receiveFailed` carrying the cause detail on the clean/lost distinction, or a teardown
failure. The lane returns on the closed mailbox without waiting for any live stream's application
work; teardown fails the live streams typed, and a later `openStream` returns a typed refusal.
Later callers observe the same result and the connection is closed once. Called on the loop's
owning thread, it drives the loop while waiting; called from another thread, it waits while the
session's lane is driven by its carrier's shift (or by the loop-owning thread's driver for a
session opened on the owning thread). -/
def close (session : Session) : IO (Option Error) :=
  (toImpl session).closeLane

end Session

/-! ## Connect -/

/-- Reduce the configured connect timeout to the remaining absolute deadline, refusing before the
connect when the deadline has already passed. -/
private def connectTimeout (config : Config) (controls : Controls) :
    IO (Except Error Std.Time.Millisecond.Offset) := do
  match controls.deadlineAt with
  | none => pure (.ok config.connectTimeout)
  | some instant =>
      let now ← controls.clock.now
      if now >= instant then
        pure (.error (.connectFailed "connect: the deadline expired"))
      else
        let remaining := (instant - now) / 1000000
        if config.connectTimeout.toInt ≤ (remaining : Int) then
          pure (.ok config.connectTimeout)
        else
          pure (.ok (Std.Time.Millisecond.Offset.ofNat remaining))

/-- A millisecond offset as the `connectPinned` budget, clamped at zero and the `UInt32` range. -/
private def timeoutMillis (timeout : Std.Time.Millisecond.Offset) : UInt32 :=
  let requested := timeout.toInt
  if requested <= 0 then 0 else UInt32.ofNat (requested.toNat.min 0xFFFFFFFF)

/-- Connect one outbound HTTP/2 dispatcher session over a single long-lived pinned connection to
`addr` (cleartext h2c prior-knowledge only). It accepts two placements: the carrier loop's owning
thread inside `LeanIn.Runtime.withCarrierLoop`, where `connectPinned` verifies that the connect
step fires on the supplied executor's worker 0 lane and the call returns once the h2c handshake
has completed, and a task on a driven lane of the same executor, where the connect is issued on
that lane and the call returns as soon as the root task is accepted, before the handshake (the
handshake's outcome then surfaces through the session's typed surfaces). Any other caller is
refused typed, naming both placements. The connect body runs the handshake and then the
dispatcher's lifetime loop on the session's lane as a background task, leaving the connection and
lane alive until `Session.close` or connection loss. -/
def connect {cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls)
    (addr : Std.Net.SocketAddress) : IO (Except Error Session) := do
  if config.clientKind != .pinned then
    return .error (.connectFailed
      "the outbound HTTP/2 dispatcher requires Config.clientKind .pinned")
  let ctrlOutcome : Except IO.Error Controls ←
    try pure (.ok (← controls))
    catch error => pure (.error error)
  match ctrlOutcome with
  | .error error =>
      pure (.error (.connectFailed s!"preparing the outbound HTTP/2 dispatcher controls: {error}"))
  | .ok ctrl => do
      let timeoutOutcome : Except IO.Error (Except Error Std.Time.Millisecond.Offset) ←
        try pure (.ok (← connectTimeout config ctrl))
        catch error => pure (.error error)
      match timeoutOutcome with
      | .error error =>
          pure (.error (.connectFailed s!"reading the connect deadline: {error}"))
      | .ok (.error error) => pure (.error error)
      | .ok (.ok timeout) => do
          let isOwner : IO Bool := do
            let tid := (← IO.getTID).toNat
            match ← lp.ownerTid? with
            | some owner => pure (owner == tid && (← LeanIn.Runtime.Io.ownsCarrierLoop))
            | none => pure false
          let carrierOwner ← isOwner
          let placementOutcome : Except String Nat ←
            if carrierOwner then
              pure (.ok 0)
            else
              match ← LeanIn.Sched.LaneProvenance.currentLane? with
              | some (instanceId, index) =>
                  if instanceId == LeanIn.Sched.Executor.ownerInstanceId executor then
                    pure (.ok index)
                  else
                    pure (.error
                      "the outbound HTTP/2 dispatcher connect must be issued on the carrier loop's owning thread inside Runtime.withCarrierLoop, or on a driven lane of the session's executor")
              | none =>
                  pure (.error
                    "the outbound HTTP/2 dispatcher connect must be issued on the carrier loop's owning thread inside Runtime.withCarrierLoop, or on a driven lane of the session's executor")
          let placement ←
            match placementOutcome with
            | .ok placement => pure placement
            | .error detail => return .error (.connectFailed detail)
          let mailbox ← CommandMailbox.new
          let wake ← WakeBridge.new
          let live ← Std.Mutex.new ([] : List (Nat × StreamLatch))
          let gates ← Std.Mutex.new ([] : List (Nat × BodyGate))
          let duplexes ← Std.Mutex.new ([] : List (Nat × DuplexQueue))
          let pendingPieces ← IO.mkRef ([] : List (DuplexQueue × ByteArray))
          let nextId ← IO.mkRef (0 : Nat)
          let push : LeanIn.Task.Item → BaseIO Unit :=
            fun item => LeanIn.Sched.Executor.pushPinnedRaw executor placement item
          let cancelToken ← LeanIn.Task.Cancel.new
          let finalPending ← Std.Mutex.new ([] : List (Nat × Completion))
          let loss ← Std.Mutex.new (none : Option Loss)
          let core : Core :=
            { mailbox := mailbox, wake := wake, live := live, gates := gates, duplexes := duplexes,
              pendingPieces := pendingPieces, nextId := nextId, push := push,
              cancelToken := cancelToken, finalPending := finalPending, loss := loss,
              clock := ctrl.clock, stop := ctrl.stop, readDeadline := ctrl.readDeadline,
              deadlineAt := ctrl.deadlineAt }
          let setup ← Latch.new (α := Except Error Unit) push
          let exit ← Latch.new (α := Except Error Unit) push
          let body : LeanIn.Runtime.PinnedConn → LeanIn.Runtime.Pinned (Except IO.Error Unit) :=
            fun pc => sessionBody pc core setup
          let program :
              LeanIn.Task.Async
                (Except LeanIn.Runtime.Io.ConnectFailure (LeanIn.Runtime.PinnedBodyExit Unit)) :=
            LeanIn.Runtime.connectPinned (α := Unit) executor addr (timeoutMillis timeout) body
          let wrapped : LeanIn.Task.Async Unit := ⟨fun k ctx =>
            program.step (fun outcome ctx' => do
              match outcome with
              | .ok (.done ()) =>
                  CommandMailbox.close mailbox
                  core.failLive
                    (.connectionLost
                      "the outbound HTTP/2 session was closed before the stream completed")
                  exit.publish (.ok ())
              | .ok (.lost cause) =>
                  CommandMailbox.close mailbox
                  let loss ←
                    match ← core.takeLoss with
                    | some loss => pure loss
                    | none => pure (lostCauseLoss cause)
                  let final ← core.takeFinalPending
                  core.deliverCompletions final
                  core.failLive loss.streamFailure
                  setup.publish (.error loss.error)
                  exit.publish (.error loss.error)
              | .error failure =>
                  let failureError := connectFailureError failure
                  let detail := Error.toString failureError
                  CommandMailbox.close mailbox
                  let final ← core.takeFinalPending
                  core.deliverCompletions final
                  core.failLive (.connectionLost detail)
                  setup.publish (.error failureError)
                  exit.publish (.error failureError)
              k () ctx') ctx⟩
          let launchOutcome : Except Error Unit ←
            if carrierOwner then do
              let _ ← LeanIn.Runtime.Spawn.spawnCallerLane executor wrapped
              let setupOutcome ← LeanIn.Runtime.runOn lp executor (Latch.awaitAsync setup)
              match setupOutcome with
              | .error error =>
                  let _ ← LeanIn.Runtime.runOn lp executor (Latch.awaitAsync exit)
                  pure (.error error)
              | .ok () => pure (.ok ())
            else do
              let root : LeanIn.Task.Item :=
                LeanIn.Task.Item.ofIndexed (some cancelToken) (fun i =>
                  wrapped.step (fun _ _ => pure ())
                    (LeanIn.Task.Ctx.at cancelToken
                      (fun n it => (executor.route n).enqueue it)
                      (LeanIn.Runtime.sharedPush executor)
                      (fun n it => LeanIn.Sched.Executor.tryPushPinnedRaw executor n
                        (LeanIn.Task.Item.sendable it).val)
                      (LeanIn.Sched.Executor.ownerToken executor) {} i none
                      (some (LeanIn.Sched.Executor.ownerStop executor
                        (LeanIn.Sched.Executor.workerId executor i)))
                      (LeanIn.Runtime.ownerIdentities executor)))
              match ← LeanIn.Sched.Executor.tryPushPinnedRaw executor placement
                  (LeanIn.Task.Item.sendable root).val with
              | .accepted => pure (.ok ())
              | .refused =>
                  pure (.error (.connectFailed
                    s!"the outbound HTTP/2 dispatcher connect's placement on worker {placement}'s lane was refused by the stopped executor"))
          match launchOutcome with
          | .error error => pure (.error error)
          | .ok () =>
              let awaitOnOwnerLatch : StreamLatch → IO Completion :=
                fun latch => LeanIn.Runtime.runOn lp executor (Latch.awaitAsync latch)
              let awaitWakeOnOwner : LeanIn.Task.Join Unit → IO Unit :=
                fun cell =>
                  LeanIn.Runtime.runOn lp executor
                    (LeanIn.Task.Async.await
                      (⟨cell, cancelToken⟩ : LeanIn.Task.Task Unit))
              let closeState ← Std.Mutex.new ({} : CloseState)
              let closeReady ← Std.Condvar.new
              let closeLane : IO (Option Error) := do
                let decision ← closeState.atomically do
                  let st ← get
                  if st.done then
                    return CloseDecision.done st.note
                  else if st.started then
                    return CloseDecision.waiter
                  else
                    set { st with started := true }
                    return CloseDecision.owner
                match decision with
                | .done note => pure note
                | .waiter =>
                    closeState.atomicallyOnce closeReady
                      (pred := do return (← get).done)
                      (k := do return (← get).note)
                | .owner =>
                    let note ←
                      try do
                        CommandMailbox.close mailbox
                        let outcome ←
                          if ← isOwner then
                            LeanIn.Runtime.runOn lp executor (Latch.awaitAsync exit)
                          else
                            Latch.awaitBlocking exit
                        match outcome with
                        | .ok () => pure (none : Option Error)
                        | .error error => pure (some error)
                      catch error =>
                        pure (some (.cleanupFailed
                          s!"closing the outbound HTTP/2 session: {error}"))
                    closeState.atomically do
                      set { (← get) with done := true, note := note }
                    closeReady.notifyAll
                    pure note
              let sessionImpl : SessionImpl :=
                { core := core, mailbox := mailbox, live := live, nextId := nextId, push := push,
                  isOwner := isOwner, awaitOnOwner := awaitOnOwnerLatch,
                  awaitWakeOnOwner := awaitWakeOnOwner, closeLane := closeLane }
              pure (.ok (Session.ofImpl sessionImpl))

/-! ## Redirect resolution and route -/

/-- Whether `c` is an ASCII letter. -/
private def isAsciiLetter (c : Char) : Bool :=
  let n := c.toNat
  (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)

/-- Whether `c` is an ASCII decimal digit. -/
private def isAsciiDigit (c : Char) : Bool :=
  let n := c.toNat
  48 ≤ n && n ≤ 57

/-- A character RFC 3986 §3.1 allows after the first scheme character. -/
private def isSchemeChar (c : Char) : Bool :=
  isAsciiLetter c || isAsciiDigit c || c == '+' || c == '-' || c == '.'

/-- Whether `text` is an RFC 3986 scheme: an ASCII letter followed by letters, digits, `+`, `-`
or `.`. -/
private def isScheme (text : String) : Bool :=
  match text.toList with
  | [] => false
  | c :: rest => isAsciiLetter c && rest.all isSchemeChar

/-- The scheme a reference begins with, if it begins with one. A reference that carries no `:`
is not absolute, and the text before the first `:` is what the scheme grammar judges, so `./a`
does not become a scheme. -/
private def schemePrefix? (reference : String) : Option String :=
  match reference.splitOn ":" with
  | scheme :: _ :: _ => if isScheme scheme then some scheme else none
  | _ => none

/-- The reference without its fragment: the first `#` and everything after it are dropped. Only
the literal delimiter is removed, so `%23` stays in the path or query as the encoded octet it
is. -/
private def dropFragment (reference : String) : String :=
  (reference.splitOn "#").headD ""

/-- Split a reference into its path and its query. The query is `some` exactly when the
reference carries a `?`; a `?` with nothing after it is the present-but-empty query, kept as
`some ""` so it re-renders as that `?` instead of disappearing. -/
private def splitPathQuery (reference : String) : String × Option String :=
  match reference.splitOn "?" with
  | path :: rest =>
    match rest with
    | [] => (path, none)
    | _ => (path, some (String.intercalate "?" rest))
  | [] => (reference, none)

/-- The directory a relative reference merges onto: the base path without its last segment, plus
the `/` that separates the two. -/
private def baseDirectory (path : String) : String :=
  String.intercalate "/" ((path.splitOn "/").dropLast) ++ "/"

/-- Remove the last segment from the dot-segment output buffer, with its preceding `/`. -/
private def withoutLastSegment (output : String) : String :=
  String.intercalate "/" ((output.splitOn "/").dropLast)

/-- Move the first path segment of `input` — including its leading `/`, if any — out of it. -/
private def takeSegment (input : String) : String × String :=
  let leading := input.startsWith "/"
  let rest := if leading then (input.drop 1).toString else input
  let lead := if leading then "/" else ""
  match rest.splitOn "/" with
  | [] => (lead, "")
  | segment :: more =>
    (lead ++ segment,
      match more with
      | [] => ""
      | _ => "/" ++ String.intercalate "/" more)

/-- RFC 3986 §5.2.4 dot-segment removal. Only the three literal segments `.`, `..` and the empty
segment produced by a repeated `/` are interpreted; a percent escape such as `%2E` is not decoded
and repeated slashes are not collapsed. The fuel is the input length, which every step reduces,
so the recursion is bounded without a well-founded measure. -/
private def removeDotSegments (path : String) : String :=
  let rec go (input output : String) (fuel : Nat) : String :=
    match fuel with
    | 0 => output ++ input
    | fuel + 1 =>
      if input.isEmpty then output
      else if input.startsWith "../" then go (input.drop 3).toString output fuel
      else if input.startsWith "./" then go (input.drop 2).toString output fuel
      else if input.startsWith "/./" then go ("/" ++ (input.drop 3).toString) output fuel
      else if input == "/." then go "/" output fuel
      else if input.startsWith "/../" then
        go ("/" ++ (input.drop 4).toString) (withoutLastSegment output) fuel
      else if input == "/.." then go "/" (withoutLastSegment output) fuel
      else if input == "." || input == ".." then go "" output fuel
      else
        let (segment, rest) := takeSegment input
        go rest (output ++ segment) fuel
  go path "" (path.length + 2)

/-- Resolve the `Location` of a followable redirect response against `base`, the URL of the
request that produced the response, following RFC 3986 §5.2 for the reference forms a `Url` can
carry. The local rule is the shared session's: the fragment is removed first, an absolute
reference with a valid scheme parses as itself, a `//authority` reference keeps only the base
scheme, an empty path keeps the base path and possibly the base query, a query-only reference
keeps the base path and replaces the query, and a nonempty path is root-relative or merged onto
the base directory, with dot-segments removed from either nonempty path without
percent-decoding. A reference the `Url` parser refuses resolves to `none`. -/
private def resolveLocation (base : Url) (location : String) : Option Url :=
  let reference := dropFragment location
  match schemePrefix? reference with
  | some _ =>
    match Url.parse? reference with
    | some parsed => some { parsed with path := removeDotSegments parsed.path }
    | none => none
  | none =>
    if reference.startsWith "//" then
      match Url.parse? (base.scheme ++ ":" ++ reference) with
      | some parsed => some { parsed with path := removeDotSegments parsed.path }
      | none => none
    else
      let (rawPath, rawQuery) := splitPathQuery reference
      if rawPath.isEmpty then
        match rawQuery with
        | some query => some { base with query := Query.raw query }
        | none => some base
      else
        let merged :=
          if rawPath.startsWith "/" then rawPath
          else baseDirectory base.path ++ rawPath
        let query :=
          match rawQuery with
          | some text => Query.raw text
          | none => Query.empty
        some { base with path := removeDotSegments merged, query }

/-- Wrap one caller body source so its pulls record whether any pull delivered body octets. The
wrapper preserves the source's declared length and opens a fresh observed cursor each time, and
`started` stays true once any cursor returned a nonempty piece. It buffers and reorders nothing:
each observation is returned unchanged. The observation is private and adds no public accessor. -/
private def observedBodySource (source : BodySource) (started : IO.Ref Bool) : BodySource :=
  { source with
    openReader := do
      let reader ← source.openReader
      pure { next := do
        let observation ← reader.next
        match observation with
        | .piece bytes =>
            if !bytes.isEmpty then
              started.set true
            pure (.piece bytes)
        | .end => pure .end
        | .error detail => pure (.error detail) } }

/-- Send one redirect hop as one stream on `session`, reporting the hop's attempt event once its
outcome is known. The attempt number is one for every hop because each hop is sent once and its
numbering restarts at one. A stream failure becomes the hop's typed redirect failure. -/
private def sendRedirectHop (session : Session) (request : Request)
    (onTrace : RedirectTrace → IO Unit) :
    IO (Except RedirectFailure Response) := do
  match ← Session.openStream session request with
  | .error failure => do
      onTrace (.attempt request 1 (.error failure))
      pure (.error (.stream failure))
  | .ok handle => do
      match ← StreamHandle.await handle with
      | .error failure => do
          onTrace (.attempt request 1 (.error failure))
          pure (.error (.stream failure))
      | .ok response => do
          onTrace (.attempt request 1 (.ok response))
          pure (.ok response)

/-- The HTTP/2 port of a redirect destination: 80 unless the URL names one, refused when the host
is empty or the port is outside 1..65535. Mirrors the cleartext h2c carrier route's port rule. -/
private def redirectPortFor (url : Url) : Except Error UInt16 :=
  if url.host.isEmpty then
    .error (.invalidUrl "the URL has no host")
  else
    let port := url.port.getD 80
    if port == 0 || port > 65535 then
      .error (.invalidUrl s!"port {port} is outside 1..65535")
    else
      .ok (UInt16.ofNat port)

/-- Resolve a cross-authority destination's host through `Config.resolver`, racing the lookup
against the connect budget on the caller's clock. The lookup runs on the caller's carrier loop;
its refusal is mapped like the other host connects (a resolver refusal stays `resolveFailed`, a
local runtime refusal is `connectFailed`, and an expired budget is the typed connect deadline). -/
private def resolveDestinationHost {cap : Nat} (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : Controls) (host : String) (port : UInt16) :
    IO (Except Error (Array LeanIn.Net.Resolved)) := do
  match ← connectTimeout config controls with
  | .error error => pure (.error error)
  | .ok timeout =>
      let resolution : LeanIn.Task.Async
          (Except LeanIn.Net.Error (Array LeanIn.Net.Resolved)) := do
        match ← config.resolver.resolve host port.toNat with
        | .ok records => pure (.ok records)
        | .error (.failed message) => pure (.error (.dns message))
        | .error (.local message) => pure (.error (.io message))
      let program : LeanIn.Task.EAsync Error (Array LeanIn.Net.Resolved) := do
        match ← LeanIn.Task.EAsync.ofAsync
            (LeanIn.Runtime.Time.withDeadline controls.hooks controls.clock timeout resolution) with
        | none => throw (.connectFailed "connect: the deadline expired")
        | some (.ok records) => pure records
        | some (.error error) => throw (netFailure "connect" error)
      LeanIn.Runtime.runOn lp executor program

/-- Resolve and connect a cross-authority redirect destination on the owner lane. The scheme
check refuses any non-`http` destination before resolution or a socket, mirroring the cleartext
h2c carrier route; the port rule refuses an empty host or an out-of-range port; the resolver's
addresses are tried in resolver order, and the first session that opens is returned. Every
refusal is reported as `RedirectFailure.stream (.transport …)`. -/
private def connectRedirectDestination {cap : Nat} (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls) (destination : Url) :
    IO (Except RedirectFailure Session) := do
  let scheme := destination.scheme.toLower
  if scheme != "http" then
    return .error (.stream (.transport (.connectFailed
      s!"the pinned HTTP/2 route carries cleartext h2c prior-knowledge over http only, not scheme {destination.scheme}")))
  match redirectPortFor destination with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok port => do
      let ctrlOutcome : Except IO.Error Controls ←
        try pure (.ok (← controls))
        catch error => pure (.error error)
      match ctrlOutcome with
      | .error error =>
          pure (.error (.stream (.transport
            (.connectFailed s!"preparing the outbound HTTP/2 dispatcher controls: {error}"))))
      | .ok ctrl => do
          match ← resolveDestinationHost config executor lp ctrl destination.host port with
          | .error error => pure (.error (.stream (.transport error)))
          | .ok records =>
              if records.isEmpty then
                pure (.error (.stream (.transport
                  (.resolveFailed s!"the resolver returned no addresses for {destination.host}"))))
              else
                let rec tryAddresses (addresses : List LeanIn.Net.Resolved)
                    (last : Option Error) : IO (Except RedirectFailure Session) := do
                  match addresses with
                  | [] =>
                      pure (.error (.stream (.transport
                        (last.getD (.connectFailed
                          s!"no address of {destination.host} connected")))))
                  | record :: rest =>
                      match ← connect config executor lp (pure ctrl) record.address with
                      | .ok session => pure (.ok session)
                      | .error error => tryAddresses rest (some error)
                tryAddresses records.toList none

/-- Drive the redirect chain after one hop has produced `response`. `hops` is the number of
redirects already followed and `remaining` bounds the recursion structurally from the caller's
limit. A non-followable status is returned as the response it is without reading `Location`.
For a followable status with a present `Location`, the value is resolved and passed once to
`Http.Policy.Redirect.decide`. A `.follow` whose next request still carries a body source after
`started` observed a pull delivering body octets is blocked: the source cannot be replayed, so
the redirect response is returned as it is and the trace reports `.blocked` with the resolved
destination rather than the decision. Otherwise the decision is reported to `onTrace` as
`.resolved` before the next hop is sent or the terminal response is returned. Only a `.follow`
sends, using the policy's next request unmodified: a same-origin destination opens a new stream
on the same session, while a cross-authority destination closes the current session, resolves
and connects the new authority on the owner lane, opens the next stream on the new session, and
continues the chain there; every session opened is added to `sessions` so the route closes it
before returning. A policy `.hopLimit` decision returns the last redirect response as it is. -/
private partial def followRedirects {cap : Nat}
    (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls)
    (sessions : IO.Ref (List Session))
    (limits : Http.Policy.Redirect.Limits)
    (onTrace : RedirectTrace → IO Unit) (started : IO.Ref Bool)
    (sent : Request) (hops remaining : Nat)
    (session : Session) (response : Response) :
    IO (Except RedirectFailure Response) := do
  if !Http.Policy.Redirect.isFollowable response.status then
    pure (.ok response)
  else
    match response.header? "Location" with
    | none => pure (.ok response)
    | some reference =>
      match resolveLocation sent.url reference with
      | none => do
        onTrace (.redirect sent response reference .unsupported)
        pure (.error (.unsupportedLocation reference))
      | some destination => do
        let decision :=
          Http.Policy.Redirect.decide limits hops sent response.status destination
        let retainsSource ←
          match decision with
          | .follow next =>
              if next.request.bodySource.isSome then started.get else pure false
          | .notFollowed _ => pure false
        if retainsSource then do
          onTrace (.redirect sent response reference (.blocked destination))
          pure (.ok response)
        else do
          onTrace (.redirect sent response reference (.resolved destination decision))
          match decision with
          | .notFollowed _ => pure (.ok response)
          | .follow next =>
            match remaining with
            | 0 => pure (.ok response)
            | remaining + 1 =>
              if next.crossOrigin then do
                let _ ← Session.close session
                match ← connectRedirectDestination config executor lp controls destination with
                | .error failure => pure (.error failure)
                | .ok nextSession => do
                    sessions.modify fun opened => nextSession :: opened
                    match ← sendRedirectHop nextSession next.request onTrace with
                    | .error failure => pure (.error failure)
                    | .ok nextResponse =>
                        followRedirects config executor lp controls sessions limits onTrace
                          started next.request next.followed remaining nextSession nextResponse
              else do
                match ← sendRedirectHop session next.request onTrace with
                | .error failure => pure (.error failure)
                | .ok nextResponse =>
                    followRedirects config executor lp controls sessions limits onTrace
                      started next.request next.followed remaining session nextResponse

/-- Follow a redirect chain over outbound HTTP/2 sessions and return the final response or a
typed `RedirectFailure`. The route is exchange-shaped and owns every session it opens: it is
owner-thread-only, called on the carrier loop's owning thread inside
`LeanIn.Runtime.withCarrierLoop`, because its synchronous stream awaits cannot run from a mid-step
driven lane; it connects an initial session to `addr` on worker 0's lane with that owner-thread
precondition (a foreign or cross-executor call refuses typed as
`RedirectFailure.stream (.transport (.connectFailed …))` naming the carrier-loop owner-thread
precondition), sends the initial `request`, and closes every session it opened before returning. A
connect refusal is reported as `RedirectFailure.stream
(.transport error)`, and a stream that produces no response is reported as
`RedirectFailure.stream failure`. A response is returned as it is without reading `Location` when
its status is not followable or it carries no `Location`; a followable `Location` is resolved as
an RFC 3986 reference against the request's URL and passed to `Http.Policy.Redirect.decide` with
`limits.maxRedirects` (10 by default). The origin rule is `Http.Policy.Redirect.sameOrigin`
(scheme and host without case, effective ports with implicit HTTP 80 and HTTPS 443): every
followed same-origin hop opens a new stream on the same session on the same lane discipline as
`Session.openStream`, using the policy's next request for method, body, credentials and `Host`,
and a cross-authority hop closes the current session, resolves the destination authority through
`Config.resolver` with the cleartext h2c route's `http`-only and 1..65535 port rules, connects a
new session to the resolved address on the owner lane, and sends the next stream there; the hop
cap counts every followed redirect and its exhaustion returns the last redirect response as-is.
Every followed hop sends the policy's next request unmodified, so the shared policy removes
`Authorization`, `Cookie` and `Proxy-Authorization` on a cross-origin hop, removes a
caller-supplied `Host` field on every hop (the request fields derive `:authority` from the
destination URL), removes `Content-Length` and `Transfer-Encoding` when the body is dropped, and
adjusts method, body and `bodySource` as the status prescribes: 301 and 302 replay a `POST` as a
bodiless `GET`, 303 becomes a bodiless `GET` with `HEAD` kept, and 307 and 308 preserve method,
body and source. A redirect that would preserve a request body source whose pull already
delivered body octets is not followed: its trace event reports `RedirectTraceResult.blocked` with
the resolved destination and the redirect response is returned as it is, while a redirect that
drops the body is still followed and the dropped source is never reopened. A
cross-authority resolver, scheme, port or connect refusal reports `RedirectFailure.stream
(.transport …)` with the adapter's error class before any second request is sent on that hop,
and every close note from the sessions the route closes is diagnostic only: a complete response
wins over any close note. An unrepresentable `Location` reports
`RedirectFailure.unsupportedLocation` carrying the raw value. `onTrace` receives `RedirectTrace`
events in h/1.1 order: one `attempt` event per hop numbered from one on every hop, and a
`redirect` event after resolution and decision and before the next hop is sent or the terminal
return; an exception the hook raises propagates unchanged after every opened session is closed. A
request `BodySource` is wrapped privately so a pull that delivers body octets is observed across
hops; the wrapper preserves the source's length and order, gates the blocked rule, and adds no
public accessor. -/
def connectRedirecting {cap : Nat} (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls)
    (addr : Std.Net.SocketAddress)
    (limits : Http.Policy.Redirect.Limits)
    (request : Request)
    (onTrace : RedirectTrace → IO Unit := fun _ => pure ()) :
    IO (Except RedirectFailure Response) := do
  let isOwner : IO Bool := do
    let tid := (← IO.getTID).toNat
    match ← lp.ownerTid? with
    | some owner => pure (owner == tid && (← LeanIn.Runtime.Io.ownsCarrierLoop))
    | none => pure false
  if !(← isOwner) then
    return .error (.stream (.transport (.connectFailed
      "the outbound HTTP/2 dispatcher redirect route must be issued on the carrier loop's owning thread inside Runtime.withCarrierLoop")))
  let started ← IO.mkRef false
  let initialRequest :=
    match request.bodySource with
    | some source => { request with bodySource := some (observedBodySource source started) }
    | none => request
  match ← connect config executor lp controls addr with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok session =>
      let sessions ← IO.mkRef ([session] : List Session)
      let outcome : Except IO.Error (Except RedirectFailure Response) ←
        try
          match ← sendRedirectHop session initialRequest onTrace with
          | .error failure => pure (.ok (.error failure))
          | .ok response =>
              pure (.ok (← followRedirects config executor lp controls sessions limits onTrace
                started initialRequest 0 limits.maxRedirects session response))
        catch error => pure (.error error)
      let opened ← sessions.get
      for openedSession in opened do
        let _ ← Session.close openedSession
      match outcome with
      | .error error => throw error
      | .ok result => pure result

end TransportLeanin.H2.Outbound

/-
  A pool of reusable connections, keyed by `Key`: a canonical origin, plus the owner worker token in
  `perOwner` mode, and origin only in `shared` mode.

  The pool sits behind the `Http.Session.Transport` seam, so the session driver keeps deciding
  retry, redirect and trace behaviour while the pool decides which carrier carries one exchange.
  It imports no runtime adapter: an adapter supplies the operations below, four required and two
  optional. The optional `Carrier.exchangeStream` operation carries a response incrementally; a
  carrier without it is still supported, and `Pool.sendStream` then exposes that carrier's buffered
  `exchange` result as one data piece. The optional `Carrier.exchangeBounded?` operation enforces
  the whole-response body bound; a carrier without it is still supported by the legacy unbounded
  route, while a bounded call refuses rather than falling back.

  ## Whole-response body bound

  `Pool.send` and `Carrier.exchange` are the legacy whole-response route and remain unbounded: a
  peer may deliver any number of body bytes and they are assembled and returned. A caller that
  needs a guarantee uses `Pool.sendBounded`, which takes a finite per-call limit defaulting to
  `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets), counts the assembled body pieces as
  the adapter delivers them (including content-encoded bytes, without decoding), and refuses with
  `Http.Wire.WireError.bodyTooLarge limit` before retaining or joining an over-limit body. The
  bound is carried by `Carrier.exchangeBounded?`; a carrier without that capability, or a bounded
  call whose carrier cannot enforce the bound, returns `BoundedFailure.cannotEnforceBodyBound`
  and never falls back to the unbounded `exchange`. The optional `Carrier.exchangeStream` route
  is unchanged and carries no whole-response bound.

  Reuse is decided from the exchange itself and only then vetoed by the adapter. A request whose
  `Connection` field lists `close` refuses reuse before the response is examined, because the
  caller asked this exchange to end the connection. A `101 Switching Protocols` response also
  refuses reuse before framing is consulted, because the carrier now speaks the caller's protocol
  rather than HTTP exchanges. Otherwise the pool evaluates
  `Http.Wire.framingFor` on the request method, response status and response headers. A framing
  refusal, close-delimited framing, or a body that is not demonstrably complete refuses reuse and
  closes the carrier. Only a completed response reaches
  `Http.Policy.Reuse.decide`, which applies the response version, the `Connection` field
  (including the peer's `close` token), and the derived body state. An adapter's `reusable?`
  runs after the response is fully drained and can only veto: `.ok false` closes the carrier even
  when the generic decision allowed reuse, `.error probeError` also closes it and reports that
  exact diagnostic through `Config.onCloseFailure` for the carrier's canonical origin, and
  `.ok true` cannot revive a carrier the generic decision rejected. A probe veto leaves the
  completed response successful unless a close-failure hook raises an exception.

  Idle carriers are held per key, each key carrying a canonical origin (lowercased scheme and host
  and the effective port) plus the owner token in per-owner mode. Each bucket retains at most
  `Config.maxIdlePerOrigin` idle carriers; a release into a full bucket closes the just-finished
  carrier. Checked-out carriers and carriers being opened
  are not counted against the bound. A carrier carries one exchange at a time because the pool
  removes it from its bucket before the exchange and puts it back only after the post-drain
  checks.

  An idle carrier is also finite-lived. `Config.idleTtlMs` is how many monotonic milliseconds a
  carrier may stay idle, and it defaults to 30 seconds; `0` expires every idle entry before it
  can be selected, so such a pool reuses no idle carrier. Expiry is lazy on acquisition, in two
  phases. One lock-guarded pass reads the injected clock, removes every entry of the key (canonical
  origin in shared mode, owner × origin in `perOwner` mode) whose `now - since` has reached
  `idleTtlMs`, and removes no live entry; the removed carriers are closed outside the state lock.
  Only after every close and close-failure hook in that batch has succeeded does a second pass,
  under the lock and against a fresh clock reading, select the oldest live entry that remains. A
  batch that throws leaves the live entries in their bucket and consumes none of them, so the
  next acquisition can still select them. Expiry on acquisition visits only the key being
  acquired, so a key that is never selected again is not revisited. A long-lived caller that may
  stop selecting a key should therefore call `sweep`: one lock-guarded pass over every key bucket
  removes every entry whose `now - since` has reached `idleTtlMs`, drops buckets left empty, and
  closes the removed carriers outside the lock, leaving every live entry and its order untouched.
  A sweep is a caller's explicit whole-pool operation, not a timer or a background task; until one
  runs, the idle bound counts a stale entry.

  Every pool-owned close of a rejected, overflowing, expired, or failed carrier runs through one
  helper.
  The adapter's `close` returns `none` for a clean close and `some error` for a typed close
  failure or close note, and the helper passes that diagnostic to `Config.onCloseFailure` with
  the carrier's canonical origin. The sink defaults to discarding it; a deployment that needs
  close failures visible supplies a logging sink.

  A carrier the pool drops on its own runs through that helper alone. Dropping a batch of
  carriers, which is every expired entry of one key on an acquisition or every expired entry of
  every key on a sweep, runs through a batch helper that attempts each close and each
  close-failure hook even when an earlier attempt threw. The batch keeps the first exception and
  re-raises it only after the last entry has been attempted, so a later exception neither
  replaces it nor lets the batch finish as a success. The entries of such a batch have already
  left shared state before the batch runs, and no entry outside the batch is removed, so a raised
  batch neither resurrects the carriers it attempted nor consumes an entry it was not given.

  The pool's operations on its state and carriers are `IO`-typed: the idle state is guarded by
  `Std.Mutex`, the expiry clock and the close-failure sink are `IO` seams, and an adapter's
  carrier operations are `IO`. A caller whose own runtime is another monad keeps that boundary. It
  lifts `new`, `sweep`, and the pool's carrier work with its own call-scoped runner, and a session
  whose transport is `Pool.toTransport pool` is driven through `Http.Session.Session.runIO`; the
  pool stores no runner and no effect type. That lift cannot remove an executor a carrier adapter
  captures inside its own `IO` operations — a native adapter may run every carrier operation on an
  executor it holds — so only the adapter's interface decides whether its capture exists.
-/
import Http.Session.Transport
import Http.Policy.Redirect
import Http.Policy.Reuse
import Http.Wire.Body
import Std.Sync.Mutex

namespace Http.Session

namespace Pool

open Http

/-! ## The origin key -/

/-- The canonical origin an idle carrier belongs to: the lowercased scheme, the lowercased host,
and the effective port. Two requests with the same key may share a carrier; any difference in
one of these fields is a different origin. -/
structure Origin where
  /-- The lowercased URL scheme. Only `http` and `https` are keyed. -/
  scheme : String
  /-- The lowercased URL host. -/
  host : String
  /-- The effective port: the URL's explicit port, or 80/443 for `http`/`https`. -/
  port : Nat
deriving Repr, BEq, DecidableEq

namespace Origin

/-- The canonical origin of `url`, or `none` when the URL's scheme is not one a pooled carrier
can carry. A URL with an empty host is also refused. Path and query do not participate in the
key; the port is the effective one, so an omitted default port and the same port written
explicitly name the same origin. -/
def ofUrl? (url : Url) : Option Origin :=
  let scheme := url.scheme.toLower
  if scheme != "http" && scheme != "https" then
    none
  else if url.host.isEmpty then
    none
  else
    match Http.Policy.Redirect.effectivePort url with
    | some port => some { scheme, host := url.host.toLower, port }
    | none => none

end Origin

/-- The canonical key a pooled carrier or multiplexed connection belongs to: its canonical origin
and, in per-owner mode, the owner worker that owns it. `owner = none` is the shared-mode key. -/
structure Key where
  /-- The canonical origin. -/
  origin : Origin
  /-- The owning worker token, or `none` in shared mode. -/
  owner : Option OwnerToken := none
deriving Repr, BEq, DecidableEq

/-- How a pool partitions connections by owner. `perOwner` (the default) keys each connection by
`(observer token, canonical origin)` so one owner worker has at most one connection per
destination; `shared` keys by origin alone so every observed worker uses one connection. -/
inductive OwnershipMode where
  /-- One connection per owner worker per destination. -/
  | perOwner
  /-- One connection per destination shared across observed workers. -/
  | shared
deriving Repr, BEq, DecidableEq

/-- The lifecycle state of one pooled multiplexed connection. -/
inductive ConnectionState where
  /-- The connection is being opened. -/
  | opening
  /-- The connection is admitted and usable for new streams. -/
  | active
  /-- The connection has no active streams and is retained for reuse until its idle lifetime ends. -/
  | idle
  /-- The connection is being retired and accepts no new streams. -/
  | closing
  /-- The connection has been closed. -/
  | closed
deriving Repr, BEq, DecidableEq

/-- Why a multiplexed connection ended, as reported by `Carrier.connectionEnd?`. `graceful` and
`goAway` retire the connection without losing queued streams; `transportLost` fails queued
streams with the adapter's typed error. -/
inductive ConnectionEnd (Error : Type) where
  /-- The peer or adapter ended the connection cleanly. -/
  | graceful
  /-- The peer sent GOAWAY with the last stream identifier it processed. -/
  | goAway (lastStreamId : UInt32)
  /-- The connection was lost with the adapter's typed error. -/
  | transportLost (error : Error)
deriving Repr, BEq

/-! ## Configuration and the adapter seam -/

/-- What a caller controls about a pool. The caller supplies the finite idle bound, the idle
lifetime and the close-failure sink; the pool promises no total physical-connection limit,
because checked-out carriers remain caller-concurrency controlled. -/
structure Config (Error : Type) where
  /-- The most idle carriers retained for one key (canonical origin in shared mode, owner ×
  origin in `perOwner` mode). `0` retains none, so every completed exchange closes its carrier. -/
  maxIdlePerOrigin : Nat
  /-- How long an idle carrier stays selectable, in monotonic milliseconds. The default is 30
  seconds. Expiry is evaluated lazily when the key is next selected, as
  `now - since >= idleTtlMs`, and by `sweep` for every key at once; `0` therefore expires every
  idle entry before it can be selected, and a pool with that value reuses no idle carrier. The
  injected clock is read before the state lock is taken, so clock I/O stays outside the critical
  section; that reading can be older than the moment expiry is applied, so lock contention can
  extend an entry's effective idle lifetime slightly beyond `idleTtlMs`. An acquisition that
  closes expired entries re-reads the clock for its selection pass, so an entry released while
  that batch runs is judged against the later reading; a sweep reads the clock once for its single
  whole-pool pass. -/
  idleTtlMs : Nat := 30_000
  /-- A monotonic-millisecond clock. Each retained idle entry is stamped with its reading at
  release, and expiry is measured against it at selection. Injected so a caller can drive it
  deterministically. -/
  now : IO Nat := IO.monoMsNow
  /-- The most concurrent multiplexed streams this pool opens per key (owner × origin in
  `perOwner` mode, origin only in `shared` mode), or `none` for no pool-imposed limit. The
  effective capacity for a key is the minimum of this value and the peer's
  `MAX_CONCURRENT_STREAMS`, read from the connection when admission is considered. The bound
  applies to every multiplexed stream kind (await, duplex, and subscription), which share the
  key's FIFO admission queue. A stream beyond capacity is queued, not blocked, and its handle
  reports no stream identifier until it is admitted. Idle carriers and the legacy whole-response
  exchange keep their existing rules. -/
  maxConcurrentStreamsPerOrigin : Option Nat := none
  /-- What to do with a close failure the adapter reports for a carrier the pool is dropping: a
  typed close failure or the adapter's close note. The default discards the diagnostic; a
  deployment that needs close failures visible supplies a logging sink here. A hook that returns
  normally changes no exchange outcome, while an exception it raises follows ordinary `IO`
  semantics. -/
  onCloseFailure : Origin → Error → IO Unit := fun _ _ => pure ()
  /-- How connections are partitioned by owner: `perOwner` (the default) keeps one connection per
  owner worker per destination; `shared` shares one connection per destination. -/
  ownership : OwnershipMode := .perOwner
  /-- The adapter observation of the caller's current owner lane, read at each operation. When
  `none`, the pool behaves as one implicit session owner (`OwnerToken.ofWorker 0 0`), which
  preserves the session-keyed behaviour of existing config literals. -/
  ownerLane? : Option OwnerLane := none
  /-- How long an active-zero multiplexed connection stays retained idle, in monotonic
  milliseconds. `0` (the default) keeps the immediate remove-and-close behaviour; a positive value
  retains the idle entry until its lifetime ends and then closes it gracefully on lazy reuse or
  `sweep`. -/
  muxIdleTtlMs : Nat := 0

/-- A live response stream an adapter supplies for one exchange. The head is available before any
body byte, `read?` pulls pieces in arrival order and reports `none` once the exchange completed,
and `close` abandons an incomplete exchange: it ends the exchange's claim on the carrier so the
pool can close it, and it is idempotent. A stream whose `read?` reported a typed failure or threw
has ended its exchange claim itself; a stream that reached `none` has released its claim without
closing a carrier it left reusable. The pool decides reuse only after `read?` reports `none`. -/
structure CarrierStream (Error : Type) where
  /-- The final response head, available before the body. -/
  head : Http.StreamResponse
  /-- Pull the next body piece: body bytes as they arrived, or the trailer section once the body
  has ended. `none` means the exchange completed. -/
  read? : IO (Except Error (Option Http.StreamPiece))
  /-- Abandon an incomplete exchange, ending its claim on the carrier. Idempotent; a completed
  stream is left alone. -/
  close : IO Unit

/-- The multiplexed-stream capability an adapter supplies for a connection type it already
establishes. The pool holds one such connection per key and opens independent await, duplex and
subscription streams on it; those streams share the key's FIFO admission queue bounded by the
effective capacity. The adapter reports the peer's current stream limit and returns a
`StreamHandle` for each request, even when its own queue defers that request's HEADERS. -/
structure Multiplex (Connection Error : Type) (m : Type → Type := IO) where
  /-- The peer's current `MAX_CONCURRENT_STREAMS`, or `none` when the peer has named no limit. -/
  maxConcurrentStreams? : Connection → IO (Option Nat)
  /-- Submit one request as a stream on `connection` and return its handle. The route and the
  returned handle are typed in the multiplexer's monad `m`, which is `IO` for the standard
  driver. -/
  openStream : Connection → Request → m (Except Error (StreamHandle Error m))
  /-- The unified raw stream capability for incremental duplex and subscription streams, when the
  multiplexer serves one. The default is `none`, which makes the pool use the carrier's
  `exchangeStream` for duplex requests and refuse subscriptions. -/
  openPolicyStream? :
    Option (Connection → Request → StreamKind →
      m (Except (StreamPolicyFailure Error) (RawStream Error m))) := none

/-- A one-shot claim a caller supplies so that an action releases a resource at most once. Its
`claim` reports `true` exactly once for the first terminal observation and `false` afterwards;
the caller supplies the underlying state and its behavior record. -/
structure ReleaseCell (m : Type → Type) where
  /-- Claim the one release: `true` on the first call, `false` on every later call. -/
  claim : m Bool

/-- Compose `release` after the first of the handle's `await`, `cancel`, and `deadline`
operations to complete normally, in the handle's own monad. The cell ensures that a second
terminal observation through the returned handle runs `release` no more than once; the handle's
stream identifier and `unprocessed?` are unchanged. A handle operation that throws does not run
`release` here, because only a normal completion claims it. -/
def wrapReleaseOnce {Error : Type} {m : Type → Type} [Monad m]
    (handle : StreamHandle Error m) (cell : ReleaseCell m) (release : m Unit) :
    StreamHandle Error m :=
  { handle with
    await := do
      let outcome ← handle.await
      if ← cell.claim then release
      pure outcome
    cancel := do
      handle.cancel
      if ← cell.claim then release
    deadline := do
      handle.deadline
      if ← cell.claim then release }

/-- The adapter operations a pool drives. Each operation belongs to the adapter because only it
knows how to open, exchange over, drain, inspect and close its own carrier type. -/
structure Carrier (Connection Error : Type) where
  /-- Open a fresh carrier for `request`'s origin. -/
  acquire : Request → IO (Except Error Connection)
  /-- Carry one exchange over an idle carrier and return the whole response after the response
  body has been fully drained. This legacy route is unbounded; a caller that needs a bound uses
  `exchangeBounded?` through `Pool.sendBounded`. -/
  exchange : Connection → Request → IO (Except Error Response)
  /-- The adapter's post-drain eligibility check. It may veto reuse but never authorize it. `.ok
  true` permits the carrier's retention, `.ok false` vetoes it, and `.error error` vetoes it too:
  the pool closes the carrier and reports that exact error through `Config.onCloseFailure` under
  the carrier's canonical origin. -/
  reusable? : Connection → IO (Except Error Bool)
  /-- Close a carrier the pool no longer retains. `none` is a clean close; `some error` is a typed
  close failure or the adapter's close note. -/
  close : Connection → IO (Option Error)
  /-- Carry one exchange over an idle carrier incrementally, returning the response head before
  the body and a piece source the caller pulls. The default is `none`, which keeps every existing
  carrier literal source-compatible: the pool then exposes the buffered `exchange` result as one
  data piece, so that path buffers and has no trailer pieces. An adapter that can deliver pieces
  as they arrive overrides this operation. -/
  exchangeStream : Option (Connection → Request → IO (Except Error (CarrierStream Error))) := none
  /-- The bounded form of `exchange`: assemble at most `limit` body octets, counted as the
  adapter delivers them (content-encoded bytes count as delivered and are not decoded), and
  refuse an over-limit body with the adapter's typed failure before retaining or joining it. The
  default is `none`, which keeps every existing carrier literal source-compatible; the pool then
  refuses a bounded call with `BoundedFailure.cannotEnforceBodyBound` rather than using the
  unbounded `exchange`. An adapter that can enforce the bound overrides this operation. -/
  exchangeBounded? : Option (Nat → Connection → Request →
    IO (Except (BoundedFailure Error) Response)) := none
  /-- The multiplexed-stream capability, when the adapter's connection type carries many
  independent streams. The default is `none`, which keeps every existing carrier literal
  source-compatible; `Pool.openStream` then refuses with `StreamFailure.unsupported` instead of
  substituting a whole-response exchange. A carrier that supplies this capability keeps the
  legacy `exchange` operations exclusive: the two routes use separate connection records. -/
  multiplex? : Option (Multiplex Connection Error) := none
  /-- Close a carrier gracefully for idle eviction, GOAWAY retirement, or a sweep. `none` means a
  clean close and `some error` is the adapter's close failure or note, reported through
  `Config.onCloseFailure`. The default is `none`, which falls back to `Carrier.close`. -/
  closeGracefully? : Option (Connection → IO (Option Error)) := none
  /-- Observe whether a multiplexed connection has ended. `none` means the connection is still
  usable; `some end` classifies the end as graceful, GOAWAY, or transport loss. The default is
  `none`, which keeps every existing carrier literal source-compatible. -/
  connectionEnd? : Option (Connection → IO (Option (ConnectionEnd Error))) := none

/-! ## Idle state -/

/-- One idle carrier and the clock reading at which it was returned. The entry expires once
`now - since` reaches `Config.idleTtlMs`. -/
private structure Idle (Connection : Type) where
  connection : Connection
  since : Nat

/-- Where one queued multiplexed-stream request stands: waiting for a per-key slot, being
opened by the admission step, opened with its transport handle, or retired by a caller signal. A
signal that arrives while the admission step is opening the request is recorded as retired; the
admission step observes it after the adapter returns, forwards it to the raw stream, and does not
install a handle. -/
private inductive PendingStatus (Error : Type) where
  | waiting
  | opening
  | opened (handle : StreamHandle Error)
  | retired (failure : StreamFailure Error)

/-- A queued request's shared cell: its status and the condition a waiting `await` uses. -/
private structure PendingCell (Error : Type) where
  status : Std.Mutex (PendingStatus Error)
  ready : Std.Condvar

namespace PendingCell

/-- A fresh cell in the waiting state. -/
private def new : IO (PendingCell Error) := do
  let status ← Std.Mutex.new (.waiting : PendingStatus Error)
  let ready ← Std.Condvar.new
  pure { status, ready }

/-- Wait until this request is opened or retired, then report the transport handle or the caller
signal. The status lock is released while waiting, so admission or a signal can publish. -/
private def await (cell : PendingCell Error) :
    IO (Except (StreamFailure Error) Response) := do
  let resolution ← cell.status.atomicallyOnce cell.ready
    (pred := do
      let status ← get
      match status with
      | .waiting => pure false
      | .opening => pure false
      | .opened _ => pure true
      | .retired _ => pure true)
    (k := do
      let status ← get
      pure status)
  match resolution with
  | .opened handle => handle.await
  | .retired failure => pure (.error failure)
  | .waiting => pure (.error .cancelled)
  | .opening => pure (.error .cancelled)

/-- Retire a queued request, or forward the signal to the handle once admission installed one.
`cancel` and `deadline` are distinct caller signals but have the same queue semantics. A signal
that arrives while the admission step is opening the request is recorded as the terminal signal
before the adapter returns, so the adapter's own failure cannot replace it. -/
private def signal (cell : PendingCell Error) (failure : StreamFailure Error)
    (cancel : Bool) : IO Unit := do
  let opened? ← cell.status.atomically do
    let status ← get
    match status with
    | .waiting => set (.retired failure : PendingStatus Error); pure none
    | .opening => set (.retired failure : PendingStatus Error); pure none
    | .opened handle => pure (some handle)
    | .retired _ => pure none
  match opened? with
  | some handle => if cancel then handle.cancel else handle.deadline
  | none => pure ()
  cell.ready.notifyAll

/-- This queued request as a `StreamHandle`: it reports no identifier until admission installs a
transport handle, and its signal methods retire it while it waits and cancel the raw stream if
submission is already in flight. -/
private def handle (cell : PendingCell Error) : StreamHandle Error :=
  { streamId? := do
      let status ← cell.status.atomically do
        let status ← get
        pure status
      match status with
      | .opened handle => handle.streamId?
      | _ => pure none
    await := cell.await
    cancel := cell.signal .cancelled true
    deadline := cell.signal .deadline false }

end PendingCell

/-- What one policy-stream installation into a pending cell found. -/
private inductive PolicyInstallDecision (Error : Type) where
  | installed
  | signalled (failure : StreamPolicyFailure Error)

/-- The installation match's panic target needs an inhabited type; `installed` is a default value
that no reachable status produces. -/
private instance : Inhabited (PolicyInstallDecision Error) := ⟨.installed⟩

/-- Where one queued raw-stream request stands: waiting for a per-key slot, being opened by
the admission step, opened with its transport raw handle, or retired by a caller signal or a
connection end. -/
private inductive PolicyPendingStatus (Error : Type) where
  | waiting
  | opening
  | opened (raw : RawStream Error)
  | retired (failure : StreamPolicyFailure Error)

/-- A queued raw-stream request's shared cell: its status and the condition a waiting operation
uses. -/
private structure PolicyPendingCell (Error : Type) where
  status : Std.Mutex (PolicyPendingStatus Error)
  ready : Std.Condvar

namespace PolicyPendingCell

/-- A fresh cell in the waiting state. -/
private def new : IO (PolicyPendingCell Error) := do
  let status ← Std.Mutex.new (.waiting : PolicyPendingStatus Error)
  let ready ← Std.Condvar.new
  pure { status, ready }

/-- Claim a still-waiting request for opening. -/
private def claim (cell : PolicyPendingCell Error) : IO Bool :=
  cell.status.atomically do
    let status ← get
    match status with
    | .waiting => set (.opening : PolicyPendingStatus Error); pure true
    | _ => pure false

/-- Wait until this request is opened or retired, then report the admitted raw stream or the
retirement failure. -/
private def waitOpened (cell : PolicyPendingCell Error) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
  let resolution ← cell.status.atomicallyOnce cell.ready
    (pred := do
      let status ← get
      match status with
      | .opened _ => pure true
      | .retired _ => pure true
      | .waiting => pure false
      | .opening => pure false)
    (k := do
      let status ← get
      pure status)
  match resolution with
  | .opened raw => pure (.ok raw)
  | .retired failure => pure (.error failure)
  | .waiting => pure (.error (.stream (.cancelled : StreamFailure Error)))
  | .opening => pure (.error (.stream (.cancelled : StreamFailure Error)))

/-- Wait until this request is admitted or retired, then delegate `await` to the admitted raw
stream or report the retirement failure. -/
private def await (cell : PolicyPendingCell Error) :
    IO (Except (StreamPolicyFailure Error) Response) := do
  match ← waitOpened cell with
  | .ok raw => raw.await
  | .error failure => pure (.error failure)

/-- Retire a queued request, or forward the caller signal to the admitted raw stream. A signal
that arrives while the admission step is opening the request is recorded as the terminal signal
before the adapter returns. -/
private def signal (cell : PolicyPendingCell Error) (failure : StreamFailure Error)
    (cancel : Bool) : IO (Except (StreamPolicyFailure Error) Unit) := do
  let opened? ← cell.status.atomically do
    let status ← get
    match status with
    | .waiting =>
        set (.retired (.stream failure) : PolicyPendingStatus Error)
        pure none
    | .opening =>
        set (.retired (.stream failure) : PolicyPendingStatus Error)
        pure none
    | .opened raw => pure (some raw)
    | .retired _ => pure none
  let outcome ← match opened? with
    | some raw => if cancel then raw.cancel else raw.deadline
    | none => pure (.ok ())
  cell.ready.notifyAll
  pure outcome

/-- Retire one queued waiting request with `failure`, preserving a caller signal that already
retired it. -/
private def retire (cell : PolicyPendingCell Error)
    (failure : StreamPolicyFailure Error) : IO Unit := do
  cell.status.atomically do
    let status ← get
    match status with
    | .waiting => set (.retired failure : PolicyPendingStatus Error)
    | _ => pure ()
  cell.ready.notifyAll

/-- Retire a request still opening when the adapter fails, preserving a caller signal that
already retired it. -/
private def failIfOpening (cell : PolicyPendingCell Error)
    (failure : StreamPolicyFailure Error) : IO Unit := do
  cell.status.atomically do
    let status ← get
    match status with
    | .opening => set (.retired failure : PolicyPendingStatus Error)
    | _ => pure ()
  cell.ready.notifyAll

/-- Install the wrapped admitted raw stream into a request that is still opening, or report a
caller signal that retired it first. -/
private def install (cell : PolicyPendingCell Error) (raw : RawStream Error) :
    IO (PolicyInstallDecision Error) := do
  let decision ← cell.status.atomically do
    let status ← get
    match status with
    | .opening => set (.opened raw : PolicyPendingStatus Error); pure .installed
    | .retired failure => pure (.signalled failure)
    | .waiting | .opened _ => pure (unreachable!)
  cell.ready.notifyAll
  pure decision

/-- The stream identifier of the admitted raw stream, or `.ok none` while the request is still
waiting or retired before admission. -/
private def streamId? (cell : PolicyPendingCell Error) :
    IO (Except (StreamPolicyFailure Error) (Option UInt32)) := do
  let opened? ← cell.status.atomically do
    let status ← get
    match status with
    | .opened raw => pure (some raw)
    | _ => pure none
  match opened? with
  | some raw => raw.streamId?
  | none => pure (.ok none)

/-- This queued request as a `RawStream`: `streamId?` reports `.ok none` until admission, its
operations wait for admission and delegate to the admitted raw handle, and `cancel` or `deadline`
retires it while it waits or forwards the signal once admitted. -/
private def rawHandle (kind : StreamKind) (cell : PolicyPendingCell Error) : RawStream Error :=
  { streamId? := cell.streamId?
    await := cell.await
    next? := some (do
      match ← cell.waitOpened with
      | .error failure => pure (.error failure)
      | .ok raw =>
          match raw.next? with
          | some operation => operation
          | none => do
              try
                let _ ← raw.cancel
                pure ()
              catch _ => pure ()
              pure (.error (.refusal (.unsupportedKind kind))))
    complete? := some (do
      match ← cell.waitOpened with
      | .error failure => pure (.error failure)
      | .ok raw =>
          match raw.complete? with
          | some operation => operation
          | none => pure (.ok ()))
    cancel := cell.signal (.cancelled : StreamFailure Error) true
    deadline := cell.signal (.deadline : StreamFailure Error) false
    unprocessed? := fun _ => false }

end PolicyPendingCell

/-- One request waiting in a per-key stream queue: either a legacy await stream or a policy
raw `.duplex`/`.subscription` stream, sharing one FIFO order. -/
private inductive PendingOpen (Error : Type) where
  | awaitOnly (request : Request) (cell : PendingCell Error)
  | policy (request : Request) (kind : StreamKind) (cell : PolicyPendingCell Error)

namespace PendingOpen

/-- The request this queued entry submits. -/
private def request (pending : PendingOpen Error) : Request :=
  match pending with
  | .awaitOnly request _ => request
  | .policy request _ _ => request

end PendingOpen

/-- What one admission pass found: nothing to do, an empty entry whose connection must be closed
outside the state lock, or a queued request whose slot is now reserved. -/
private inductive AdmissionStep (Connection Error : Type) where
  | done
  | close (connection : Connection)
  | claimed (connection : Connection) (pending : PendingOpen Error)

/-- What an admission decision under the state lock found: the connection entry changed, the
request joined the queue behind `cell`, or the caller may reserve a slot by starting its own
adapter submission. -/
private inductive OpenDecision (Error : Type) where
  | missing
  | start
  | queued (cell : PendingCell Error)

/-- What a policy-stream admission decision under the state lock found. -/
private inductive PolicyOpenDecision (Error : Type) where
  | missing
  | start
  | queued (cell : PolicyPendingCell Error)

/-- What the admission step found when it tried to install a wrapped handle into a pending cell:
either the cell was still opening, or a caller signal retired it first with that signal. Those are
the only statuses a successfully claimed cell can reach here: the claim moves it from `waiting` to
`opening`, a caller signal retires `waiting` or `opening`, and only this installation writes
`opened`. No transition returns a cell to `waiting`, so no other status can be observed. -/
private inductive InstallDecision (Error : Type) where
  | installed
  | signalled (failure : StreamFailure Error)

/-- The installation match's panic target needs an inhabited type; `installed` is a default value
that no reachable status produces. -/
private instance : Inhabited (InstallDecision Error) := ⟨.installed⟩

/-- What one serialized direct admission produced: the wrapper handle to return, a typed adapter
refusal, or a request to redo the whole operation against the connection entry that replaced the
one it validated. -/
private inductive StartOutcome (Error : Type) where
  | opened (handle : StreamHandle Error)
  | failed (failure : StreamFailure Error)
  | retry

/-- What one serialized direct policy admission produced. -/
private inductive StartPolicyOutcome (Error : Type) where
  | opened (raw : RawStream Error)
  | failed (failure : StreamPolicyFailure Error)
  | retry

/-- What one coalesced connection opening publishes to the callers waiting on it: the installed
connection and generation, the adapter's typed failure, or a thrown exception. -/
private inductive OpeningOutcome (Connection Error : Type) where
  | opened (connection : Connection) (generation : Nat)
  | failed (failure : StreamFailure Error)
  | threw (error : IO.Error)

private inductive OpeningStatus (Connection Error : Type) where
  | pending
  | done (outcome : OpeningOutcome Connection Error)

/-- One coalesced lazy-open cell: the first caller per key opens the connection while every
concurrent caller waits on the same result. -/
private structure OpeningCell (Connection Error : Type) where
  status : Std.Mutex (OpeningStatus Connection Error)
  ready : Std.Condvar

namespace OpeningCell

private def new : IO (OpeningCell Connection Error) := do
  let status ← Std.Mutex.new (.pending : OpeningStatus Connection Error)
  let ready ← Std.Condvar.new
  pure { status, ready }

private def publish (cell : OpeningCell Connection Error)
    (outcome : OpeningOutcome Connection Error) : IO Unit := do
  cell.status.atomically do
    set (.done outcome : OpeningStatus Connection Error)
  cell.ready.notifyAll

private partial def await (cell : OpeningCell Connection Error) :
    IO (OpeningOutcome Connection Error) := do
  let step : Option (OpeningOutcome Connection Error) ←
    cell.status.atomicallyOnce cell.ready
      (pred := do
        let status ← get
        match status with
        | .pending => pure false
        | .done _ => pure true)
      (k := do
        let status ← get
        match status with
        | .pending => pure none
        | .done outcome => pure (some outcome))
  match step with
  | some outcome => pure outcome
  | none => await cell

end OpeningCell

/-- One multiplexed connection for one key and its stream accounting: how many streams are
admitted and which await or policy requests wait in the key's shared FIFO queue for a slot. The
pool holds at most one such connection per key. `generation` is unique to this entry, so a
reservation, claim, or release carries the entry it was taken on and cannot change a
replacement's accounting. A queued request occupies no slot and is skipped if it was retired
before admission. -/
private structure MuxEntry (Connection Error : Type) where
  connection : Connection
  generation : Nat
  active : Nat := 0
  queue : List (PendingOpen Error) := []
  state : ConnectionState := .active
  idleSince : Nat := 0
  /-- Whether a graceful retirement driver has already claimed this closing entry. -/
  closingDriven : Bool := false
  /-- Whether this closing entry is retiring because the carrier was lost rather than gracefully. -/
  closingForLoss : Bool := false

/-- The pool's guarded state, keyed by `Key` (canonical origin plus owner token in `perOwner`
mode, origin only in `shared` mode): one list of idle carriers per key, one multiplexed
connection per key together with its stream admissions and shared queue, the per-key admission
mutex that serializes adapter starts, and the next connection generation. -/
private structure State (Connection Error : Type) where
  buckets : List (Key × List (Idle Connection)) := []
  multiplexed : List (Key × MuxEntry Connection Error) := []
  admissions : List (Key × Std.Mutex Unit) := []
  openings : List (Key × OpeningCell Connection Error) := []
  nextGeneration : Nat := 0

namespace State

/-- Add `entry` at the end of the key's bucket, preserving release order. -/
private def addIdle (state : State Connection Error) (origin : Key)
    (entry : Idle Connection) : State Connection Error :=
  let rec go : List (Key × List (Idle Connection)) →
      List (Key × List (Idle Connection))
    | [] => [(origin, [entry])]
    | (key, entries) :: rest =>
        if key == origin then
          (key, entries ++ [entry]) :: rest
        else
          (key, entries) :: go rest
  { state with buckets := go state.buckets }

/-- Take the oldest idle carrier of the key, if any. Removing the last idle carrier of a key also
removes that key's bucket, so an empty bucket does not outlive its last entry. -/
private def takeIdle (state : State Connection Error) (origin : Key) :
    Option (Idle Connection) × State Connection Error :=
  let rec go : List (Key × List (Idle Connection)) →
      Option (Idle Connection) × List (Key × List (Idle Connection))
    | [] => (none, [])
    | (key, entries) :: rest =>
        if key == origin then
          match entries with
          | [] => (none, rest)
          | [entry] => (some entry, rest)
          | entry :: more => (some entry, (key, more) :: rest)
        else
          let (taken, rest') := go rest
          (taken, (key, entries) :: rest')
  let (taken, buckets) := go state.buckets
  (taken, { state with buckets })

/-- Drop from the key's bucket every entry whose `now - since` has reached `idleTtlMs`, returning
those entries in release order. A bucket left with no entry is removed, the way `takeIdle` removes
a bucket whose last entry it takes. `Nat` subtraction saturates, so a clock reading below an
entry's stamp leaves it live unless `idleTtlMs` is `0`. -/
private def expireIdle (state : State Connection Error) (origin : Key) (now idleTtlMs : Nat) :
    List (Idle Connection) × State Connection Error :=
  match state.buckets.find? (fun (key, _) => key == origin) with
  | none => ([], state)
  | some (_, entries) =>
      let (expired, live) := entries.partition (fun entry => now - entry.since >= idleTtlMs)
      if expired.isEmpty then
        ([], state)
      else
        let buckets :=
          if live.isEmpty then
            state.buckets.filter (fun (key, _) => key != origin)
          else
            state.buckets.map (fun (key, entries) =>
              if key == origin then (key, live) else (key, entries))
        (expired, { state with buckets })

/-- How many carriers are idle for the key. -/
private def idleCount (state : State Connection Error) (origin : Key) : Nat :=
  match state.buckets.find? (fun (key, _) => key == origin) with
  | some (_, entries) => entries.length
  | none => 0

/-- Remove from every key bucket the entries whose `now - since` has reached `idleTtlMs`,
returning the removed `(key, connection)` pairs in bucket and release order. A bucket left with
no entry is removed, the way `takeIdle` removes a bucket whose last entry it takes; every live
entry stays in its bucket and in its order. `Nat` subtraction saturates, so a clock reading below
an entry's stamp leaves it live unless `idleTtlMs` is `0`. -/
private def sweep (state : State Connection Error) (now idleTtlMs : Nat) :
    List (Key × Connection) × State Connection Error :=
  let step
      (acc : List (Key × Connection) × List (Key × List (Idle Connection)))
      (bucket : Key × List (Idle Connection)) :
      List (Key × Connection) × List (Key × List (Idle Connection)) :=
    let (expired, live) := bucket.2.partition (fun entry => now - entry.since >= idleTtlMs)
    let pairs :=
      expired.foldl (fun pairs entry => (bucket.1, entry.connection) :: pairs) acc.1
    (pairs, if live.isEmpty then acc.2 else (bucket.1, live) :: acc.2)
  let (pairs, buckets) := state.buckets.foldl step ([], [])
  (pairs.reverse, { state with buckets := buckets.reverse })

/-- The multiplexed connection recorded for `origin`, and its stream accounting, if any. -/
private def findMux? (state : State Connection Error) (origin : Key) :
    Option (MuxEntry Connection Error) :=
  state.multiplexed.findSome? fun entry =>
    if entry.1 == origin then some entry.2 else none

/-- Install `entry` as `origin`'s multiplexed connection, replacing any previous record. -/
private def setMux (state : State Connection Error) (origin : Key)
    (entry : MuxEntry Connection Error) : State Connection Error :=
  let rec go : List (Key × MuxEntry Connection Error) →
      List (Key × MuxEntry Connection Error)
    | [] => [(origin, entry)]
    | (key, current) :: rest =>
        if key == origin then (key, entry) :: rest else (key, current) :: go rest
  { state with multiplexed := go state.multiplexed }

/-- Install a fresh multiplexed connection for `origin`, assigning it the next generation and
advancing the counter. The generation accompanies every reservation, claim, and release taken on
this connection, so work that outlives a replacement cannot modify the replacement's accounting.
Returns the generation with the updated state. -/
private def installFreshMux (state : State Connection Error) (origin : Key)
    (connection : Connection) (queue : List (PendingOpen Error) := []) :
    Nat × State Connection Error :=
  let generation := state.nextGeneration
  let entry : MuxEntry Connection Error :=
    { connection := connection, generation := generation, active := 0, queue := queue,
      state := .active, idleSince := 0 }
  let state := setMux state origin entry
  (generation, { state with nextGeneration := generation + 1 })

/-- The multiplexed connection recorded for `origin` when it still has `generation`, or `none`
when the origin has no record or a replacement took its place. -/
private def findMuxGeneration? (state : State Connection Error) (origin : Key)
    (generation : Nat) : Option (MuxEntry Connection Error) :=
  state.multiplexed.findSome? fun entry =>
    if entry.1 == origin && entry.2.generation == generation then some entry.2 else none

/-- Apply `f` to `origin`'s multiplexed record only when it still has `generation`, leaving every
other record untouched. A replacement keeps its own accounting. -/
private def updateMuxGeneration (state : State Connection Error) (origin : Key)
    (generation : Nat) (f : MuxEntry Connection Error → MuxEntry Connection Error) :
    State Connection Error :=
  { state with
    multiplexed := state.multiplexed.map fun entry =>
      if entry.1 == origin && entry.2.generation == generation then
        (entry.1, f entry.2)
      else entry }

/-- Remove `origin`'s multiplexed record only when it still has `generation`, returning it so its
connection can be closed outside the state lock. A replacement under the same origin is left in
place. -/
private def removeMuxGeneration (state : State Connection Error) (origin : Key)
    (generation : Nat) : State Connection Error × Option (MuxEntry Connection Error) :=
  match findMuxGeneration? state origin generation with
  | none => (state, none)
  | some entry =>
    ({ state with
        multiplexed := state.multiplexed.filter fun record =>
          !(record.1 == origin && record.2.generation == generation) },
      some entry)

/-- The admission mutex recorded for `origin`, if any. -/
private def findAdmission? (state : State Connection Error) (origin : Key) :
    Option (Std.Mutex Unit) :=
  state.admissions.findSome? fun entry =>
    if entry.1 == origin then some entry.2 else none

/-- Record `mutex` as `origin`'s admission mutex. -/
private def installAdmission (state : State Connection Error) (origin : Key)
    (mutex : Std.Mutex Unit) : State Connection Error :=
  { state with admissions := (origin, mutex) :: state.admissions }

/-- Remove `origin`'s multiplexed record (including a closed tombstone), returning it when
present. -/
private def removeMuxKey (state : State Connection Error) (origin : Key) :
    State Connection Error × Option (MuxEntry Connection Error) :=
  let found := state.multiplexed.findSome? fun entry =>
    if entry.1 == origin then some entry.2 else none
  ({ state with multiplexed := state.multiplexed.filter fun record => record.1 != origin },
    found)

/-- The coalesced opening cell recorded for `origin`, if any. -/
private def findOpening? (state : State Connection Error) (origin : Key) :
    Option (OpeningCell Connection Error) :=
  state.openings.findSome? fun entry => if entry.1 == origin then some entry.2 else none

/-- Record `cell` as `origin`'s opening cell. -/
private def installOpening (state : State Connection Error) (origin : Key)
    (cell : OpeningCell Connection Error) : State Connection Error :=
  { state with openings := (origin, cell) :: state.openings }

/-- Remove `origin`'s opening cell. -/
private def removeOpening (state : State Connection Error) (origin : Key) :
    State Connection Error :=
  { state with openings := state.openings.filter fun entry => entry.1 != origin }

/-- Mark every idle multiplexed entry whose idle lifetime has ended as closing and return the
`(key, generation, connection)` triples to close gracefully. Active entries and entries with a
pending queue are never selected, and no connection is acquired. -/
private def sweepMuxIdle (state : State Connection Error) (now muxIdleTtlMs : Nat) :
    List (Key × Nat × Connection) × State Connection Error :=
  let step
      (acc : List (Key × Nat × Connection) × List (Key × MuxEntry Connection Error))
      (entry : Key × MuxEntry Connection Error) :
      List (Key × Nat × Connection) × List (Key × MuxEntry Connection Error) :=
    if entry.2.state == .idle && entry.2.active == 0 && entry.2.queue.isEmpty
        && now - entry.2.idleSince >= muxIdleTtlMs then
      (acc.1 ++ [(entry.1, entry.2.generation, entry.2.connection)],
        (entry.1, { entry.2 with
          state := .closing
          closingDriven := false
          closingForLoss := false }) :: acc.2)
    else
      (acc.1, entry :: acc.2)
  let (selected, entries) := state.multiplexed.foldl step ([], [])
  (selected, { state with multiplexed := entries.reverse })

end State

/-! ## The pool -/

end Pool

private def implicitOwnerToken : OwnerToken := OwnerToken.ofWorker 0 0

/-- A pool over one adapter's carrier type. -/
structure Pool (Connection Error : Type) where
  private mk ::
  /-- The caller's idle bound and lifetime, clock, and close-failure sink. -/
  config : Pool.Config Error
  /-- The adapter operations. -/
  carrier : Pool.Carrier Connection Error
  /-- The idle buckets and multiplexed connections, guarded by one mutex. -/
  private state : Std.Mutex (Pool.State Connection Error)

namespace Pool

/-- Build an empty pool. -/
def new (config : Config Error) (carrier : Carrier Connection Error) :
    IO (Pool Connection Error) := do
  let state ← Std.Mutex.new ({} : State Connection Error)
  pure { config, carrier, state }

/-- One lock-guarded pass over the key's bucket. When any entry has expired at the current clock
reading, every expired entry of that key is removed and returned, and no live entry is removed
by that pass; when nothing has expired, the oldest live entry is removed and returned as taken.
The clock is read before the state lock is taken, so clock I/O stays outside the critical
section, and each call reads it afresh, so a caller that closes one batch and repeats the pass
rechecks expiry against a later reading. -/
private def takeIdle (pool : Pool Connection Error) (origin : Key) :
    IO (Option Connection × List Connection) := do
  let now ← pool.config.now
  let idleTtlMs := pool.config.idleTtlMs
  pool.state.atomically do
    let state ← get
    let (expired, state) := State.expireIdle state origin now idleTtlMs
    if expired.isEmpty then
      let (taken, next) := State.takeIdle state origin
      set next
      return (taken.map (fun entry => entry.connection), [])
    else
      set state
      return (none, expired.map (fun entry => entry.connection))

/-- Close a carrier the pool is dropping and report a close failure to the configured sink.
`none` is a clean close. The attempt always happens; a request whose URL has no canonical origin
has nothing to name in the hook, so that diagnostic is discarded, and the supported adapters
refuse such a request before a carrier is opened. A hook that returns normally leaves the
already-selected exchange outcome unchanged, while an exception it raises propagates as any `IO`
exception does. -/
private def reportCloseFailure (pool : Pool Connection Error) (origin : Option Origin)
    (error : Error) : IO Unit := do
  match origin with
  | some origin => pool.config.onCloseFailure origin error
  | none => pure ()

private def closeCarrier (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) : IO Unit := do
  match ← pool.carrier.close connection with
  | none => pure ()
  | some error => pool.reportCloseFailure origin error

/-- Close a carrier gracefully, falling back to `Carrier.close` when the adapter supplies no
graceful operation, and report any close failure through the configured sink. -/
private def closeGracefully (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) : IO Unit := do
  let outcome ←
    match pool.carrier.closeGracefully? with
    | some closeGracefully => closeGracefully connection
    | none => pool.carrier.close connection
  match outcome with
  | none => pure ()
  | some error => pool.reportCloseFailure origin error

/-- Close a carrier the pool still owns when an operation that has not yet transferred it throws,
then rethrow `thrown` unchanged. A typed close note still reaches the close-failure hook, but an
exception the close or its hook raises is set aside: the caller observes the exact original error
rather than a cleanup error replacing it. A carrier that already reached `closeCarrier`, or that
was returned to its bucket, is not passed here, so no carrier is closed twice. -/
private def closeOnThrow (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) (thrown : IO.Error) : IO α := do
  try
    pool.closeCarrier origin connection
  catch _ => pure ()
  throw thrown

/-- Close each `(origin, connection)` pair the pool is dropping as one failure-resilient batch:
every close, and every close-failure hook a close failure reaches, is attempted even when an
earlier attempt threw. The first exception is kept and re-raised only after the last pair has
been attempted, so a later exception neither replaces it nor leaves the batch looking
successful. -/
private def closeCarrierPairs (pool : Pool Connection Error)
    (pairs : List (Option Origin × Connection)) : IO Unit := do
  let mut first : Option IO.Error := none
  for pair in pairs do
    let (origin, connection) := pair
    try
      pool.closeCarrier origin connection
    catch error =>
      if first.isNone then
        first := some error
  match first with
  | some error => throw error
  | none => pure ()

/-- Close a batch of carriers that all belong to `origin`. -/
private def closeCarrierBatch (pool : Pool Connection Error) (origin : Option Origin)
    (connections : List Connection) : IO Unit :=
  pool.closeCarrierPairs (connections.map fun connection => (origin, connection))

/-- Return a carrier to the key's bucket, or close it when that bucket already holds
`maxIdlePerOrigin` idle carriers. The clock reading is recorded on the entry. -/
private def releaseIdle (pool : Pool Connection Error) (origin : Key)
    (connection : Connection) : IO Unit := do
  if pool.config.maxIdlePerOrigin == 0 then
    pool.closeCarrier (some origin.origin) connection
  else do
    -- The carrier is still locally owned when the release-time clock is read. If that injected
    -- clock throws before the carrier enters a bucket, close it before unwinding so it is not
    -- leaked, and keep the clock's error as the caller-visible one.
    let now ←
      try do
        pool.config.now
      catch error =>
        pool.closeOnThrow (some origin.origin) connection error
    let retained ← pool.state.atomically do
      let state ← get
      if state.idleCount origin < pool.config.maxIdlePerOrigin then
        set (state.addIdle origin { connection, since := now })
        return true
      else
        return false
    unless retained do
      pool.closeCarrier (some origin.origin) connection

/-- Acquire a carrier for `request`: an idle one for the request's key when available,
otherwise a fresh one from the adapter. Expiry is its own phase. Each pass over the key is
lock-guarded; a pass that finds an expired entry removes and returns every expired entry of the
key without removing a live one, and those carriers are then closed outside the lock, through
the shared batch close helper. Every close is attempted even when an earlier one throws, and the
first exception is re-raised once the batch is done; because no live entry was removed before
that batch, a raised batch consumes no live carrier and the next acquisition can still select it.
Only a pass that finds nothing expired selects the oldest live entry, under the lock and against
a fresh clock reading, and only that selected entry is used. A URL the pool cannot key is not
pooled; the adapter decides whether it can carry it. -/
private def acquire (pool : Pool Connection Error) (request : Request)
    (origin : Option Key) : IO (Except Error Connection) :=
  match origin with
  | none => pool.carrier.acquire request
  | some origin => do
      let mut taken : Option Connection := none
      let mut searching := true
      while searching do
        let (candidate, expired) ← pool.takeIdle origin
        if expired.isEmpty then
          taken := candidate
          searching := false
        else
          pool.closeCarrierBatch (some origin.origin) expired
      match taken with
      | some connection => pure (.ok connection)
      | none => pool.carrier.acquire request

/-- Resolve the pool key for one canonical origin from the configured ownership mode and the
fresh owner-lane observation. In per-owner mode an observed token keys the connection; an
unobservable context refuses `.unboundContext`. When no lane observation is configured, the pool
uses its one implicit session-owner token so existing literals keep their behaviour. -/
private def keyForOrigin (pool : Pool Connection Error) (origin : Origin) :
    IO (Except OwnerRefusal Key) := do
  match pool.config.ownership with
  | .shared => pure (.ok { origin, owner := none })
  | .perOwner =>
      match pool.config.ownerLane? with
      | none => pure (.ok { origin, owner := some implicitOwnerToken })
      | some lane => do
          match ← lane.current? with
          | some token => pure (.ok { origin, owner := some token })
          | none => pure (.error .unboundContext)

/-- Resolve the key for the legacy whole-response routes, whose failure channel cannot carry an
owner refusal; an unobservable explicit lane fails loudly instead of silently keying elsewhere. -/
private def keyForExchange? (pool : Pool Connection Error) (request : Request) :
    IO (Option Key) := do
  match Origin.ofUrl? request.url with
  | none => pure none
  | some origin =>
      match ← pool.keyForOrigin origin with
      | .ok key => pure (some key)
      | .error .unboundContext =>
          throw (IO.userError
            "the pool cannot key a request without an observed owner lane (unboundContext)")
      | .error .wrongWorker =>
          throw (IO.userError "the pool cannot key a request for a different worker (wrongWorker)")

/-- The body state a completed response leaves, measured from the number of body bytes delivered.
A no-body framing is complete only when no byte was delivered: bytes under a no-body framing
contradict the framing, so they fail closed. A fixed-length body must have delivered no more than
its declared length, and it still has work to do while the delivered bytes are short; a chunked
body is complete because the carrier returned only after the terminal chunk; a close-delimited
body is reported as such for the policy to refuse. `none` is a body that contradicts its framing,
which fails closed before the policy runs. -/
private def bodyStateCount? : Http.Wire.BodyFraming → Nat →
    Option Http.Policy.Reuse.BodyState
  | .noBody, count =>
      if count == 0 then
        some .noBody
      else
        none
  | .fixed declared, count =>
      if count == declared then
        some (.fixed 0)
      else if count < declared then
        some (.fixed (declared - count))
      else
        none
  | .chunked, _ => some (.chunked true)
  | .untilClose, _ => some .untilClose

/-- The body state a completed buffered response leaves, from its assembled body. -/
private def bodyState? (framing : Http.Wire.BodyFraming) (body : ByteArray) :
    Option Http.Policy.Reuse.BodyState :=
  bodyStateCount? framing body.size

/-- Whether any of the request's `Connection` fields lists the `close` token. Field names are
matched without case, a value is split on commas, and each token is trimmed of surrounding ASCII
whitespace and compared without case, so `close` matches only as a whole token; a repeated field
is combined rather than letting the first one hide the second. -/
private def requestsConnectionClose (request : Request) : Bool :=
  request.headers.any fun header =>
    header.nameEq "Connection" &&
      (header.value.splitOn ",").any fun token =>
        token.trimAscii.toString.toLower == "close"

/-- Whether the completed request/response pair leaves its carrier eligible for another
exchange, decided from the exchange alone. A request whose `Connection` fields list the `close`
token answers `false` before the response is examined: the caller asked for this exchange to end
the connection, so even a complete response that looks reusable must not retain its carrier.
A `101 Switching Protocols` response also answers `false`, before framing is consulted: the
carrier now carries the caller's protocol rather than HTTP exchanges, so the pool keeps no claim
on it. Otherwise a framing refusal, a no-body framing that nevertheless delivered bytes, or an
inconsistent fixed-length body answers `false` before the policy runs; a complete response is
passed to `Http.Policy.Reuse.decide`, which applies the response version, every response
`Connection` token including the peer's `close`, and the derived body state. This is the generic
decision; the adapter's `reusable?` is a separate veto applied after it. -/
def reusableResponse (request : Request) (response : Response) : Bool :=
  if requestsConnectionClose request then
    false
  else if response.status.code == 101 then
    false
  else
    match Http.Wire.framingFor request.method response.status response.headers with
    | .error _ => false
    | .ok framing =>
        match bodyState? framing response.body with
        | none => false
        | some body =>
            match Http.Policy.Reuse.decide response.version response.headers body with
            | .reusable => true
            | .notReusable _ => false

/-- Whether a fully pulled stream leaves its carrier eligible for another exchange. The request
and response-head rules are the same ones `reusableResponse` applies; the body is judged from the
number of bytes delivered rather than from an assembled buffer. A fixed-length body that delivered
fewer bytes than it declared still has work to do, and more bytes than it declared contradict the
framing; a chunked body is complete because `read?` reported `none` only after the terminal chunk;
a close-delimited body is refused. A `101` response and a request whose `Connection` lists `close`
refuse reuse before the framing is consulted. -/
private def reusableStream (request : Request) (head : Http.StreamResponse)
    (bytes : Nat) : Bool :=
  if requestsConnectionClose request then
    false
  else if head.status.code == 101 then
    false
  else
    match Http.Wire.framingFor request.method head.status head.headers with
    | .error _ => false
    | .ok framing =>
        match bodyStateCount? framing bytes with
        | none => false
        | some body =>
            match Http.Policy.Reuse.decide head.version head.headers body with
            | .reusable => true
            | .notReusable _ => false

/-- The pull-side state of one pooled stream: the body bytes delivered so far, counted without
being collected, and whether the stream has reached a terminal state. -/
private structure StreamState where
  bytes : Nat := 0
  finished : Bool := false
  completed : Bool := false

/-- A live pooled response stream. `head` is the final response head, available before any body
byte; `read?` pulls body pieces in arrival order and reports `none` once the exchange completed;
`close` is idempotent. Reading through completion applies the same reuse decision and adapter veto
as a buffered exchange; closing before completion abandons the carrier, which is closed instead of
returning to the idle bucket. Dropping a stream without reading through `none` or calling `close`
is not detected.

These three fields are the whole of a stream's operations: reading with `read?` and finishing with
`close` are all it offers, and it holds no pool, connection, carrier source, or stream-state field.
`Pool.sendStream` produces such a record, and no `Pool` operation takes a `Stream` argument. A
record a caller builds itself therefore carries only that caller's own callbacks; it has no way to
name a pooled connection, so it cannot alter the pool's carrier ownership or reuse. -/
structure Stream (Error : Type) where
  /-- The response head, delivered before the body. -/
  head : Http.StreamResponse
  /-- Pull the next piece: body bytes as they arrived, or the trailer section once the body has
  ended. `none` means the exchange completed and the carrier's reuse disposition is already
  applied. After completion, a close, or a failure, every later call reports `none`. -/
  read? : IO (Except Error (Option Http.StreamPiece))
  /-- Abandon or finish the stream. Before completion this closes the carrier and never returns it
  to the idle bucket; after completion, or a failure, it does nothing. Idempotent. -/
  close : IO Unit

/-- Apply the pool's reuse decision after a stream's reader reached `none`: the generic decision
from the request and response head, then the adapter's post-drain veto. Only a positive generic
decision reaches the veto, and only a positive veto releases the carrier into its key bucket.
The close-failure behaviour is the buffered path's: a veto error closes the carrier and reports
that exact diagnostic through the sink. -/
private def originOfKey? : Option Key → Option Origin
  | some key => some key.origin
  | none => none

private def finishStream (pool : Pool Connection Error) (origin : Option Key)
    (connection : Connection) (request : Request) (head : Http.StreamResponse)
    (bytes : Nat) : IO Unit := do
  if reusableStream request head bytes then
    let probed : Except Error Bool ←
      try do
        pool.carrier.reusable? connection
      catch error =>
        pool.closeOnThrow (originOfKey? origin) connection error
    match probed with
    | .ok true =>
        match origin with
        | some key => pool.releaseIdle key connection
        | none => pool.closeCarrier none connection
    | .ok false =>
        pool.closeCarrier (originOfKey? origin) connection
    | .error probeError => do
        pool.closeCarrier (originOfKey? origin) connection
        match origin with
        | some key => pool.config.onCloseFailure key.origin probeError
        | none => pure ()
  else
    pool.closeCarrier (originOfKey? origin) connection

/-- End a stream whose read failed: abandon the adapter's exchange best effort and close the
carrier, keeping the caller-visible failure as the primary one. A close or abandon that throws here
is set aside, the way the buffered exception paths keep their original error. -/
private def abandonStream (pool : Pool Connection Error) (origin : Option Key)
    (connection : Connection) (source : CarrierStream Error) : IO Unit := do
  try
    source.close
  catch _ => pure ()
  try
    pool.closeCarrier (originOfKey? origin) connection
  catch _ => pure ()

/-- Pull one piece from a pooled stream and maintain its completion state. A typed adapter failure
or a thrown exception abandons the exchange and closes the carrier before the failure reaches the
caller. The count of delivered body bytes is kept for the completion decision instead of the bytes
themselves. -/
private def pullStream (pool : Pool Connection Error) (origin : Option Key)
    (connection : Connection) (request : Request) (source : CarrierStream Error)
    (state : IO.Ref StreamState) : IO (Except Error (Option Http.StreamPiece)) := do
  let current ← state.get
  if current.finished then
    pure (.ok none)
  else do
    let pulled : Except IO.Error (Except Error (Option Http.StreamPiece)) ←
      try do
        pure (.ok (← source.read?))
      catch error => pure (.error error)
    match pulled with
    | .error thrown => do
        state.set { current with finished := true }
        abandonStream pool origin connection source
        throw thrown
    | .ok (.error error) => do
        state.set { current with finished := true }
        abandonStream pool origin connection source
        pure (.error error)
    | .ok (.ok none) => do
        state.set { current with finished := true, completed := true }
        finishStream pool origin connection request source.head current.bytes
        pure (.ok none)
    | .ok (.ok (some (.data bytes))) => do
        state.set { current with bytes := current.bytes + bytes.size }
        pure (.ok (some (.data bytes)))
    | .ok (.ok (some (.trailers fields))) =>
        pure (.ok (some (.trailers fields)))

/-- Close a stream that has not completed. The adapter abandons its exchange first, so its claim on
the carrier is ended before the pool closes it; the carrier never returns to an idle bucket. A
stream that already completed, failed, or was closed is left alone. -/
private def stopStream (pool : Pool Connection Error) (origin : Option Key)
    (connection : Connection) (source : CarrierStream Error)
    (state : IO.Ref StreamState) : IO Unit := do
  let current ← state.get
  if current.finished then
    pure ()
  else do
    state.set { current with finished := true }
    try
      source.close
    catch error =>
      pool.closeOnThrow (originOfKey? origin) connection error
    pool.closeCarrier (originOfKey? origin) connection

/-- The source-compatible stream of a carrier with no `exchangeStream` override: the buffered
exchange's whole body as one data piece and no trailer pieces. This path buffers the entire body
before the head is returned; only an adapter override delivers pieces incrementally. -/
private def bufferedCarrierStream {Error : Type} (response : Response) :
    IO (CarrierStream Error) := do
  let pending ← IO.mkRef (some response.body)
  let pull : IO (Except Error (Option Http.StreamPiece)) := do
    match ← pending.get with
    | some body => do
        pending.set none
        if body.isEmpty then
          pure (.ok none)
        else
          pure (.ok (some (.data body)))
    | none => pure (.ok none)
  pure {
    head := {
      version := response.version
      status := response.status
      headers := response.headers }
    read? := pull
    close := pure () }

/-- Carry one exchange through the pool incrementally: acquire a carrier for the request's
canonical origin, start the adapter's streamed exchange when it has one, and return the response
head with a handle that pulls the body pieces. A carrier without an `exchangeStream` override uses
its buffered `exchange`, exposing the whole body as one data piece; that path buffers and has no
trailer pieces.

Reuse is applied only when the reader reaches `none`: the generic decision from the request and
response head, the adapter's post-drain veto, and then the key bucket or a close, exactly as in
`send`. Closing the handle before completion abandons the exchange and closes the carrier without
releasing it. A start failure, a typed read failure, or a thrown exception closes the carrier once
and leaves the caller with the original failure.

The returned value is the operation-only `Stream` record: its `head`, its `read?`, and its
`close`, and nothing about the pool, the connection, the carrier source, or the stream state. The
pool hands the record out and never takes one back, so a caller cannot use a `Stream`, whether
returned here or built itself, to change the ownership or reuse disposition of a carrier. -/
def sendStream (pool : Pool Connection Error) (request : Request) :
    IO (Except Error (Stream Error)) := do
  let origin ← pool.keyForExchange? request
  match ← pool.acquire request origin with
  | .error error => pure (.error error)
  | .ok connection =>
      let opened : Except Error (CarrierStream Error) ←
        try do
          match pool.carrier.exchangeStream with
          | some exchangeStream => exchangeStream connection request
          | none => do
              match ← pool.carrier.exchange connection request with
              | .error error => pure (.error error)
              | .ok response =>
                  pure (.ok (← bufferedCarrierStream (Error := Error) response))
        catch error =>
          pool.closeOnThrow (originOfKey? origin) connection error
      match opened with
      | .error error => do
          pool.closeCarrier (originOfKey? origin) connection
          pure (.error error)
      | .ok source => do
          let state ← IO.mkRef ({} : StreamState)
          pure (.ok {
            head := source.head
            read? := pullStream pool origin connection request source state
            close := stopStream pool origin connection source state })

/-- Decide reuse for a completed buffered response and return it: the generic decision, the
adapter's post-drain veto, and then either the carrier's key bucket or a close. The carrier is
locally owned on entry and every path transfers it before returning. A veto preserves the
completed response unless a hook raises an exception.

The generic reuse decision runs before the adapter's `reusable?` is read, and only a positive
generic decision reaches that check. An `.ok false` answer closes the carrier, an `.error` answer
closes it and reports that exact diagnostic through the close-failure sink, and an `.ok true`
answer releases the carrier only when the request has a canonical origin. A request with no
canonical origin releases nothing, and an `.error` answer for it has no origin to name in the
sink, so that diagnostic is discarded; the supported adapters refuse such a request before a
carrier is opened. -/
private def settleBuffered (pool : Pool Connection Error) (origin : Option Key)
    (connection : Connection) (request : Request) (response : Response) : IO Response := do
  if reusableResponse request response then
    let probed : Except Error Bool ←
      try do
        pool.carrier.reusable? connection
      catch error =>
        pool.closeOnThrow (originOfKey? origin) connection error
    match probed with
    | .ok true =>
        match origin with
        | some key => pool.releaseIdle key connection
        | none => pool.closeCarrier none connection
        pure response
    | .ok false =>
        pool.closeCarrier (originOfKey? origin) connection
        pure response
    | .error probeError => do
        pool.closeCarrier (originOfKey? origin) connection
        match origin with
        | some key => pool.config.onCloseFailure key.origin probeError
        | none => pure ()
        pure response
  else do
    pool.closeCarrier (originOfKey? origin) connection
    pure response

/-- Carry one exchange through the pool: acquire a carrier for the request's canonical origin,
drain one response, decide reuse from the request and response, apply the adapter's post-drain
veto, and either return the carrier to its key bucket or close it. A transport failure
closes the carrier it was using and is returned unchanged. An operation that throws while the
carrier is still locally owned — the exchange, the adapter's `reusable?`, or the release-time
clock — closes the carrier once and then rethrows that exact error, even when the close or its
hook raises, so cleanup cannot replace what the caller observed.

This is the legacy whole-response route and it is unbounded: the adapter assembles and returns the
whole body however many bytes it holds. A caller that needs a bound uses `sendBounded`. -/
def send (pool : Pool Connection Error) (request : Request) :
    IO (Except Error Response) := do
  let origin ← pool.keyForExchange? request
  match ← pool.acquire request origin with
  | .error error => pure (.error error)
  | .ok connection =>
      -- The carrier is locally owned from here until it is closed or returned to the pool. A
      -- caller operation that throws before that transfer closes it once and rethrows the
      -- original error; paths that reach `closeCarrier` or return it to a bucket do not.
      let exchanged : Except Error Response ←
        try do
          pool.carrier.exchange connection request
        catch error =>
          pool.closeOnThrow (originOfKey? origin) connection error
      match exchanged with
      | .error error => do
          pool.closeCarrier (originOfKey? origin) connection
          pure (.error error)
      | .ok response => do
          let settled ← pool.settleBuffered origin connection request response
          pure (.ok settled)

/-- Carry one exchange through the pool under a finite response-body bound. This is the bounded
whole-response route: `limit` is the most assembled body octets the returned response may hold,
and it defaults to `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets). The carrier's
`exchangeBounded?` counts body pieces as they arrive, including content-encoded bytes without
decoding, and refuses an over-limit body with the adapter's typed
`Http.Wire.WireError.bodyTooLarge limit` before retaining or joining it.

A carrier without `exchangeBounded?` returns `BoundedFailure.cannotEnforceBodyBound` before a
carrier is acquired; the legacy unbounded `exchange`, `send`, and `Carrier` path is never used as
a fallback. A carrier failure closes the carrier and is returned unchanged, and reuse is decided
exactly as in `send`. -/
def sendBounded (pool : Pool Connection Error) (request : Request)
    (limit : Nat := Http.Wire.defaultMaxBodyBytes) :
    IO (Except (BoundedFailure Error) Response) := do
  match pool.carrier.exchangeBounded? with
  | none => pure (.error .cannotEnforceBodyBound)
  | some exchangeBounded => do
      let origin ← pool.keyForExchange? request
      match ← pool.acquire request origin with
      | .error error => pure (.error (.error error))
      | .ok connection =>
          let exchanged : Except (BoundedFailure Error) Response ←
            try do
              exchangeBounded limit connection request
            catch error =>
              pool.closeOnThrow (originOfKey? origin) connection error
          match exchanged with
          | .error (.error error) => do
              pool.closeCarrier (originOfKey? origin) connection
              pure (.error (.error error))
          | .error .cannotEnforceBodyBound => do
              pool.closeCarrier (originOfKey? origin) connection
              pure (.error .cannotEnforceBodyBound)
          | .ok response => do
              let settled ← pool.settleBuffered origin connection request response
              pure (.ok settled)

/-! ## Multiplexed streams -/

/-- The effective stream capacity for one key: the smaller of the pool's configured bound and
the peer's current `MAX_CONCURRENT_STREAMS`, where `none` on either side means no limit from that
source. -/
private def effectiveCapacity (pool : Pool Connection Error) (peer : Option Nat) : Option Nat :=
  match pool.config.maxConcurrentStreamsPerOrigin, peer with
  | some configured, some limit => some (min configured limit)
  | some configured, none => some configured
  | none, some limit => some limit
  | none, none => none

/-- Whether another stream may be admitted at `active` with `capacity`. -/
private def hasCapacity (capacity : Option Nat) (active : Nat) : Bool :=
  match capacity with
  | some limit => decide (active < limit)
  | none => true

/-- The admission mutex for `origin`, created on first use. Every adapter start for that origin is
serialized by this mutex, so submissions reach the adapter in the order admission dequeues them,
while the pool-wide state lock is never held across an adapter call. Creation happens under the
state lock, so two callers racing for the first admission use one mutex. -/
private def admissionFor (pool : Pool Connection Error) (origin : Key) :
    IO (Std.Mutex Unit) := do
  pool.state.atomically do
    let state ← get
    match State.findAdmission? state origin with
    | some mutex => pure mutex
    | none =>
        let mutex ← Std.Mutex.new ()
        set (State.installAdmission state origin mutex)
        pure mutex

/-- Run `action` while holding `origin`'s admission mutex. The mutex is per key, so a slow
adapter start for one key blocks no other key's admissions, and it is never held together with
the pool-wide state lock: every state transition inside `action` takes that lock itself. -/
private def withAdmission (pool : Pool Connection Error) (origin : Key)
    (action : IO α) : IO α := do
  let admission ← pool.admissionFor origin
  admission.mutex.lock
  try
    action
  finally
    admission.mutex.unlock

/-- What decrementing one admission reservation did to its entry: the entry was removed with
the returned connection to close, the closing entry drained and must now be retired, or the
entry remains recorded. -/
private inductive UnclaimOutcome (Connection : Type) where
  | removed (connection : Connection)
  | drained (connection : Connection)
  | keep

/-- Give back one admission reservation taken on `key`'s connection `generation`, without
admitting a request. A reservation whose generation was replaced is left alone, so stale work
cannot change the replacement's accounting. With `muxIdleTtlMs` zero an empty entry leaves the
pool for the caller to close; a positive lifetime retains it idle. A closing entry whose active
count reaches zero is reported drained so the caller drives its retirement and queued
re-admission. -/
private def unclaim (pool : Pool Connection Error) (origin : Key) (generation : Nat) :
    IO (UnclaimOutcome Connection) := do
  let now ← if pool.config.muxIdleTtlMs > 0 then pool.config.now else pure 0
  pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure .keep
    | some entry =>
        let active := entry.active - 1
        match entry.state with
        | .closed =>
            set (State.updateMuxGeneration state origin generation fun current =>
              { current with active := active })
            pure .keep
        | .closing =>
            set (State.updateMuxGeneration state origin generation fun current =>
              { current with active := active })
            if active == 0 && !entry.closingForLoss then
              pure (.drained entry.connection)
            else pure .keep
        | .active | .idle | .opening =>
            if active == 0 && entry.queue.isEmpty then
              if pool.config.muxIdleTtlMs == 0 then
                let (next, removed) := State.removeMuxGeneration state origin generation
                set next
                match removed with
                | some entry => pure (.removed entry.connection)
                | none => pure .keep
              else
                set (State.updateMuxGeneration state origin generation fun current =>
                  { current with active := 0, state := .idle, idleSince := now })
                pure .keep
            else
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with active := active, state := .active, idleSince := 0 })
              pure .keep

/-- Forward the caller's terminal signal to the raw stream a pending request opened. The handle's
signal methods report no typed outcome, so a failure is surfaced with the origin and connection
generation rather than discarded: the admission step needs the raw stream reset before it can
return the reservation and admit the next queued request. -/
private def forwardPendingSignal (origin : Origin)
    (generation : Nat) (handle : StreamHandle Error)
    (failure : StreamFailure Error) : IO Unit := do
  try
    match failure with
    | .cancelled => handle.cancel
    | .deadline => handle.deadline
    | _ => handle.cancel
  catch error =>
    let signal :=
      match failure with
      | .cancelled => "cancel"
      | .deadline => "deadline"
      | .unsupported => "unsupported"
      | .invalidRetryBudget => "invalidRetryBudget"
      | .transport _ => "transport failure"
      | .adapterFailure detail => s!"adapterFailure {detail}"
    throw (IO.userError
      s!"the pool could not forward {signal} to the raw stream for {reprStr origin} generation {generation}: {error}")

/-- Forward the caller's terminal signal to the raw policy stream a pending request opened. The
handle's signal methods report an `Except` failure, while the caller's signal is already recorded
as terminal; a thrown exception is surfaced with the origin and generation rather than
discarded. -/
private def forwardPendingPolicySignal (origin : Origin)
    (generation : Nat) (raw : RawStream Error)
    (failure : StreamPolicyFailure Error) : IO Unit := do
  try
    match failure with
    | .stream .deadline => let _ ← raw.deadline; pure ()
    | _ => let _ ← raw.cancel; pure ()
  catch error =>
    throw (IO.userError
      s!"the pool could not forward the pending policy stream signal for {reprStr origin} generation {generation}: {error}")

/-- Retire one queued pending cell with `failure`, preserving a caller signal that already retired
it. -/
private def retirePending (pending : PendingOpen Error) (failure : StreamFailure Error) : IO Unit := do
  match pending with
  | .awaitOnly _ cell =>
      cell.status.atomically do
        let status ← get
        match status with
        | .waiting => set (.retired failure : PendingStatus Error)
        | _ => pure ()
      cell.ready.notifyAll
  | .policy _ _ cell =>
      PolicyPendingCell.retire cell (.stream failure)

/-- Retire every pending request in `queue` with `failure`. -/
private def failPendingList (queue : List (PendingOpen Error))
    (failure : StreamFailure Error) : IO Unit := do
  for pending in queue do
    retirePending pending failure

/-- What a fresh-opening lookup found. -/
private inductive OpenStep (Connection Error : Type) where
  | existing (connection : Connection) (generation : Nat)
  | join (cell : OpeningCell Connection Error)
  | open (cell : OpeningCell Connection Error)

/-- Wait for one coalesced opening cell's result. -/
private def joinOpening (cell : OpeningCell Connection Error) :
    IO (Except (StreamFailure Error) (Connection × Nat)) := do
  match ← OpeningCell.await cell with
  | .opened connection generation => pure (.ok (connection, generation))
  | .failed failure => pure (.error failure)
  | .threw error => throw error

/-- Open the one connection for `key` while holding its coalesced opening cell, install a fresh
entry with `seed` at the head of its queue, and publish the result to every waiter. A carrier
failure publishes the same typed failure to every waiter; a thrown acquire publishes the exception
and rethrows it. -/
private def driveOpening (pool : Pool Connection Error) (key : Key) (request : Request)
    (cell : OpeningCell Connection Error) (seed : List (PendingOpen Error)) :
    IO (Except (StreamFailure Error) (Connection × Nat)) := do
  let acquired : Except IO.Error (Except Error Connection) ←
    try do pure (.ok (← pool.carrier.acquire request))
    catch error => pure (.error error)
  match acquired with
  | .ok (.ok connection) => do
      let installed : Connection × Nat × Bool ← pool.state.atomically do
        let state ← get
        let state := State.removeOpening state key
        match State.findMux? state key with
        | some entry =>
            let state :=
              if seed.isEmpty then state
              else State.updateMuxGeneration state key entry.generation fun current =>
                { current with queue := seed ++ current.queue }
            set state
            pure (entry.connection, entry.generation, false)
        | none =>
            let (generation, state) := State.installFreshMux state key connection seed
            set state
            pure (connection, generation, true)
      let (winner, generation, didInstall) := installed
      OpeningCell.publish cell (.opened winner generation)
      unless didInstall do
        pool.closeCarrier (some key.origin) connection
      pure (.ok (winner, generation))
  | .ok (.error error) => do
      pool.state.atomically do
        set (State.removeOpening (← get) key)
      OpeningCell.publish cell (.failed (.transport error))
      pure (.error (.transport error))
  | .error thrown => do
      pool.state.atomically do
        set (State.removeOpening (← get) key)
      OpeningCell.publish cell (.threw thrown)
      throw thrown

/-- Find the one live multiplexed entry for `key`, join an in-flight opening, or install one
opening cell and perform the single carrier acquire outside the lock. A closed tombstone is
dropped so a later request opens lazily, and any residual queue found on that tombstone is
retired outside the lock with a typed failure rather than discarded; `seed` pending requests are
placed at the head of the fresh entry's queue before it becomes visible. -/
private partial def openFreshEntry (pool : Pool Connection Error) (key : Key)
    (request : Request) (seed : List (PendingOpen Error) := []) :
    IO (Except (StreamFailure Error) (Connection × Nat)) := do
  let (step, residual) : OpenStep Connection Error × List (PendingOpen Error) ←
      pool.state.atomically do
    let state0 ← get
    let (state, residual) : State Connection Error × List (PendingOpen Error) :=
      match State.findMux? state0 key with
      | some entry =>
          if entry.state == .closed then
            let (next, removed) := State.removeMuxKey state0 key
            let queued :=
              match removed with
              | some closedEntry => closedEntry.queue
              | none => []
            (next, queued)
          else (state0, [])
      | none => (state0, [])
    let step : OpenStep Connection Error ←
      match State.findMux? state key with
      | some entry =>
          let state :=
            if seed.isEmpty then state
            else State.updateMuxGeneration state key entry.generation fun current =>
              { current with queue := seed ++ current.queue }
          set state
          pure (.existing entry.connection entry.generation)
      | none =>
          match State.findOpening? state key with
          | some cell =>
              set state
              pure (.join cell)
          | none => do
              let cell ← OpeningCell.new
              set (State.installOpening state key cell)
              pure (.open cell)
    pure (step, residual)
  unless residual.isEmpty do
    for pending in residual do
      retirePending pending
        (.adapterFailure "connection closed while request was queued")
  match step with
  | .existing connection generation => pure (.ok (connection, generation))
  | .join cell => joinOpening cell
  | .open cell => driveOpening pool key request cell seed

/-- What one stream-slot release did to its entry. `checkEnd` keeps the entry present until the
adapter's `connectionEnd?` answers (the Boolean says whether the entry is empty). -/
private inductive ReleaseStep (Connection : Type) where
  | gone
  | idle
  | removed (connection : Connection)
  | closingDrained (connection : Connection)
  | checkEnd (connection : Connection) (queueEmpty : Bool)
  | admit

/-- How a release pending an end check is finalized once the end check answered `none`. -/
private inductive ReleaseFinalize (Connection : Type) where
  | done
  | close (connection : Connection)
  | admit

mutual
private partial def admitQueued (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Key) (generation : Nat) :
    IO Unit := do
  let connection? ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | some entry =>
        if entry.state == .active then pure (some entry.connection) else pure none
    | none => pure none
  match connection? with
  | none => pure ()
  | some connection =>
    let peer ← multiplex.maxConcurrentStreams? connection
    let now ← if pool.config.muxIdleTtlMs > 0 then pool.config.now else pure 0
    let step : AdmissionStep Connection Error ← pool.state.atomically do
      let state ← get
      match State.findMuxGeneration? state origin generation with
      | none => pure .done
      | some entry =>
        if entry.state != .active then
          pure .done
        else if !hasCapacity (pool.effectiveCapacity peer) entry.active then
          pure .done
        else
          match entry.queue with
          | [] =>
              if entry.active == 0 then
                if pool.config.muxIdleTtlMs == 0 then
                  let (next, removed) := State.removeMuxGeneration state origin generation
                  set next
                  match removed with
                  | some entry => pure (.close entry.connection)
                  | none => pure .done
                else
                  set (State.updateMuxGeneration state origin generation fun current =>
                    { current with state := .idle, idleSince := now })
                  pure .done
              else
                pure .done
          | pending :: rest =>
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with active := current.active + 1, queue := rest })
              pure (.claimed entry.connection pending)
    match step with
    | .done => pure ()
    | .close connection => pool.closeCarrier (some origin.origin) connection
    | .claimed connection pending =>
        match pending with
        | .awaitOnly request cell =>
            let claimed ← cell.status.atomically do
              let status ← get
              match status with
              | .waiting => set (.opening : PendingStatus Error); pure true
              | _ => pure false
            if !claimed then
              -- The request was retired while it waited. Its reservation is returned and the next
              -- queued request is considered.
              match ← pool.unclaim origin generation with
              | .removed connection => pool.closeCarrier (some origin.origin) connection
              | .drained connection => pool.driveClosing origin generation connection true
              | .keep => pool.admitQueued multiplex origin generation
            else
              let opened : Except (StreamFailure Error) (StreamHandle Error) ←
                try
                  match ← multiplex.openStream connection request with
                  | .error error => pure (.error (.transport error))
                  | .ok handle => pure (.ok handle)
                catch error => pure (.error (.adapterFailure (toString error)))
              match opened with
              | .error failure => do
                  -- A caller signal set while the adapter was submitting stays terminal; only a
                  -- request still opening is retired with the adapter's own failure.
                  cell.status.atomically do
                    let status ← get
                    match status with
                    | .opening => set (.retired failure : PendingStatus Error)
                    | _ => pure ()
                  cell.ready.notifyAll
                  match ← pool.unclaim origin generation with
                  | .removed connection => pool.closeCarrier (some origin.origin) connection
                  | .drained connection => pool.driveClosing origin generation connection true
                  | .keep => pool.admitQueued multiplex origin generation
              | .ok handle =>
                  -- The handle the queue installs is the pool's wrapper, so the caller's terminal
                  -- observation of the admitted stream returns the reservation exactly as a
                  -- directly admitted stream does.
                  let wrapped ← pool.wrapStream multiplex origin generation handle
                  let install : InstallDecision Error ← cell.status.atomically do
                    let status ← get
                    match status with
                    | .opening => set (.opened wrapped : PendingStatus Error); pure .installed
                    | .retired failure => pure (.signalled failure)
                    | .waiting | .opened _ => pure (unreachable!)
                  cell.ready.notifyAll
                  match install with
                  | .installed =>
                      -- Capacity may still remain for another queued request.
                      pool.admitQueued multiplex origin generation
                  | .signalled failure =>
                      -- The caller signalled while the adapter was opening the stream: forward
                      -- that exact signal to the raw stream, keep the caller's terminal outcome,
                      -- and return the reservation. The wrapper's release is not used here
                      -- because it was never installed.
                      forwardPendingSignal origin.origin generation handle failure
                      match ← pool.unclaim origin generation with
                      | .removed connection => pool.closeCarrier (some origin.origin) connection
                      | .drained connection => pool.driveClosing origin generation connection true
                      | .keep => pool.admitQueued multiplex origin generation
        | .policy request kind cell =>
            let claimed ← PolicyPendingCell.claim cell
            if !claimed then
              -- The request was retired while it waited. Its reservation is returned and the next
              -- queued request is considered.
              match ← pool.unclaim origin generation with
              | .removed connection => pool.closeCarrier (some origin.origin) connection
              | .drained connection => pool.driveClosing origin generation connection true
              | .keep => pool.admitQueued multiplex origin generation
            else
              let opened : Except (StreamPolicyFailure Error) (RawStream Error) ←
                match multiplex.openPolicyStream? with
                | none => pure (.error (.refusal (.unsupportedKind kind)))
                | some openPolicy =>
                    try
                      match ← openPolicy connection request kind with
                      | .error failure => pure (.error failure)
                      | .ok raw => pure (.ok raw)
                    catch error =>
                      pure (.error (.stream (.adapterFailure (toString error))))
              match opened with
              | .error failure => do
                  PolicyPendingCell.failIfOpening cell failure
                  match ← pool.unclaim origin generation with
                  | .removed connection => pool.closeCarrier (some origin.origin) connection
                  | .drained connection => pool.driveClosing origin generation connection true
                  | .keep => pool.admitQueued multiplex origin generation
              | .ok raw =>
                  let wrapped ← pool.wrapPolicyRaw multiplex origin generation raw
                  match ← PolicyPendingCell.install cell wrapped with
                  | .installed =>
                      pool.admitQueued multiplex origin generation
                  | .signalled failure =>
                      forwardPendingPolicySignal origin.origin generation raw failure
                      match ← pool.unclaim origin generation with
                      | .removed connection => pool.closeCarrier (some origin.origin) connection
                      | .drained connection => pool.driveClosing origin generation connection true
                      | .keep => pool.admitQueued multiplex origin generation

/-- Release one admitted stream's slot taken on `key`'s connection `generation` and admit the
next queued request when capacity allows. The slot is returned under the state lock first, so a
concurrent fresh submission sees the queue rather than the freed slot; admission then runs under
the key's admission mutex, so a freed slot cannot start a newer request ahead of one already
queued and no adapter start interleaves with another. When the last stream ends and no request
waits, the connection either becomes idle (positive `muxIdleTtlMs`) or leaves the pool and is
closed outside the state lock and the admission mutex. After the release the adapter's
`connectionEnd?` is consulted; a graceful or GOAWAY retirement marks the entry closing and
closes it once no active stream remains, while a transport loss fails queued requests typed and
closes without opening anything. -/
private partial def releaseAndAdmit (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Key) (generation : Nat) :
    IO Unit := do
  let now ← if pool.config.muxIdleTtlMs > 0 then pool.config.now else pure 0
  let step : ReleaseStep Connection ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure .gone
    | some entry =>
        let active := entry.active - 1
        match entry.state with
        | .closed =>
            set (State.updateMuxGeneration state origin generation fun current =>
              { current with active := active })
            pure .gone
        | .closing =>
            set (State.updateMuxGeneration state origin generation fun current =>
              { current with active := active })
            if active == 0 && !entry.closingForLoss then
              pure (.closingDrained entry.connection)
            else pure .gone
        | .active | .idle | .opening =>
            if pool.carrier.connectionEnd?.isNone then
              if active == 0 && entry.queue.isEmpty then
                if pool.config.muxIdleTtlMs == 0 then
                  let (next, removed) := State.removeMuxGeneration state origin generation
                  set next
                  match removed with
                  | some entry => pure (.removed entry.connection)
                  | none => pure .gone
                else
                  set (State.updateMuxGeneration state origin generation fun current =>
                    { current with active := 0, state := .idle, idleSince := now })
                  pure .idle
              else
                set (State.updateMuxGeneration state origin generation fun current =>
                  { current with active := active, state := .active, idleSince := 0 })
                pure .admit
            else
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with active := active, state := .active, idleSince := 0 })
              pure (.checkEnd entry.connection (active == 0 && entry.queue.isEmpty))
  match step with
  | .gone | .idle => pure ()
  | .removed connection => pool.closeCarrier (some origin.origin) connection
  | .closingDrained connection => pool.driveClosing origin generation connection false
  | .admit =>
      pool.withAdmission origin do
        pool.admitQueued multiplex origin generation
  | .checkEnd connection queueEmpty => do
      match pool.carrier.connectionEnd? with
      | none =>
          let finalize : ReleaseFinalize Connection ←
            if queueEmpty then
              pool.state.atomically do
                let state ← get
                match State.findMuxGeneration? state origin generation with
                | none => pure .done
                | some entry =>
                    if entry.state == .active && entry.active == 0 && entry.queue.isEmpty then
                      if pool.config.muxIdleTtlMs == 0 then
                        let (next, removed) := State.removeMuxGeneration state origin generation
                        set next
                        match removed with
                        | some entry => pure (.close entry.connection)
                        | none => pure .done
                      else
                        set (State.updateMuxGeneration state origin generation fun current =>
                          { current with state := .idle, idleSince := now })
                        pure .done
                    else
                      pure .admit
            else pure .admit
          match finalize with
          | .done => pure ()
          | .close connection => pool.closeCarrier (some origin.origin) connection
          | .admit =>
              pool.withAdmission origin do
                pool.admitQueued multiplex origin generation
      | some check =>
          match ← check connection with
          | some ending =>
              let _ ← pool.handleConnectionEnd origin generation connection ending
              pure ()
          | none =>
              let finalize : ReleaseFinalize Connection ←
                if queueEmpty then
                  pool.state.atomically do
                    let state ← get
                    match State.findMuxGeneration? state origin generation with
                    | none => pure .done
                    | some entry =>
                        if entry.state == .active && entry.active == 0 && entry.queue.isEmpty then
                          if pool.config.muxIdleTtlMs == 0 then
                            let (next, removed) := State.removeMuxGeneration state origin generation
                            set next
                            match removed with
                            | some entry => pure (.close entry.connection)
                            | none => pure .done
                          else
                            set (State.updateMuxGeneration state origin generation fun current =>
                              { current with state := .idle, idleSince := now })
                            pure .done
                        else
                          pure .admit
                else pure .admit
              match finalize with
              | .done => pure ()
              | .close connection => pool.closeCarrier (some origin.origin) connection
              | .admit =>
                  pool.withAdmission origin do
                    pool.admitQueued multiplex origin generation

/-- Wrap an admitted transport handle so its first terminal observation returns the pool's
reservation on `generation`. `await`, `cancel`, and `deadline` each release once; a second
observation through the same wrapper changes no accounting. A release for a connection that was
replaced does nothing, so the wrapper cannot alter a later entry's active count. -/
private partial def wrapStream (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Key) (generation : Nat)
    (handle : StreamHandle Error) : IO (StreamHandle Error) := do
  let released ← IO.mkRef false
  let release : IO Unit := pool.releaseAndAdmit multiplex origin generation
  let cell : ReleaseCell IO :=
    { claim := released.modifyGet fun done => (!done, true) }
  let wrapped := wrapReleaseOnce handle cell release
  let finalize : IO Unit := do
    if ← cell.claim then release
  return { wrapped with
           await :=
             try
               wrapped.await
             finally
               finalize
           cancel :=
             try
               wrapped.cancel
             finally
               finalize
           deadline :=
             try
               wrapped.deadline
             finally
               finalize }

/-- Wrap one admitted adapter raw policy stream with release-once slot accounting: the first
terminal observation (`await`, `cancel`, `deadline`, `complete?`, or a terminal `next?` result)
returns the pool slot and admits the next queued request. -/
private partial def wrapPolicyRaw (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (key : Key) (generation : Nat)
    (raw : RawStream Error) : IO (RawStream Error) := do
  let released ← IO.mkRef false
  let release : IO Unit := do
    if ← released.modifyGet fun done => (!done, true) then
      pool.releaseAndAdmit multiplex key generation
  let terminal {α : Type} (operation : IO (Except (StreamPolicyFailure Error) α)) :
      IO (Except (StreamPolicyFailure Error) α) := do
    try
      operation
    finally
      release
  let nextOperation := raw.next?.map fun operation => do
    let outcome ←
      try
        operation
      catch error => do
        release
        throw error
    match outcome with
    | .ok (some _) => pure outcome
    | _ => do
        release
        pure outcome
  pure { streamId? := raw.streamId?
         await := terminal raw.await
         next? := nextOperation
         complete? := raw.complete?.map fun operation => terminal operation
         cancel := terminal raw.cancel
         deadline := terminal raw.deadline
         unprocessed? := raw.unprocessed? }

/-- Retire a closing multiplexed entry gracefully: claim the one driver for this closing entry
(only while it still matches `key`/`generation` and is `.closing`), close the old connection
gracefully outside the state lock while capturing any close exception, then atomically mark the
entry closed with no active streams and take its queue, and re-admit every taken request
oldest-first on one lazily opened replacement connection for the same key. The old connection is
closed before the fresh acquire starts, so no two connections coexist for one key. A close
exception is re-raised only after the transition and queue drain/re-open have completed. When
`admitHeld` is true the caller already holds the key's admission mutex. -/
private partial def driveClosing (pool : Pool Connection Error) (key : Key)
    (generation : Nat) (_connection : Connection) (admitHeld : Bool) : IO Unit := do
  let claimed? ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state key generation with
    | some entry =>
        if entry.state == .closing && !entry.closingDriven && !entry.closingForLoss then
          set (State.updateMuxGeneration state key generation fun current =>
            { current with closingDriven := true })
          pure (some entry.connection)
        else pure none
    | none => pure none
  match claimed? with
  | none => pure ()
  | some conn => do
      let closeOutcome : Except IO.Error Unit ←
        try
          pool.closeGracefully (some key.origin) conn
          pure (.ok ())
        catch error => pure (.error error)
      let queued ← pool.state.atomically do
        let state ← get
        match State.findMuxGeneration? state key generation with
        | some entry =>
            if entry.state == .closing then
              set (State.updateMuxGeneration state key generation fun current =>
                { current with
                  state := .closed
                  active := 0
                  queue := []
                  idleSince := 0
                  closingDriven := false
                  closingForLoss := false })
              pure entry.queue
            else pure []
        | none => pure []
      let reopenOutcome : Except IO.Error Unit ←
        try
          if !queued.isEmpty then
            match pool.carrier.multiplex? with
            | some multiplex => pool.reopenAfterClose multiplex key queued admitHeld
            | none => failPendingList queued .unsupported
          pure (.ok ())
        catch error => pure (.error error)
      match closeOutcome with
      | .error error => throw error
      | .ok () =>
          match reopenOutcome with
          | .error error => throw error
          | .ok () => pure ()

/-- Re-open the one multiplexed connection for `key` and admit `queued` pending requests on it,
oldest first. A failed acquire retires the queued handles with the same typed failure. -/
private partial def reopenAfterClose (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (key : Key)
    (queued : List (PendingOpen Error)) (admitHeld : Bool) : IO Unit := do
  match queued with
  | [] => pure ()
  | first :: _ =>
      let opened ←
        try
          pool.openFreshEntry key first.request queued
        catch error => do
          failPendingList queued (.adapterFailure (toString error))
          throw error
      match opened with
      | .error failure => failPendingList queued failure
      | .ok (_, generation) =>
          if admitHeld then
            pool.admitQueued multiplex key generation
          else
            pool.withAdmission key do
              pool.admitQueued multiplex key generation

/-- Apply a typed connection end reported by `Carrier.connectionEnd?`. A graceful or GOAWAY end
marks the entry closing and refuses new admissions; the connection closes only once no active
stream remains, and queued pending requests are then re-admitted on a fresh connection. A
transport loss marks the entry closing, closes the connection, then atomically marks the entry
closed and fails every request queued before or during the close with the adapter's typed error;
it opens nothing until a later request lazily opens. Returns the typed failure for the caller
whose admission observed the end, if any. -/
private partial def handleConnectionEnd (pool : Pool Connection Error) (key : Key)
    (generation : Nat) (connection : Connection) (ending : ConnectionEnd Error) :
    IO (Option (StreamFailure Error)) := do
  match ending with
  | .transportLost error => do
      let shouldDrive ← pool.state.atomically do
        let state ← get
        match State.findMuxGeneration? state key generation with
        | none => pure false
        | some entry =>
            if entry.state == .closed
                || (entry.state == .closing && (entry.closingForLoss || entry.closingDriven)) then
              pure false
            else
              set (State.updateMuxGeneration state key generation fun current =>
                { current with state := .closing, closingForLoss := true })
              pure true
      match shouldDrive with
      | false => pure (some (.transport error))
      | true => do
          let closeOutcome : Except IO.Error Unit ←
            try
              pool.closeCarrier (some key.origin) connection
              pure (.ok ())
            catch thrown => pure (.error thrown)
          let queued ← pool.state.atomically do
            let state ← get
            match State.findMuxGeneration? state key generation with
            | some entry =>
                if entry.state == .closing then
                  set (State.updateMuxGeneration state key generation fun current =>
                    { current with
                      state := .closed
                      active := 0
                      queue := []
                      idleSince := 0
                      closingDriven := false
                      closingForLoss := false })
                  pure entry.queue
                else pure []
            | none => pure []
          failPendingList queued (.transport error)
          match closeOutcome with
          | .error thrown => throw thrown
          | .ok () => pure (some (.transport error))
  | .graceful | .goAway _ => do
      let drive? ← pool.state.atomically do
        let state ← get
        match State.findMuxGeneration? state key generation with
        | none => pure none
        | some entry =>
            if entry.state == .closed
                || (entry.state == .closing && entry.closingForLoss) then
              pure none
            else
              set (State.updateMuxGeneration state key generation fun current =>
                { current with state := .closing, closingForLoss := false })
              if entry.active == 0 then pure (some entry.connection) else pure none
      match drive? with
      | some conn => pool.driveClosing key generation conn false
      | none => pure ()
      pure none
end

/-- Remove every expired idle carrier of every key in one lock-guarded transition, then close them
outside the lock. The injected clock is read once before the lock is taken, and an entry expires
when `now - since >= idleTtlMs`; a bucket left empty is removed, and every live entry stays in its
bucket and in its order. The removed `(key, connection)` pairs form one batch: every close, and
every close-failure hook a close failure reaches, is attempted even when an earlier attempt threw,
the first exception is kept, and it is re-raised only after the last pair has been attempted. No
carrier was left in shared state for an attempted pair, and no pair outside the batch is touched,
so the sweep neither resurrects a carrier it attempted nor removes a live entry. A long-lived
caller that may stop acquiring a key should invoke this explicitly; the pool runs no timer or
background task. A positive `muxIdleTtlMs` also selects every idle multiplexed entry whose
lifetime has ended, retires it gracefully, and re-opens its queued requests on one replacement
connection; every selected entry is attempted and the first exception is re-raised after all
entries are handled. -/
def sweep (pool : Pool Connection Error) : IO Unit := do
  let now ← pool.config.now
  let idleTtlMs := pool.config.idleTtlMs
  let muxIdleTtlMs := pool.config.muxIdleTtlMs
  let (removed, muxClosing) ← pool.state.atomically do
    let state ← get
    let (removed, state) := State.sweep state now idleTtlMs
    let (muxSelected, state) :=
      if muxIdleTtlMs > 0 then State.sweepMuxIdle state now muxIdleTtlMs
      else ([], state)
    set state
    return (removed, muxSelected)
  let mut firstError : Option IO.Error := none
  try
    pool.closeCarrierPairs
      (removed.map fun pair => (some pair.1.origin, pair.2))
  catch error =>
    firstError := some error
  if muxIdleTtlMs > 0 then
    for triple in muxClosing do
      let (key, generation, connection) := triple
      try
        pool.driveClosing key generation connection false
      catch error =>
        if firstError.isNone then
          firstError := some error
  match firstError with
  | some error => throw error
  | none => pure ()

/-- Start a direct submission for `key` while holding the key's admission mutex. The decision
revalidates the connection generation, refuses to take a slot ahead of queued work or on a closing
entry, and calls the adapter outside the state lock. An entry that was replaced before the
decision is reported as `retry`, never used with the stale connection; once the decision reserves
a slot, that reservation keeps the entry present for the rest of the adapter call, so the
connection cannot be replaced underneath it. A request that must wait joins the queue under `cell`
and its handle reports no identifier until admission. -/
private partial def startDirect (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Key) (request : Request)
    (cell : PendingCell Error) (connection : Connection) (generation : Nat) :
    IO (StartOutcome Error) := do
  let peer ← multiplex.maxConcurrentStreams? connection
  let decision : OpenDecision Error ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure .missing
    | some entry =>
        match entry.state with
        | .closing =>
            set (State.updateMuxGeneration state origin generation fun current =>
              { current with
                queue := current.queue ++ [PendingOpen.awaitOnly request cell] })
            pure (.queued cell)
        | .closed => pure .missing
        | .active | .idle | .opening =>
            if !entry.queue.isEmpty
                || !hasCapacity (pool.effectiveCapacity peer) entry.active then
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with
                  queue := current.queue ++ [PendingOpen.awaitOnly request cell] })
              pure (.queued cell)
            else
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with active := current.active + 1 })
              pure .start
  match decision with
  | .missing => pure .retry
  | .queued cell => do
      -- Older requests are ahead of this one; drain what capacity already allows before the
      -- nonblocking pending handle is returned.
      pool.admitQueued multiplex origin generation
      pure (.opened cell.handle)
  | .start =>
      let opened : Except (StreamFailure Error) (StreamHandle Error) ←
        try
          match ← multiplex.openStream connection request with
          | .error error => pure (.error (.transport error))
          | .ok handle => pure (.ok handle)
        catch error => pure (.error (.adapterFailure (toString error)))
      match opened with
      | .error failure => do
          match ← pool.unclaim origin generation with
          | .removed connection => pool.closeCarrier (some origin.origin) connection
          | .drained connection => pool.driveClosing origin generation connection true
          | .keep =>
              pool.admitQueued multiplex origin generation
          pure (.failed failure)
      | .ok handle =>
          let wrapped ← pool.wrapStream multiplex origin generation handle
          -- A queue may have grown while the adapter was submitting; drain what remaining
          -- capacity admits, oldest first.
          pool.admitQueued multiplex origin generation
          pure (.opened wrapped)

/-- What the submit path's state inspection found for one request. -/
private inductive SubmitStep (Connection : Type) where
  | ready (connection : Connection) (generation : Nat)
  | queued
  | evict (connection : Connection) (generation : Nat)
  | needsOpen

/-- What the post-capacity admission decision found. -/
private inductive SubmitDecision where
  | start
  | queued
  | retry

/-- Adapt a legacy `StreamHandle` into the unified raw interface for `.awaitOnly`, preserving
its identifier, unprocessed mapping, and thrown signal behaviour. -/
private def rawOfStreamHandle (handle : StreamHandle Error) : RawStream Error :=
  { streamId? := do pure (.ok (← handle.streamId?))
    await := do
      match ← handle.await with
      | .ok response => pure (.ok response)
      | .error failure => pure (.error (.stream failure))
    next? := none
    complete? := none
    cancel := do
      handle.cancel
      pure (.ok ())
    deadline := do
      handle.deadline
      pure (.ok ())
    unprocessed? := handle.unprocessed? }

/-- The owner guard a stream opened on `key` must satisfy at every operation. -/
private def guardFor (pool : Pool Connection Error) (key : Key) : OwnerGuard :=
  match pool.config.ownership with
  | .shared => .shared
  | .perOwner =>
      match key.owner with
      | some token => .bound token
      | none => .shared

/-- Observe the pool's current owner token afresh. With no configured lane the pool's one
implicit session-owner token is observed. -/
private def observedOwner? (pool : Pool Connection Error) : IO (Option OwnerToken) := do
  match pool.config.ownerLane? with
  | some lane => lane.current?
  | none => pure (some implicitOwnerToken)

private def streamRefusalOfOwner : OwnerRefusal → StreamRefusal
  | .wrongWorker => .wrongWorker
  | .unboundContext => .unboundContext

/-- Run one guarded raw handle operation after a fresh owner observation; a refusal returns
before the operation touches the underlying adapter. -/
private def runGuarded (pool : Pool Connection Error) (guard : OwnerGuard) {α : Type}
    (operation : IO (Except (StreamPolicyFailure Error) α)) :
    IO (Except (StreamPolicyFailure Error) α) := do
  match guard with
  | .shared => operation
  | .bound _ => do
      let observed ← pool.observedOwner?
      match OwnerGuard.check guard observed with
      | .ok () => operation
      | .error refusal => pure (.error (.refusal (streamRefusalOfOwner refusal)))

/-- Wrap a raw handle so every operation checks the owner guard afresh before touching the
underlying adapter. -/
private def guardRawStream (pool : Pool Connection Error) (guard : OwnerGuard)
    (raw : RawStream Error) : RawStream Error :=
  { streamId? := pool.runGuarded guard raw.streamId?
    await := pool.runGuarded guard raw.await
    next? := raw.next?.map fun operation => pool.runGuarded guard operation
    complete? := raw.complete?.map fun operation => pool.runGuarded guard operation
    cancel := pool.runGuarded guard raw.cancel
    deadline := pool.runGuarded guard raw.deadline
    unprocessed? := raw.unprocessed? }

private def streamRefusalDetail : StreamRefusal → String
  | .wrongWorker => "wrongWorker"
  | .unboundContext => "unboundContext"
  | .bodyTooLarge limit => s!"bodyTooLarge {limit}"
  | .unsupportedLocation value => s!"unsupportedLocation {value}"
  | .unsupportedKind _ => "unsupportedKind"

private def policyFailureText : StreamPolicyFailure Error → String
  | .stream failure =>
      match failure with
      | .transport _ => "transport"
      | .unsupported => "unsupported"
      | .invalidRetryBudget => "invalidRetryBudget"
      | .cancelled => "cancelled"
      | .deadline => "deadline"
      | .adapterFailure detail => detail
  | .deliveryFailed detail => detail
  | .refusal refusal => streamRefusalDetail refusal

/-- Project a raw handle back onto the legacy `StreamHandle` vocabulary, mapping an owner refusal
on `await` to `StreamFailure.adapterFailure` with its stable detail. -/
private def streamHandleOfRaw (raw : RawStream Error) : StreamHandle Error :=
  { streamId? := do
      match ← raw.streamId? with
      | .ok streamId => pure streamId
      | .error failure =>
          throw (IO.userError
            s!"the pool could not read the stream identifier: {policyFailureText failure}")
    await := do
      match ← raw.await with
      | .ok response => pure (.ok response)
      | .error (.stream failure) => pure (.error failure)
      | .error (.deliveryFailed detail) => pure (.error (.adapterFailure detail))
      | .error (.refusal refusal) => pure (.error (.adapterFailure (streamRefusalDetail refusal)))
    cancel := do
      match ← raw.cancel with
      | .ok () => pure ()
      | .error failure =>
          throw (IO.userError
            s!"the pool could not forward the stream cancellation: {policyFailureText failure}")
    deadline := do
      match ← raw.deadline with
      | .ok () => pure ()
      | .error failure =>
          throw (IO.userError
            s!"the pool could not forward the stream deadline: {policyFailureText failure}")
    unprocessed? := raw.unprocessed? }

/-- Submit one await-only multiplexed stream over the pool's keyed connection lifecycle. A
closing entry accepts the request into its pending queue so it is re-admitted on the fresh
connection after the old one closes; a closed tombstone triggers a lazy fresh open; an idle
entry is reused until its idle lifetime ends and then closed gracefully before the lazy open.
Before admitting to an existing connection the adapter's `connectionEnd?` is consulted, and the
existing queue-priority, generation-revalidation, and release-once guarantees are preserved. -/
private partial def submitMuxAwait (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (key : Key) (request : Request)
    (cell : PendingCell Error) (checkEnd : Bool := true) :
    IO (Except (StreamFailure Error) (StreamHandle Error)) := do
  let now ← if pool.config.muxIdleTtlMs > 0 then pool.config.now else pure 0
  let step : SubmitStep Connection ← pool.state.atomically do
    let state ← get
    match State.findMux? state key with
    | none => pure .needsOpen
    | some entry =>
        match entry.state with
        | .active => pure (.ready entry.connection entry.generation)
        | .idle =>
            if pool.config.muxIdleTtlMs > 0 && entry.active == 0
                && now - entry.idleSince >= pool.config.muxIdleTtlMs then
              set (State.updateMuxGeneration state key entry.generation fun current =>
                { current with state := .closing, closingForLoss := false })
              pure (.evict entry.connection entry.generation)
            else
              set (State.updateMuxGeneration state key entry.generation fun current =>
                { current with state := .active, idleSince := 0 })
              pure (.ready entry.connection entry.generation)
        | .closing =>
            set (State.updateMuxGeneration state key entry.generation fun current =>
              { current with
                queue := current.queue ++ [PendingOpen.awaitOnly request cell] })
            pure .queued
        | .closed => pure .needsOpen
        | .opening => pure .needsOpen
  match step with
  | .queued => pure (.ok cell.handle)
  | .evict connection generation => do
      pool.driveClosing key generation connection false
      submitMuxAwait pool multiplex key request cell
  | .needsOpen =>
      match ← pool.openFreshEntry key request [] with
      | .error failure => pure (.error failure)
      | .ok _ => submitMuxAwait pool multiplex key request cell false
  | .ready connection generation => do
      let ended? : Option (ConnectionEnd Error) ←
        if !checkEnd then
          pure none
        else
          match pool.carrier.connectionEnd? with
          | none => pure none
          | some check => check connection
      match ended? with
      | some ending =>
          match ← pool.handleConnectionEnd key generation connection ending with
          | some failure => pure (.error failure)
          | none => submitMuxAwait pool multiplex key request cell
      | none => do
          let peer ← multiplex.maxConcurrentStreams? connection
          let decision : SubmitDecision ← pool.state.atomically do
            let state ← get
            match State.findMuxGeneration? state key generation with
            | none => pure .retry
            | some entry =>
                match entry.state with
                | .active =>
                    if !entry.queue.isEmpty
                        || !hasCapacity (pool.effectiveCapacity peer) entry.active then
                      set (State.updateMuxGeneration state key generation fun current =>
                        { current with
                          queue := current.queue ++ [PendingOpen.awaitOnly request cell] })
                      pure .queued
                    else
                      pure .start
                | .closing =>
                    set (State.updateMuxGeneration state key generation fun current =>
                      { current with
                        queue := current.queue ++ [PendingOpen.awaitOnly request cell] })
                    pure .queued
                | .closed | .idle | .opening => pure .retry
          match decision with
          | .queued => pure (.ok cell.handle)
          | .retry => submitMuxAwait pool multiplex key request cell
          | .start =>
              match ← pool.withAdmission key
                  (pool.startDirect multiplex key request cell connection generation) with
              | .opened handle => pure (.ok handle)
              | .failed failure => pure (.error failure)
              | .retry => submitMuxAwait pool multiplex key request cell

/-- Start a direct policy-stream submission for `key` while holding the key's admission mutex.
The decision revalidates the connection generation, refuses to take a slot ahead of queued work
or on a closing entry, and calls `openPolicyStream?` outside the state lock. An entry that was
replaced before the decision is reported as `retry`; a request that must wait joins the queue and
its raw handle reports no identifier until admission. -/
private partial def startDirectPolicy (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error)
    (openPolicy : Connection → Request → StreamKind →
      IO (Except (StreamPolicyFailure Error) (RawStream Error)))
    (origin : Key) (request : Request) (kind : StreamKind)
    (cell : PolicyPendingCell Error) (connection : Connection) (generation : Nat) :
    IO (StartPolicyOutcome Error) := do
  let peer ← multiplex.maxConcurrentStreams? connection
  let decision : PolicyOpenDecision Error ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure .missing
    | some entry =>
        match entry.state with
        | .closing =>
            set (State.updateMuxGeneration state origin generation fun current =>
              { current with
                queue := current.queue ++ [PendingOpen.policy request kind cell] })
            pure (.queued cell)
        | .closed => pure .missing
        | .active | .idle | .opening =>
            if !entry.queue.isEmpty
                || !hasCapacity (pool.effectiveCapacity peer) entry.active then
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with
                  queue := current.queue ++ [PendingOpen.policy request kind cell] })
              pure (.queued cell)
            else
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with active := current.active + 1 })
              pure .start
  match decision with
  | .missing => pure .retry
  | .queued cell => do
      -- Older requests are ahead of this one; drain what capacity already allows before the
      -- nonblocking pending raw handle is returned.
      pool.admitQueued multiplex origin generation
      pure (.opened (PolicyPendingCell.rawHandle kind cell))
  | .start =>
      let opened : Except (StreamPolicyFailure Error) (RawStream Error) ←
        try
          match ← openPolicy connection request kind with
          | .error failure => pure (.error failure)
          | .ok raw => pure (.ok raw)
        catch error => pure (.error (.stream (.adapterFailure (toString error))))
      match opened with
      | .error failure => do
          match ← pool.unclaim origin generation with
          | .removed connection => pool.closeCarrier (some origin.origin) connection
          | .drained connection => pool.driveClosing origin generation connection true
          | .keep => pool.admitQueued multiplex origin generation
          pure (.failed failure)
      | .ok raw =>
          let wrapped ← pool.wrapPolicyRaw multiplex origin generation raw
          -- A queue may have grown while the adapter was submitting; drain what remaining
          -- capacity admits, oldest first.
          pool.admitQueued multiplex origin generation
          pure (.opened wrapped)

/-- Submit one `.duplex` or `.subscription` policy raw stream over the pool's keyed connection
lifecycle, sharing the per-key effective-capacity and FIFO admission queue with await streams. A
closing entry accepts the request into the queue so it is re-admitted on the fresh connection; a
closed tombstone triggers a lazy fresh open; an idle entry is reused until its idle lifetime ends
and then closed gracefully before the lazy open. A request that cannot start immediately joins the
queue behind any older await or policy request and returns a pending raw handle. -/
private partial def submitMuxPolicy (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error)
    (openPolicy : Connection → Request → StreamKind →
      IO (Except (StreamPolicyFailure Error) (RawStream Error)))
    (key : Key) (request : Request) (kind : StreamKind)
    (cell : PolicyPendingCell Error) (checkEnd : Bool := true) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
  let now ← if pool.config.muxIdleTtlMs > 0 then pool.config.now else pure 0
  let step : SubmitStep Connection ← pool.state.atomically do
    let state ← get
    match State.findMux? state key with
    | none => pure .needsOpen
    | some entry =>
        match entry.state with
        | .active => pure (.ready entry.connection entry.generation)
        | .idle =>
            if pool.config.muxIdleTtlMs > 0 && entry.active == 0
                && now - entry.idleSince >= pool.config.muxIdleTtlMs then
              set (State.updateMuxGeneration state key entry.generation fun current =>
                { current with state := .closing, closingForLoss := false })
              pure (.evict entry.connection entry.generation)
            else
              set (State.updateMuxGeneration state key entry.generation fun current =>
                { current with state := .active, idleSince := 0 })
              pure (.ready entry.connection entry.generation)
        | .closing =>
            set (State.updateMuxGeneration state key entry.generation fun current =>
              { current with
                queue := current.queue ++ [PendingOpen.policy request kind cell] })
            pure .queued
        | .closed => pure .needsOpen
        | .opening => pure .needsOpen
  match step with
  | .queued => pure (.ok (PolicyPendingCell.rawHandle kind cell))
  | .evict connection generation => do
      pool.driveClosing key generation connection false
      submitMuxPolicy pool multiplex openPolicy key request kind cell
  | .needsOpen =>
      match ← pool.openFreshEntry key request [] with
      | .error failure => pure (.error (.stream failure))
      | .ok _ => submitMuxPolicy pool multiplex openPolicy key request kind cell false
  | .ready connection generation => do
      let ended? : Option (ConnectionEnd Error) ←
        if !checkEnd then
          pure none
        else
          match pool.carrier.connectionEnd? with
          | none => pure none
          | some check => check connection
      match ended? with
      | some ending =>
          match ← pool.handleConnectionEnd key generation connection ending with
          | some failure => pure (.error (.stream failure))
          | none => submitMuxPolicy pool multiplex openPolicy key request kind cell
      | none => do
          let peer ← multiplex.maxConcurrentStreams? connection
          let decision : SubmitDecision ← pool.state.atomically do
            let state ← get
            match State.findMuxGeneration? state key generation with
            | none => pure .retry
            | some entry =>
                match entry.state with
                | .active =>
                    if !entry.queue.isEmpty
                        || !hasCapacity (pool.effectiveCapacity peer) entry.active then
                      set (State.updateMuxGeneration state key generation fun current =>
                        { current with
                          queue := current.queue ++ [PendingOpen.policy request kind cell] })
                      pure .queued
                    else
                      pure .start
                | .closing =>
                    set (State.updateMuxGeneration state key generation fun current =>
                      { current with
                        queue := current.queue ++ [PendingOpen.policy request kind cell] })
                    pure .queued
                | .closed | .idle | .opening => pure .retry
          match decision with
          | .queued => pure (.ok (PolicyPendingCell.rawHandle kind cell))
          | .retry => submitMuxPolicy pool multiplex openPolicy key request kind cell
          | .start =>
              match ← pool.withAdmission key
                  (pool.startDirectPolicy multiplex openPolicy key request kind cell
                    connection generation) with
              | .opened raw => pure (.ok raw)
              | .failed failure => pure (.error failure)
              | .retry =>
                  submitMuxPolicy pool multiplex openPolicy key request kind cell

private def openAwaitMux (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (key : Key) (request : Request) :
    IO (Except (StreamFailure Error) (StreamHandle Error)) := do
  let cell ← PendingCell.new
  pool.submitMuxAwait multiplex key request cell

/-- Open a `.duplex` or `.subscription` stream through the multiplexer's `openPolicyStream?`
capability, following the same per-key effective-capacity and FIFO admission queue as await
streams, and returning a pending raw handle when a slot is not immediately available. -/
private partial def openMuxPolicyRaw (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (key : Key) (request : Request)
    (kind : StreamKind) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
  match multiplex.openPolicyStream? with
  | none => pure (.error (.refusal (.unsupportedKind kind)))
  | some openPolicy => do
      let cell ← PolicyPendingCell.new
      pool.submitMuxPolicy multiplex openPolicy key request kind cell

/-- Drain the remaining pieces of a carrier-backed duplex stream into an assembled response,
counting delivered body octets for the existing reuse/disposition decision. -/
private partial def drainCarrierResponse (pool : Pool Connection Error) (key? : Option Key)
    (connection : Connection) (request : Request) (source : CarrierStream Error)
    (state : IO.Ref StreamState) (body : IO.Ref ByteArray) :
    IO (Except (StreamPolicyFailure Error) Response) := do
  match ← pool.pullStream key? connection request source state with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok none => do
      let assembled ← body.get
      pure (.ok {
        version := source.head.version
        status := source.head.status
        headers := source.head.headers
        body := assembled })
  | .ok (some (.data bytes)) => do
      body.modify fun acc => acc ++ bytes
      drainCarrierResponse pool key? connection request source state body
  | .ok (some (.trailers _)) =>
      drainCarrierResponse pool key? connection request source state body

/-- Pull the next streaming event from a carrier-backed `.streaming` stream: non-empty data
pieces and non-empty trailers in wire order, and `.end` once after normal completion. A piece
read after completion, abandonment or failure stops with `none` without a synthetic `.end`. -/
private partial def nextCarrierStreaming (pool : Pool Connection Error) (key? : Option Key)
    (connection : Connection) (request : Request) (source : CarrierStream Error)
    (state : IO.Ref StreamState) (body : IO.Ref ByteArray)
    (trailers : IO.Ref (Array Http.Header)) :
    IO (Except (StreamPolicyFailure Error) (Option StreamEvent)) := do
  match ← pool.pullStream key? connection request source state with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok none => do
      let current ← state.get
      if current.completed then
        pure (.ok (some .end))
      else
        pure (.ok none)
  | .ok (some (.data bytes)) =>
      if bytes.isEmpty then
        nextCarrierStreaming pool key? connection request source state body trailers
      else do
        body.modify fun acc => acc ++ bytes
        pure (.ok (some (.data bytes)))
  | .ok (some (.trailers fields)) =>
      if fields.isEmpty then
        nextCarrierStreaming pool key? connection request source state body trailers
      else do
        trailers.modify fun acc => acc ++ fields
        pure (.ok (some (.trailers fields)))

/-- Drain the remaining pieces of a carrier-backed `.streaming` response, accumulating body bytes
and trailing fields in wire order. Completion goes through `pullStream`, so the pool's reuse
decision and adapter veto run once. -/
private partial def drainCarrierStreamingResponse (pool : Pool Connection Error)
    (key? : Option Key) (connection : Connection) (request : Request)
    (source : CarrierStream Error) (state : IO.Ref StreamState)
    (body : IO.Ref ByteArray) (trailers : IO.Ref (Array Http.Header)) :
    IO (Except (StreamPolicyFailure Error) Response) := do
  match ← pool.pullStream key? connection request source state with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok none => do
      let assembled ← body.get
      let fields ← trailers.get
      pure (.ok {
        version := source.head.version
        status := source.head.status
        headers := source.head.headers
        body := assembled
        trailers := fields })
  | .ok (some (.data bytes)) => do
      body.modify fun acc => acc ++ bytes
      drainCarrierStreamingResponse pool key? connection request source state body trailers
  | .ok (some (.trailers fields)) => do
      trailers.modify fun acc => acc ++ fields
      drainCarrierStreamingResponse pool key? connection request source state body trailers

/-- Open a `.streaming` stream over one carrier from the carrier's `CarrierStream`
`exchangeStream` capability: acquire under the key, emit the head before pulling pieces, map
pieces to `.data` (empty pieces omitted) and `.trailers` (empty fields omitted), emit `.end` on
normal completion, assemble the terminal `Response` with trailers on `await`, and use the
existing reuse/close-on-abandon rules. Cancellation or deadline closes the stream without
returning its carrier to the idle bucket. -/
private def openCarrierStreamingRaw (pool : Pool Connection Error) (key : Key)
    (request : Request)
    (exchangeStream : Connection → Request → IO (Except Error (CarrierStream Error))) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
  let origin? := some key.origin
  match ← pool.acquire request (some key) with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok connection => do
      let opened : Except IO.Error (Except Error (CarrierStream Error)) ←
        try do pure (.ok (← exchangeStream connection request))
        catch error => pure (.error error)
      match opened with
      | .error thrown => do
          try
            pool.closeCarrier origin? connection
          catch _ => pure ()
          pure (.error (.stream (.adapterFailure (toString thrown))))
      | .ok (.error error) => do
          pool.closeCarrier origin? connection
          pure (.error (.stream (.transport error)))
      | .ok (.ok source) => do
          let state ← IO.mkRef ({} : StreamState)
          let body ← IO.mkRef (ByteArray.empty : ByteArray)
          let trailers ← IO.mkRef (#[] : Array Http.Header)
          let headShown ← IO.mkRef false
          let key? := some key
          let raw : RawStream Error :=
            { streamId? := pure (.ok none)
              await := drainCarrierStreamingResponse pool key? connection request source state
                body trailers
              next? := some (do
                let current ← state.get
                if current.finished then
                  pure (.ok none)
                else do
                  let shown ← headShown.get
                  if !shown then
                    headShown.set true
                    pure (.ok (some (.head source.head)))
                  else
                    nextCarrierStreaming pool key? connection request source state body trailers)
              complete? := none
              cancel := do
                pool.stopStream key? connection source state
                pure (.ok ())
              deadline := do
                pool.stopStream key? connection source state
                pure (.ok ()) }
          pure (.ok raw)

/-- Open a `.duplex` stream over one carrier from the carrier's `Carrier.exchangeStream`
capability: acquire an idle or fresh carrier under the same key, build a raw stream whose
`next?` pulls `StreamPiece`s and whose `await` drains the remaining pieces into an assembled
response, and use the existing reuse/disposition rules on completion. Cancellation or deadline
closes the stream without returning its carrier to the idle bucket. -/
private def openCarrierDuplexRaw (pool : Pool Connection Error) (key : Key)
    (request : Request)
    (exchangeStream : Connection → Request → IO (Except Error (CarrierStream Error))) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
  let origin? := some key.origin
  match ← pool.acquire request (some key) with
  | .error error => pure (.error (.stream (.transport error)))
  | .ok connection => do
      let opened : Except IO.Error (Except Error (CarrierStream Error)) ←
        try do pure (.ok (← exchangeStream connection request))
        catch error => pure (.error error)
      match opened with
      | .error thrown => do
          try
            pool.closeCarrier origin? connection
          catch _ => pure ()
          pure (.error (.stream (.adapterFailure (toString thrown))))
      | .ok (.error error) => do
          pool.closeCarrier origin? connection
          pure (.error (.stream (.transport error)))
      | .ok (.ok source) => do
          let state ← IO.mkRef ({} : StreamState)
          let body ← IO.mkRef (ByteArray.empty : ByteArray)
          let key? := some key
          let raw : RawStream Error :=
            { streamId? := pure (.ok none)
              await := drainCarrierResponse pool key? connection request source state body
              next? := some (do
                match ← pool.pullStream key? connection request source state with
                | .error error => pure (.error (.stream (.transport error)))
                | .ok none => pure (.ok none)
                | .ok (some (.data bytes)) => do
                    body.modify fun acc => acc ++ bytes
                    pure (.ok (some (.piece (.data bytes))))
                | .ok (some (.trailers fields)) =>
                    pure (.ok (some (.piece (.trailers fields)))))
              complete? := none
              cancel := do
                pool.stopStream key? connection source state
                pure (.ok ())
              deadline := do
                pool.stopStream key? connection source state
                pure (.ok ()) }
          pure (.ok raw)

/-- Submit one stream request through the pool: the raw capability for `kind` with the pool's
owner keying, coalesced lazy connection open, idle/GOAWAY/transport-loss lifecycle, and an
owner-bound handle that re-observes the owner lane at every operation. `.awaitOnly` serves the
existing multiplex admission queue; `.duplex`/`.subscription` use the multiplexer's policy stream
capability when present, else `.duplex` uses the carrier's `exchangeStream`; `.streaming` uses
the carrier's `exchangeStream` incremental path when present, else is refused typed with
`.unsupportedKind` before any acquire. `.streaming` emits the response head, non-empty data
pieces, non-empty trailers and end in order, carries trailers into the terminal `Response`, and
applies the existing reuse decision on completion and close-on-abandon on cancel/deadline;
unsupported kinds are refused typed before any acquire. -/
def openStreamRaw (pool : Pool Connection Error) (request : Request)
    (kind : StreamKind := .awaitOnly) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
  match Origin.ofUrl? request.url with
  | none => pure (.error (.stream .unsupported))
  | some origin =>
      match ← pool.keyForOrigin origin with
      | .error refusal => pure (.error (.refusal (streamRefusalOfOwner refusal)))
      | .ok key => do
          let guard := pool.guardFor key
          let opened : IO (Except (StreamPolicyFailure Error) (RawStream Error)) := do
            match kind with
            | .awaitOnly =>
                match pool.carrier.multiplex? with
                | none => pure (.error (.stream .unsupported))
                | some multiplex => do
                    match ← pool.openAwaitMux multiplex key request with
                    | .error failure => pure (.error (.stream failure))
                    | .ok handle => pure (.ok (rawOfStreamHandle handle))
            | .duplex =>
                match pool.carrier.multiplex? with
                | some multiplex =>
                    match multiplex.openPolicyStream? with
                    | some _ => pool.openMuxPolicyRaw multiplex key request .duplex
                    | none =>
                        match pool.carrier.exchangeStream with
                        | some exchangeStream =>
                            pool.openCarrierDuplexRaw key request exchangeStream
                        | none => pure (.error (.refusal (.unsupportedKind .duplex)))
                | none =>
                    match pool.carrier.exchangeStream with
                    | some exchangeStream =>
                        pool.openCarrierDuplexRaw key request exchangeStream
                    | none => pure (.error (.refusal (.unsupportedKind .duplex)))
            | .subscription =>
                match pool.carrier.multiplex? with
                | some multiplex =>
                    match multiplex.openPolicyStream? with
                    | some _ => pool.openMuxPolicyRaw multiplex key request .subscription
                    | none => pure (.error (.refusal (.unsupportedKind .subscription)))
                | none => pure (.error (.refusal (.unsupportedKind .subscription)))
            | .streaming =>
                match pool.carrier.exchangeStream with
                | some exchangeStream =>
                    pool.openCarrierStreamingRaw key request exchangeStream
                | none => pure (.error (.refusal (.unsupportedKind .streaming)))
          match ← opened with
          | .error failure => pure (.error failure)
          | .ok raw => pure (.ok (pool.guardRawStream guard raw))

/-- Report the recorded lifecycle state for `request`'s current key and fresh owner observation.
A key with no recorded connection reports `none`; an in-flight coalesced acquire reports
`some .opening`, and a closed tombstone remains observable as `some .closed` until a later
request replaces it. -/
def connectionState? (pool : Pool Connection Error) (request : Request) :
    IO (Except OwnerRefusal (Option ConnectionState)) := do
  match Origin.ofUrl? request.url with
  | none => pure (.ok none)
  | some origin =>
      match ← pool.keyForOrigin origin with
      | .error refusal => pure (.error refusal)
      | .ok key => do
          let state? ← pool.state.atomically do
            let state ← get
            match State.findMux? state key with
            | some entry => pure (some entry.state)
            | none =>
                match State.findOpening? state key with
                | some _ => pure (some .opening)
                | none => pure none
          pure (.ok state?)

/-- Submit `request` as one await-only stream over the pool's multiplexed connection for its key
(its canonical origin, plus the owner token in `perOwner` mode) and return its handle without
waiting for the response. A request joins the key's shared FIFO queue when an older await or
policy request is already queued or when the effective capacity, the smaller of
`Config.maxConcurrentStreamsPerOrigin` and the peer's `MAX_CONCURRENT_STREAMS`, is full; the
queued handle reports no stream identifier until admission, and `cancel` or `deadline` retires it
before any request octet is written. Admission for one key is serialized, so queued submissions
reach the adapter in queue order, and every reservation, claim, and release carries the connection
generation it was taken on. Each terminal observation releases its slot, and the next queued
request is admitted in order. A carrier without `multiplex?`, or a request whose URL has no
canonical origin, is refused with `StreamFailure.unsupported`; the legacy `send`, `sendBounded`,
and `sendStream` routes are untouched and remain exclusive. -/
def openStream (pool : Pool Connection Error) (request : Request) :
    IO (Except (StreamFailure Error) (StreamHandle Error)) := do
  match ← pool.openStreamRaw request .awaitOnly with
  | .error (.stream failure) => pure (.error failure)
  | .error (.deliveryFailed detail) => pure (.error (.adapterFailure detail))
  | .error (.refusal .wrongWorker) => pure (.error (.adapterFailure "wrongWorker"))
  | .error (.refusal .unboundContext) => pure (.error (.adapterFailure "unboundContext"))
  | .error (.refusal (.unsupportedKind _)) => pure (.error .unsupported)
  | .error (.refusal refusal) => pure (.error (.adapterFailure (streamRefusalDetail refusal)))
  | .ok raw => pure (.ok (streamHandleOfRaw raw))

/-- The pool as a session transport. The session driver sees one send per exchange and keeps
owning retry, redirect and trace decisions. This transport is `IO`-typed like the pool behind it:
a caller whose own runtime is another monad does not obtain a transport in that effect, it lifts
the whole run through `Http.Session.Session.runIO`. The pool neither observes nor stores the
caller's runner, and a carrier adapter that holds its own executor keeps holding it.

`send` remains the unbounded legacy route. `sendBounded?` is present exactly when the carrier
supplies `exchangeBounded?`, and it forwards to `Pool.sendBounded`, so a bounded session run
over a carrier without that capability refuses with `BoundedFailure.cannotEnforceBodyBound`
instead of using the legacy route. `openStream?` is present exactly when the carrier supplies
the multiplexed `multiplex?` capability, and it forwards to `Pool.openStream`; `openStreamPolicy?`
forwards every kind to `Pool.openStreamRaw`, so the unified session policy drives the pool's
owner-keyed raw stream route. -/
def toTransport (pool : Pool Connection Error) : Http.Session.Transport Error :=
  { send := pool.send
    sendBounded? :=
      match pool.carrier.exchangeBounded? with
      | none => none
      | some _ => some fun limit request => pool.sendBounded request limit
    openStream? :=
      match pool.carrier.multiplex? with
      | none => none
      | some _ => some pool.openStream
    openStreamPolicy? := some fun request kind => pool.openStreamRaw request kind }

end Pool

end Http.Session

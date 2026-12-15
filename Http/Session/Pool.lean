/-
  A pool of reusable connections, keyed by canonical origin.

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

  Idle carriers are held per canonical origin: lowercased scheme and host and the effective
  port. Each bucket retains at most `Config.maxIdlePerOrigin` idle carriers; a release into a
  full bucket closes the just-finished carrier. Checked-out carriers and carriers being opened
  are not counted against the bound. A carrier carries one exchange at a time because the pool
  removes it from its bucket before the exchange and puts it back only after the post-drain
  checks.

  An idle carrier is also finite-lived. `Config.idleTtlMs` is how many monotonic milliseconds a
  carrier may stay idle, and it defaults to 30 seconds; `0` expires every idle entry before it
  can be selected, so such a pool reuses no idle carrier. Expiry is lazy on acquisition, in two
  phases. One lock-guarded pass reads the injected clock, removes every entry of the origin whose
  `now - since` has reached `idleTtlMs`, and removes no live entry; the removed carriers are
  closed outside the state lock. Only after every close and close-failure hook in that batch has
  succeeded does a second pass, under the lock and against a fresh clock reading, select the
  oldest live entry that remains. A batch that throws leaves the live entries in their bucket and
  consumes none of them, so the next acquisition can still select them. Expiry on acquisition
  visits only the origin being acquired, so an origin that is never selected again is not
  revisited. A long-lived caller that may stop selecting an origin should therefore call `sweep`:
  one lock-guarded pass over every origin bucket removes every entry whose `now - since` has
  reached `idleTtlMs`, drops buckets left empty, and closes the removed carriers outside the
  lock, leaving every live entry and its order untouched. A sweep is a caller's explicit
  whole-pool operation, not a timer or a background task; until one runs, the idle bound counts a
  stale entry.

  Every pool-owned close of a rejected, overflowing, expired, or failed carrier runs through one
  helper.
  The adapter's `close` returns `none` for a clean close and `some error` for a typed close
  failure or close note, and the helper passes that diagnostic to `Config.onCloseFailure` with
  the carrier's canonical origin. The sink defaults to discarding it; a deployment that needs
  close failures visible supplies a logging sink.

  A carrier the pool drops on its own runs through that helper alone. Dropping a batch of
  carriers, which is every expired entry of one origin on an acquisition or every expired entry
  of every origin on a sweep, runs through a batch helper that attempts each close and each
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

/-! ## Configuration and the adapter seam -/

/-- What a caller controls about a pool. The caller supplies the finite idle bound, the idle
lifetime and the close-failure sink; the pool promises no total physical-connection limit,
because checked-out carriers remain caller-concurrency controlled. -/
structure Config (Error : Type) where
  /-- The most idle carriers retained for one canonical origin. `0` retains none, so every
  completed exchange closes its carrier. -/
  maxIdlePerOrigin : Nat
  /-- How long an idle carrier stays selectable, in monotonic milliseconds. The default is 30
  seconds. Expiry is evaluated lazily when the origin is next selected, as
  `now - since >= idleTtlMs`, and by `sweep` for every origin at once; `0` therefore expires every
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
  /-- The most concurrent multiplexed streams this pool opens for one canonical origin, or `none`
  for no pool-imposed limit. The effective capacity is the minimum of this value and the peer's
  `MAX_CONCURRENT_STREAMS`, read from the connection when admission is considered. A stream
  beyond capacity is queued, not blocked, and its handle reports no stream identifier until it is
  admitted. This bound applies only to the multiplexed `openStream` route; idle carriers and the
  legacy whole-response exchange keep their existing rules. -/
  maxConcurrentStreamsPerOrigin : Option Nat := none
  /-- What to do with a close failure the adapter reports for a carrier the pool is dropping: a
  typed close failure or the adapter's close note. The default discards the diagnostic; a
  deployment that needs close failures visible supplies a logging sink here. A hook that returns
  normally changes no exchange outcome, while an exception it raises follows ordinary `IO`
  semantics. -/
  onCloseFailure : Origin → Error → IO Unit := fun _ _ => pure ()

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
establishes. The pool holds one such connection per canonical origin and opens independent
streams on it; the adapter reports the peer's current stream limit and returns a `StreamHandle`
for each request, even when its own queue defers that request's HEADERS. -/
structure Multiplex (Connection Error : Type) (m : Type → Type := IO) where
  /-- The peer's current `MAX_CONCURRENT_STREAMS`, or `none` when the peer has named no limit. -/
  maxConcurrentStreams? : Connection → IO (Option Nat)
  /-- Submit one request as a stream on `connection` and return its handle. The route and the
  returned handle are typed in the multiplexer's monad `m`, which is `IO` for the standard
  driver. -/
  openStream : Connection → Request → m (Except Error (StreamHandle Error m))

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

/-! ## Idle state -/

/-- One idle carrier and the clock reading at which it was returned. The entry expires once
`now - since` reaches `Config.idleTtlMs`. -/
private structure Idle (Connection : Type) where
  connection : Connection
  since : Nat

/-- Where one queued multiplexed-stream request stands: waiting for a per-origin slot, being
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

/-- One request waiting in a per-origin stream queue. -/
private structure PendingOpen (Error : Type) where
  request : Request
  cell : PendingCell Error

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

/-- One multiplexed connection and its stream accounting: how many streams are admitted and
which requests wait for a slot. `generation` is unique to this entry, so a reservation, claim, or
release carries the entry it was taken on and cannot change a replacement's accounting. A queued
request occupies no slot and is skipped if it was retired before admission. -/
private structure MuxEntry (Connection Error : Type) where
  connection : Connection
  generation : Nat
  active : Nat := 0
  queue : List (PendingOpen Error) := []

/-- The pool's guarded state: one list of idle carriers per canonical origin, one multiplexed
connection per origin together with its stream admissions and queue, the per-origin admission
mutex that serializes adapter starts, and the next connection generation. -/
private structure State (Connection Error : Type) where
  buckets : List (Origin × List (Idle Connection)) := []
  multiplexed : List (Origin × MuxEntry Connection Error) := []
  admissions : List (Origin × Std.Mutex Unit) := []
  nextGeneration : Nat := 0

namespace State

/-- Add `entry` at the end of `origin`'s bucket, preserving release order. -/
private def addIdle (state : State Connection Error) (origin : Origin)
    (entry : Idle Connection) : State Connection Error :=
  let rec go : List (Origin × List (Idle Connection)) →
      List (Origin × List (Idle Connection))
    | [] => [(origin, [entry])]
    | (key, entries) :: rest =>
        if key == origin then
          (key, entries ++ [entry]) :: rest
        else
          (key, entries) :: go rest
  { state with buckets := go state.buckets }

/-- Take the oldest idle carrier of `origin`, if any. Removing the last idle carrier of an origin
also removes that origin's bucket, so an empty bucket does not outlive its last entry. -/
private def takeIdle (state : State Connection Error) (origin : Origin) :
    Option (Idle Connection) × State Connection Error :=
  let rec go : List (Origin × List (Idle Connection)) →
      Option (Idle Connection) × List (Origin × List (Idle Connection))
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

/-- Drop from `origin`'s bucket every entry whose `now - since` has reached `idleTtlMs`, returning
those entries in release order. A bucket left with no entry is removed, the way `takeIdle` removes
a bucket whose last entry it takes. `Nat` subtraction saturates, so a clock reading below an
entry's stamp leaves it live unless `idleTtlMs` is `0`. -/
private def expireIdle (state : State Connection Error) (origin : Origin) (now idleTtlMs : Nat) :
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

/-- How many carriers are idle for `origin`. -/
private def idleCount (state : State Connection Error) (origin : Origin) : Nat :=
  match state.buckets.find? (fun (key, _) => key == origin) with
  | some (_, entries) => entries.length
  | none => 0

/-- Remove from every origin bucket the entries whose `now - since` has reached `idleTtlMs`,
returning the removed `(origin, connection)` pairs in bucket and release order. A bucket left with
no entry is removed, the way `takeIdle` removes a bucket whose last entry it takes; every live
entry stays in its bucket and in its order. `Nat` subtraction saturates, so a clock reading below
an entry's stamp leaves it live unless `idleTtlMs` is `0`. -/
private def sweep (state : State Connection Error) (now idleTtlMs : Nat) :
    List (Origin × Connection) × State Connection Error :=
  let step
      (acc : List (Origin × Connection) × List (Origin × List (Idle Connection)))
      (bucket : Origin × List (Idle Connection)) :
      List (Origin × Connection) × List (Origin × List (Idle Connection)) :=
    let (expired, live) := bucket.2.partition (fun entry => now - entry.since >= idleTtlMs)
    let pairs :=
      expired.foldl (fun pairs entry => (bucket.1, entry.connection) :: pairs) acc.1
    (pairs, if live.isEmpty then acc.2 else (bucket.1, live) :: acc.2)
  let (pairs, buckets) := state.buckets.foldl step ([], [])
  (pairs.reverse, { state with buckets := buckets.reverse })

/-- The multiplexed connection recorded for `origin`, and its stream accounting, if any. -/
private def findMux? (state : State Connection Error) (origin : Origin) :
    Option (MuxEntry Connection Error) :=
  state.multiplexed.findSome? fun entry =>
    if entry.1 == origin then some entry.2 else none

/-- Install `entry` as `origin`'s multiplexed connection, replacing any previous record. -/
private def setMux (state : State Connection Error) (origin : Origin)
    (entry : MuxEntry Connection Error) : State Connection Error :=
  let rec go : List (Origin × MuxEntry Connection Error) →
      List (Origin × MuxEntry Connection Error)
    | [] => [(origin, entry)]
    | (key, current) :: rest =>
        if key == origin then (key, entry) :: rest else (key, current) :: go rest
  { state with multiplexed := go state.multiplexed }

/-- Install a fresh multiplexed connection for `origin`, assigning it the next generation and
advancing the counter. The generation accompanies every reservation, claim, and release taken on
this connection, so work that outlives a replacement cannot modify the replacement's accounting.
Returns the generation with the updated state. -/
private def installFreshMux (state : State Connection Error) (origin : Origin)
    (connection : Connection) : Nat × State Connection Error :=
  let generation := state.nextGeneration
  let state := setMux state origin { connection, generation }
  (generation, { state with nextGeneration := generation + 1 })

/-- The multiplexed connection recorded for `origin` when it still has `generation`, or `none`
when the origin has no record or a replacement took its place. -/
private def findMuxGeneration? (state : State Connection Error) (origin : Origin)
    (generation : Nat) : Option (MuxEntry Connection Error) :=
  state.multiplexed.findSome? fun entry =>
    if entry.1 == origin && entry.2.generation == generation then some entry.2 else none

/-- Apply `f` to `origin`'s multiplexed record only when it still has `generation`, leaving every
other record untouched. A replacement keeps its own accounting. -/
private def updateMuxGeneration (state : State Connection Error) (origin : Origin)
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
private def removeMuxGeneration (state : State Connection Error) (origin : Origin)
    (generation : Nat) : State Connection Error × Option (MuxEntry Connection Error) :=
  match findMuxGeneration? state origin generation with
  | none => (state, none)
  | some entry =>
    ({ state with
        multiplexed := state.multiplexed.filter fun record =>
          !(record.1 == origin && record.2.generation == generation) },
      some entry)

/-- The admission mutex recorded for `origin`, if any. -/
private def findAdmission? (state : State Connection Error) (origin : Origin) :
    Option (Std.Mutex Unit) :=
  state.admissions.findSome? fun entry =>
    if entry.1 == origin then some entry.2 else none

/-- Record `mutex` as `origin`'s admission mutex. -/
private def installAdmission (state : State Connection Error) (origin : Origin)
    (mutex : Std.Mutex Unit) : State Connection Error :=
  { state with admissions := (origin, mutex) :: state.admissions }

end State

/-! ## The pool -/

end Pool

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

/-- One lock-guarded pass over `origin`'s bucket. When any entry has expired at the current clock
reading, every expired entry of that origin is removed and returned, and no live entry is removed
by that pass; when nothing has expired, the oldest live entry is removed and returned as taken.
The clock is read before the state lock is taken, so clock I/O stays outside the critical
section, and each call reads it afresh, so a caller that closes one batch and repeats the pass
rechecks expiry against a later reading. -/
private def takeIdle (pool : Pool Connection Error) (origin : Origin) :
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
private def closeCarrier (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) : IO Unit := do
  match ← pool.carrier.close connection with
  | none => pure ()
  | some error =>
      match origin with
      | some origin => pool.config.onCloseFailure origin error
      | none => pure ()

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

/-- Remove every expired idle carrier of every origin in one lock-guarded transition, then close
them outside the lock. The injected clock is read once before the lock is taken, and an entry
expires when `now - since >= idleTtlMs`; a bucket left empty is removed, and every live entry
stays in its bucket and in its order. The removed `(origin, connection)` pairs form one batch:
every close, and every close-failure hook a close failure reaches, is attempted even when an
earlier attempt threw, the first exception is kept, and it is re-raised only after the last pair
has been attempted. No carrier was left in shared state for an attempted pair, and no pair
outside the batch is touched, so the sweep neither resurrects a carrier it attempted nor removes
a live entry. A long-lived caller that may stop acquiring an origin should invoke this
explicitly; the pool runs no timer or background task. -/
def sweep (pool : Pool Connection Error) : IO Unit := do
  let now ← pool.config.now
  let idleTtlMs := pool.config.idleTtlMs
  let removed ← pool.state.atomically do
    let state ← get
    let (removed, state) := State.sweep state now idleTtlMs
    set state
    return removed
  pool.closeCarrierPairs (removed.map fun pair => (some pair.1, pair.2))

/-- Return a carrier to `origin`'s bucket, or close it when that bucket already holds
`maxIdlePerOrigin` idle carriers. The clock reading is recorded on the entry. -/
private def releaseIdle (pool : Pool Connection Error) (origin : Origin)
    (connection : Connection) : IO Unit := do
  if pool.config.maxIdlePerOrigin == 0 then
    pool.closeCarrier (some origin) connection
  else do
    -- The carrier is still locally owned when the release-time clock is read. If that injected
    -- clock throws before the carrier enters a bucket, close it before unwinding so it is not
    -- leaked, and keep the clock's error as the caller-visible one.
    let now ←
      try do
        pool.config.now
      catch error =>
        pool.closeOnThrow (some origin) connection error
    let retained ← pool.state.atomically do
      let state ← get
      if state.idleCount origin < pool.config.maxIdlePerOrigin then
        set (state.addIdle origin { connection, since := now })
        return true
      else
        return false
    unless retained do
      pool.closeCarrier (some origin) connection

/-- Acquire a carrier for `request`: an idle one for the canonical origin when available,
otherwise a fresh one from the adapter. Expiry is its own phase. Each pass over the origin is
lock-guarded; a pass that finds an expired entry removes and returns every expired entry of the
origin without removing a live one, and those carriers are then closed outside the lock, through
the shared batch close helper. Every close is attempted even when an earlier one throws, and the
first exception is re-raised once the batch is done; because no live entry was removed before
that batch, a raised batch consumes no live carrier and the next acquisition can still select it.
Only a pass that finds nothing expired selects the oldest live entry, under the lock and against
a fresh clock reading, and only that selected entry is used. A URL the pool cannot key is not
pooled; the adapter decides whether it can carry it. -/
private def acquire (pool : Pool Connection Error) (request : Request)
    (origin : Option Origin) : IO (Except Error Connection) :=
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
          pool.closeCarrierBatch (some origin) expired
      match taken with
      | some connection => pure (.ok connection)
      | none => pool.carrier.acquire request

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
decision reaches the veto, and only a positive veto releases the carrier into its origin bucket.
The close-failure behaviour is the buffered path's: a veto error closes the carrier and reports
that exact diagnostic through the sink. -/
private def finishStream (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) (request : Request) (head : Http.StreamResponse)
    (bytes : Nat) : IO Unit := do
  if reusableStream request head bytes then
    let probed : Except Error Bool ←
      try do
        pool.carrier.reusable? connection
      catch error =>
        pool.closeOnThrow origin connection error
    match probed with
    | .ok true =>
        match origin with
        | some origin => pool.releaseIdle origin connection
        | none => pool.closeCarrier none connection
    | .ok false =>
        pool.closeCarrier origin connection
    | .error probeError => do
        pool.closeCarrier origin connection
        match origin with
        | some origin => pool.config.onCloseFailure origin probeError
        | none => pure ()
  else
    pool.closeCarrier origin connection

/-- End a stream whose read failed: abandon the adapter's exchange best effort and close the
carrier, keeping the caller-visible failure as the primary one. A close or abandon that throws here
is set aside, the way the buffered exception paths keep their original error. -/
private def abandonStream (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) (source : CarrierStream Error) : IO Unit := do
  try
    source.close
  catch _ => pure ()
  try
    pool.closeCarrier origin connection
  catch _ => pure ()

/-- Pull one piece from a pooled stream and maintain its completion state. A typed adapter failure
or a thrown exception abandons the exchange and closes the carrier before the failure reaches the
caller. The count of delivered body bytes is kept for the completion decision instead of the bytes
themselves. -/
private def pullStream (pool : Pool Connection Error) (origin : Option Origin)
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
        state.set { current with finished := true }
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
private def stopStream (pool : Pool Connection Error) (origin : Option Origin)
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
      pool.closeOnThrow origin connection error
    pool.closeCarrier origin connection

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
response head, the adapter's post-drain veto, and then the origin bucket or a close, exactly as in
`send`. Closing the handle before completion abandons the exchange and closes the carrier without
releasing it. A start failure, a typed read failure, or a thrown exception closes the carrier once
and leaves the caller with the original failure.

The returned value is the operation-only `Stream` record: its `head`, its `read?`, and its
`close`, and nothing about the pool, the connection, the carrier source, or the stream state. The
pool hands the record out and never takes one back, so a caller cannot use a `Stream`, whether
returned here or built itself, to change the ownership or reuse disposition of a carrier. -/
def sendStream (pool : Pool Connection Error) (request : Request) :
    IO (Except Error (Stream Error)) := do
  let origin := Origin.ofUrl? request.url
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
          pool.closeOnThrow origin connection error
      match opened with
      | .error error => do
          pool.closeCarrier origin connection
          pure (.error error)
      | .ok source => do
          let state ← IO.mkRef ({} : StreamState)
          pure (.ok {
            head := source.head
            read? := pullStream pool origin connection request source state
            close := stopStream pool origin connection source state })

/-- Decide reuse for a completed buffered response and return it: the generic decision, the
adapter's post-drain veto, and then either the carrier's origin bucket or a close. The carrier is
locally owned on entry and every path transfers it before returning. A veto preserves the
completed response unless a hook raises an exception.

The generic reuse decision runs before the adapter's `reusable?` is read, and only a positive
generic decision reaches that check. An `.ok false` answer closes the carrier, an `.error` answer
closes it and reports that exact diagnostic through the close-failure sink, and an `.ok true`
answer releases the carrier only when the request has a canonical origin. A request with no
canonical origin releases nothing, and an `.error` answer for it has no origin to name in the
sink, so that diagnostic is discarded; the supported adapters refuse such a request before a
carrier is opened. -/
private def settleBuffered (pool : Pool Connection Error) (origin : Option Origin)
    (connection : Connection) (request : Request) (response : Response) : IO Response := do
  if reusableResponse request response then
    let probed : Except Error Bool ←
      try do
        pool.carrier.reusable? connection
      catch error =>
        pool.closeOnThrow origin connection error
    match probed with
    | .ok true =>
        match origin with
        | some origin => pool.releaseIdle origin connection
        | none => pool.closeCarrier none connection
        pure response
    | .ok false =>
        pool.closeCarrier origin connection
        pure response
    | .error probeError => do
        pool.closeCarrier origin connection
        match origin with
        | some origin => pool.config.onCloseFailure origin probeError
        | none => pure ()
        pure response
  else do
    pool.closeCarrier origin connection
    pure response

/-- Carry one exchange through the pool: acquire a carrier for the request's canonical origin,
drain one response, decide reuse from the request and response, apply the adapter's post-drain
veto, and either return the carrier to its origin bucket or close it. A transport failure
closes the carrier it was using and is returned unchanged. An operation that throws while the
carrier is still locally owned — the exchange, the adapter's `reusable?`, or the release-time
clock — closes the carrier once and then rethrows that exact error, even when the close or its
hook raises, so cleanup cannot replace what the caller observed.

This is the legacy whole-response route and it is unbounded: the adapter assembles and returns the
whole body however many bytes it holds. A caller that needs a bound uses `sendBounded`. -/
def send (pool : Pool Connection Error) (request : Request) :
    IO (Except Error Response) := do
  let origin := Origin.ofUrl? request.url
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
          pool.closeOnThrow origin connection error
      match exchanged with
      | .error error => do
          pool.closeCarrier origin connection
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
      let origin := Origin.ofUrl? request.url
      match ← pool.acquire request origin with
      | .error error => pure (.error (.error error))
      | .ok connection =>
          let exchanged : Except (BoundedFailure Error) Response ←
            try do
              exchangeBounded limit connection request
            catch error =>
              pool.closeOnThrow origin connection error
          match exchanged with
          | .error (.error error) => do
              pool.closeCarrier origin connection
              pure (.error (.error error))
          | .error .cannotEnforceBodyBound => do
              pool.closeCarrier origin connection
              pure (.error .cannotEnforceBodyBound)
          | .ok response => do
              let settled ← pool.settleBuffered origin connection request response
              pure (.ok settled)

/-! ## Multiplexed streams -/

/-- The effective stream capacity for one origin: the smaller of the pool's configured bound and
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
private def admissionFor (pool : Pool Connection Error) (origin : Origin) :
    IO (Std.Mutex Unit) := do
  pool.state.atomically do
    let state ← get
    match State.findAdmission? state origin with
    | some mutex => pure mutex
    | none =>
        let mutex ← Std.Mutex.new ()
        set (State.installAdmission state origin mutex)
        pure mutex

/-- Run `action` while holding `origin`'s admission mutex. The mutex is per origin, so a slow
adapter start for one origin blocks no other origin's admissions, and it is never held together
with the pool-wide state lock: every state transition inside `action` takes that lock itself. -/
private def withAdmission (pool : Pool Connection Error) (origin : Origin)
    (action : IO α) : IO α := do
  let admission ← pool.admissionFor origin
  admission.mutex.lock
  try
    action
  finally
    admission.mutex.unlock

/-- Give back one admission reservation taken on `origin`'s connection `generation`, without
admitting a request. The caller uses this when a queued request was retired before it could
occupy its slot or when the adapter refused the stream. A reservation whose generation was
replaced is left alone, so stale work cannot change the replacement's accounting. Returns the
connection when the entry is now empty and was removed, so the caller can close it outside the
state lock. -/
private def unclaim (pool : Pool Connection Error) (origin : Origin) (generation : Nat) :
    IO (Option Connection) := do
  pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure none
    | some entry =>
      let active := entry.active - 1
      if active == 0 && entry.queue.isEmpty then
        let (next, removed) := State.removeMuxGeneration state origin generation
        set next
        pure (removed.map fun entry => entry.connection)
      else
        set (State.updateMuxGeneration state origin generation fun current =>
          { current with active := active })
        pure none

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

/-- Admit queued requests for `origin`'s connection `generation` while the effective capacity
allows, oldest first. The caller holds the origin's admission mutex, so only one adapter start is
in flight for the origin at a time and queued submissions reach the adapter in dequeue order even
when the state lock is released for the adapter call. A request retired by a caller signal before
the adapter is invoked is skipped without spending its slot. A request signalled while its
adapter submission is in flight keeps that caller signal as its terminal outcome; the raw stream
is cancelled and the reservation returned, and the adapter's own failure never overwrites the
signal. When the last stream ends and no request waits, the connection is removed and closed. -/
private partial def admitQueued (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Origin) (generation : Nat)
    (wrap : StreamHandle Error → IO (StreamHandle Error)) : IO Unit := do
  let connection? ← pool.state.atomically do
    let state ← get
    pure ((State.findMuxGeneration? state origin generation).map fun entry => entry.connection)
  match connection? with
  | none => pure ()
  | some connection =>
    let peer ← multiplex.maxConcurrentStreams? connection
    let step : AdmissionStep Connection Error ← pool.state.atomically do
      let state ← get
      match State.findMuxGeneration? state origin generation with
      | none => pure .done
      | some entry =>
        if !hasCapacity (pool.effectiveCapacity peer) entry.active then
          pure .done
        else
          match entry.queue with
          | [] =>
              if entry.active == 0 then
                let (next, removed) := State.removeMuxGeneration state origin generation
                set next
                match removed with
                | some entry => pure (.close entry.connection)
                | none => pure .done
              else
                pure .done
          | pending :: rest =>
              set (State.updateMuxGeneration state origin generation fun current =>
                { current with active := current.active + 1, queue := rest })
              pure (.claimed entry.connection pending)
    match step with
    | .done => pure ()
    | .close connection => pool.closeCarrier (some origin) connection
    | .claimed connection pending =>
        let claimed ← pending.cell.status.atomically do
          let status ← get
          match status with
          | .waiting => set (.opening : PendingStatus Error); pure true
          | _ => pure false
        if !claimed then
          -- The request was retired while it waited. Its reservation is returned and the next
          -- queued request is considered.
          match ← pool.unclaim origin generation with
          | some connection => pool.closeCarrier (some origin) connection
          | none => pool.admitQueued multiplex origin generation wrap
        else
          let opened : Except (StreamFailure Error) (StreamHandle Error) ←
            try
              match ← multiplex.openStream connection pending.request with
              | .error error => pure (.error (.transport error))
              | .ok handle => pure (.ok handle)
            catch error => pure (.error (.adapterFailure (toString error)))
          match opened with
          | .error failure => do
              -- A caller signal set while the adapter was submitting stays terminal; only a
              -- request still opening is retired with the adapter's own failure.
              pending.cell.status.atomically do
                let status ← get
                match status with
                | .opening => set (.retired failure : PendingStatus Error)
                | _ => pure ()
              pending.cell.ready.notifyAll
              match ← pool.unclaim origin generation with
              | some connection => pool.closeCarrier (some origin) connection
              | none => pool.admitQueued multiplex origin generation wrap
          | .ok handle =>
              -- The handle the queue installs is the pool's wrapper, so the caller's terminal
              -- observation of the admitted stream returns the reservation exactly as a directly
              -- admitted stream does.
              let wrapped ← wrap handle
              let install : InstallDecision Error ← pending.cell.status.atomically do
                let status ← get
                match status with
                | .opening => set (.opened wrapped : PendingStatus Error); pure .installed
                | .retired failure => pure (.signalled failure)
                | .waiting | .opened _ =>
                    -- The claim left this cell `opening`, and only a caller signal or this
                    -- installation leaves that status, so neither arm is reachable.
                    pure (unreachable!)
              pending.cell.ready.notifyAll
              match install with
              | .installed =>
                  -- Capacity may still remain for another queued request.
                  pool.admitQueued multiplex origin generation wrap
              | .signalled failure =>
                  -- The caller signalled while the adapter was opening the stream: forward that
                  -- exact signal to the raw stream, keep the caller's terminal outcome, and
                  -- return the reservation. The wrapper's release is not used here because it was
                  -- never installed.
                  forwardPendingSignal origin generation handle failure
                  match ← pool.unclaim origin generation with
                  | some connection => pool.closeCarrier (some origin) connection
                  | none => pool.admitQueued multiplex origin generation wrap

/-- Release one admitted stream's slot taken on `origin`'s connection `generation` and admit the
next queued request when capacity allows. The slot is returned under the state lock first, so a
concurrent fresh submission sees the queue rather than the freed slot; admission then runs under
the origin's admission mutex, so a freed slot cannot start a newer request ahead of one already
queued and no adapter start interleaves with another. A release whose generation was replaced
changes no accounting. When the last stream ends and no request waits, the connection leaves the
pool and is closed outside the state lock and the admission mutex. -/
private def releaseAndAdmit (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Origin) (generation : Nat)
    (wrap : StreamHandle Error → IO (StreamHandle Error)) : IO Unit := do
  let target? ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure none
    | some entry =>
      let active := entry.active - 1
      if active == 0 && entry.queue.isEmpty then
        let (next, removed) := State.removeMuxGeneration state origin generation
        set next
        pure (removed.map fun entry => entry.connection)
      else
        set (State.updateMuxGeneration state origin generation fun current =>
          { current with active := active })
        pure none
  match target? with
  | some connection => pool.closeCarrier (some origin) connection
  | none =>
      pool.withAdmission origin do
        pool.admitQueued multiplex origin generation wrap

/-- Wrap an admitted transport handle so its first terminal observation returns the pool's
reservation on `generation`. `await`, `cancel`, and `deadline` each release once; a second
observation through the same wrapper changes no accounting. A release for a connection that was
replaced does nothing, so the wrapper cannot alter a later entry's active count. -/
private partial def wrapStream (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Origin) (generation : Nat)
    (handle : StreamHandle Error) : IO (StreamHandle Error) := do
  let released ← IO.mkRef false
  let wrap : StreamHandle Error → IO (StreamHandle Error) := fun next =>
    pool.wrapStream multiplex origin generation next
  let release : IO Unit := pool.releaseAndAdmit multiplex origin generation wrap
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

/-- Start a direct submission for `origin` while holding the origin's admission mutex. The
decision revalidates the connection generation, refuses to take a slot ahead of queued work, and
calls the adapter outside the state lock. An entry that was replaced before the decision is
reported as `retry`, never used with the stale connection; once the decision reserves a slot, that
reservation keeps the entry present for the rest of the adapter call, so the connection cannot be
replaced underneath it. A request that must wait joins the queue under `cell` and its handle
reports no identifier until admission. -/
private partial def startDirect (pool : Pool Connection Error)
    (multiplex : Multiplex Connection Error) (origin : Origin) (request : Request)
    (cell : PendingCell Error) (connection : Connection) (generation : Nat) :
    IO (StartOutcome Error) := do
  let peer ← multiplex.maxConcurrentStreams? connection
  let decision : OpenDecision Error ← pool.state.atomically do
    let state ← get
    match State.findMuxGeneration? state origin generation with
    | none => pure .missing
    | some entry =>
        if !entry.queue.isEmpty
            || !hasCapacity (pool.effectiveCapacity peer) entry.active then
          set (State.updateMuxGeneration state origin generation fun current =>
            { current with queue := current.queue ++ [{ request, cell }] })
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
        (fun handle => pool.wrapStream multiplex origin generation handle)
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
          | some connection => pool.closeCarrier (some origin) connection
          | none =>
              pool.admitQueued multiplex origin generation
                (fun handle => pool.wrapStream multiplex origin generation handle)
          pure (.failed failure)
      | .ok handle =>
          let wrapped ← pool.wrapStream multiplex origin generation handle
          -- A queue may have grown while the adapter was submitting; drain what remaining
          -- capacity admits, oldest first.
          pool.admitQueued multiplex origin generation
            (fun next => pool.wrapStream multiplex origin generation next)
          pure (.opened wrapped)

/-- Find or open the one multiplexed connection the pool keeps for `origin`, returning the
connection and its entry generation together. Two callers that race to install the first
connection both acquire one; the loser's connection is closed and the winner is used, so the pool
never keeps two records for one origin. A reservation taken against the returned pair is
validated against that generation before the adapter is called. -/
private def ensureMuxConnection (pool : Pool Connection Error) (origin : Origin)
    (request : Request) : IO (Except (StreamFailure Error) (Connection × Nat)) := do
  let existing ← pool.state.atomically do
    let state ← get
    pure ((State.findMux? state origin).map fun entry => (entry.connection, entry.generation))
  match existing with
  | some pair => pure (.ok pair)
  | none =>
      match ← pool.carrier.acquire request with
      | .error error => pure (.error (.transport error))
      | .ok opened =>
          let installed ← pool.state.atomically do
            let state ← get
            match State.findMux? state origin with
            | some entry => pure ((some (entry.connection, entry.generation), 0))
            | none =>
                let (generation, state) := State.installFreshMux state origin opened
                set state
                pure (none, generation)
          let winner? := installed.1
          let generation := installed.2
          match winner? with
          | none => pure (.ok (opened, generation))
          | some pair =>
              pool.closeCarrier (some origin) opened
              pure (.ok pair)

/-- Submit `request` as one stream over the pool's multiplexed connection for its canonical
origin and return its handle without waiting for the response. A request joins the origin's FIFO
queue when an older request is already queued or when the effective capacity, the smaller of
`Config.maxConcurrentStreamsPerOrigin` and the peer's `MAX_CONCURRENT_STREAMS`, is full; the
queued handle reports no stream identifier until admission, and `cancel` or `deadline` retires it
before any request octet is written. Admission for one origin is serialized, so queued submissions
reach the adapter in queue order, and every reservation, claim, and release carries the connection
generation it was taken on. Each terminal observation releases its slot, and the next queued
request is admitted in order. A carrier without `multiplex?`, or a request whose URL has no
canonical origin, is refused with `StreamFailure.unsupported`; the legacy `send`, `sendBounded`,
and `sendStream` routes are untouched and remain exclusive. -/
partial def openStream (pool : Pool Connection Error) (request : Request) :
    IO (Except (StreamFailure Error) (StreamHandle Error)) := do
  match pool.carrier.multiplex? with
  | none => pure (.error .unsupported)
  | some multiplex =>
      match Origin.ofUrl? request.url with
      | none => pure (.error .unsupported)
      | some origin =>
          match ← pool.ensureMuxConnection origin request with
          | .error failure => pure (.error failure)
          | .ok (connection, generation) => do
              let peer ← multiplex.maxConcurrentStreams? connection
              let cell ← PendingCell.new
              let decision : OpenDecision Error ← pool.state.atomically do
                let state ← get
                match State.findMuxGeneration? state origin generation with
                | none => pure .missing
                | some entry =>
                    if !entry.queue.isEmpty
                        || !hasCapacity (pool.effectiveCapacity peer) entry.active then
                      set (State.updateMuxGeneration state origin generation fun current =>
                        { current with queue := current.queue ++ [{ request, cell }] })
                      pure (.queued cell)
                    else
                      pure .start
              match decision with
              | .missing => pool.openStream request
              | .queued cell => pure (.ok cell.handle)
              | .start =>
                  match ← pool.withAdmission origin
                      (pool.startDirect multiplex origin request cell connection generation) with
                  | .opened handle => pure (.ok handle)
                  | .failed failure => pure (.error failure)
                  | .retry => pool.openStream request

/-- The pool as a session transport. The session driver sees one send per exchange and keeps
owning retry, redirect and trace decisions. This transport is `IO`-typed like the pool behind it:
a caller whose own runtime is another monad does not obtain a transport in that effect, it lifts
the whole run through `Http.Session.Session.runIO`. The pool neither observes nor stores the
caller's runner, and a carrier adapter that holds its own executor keeps holding it.

`send` remains the unbounded legacy route. `sendBounded?` is present exactly when the carrier
supplies `exchangeBounded?`, and it forwards to `Pool.sendBounded`, so a bounded session run
over a carrier without that capability refuses with `BoundedFailure.cannotEnforceBodyBound`
instead of using the legacy route. `openStream?` is present exactly when the carrier supplies
the multiplexed `multiplex?` capability, and it forwards to `Pool.openStream`; a session asked
for a stream from a carrier without it refuses instead of using a whole-response exchange. -/
def toTransport (pool : Pool Connection Error) : Http.Session.Transport Error :=
  { send := pool.send
    sendBounded? :=
      match pool.carrier.exchangeBounded? with
      | none => none
      | some _ => some fun limit request => pool.sendBounded request limit
    openStream? :=
      match pool.carrier.multiplex? with
      | none => none
      | some _ => some pool.openStream }

end Pool

end Http.Session

/-
  A pool of reusable connections, keyed by canonical origin.

  The pool sits behind the `Http.Session.Transport` seam, so the session driver keeps deciding
  retry, redirect and trace behaviour while the pool decides which carrier carries one exchange.
  It imports no runtime adapter: an adapter supplies the four operations below, and the pool
  owns the origin key, the idle cache, and the reuse gate.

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
  `Std.Mutex`, the expiry clock and the close-failure sink are `IO` seams, and an adapter's four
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
  /-- What to do with a close failure the adapter reports for a carrier the pool is dropping: a
  typed close failure or the adapter's close note. The default discards the diagnostic; a
  deployment that needs close failures visible supplies a logging sink here. A hook that returns
  normally changes no exchange outcome, while an exception it raises follows ordinary `IO`
  semantics. -/
  onCloseFailure : Origin → Error → IO Unit := fun _ _ => pure ()

/-- The adapter operations a pool drives. Each operation belongs to the adapter because only it
knows how to open, exchange over, drain, inspect and close its own carrier type. -/
structure Carrier (Connection Error : Type) where
  /-- Open a fresh carrier for `request`'s origin. -/
  acquire : Request → IO (Except Error Connection)
  /-- Carry one exchange over an idle carrier and return the whole response after the response
  body has been fully drained. -/
  exchange : Connection → Request → IO (Except Error Response)
  /-- The adapter's post-drain eligibility check. It may veto reuse but never authorize it. `.ok
  true` permits the carrier's retention, `.ok false` vetoes it, and `.error error` vetoes it too:
  the pool closes the carrier and reports that exact error through `Config.onCloseFailure` under
  the carrier's canonical origin. -/
  reusable? : Connection → IO (Except Error Bool)
  /-- Close a carrier the pool no longer retains. `none` is a clean close; `some error` is a typed
  close failure or the adapter's close note. -/
  close : Connection → IO (Option Error)

/-! ## Idle state -/

/-- One idle carrier and the clock reading at which it was returned. The entry expires once
`now - since` reaches `Config.idleTtlMs`. -/
private structure Idle (Connection : Type) where
  connection : Connection
  since : Nat

/-- The pool's guarded state: one list of idle carriers per canonical origin. -/
private structure State (Connection : Type) where
  buckets : List (Origin × List (Idle Connection)) := []

namespace State

/-- Add `entry` at the end of `origin`'s bucket, preserving release order. -/
private def addIdle (state : State Connection) (origin : Origin) (entry : Idle Connection) :
    State Connection :=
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
private def takeIdle (state : State Connection) (origin : Origin) :
    Option (Idle Connection) × State Connection :=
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
private def expireIdle (state : State Connection) (origin : Origin) (now idleTtlMs : Nat) :
    List (Idle Connection) × State Connection :=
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
private def idleCount (state : State Connection) (origin : Origin) : Nat :=
  match state.buckets.find? (fun (key, _) => key == origin) with
  | some (_, entries) => entries.length
  | none => 0

/-- Remove from every origin bucket the entries whose `now - since` has reached `idleTtlMs`,
returning the removed `(origin, connection)` pairs in bucket and release order. A bucket left with
no entry is removed, the way `takeIdle` removes a bucket whose last entry it takes; every live
entry stays in its bucket and in its order. `Nat` subtraction saturates, so a clock reading below
an entry's stamp leaves it live unless `idleTtlMs` is `0`. -/
private def sweep (state : State Connection) (now idleTtlMs : Nat) :
    List (Origin × Connection) × State Connection :=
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
  /-- The idle buckets, guarded by one mutex. -/
  private state : Std.Mutex (Pool.State Connection)

namespace Pool

/-- Build an empty pool. -/
def new (config : Config Error) (carrier : Carrier Connection Error) :
    IO (Pool Connection Error) := do
  let state ← Std.Mutex.new ({} : State Connection)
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

/-- The body state a completed response leaves. A no-body framing is complete only when the
response delivered no bytes: bytes under a no-body framing contradict the framing, so they fail
closed. A fixed-length body must have delivered no more than its declared length, and it still
has work to do while the delivered bytes are short; a chunked body is complete because the
carrier returned only after the terminal chunk; a close-delimited body is reported as such for
the policy to refuse. `none` is a body that contradicts its framing, which fails closed before
the policy runs. -/
private def bodyState? : Http.Wire.BodyFraming → ByteArray →
    Option Http.Policy.Reuse.BodyState
  | .noBody, body =>
      if body.isEmpty then
        some .noBody
      else
        none
  | .fixed declared, body =>
      if body.size == declared then
        some (.fixed 0)
      else if body.size < declared then
        some (.fixed (declared - body.size))
      else
        none
  | .chunked, _ => some (.chunked true)
  | .untilClose, _ => some .untilClose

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

/-- Carry one exchange through the pool: acquire a carrier for the request's canonical origin,
drain one response, decide reuse from the request and response, apply the adapter's post-drain
veto, and either return the carrier to its origin bucket or close it. A transport failure
closes the carrier it was using and is returned unchanged. An operation that throws while the
carrier is still locally owned — the exchange, the adapter's `reusable?`, or the release-time
clock — closes the carrier once and then rethrows that exact error, even when the close or its
hook raises, so cleanup cannot replace what the caller observed.

The generic reuse decision runs before the adapter's `reusable?` is read, and only a positive
generic decision reaches that check. An `.ok false` answer closes the carrier, an `.error` answer
closes it and reports that exact diagnostic through the close-failure sink, and an `.ok true`
answer releases the carrier only when the request has a canonical origin. A request with no
canonical origin releases nothing, and an `.error` answer for it has no origin to name in the
sink, so that diagnostic is discarded; the supported adapters refuse such a request before a
carrier is opened. A veto preserves the completed response unless a hook raises an exception. -/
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
                pure (.ok response)
            | .ok false =>
                pool.closeCarrier origin connection
                pure (.ok response)
            | .error probeError => do
                pool.closeCarrier origin connection
                match origin with
                | some origin => pool.config.onCloseFailure origin probeError
                | none => pure ()
                pure (.ok response)
          else do
            pool.closeCarrier origin connection
            pure (.ok response)

/-- The pool as a session transport. The session driver sees one send per exchange and keeps
owning retry, redirect and trace decisions. This transport is `IO`-typed like the pool behind it:
a caller whose own runtime is another monad does not obtain a transport in that effect, it lifts
the whole run through `Http.Session.Session.runIO`. The pool neither observes nor stores the
caller's runner, and a carrier adapter that holds its own executor keeps holding it. -/
def toTransport (pool : Pool Connection Error) : Http.Session.Transport Error :=
  { send := pool.send }

end Pool

end Http.Session

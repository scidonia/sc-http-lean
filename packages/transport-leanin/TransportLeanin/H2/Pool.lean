/-
  The pinned HTTP/2 route as a multiplexed carrier for the generic session pool.

  `TransportLeanin.H2.Carrier` exposes one live `Connection` over a plain TCP connection opened
  through `LeanIn.Net.Tcp.PinnedClient`. This module supplies that connection type to
  `Http.Session.Pool` as a `Carrier Connection Error` whose multiplexed capability is supplied by
  the H2 multiplexer behind the connection: `acquire` connects the pinned route for the request's
  origin, `multiplex?` reads the peer's `MAX_CONCURRENT_STREAMS` from the multiplexer and submits
  each stream through `Connection.submit`, and `close` maps to `Connection.close`. The route is
  **cleartext h2c prior-knowledge only**: a request whose scheme is not `http` is refused by
  `TransportLeanin.H2.connect` before a socket is made, and TLS is outside this module's boundary.

  ## Route exclusivity

  `exchange` refuses every call: the pinned route delivers whole responses only through the
  multiplexed `openStream` capability, and the two routes use separate connection records by
  design. The pool keys multiplexed connections per `Key`: the canonical origin plus the owner
  token in `perOwner` mode, and the canonical origin only in `shared` mode. It owns each
  connection through its mux generations, and `Pool.Config.muxIdleTtlMs` controls its lifecycle:
  the default `0` removes and closes the connection immediately when its active stream count
  reaches zero, while a positive value retains the idle entry until the pool evicts and closes it
  on lazy reuse or `sweep`. Stream handles are owner-bound and re-observe the owner lane at every
  operation. The carrier supplies an await-only multiplex capability and refuses duplex and
  subscription streams typed with `unsupportedKind` before any acquire. `reusable?` answers
  `.ok false` so an idle-bucket retention decision can never retain a pinned H2 connection. The
  pool's buffered `send`, `sendBounded`, and `sendStream` routes therefore never carry an
  exchange over this carrier; a caller uses `Http.Session.Pool.toTransport` / `Pool.openStream`
  (hence `Http.Session.Session.openStream`) instead. The local refusal is reported on the
  adapter's typed channel as `Error.protocolFailed (.invalidRequestBody detail)`, the same class
  the pinned carrier uses for a local request refusal, with the detail naming the exclusivity.

  ## Stream handle adaptation

  `Connection.submit` returns the std `Http.H2.StreamHandle`; the adapter wraps it as an
  `Http.Session.StreamHandle Error`:

  * `streamId?` reports `some handle.streamId`, the concrete identifier already allocated by the
    multiplexer;
  * `await` calls `Connection.await`, which runs the blocking handle await on the connection's
    blocking pool while the owner loop pumps the relays, and maps the outcome: a
    `Http.H2.Result` is assembled into `Http.Response` with version `HTTP/2` (`major := 2`), its
    status, headers and concatenated body octets; the adapter's `Error.protocolFailed .cancelled`
    becomes `StreamFailure.cancelled`, `Error.protocolFailed .deadlineExpired` becomes
    `StreamFailure.deadline`, and every other adapter error (carrier transport, connection, HTTP/2
    protocol, HPACK, or request-framing refusal under the carrier's failure table) becomes
    `StreamFailure.transport error`. This std pool path leaves the assembled response's defaulted
    `trailers` field empty; the client facade's `.streaming` path preserves a result's
    `trailers`;
  * `cancel` and `deadline` forward to `Connection.cancel` and `Connection.deadline`; a typed
    failure from that signal is thrown as an `IO.Error` naming the operation and the adapter error,
    because the session handle's signal operations carry no typed failure channel;
  * `unprocessed?` is left at its default `false`. The pinned route keeps no replay point and
    exposes no `REFUSED_STREAM` / GOAWAY proof on this handle: the carrier's `Error` channel
    represents a protocol reset or GOAWAY as `receiveFailed` with rendered detail, so no failure
    can prove the peer left the request unprocessed. A caller must not replay a refused stream
    from this handle as unprocessed.

  ## Topology decision: the owner-lane shape

  `Http.H2.Multiplexer` is Std.Async/IO-shaped over an IO `Http.H2.Carrier`: its reader is an OS
  task that loops on `Carrier.read`, its writes are synchronous IO calls, and its blocking awaits
  wait on a condvar. LeanIn's pinned client is owner-lane-affine: the lane that connected its
  handle owns every later read, write and close, and the caller's carrier loop is driven only
  while a `Runtime.runOn` program is outstanding. Two shapes are rejected by that:

  * a per-call `runOn` bridge for carrier read and write from the multiplexer's reader task would
    put two concurrent drivers on one caller-owned loop, which the runtime refuses; and
  * parking the driving thread on a Std condvar completion cell stops the pump, so the relays can
    never move a byte.

  The chosen shape is the owner-lane relay topology supplied by `TransportLeanin.H2.Carrier`: a
  lane child parked on `PinnedClient.recv?` pushes inbound chunks into the inbound mailbox, a lane
  child parked on a `LeanIn.Task.Sync.Channel` receive calls `PinnedClient.sendAll`, and blocking
  interactions — `Multiplexer.new`'s synchronous handshake and handle awaits — run on
  `BlockingPool` jobs waited for through `spawnBlockingE` while the `runOn` program is parked.
  The rejected alternative — a dedicated carrier thread via `startCarriersFrom` plus foreign
  reply-cell dispatch for every operation — is workable but adds a second concurrency discipline;
  this module uses the owner-lane shape.

  ## Driver precondition

  The caller drives everything from the owner thread inside `Runtime.withCarrierLoop`. Every
  operation is issued through a `Runtime.runOn`-shaped entry point against that same caller-owned
  carrier loop and executor: `connect`, `Connection.submit`, `Connection.await`,
  `Connection.cancel`, `Connection.deadline` and `Connection.close` each run one `runOn` program on
  that loop. Every carrier operation stays on that loop's owner lane, and every await parks inside
  the `runOn` program so the loop is pumped for the whole wait. The loop must be the one the
  calling thread created with `withCarrierLoop`; the caller must issue every operation on the
  returned connection — including every later submit, await, cancel, deadline and close — from that
  same owner thread while the loop is alive. A connection or a handle that outlives the
  `withCarrierLoop` continuation has no driver and its operations cannot complete. This is the same
  documented precondition `TransportLeanin.pooledPool` carries.

  This module is imported directly (`import TransportLeanin.H2.Pool`); the package facade does not
  re-export it.
-/
import Http.Session.Pool
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Sched.LaneProvenance
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.H2.Carrier

namespace TransportLeanin.H2

open Http

/-! ## Result and failure adaptation -/

/-- Assemble the whole response the session handle reports from a completed HTTP/2 result. This
std pool path leaves the response's defaulted `trailers` field empty; the client facade's
`.streaming` path preserves `result.trailers`. -/
private def resultToResponse (result : Http.H2.Result) : Response :=
  { version := { major := 2, minor := none }
    status := result.status
    headers := result.headers
    body := result.body }

/-- Map the pinned carrier's terminal stream outcome onto the session handle's failure vocabulary.
The carrier reports a caller cancellation and a deadline as their own typed classes
(`Error.protocolFailed .cancelled` / `.deadlineExpired`), so those keep their distinct
`StreamFailure` constructors; every other typed error becomes `StreamFailure.transport`. -/
private def streamFailureOf : Error → Http.Session.StreamFailure Error
  | .protocolFailed .cancelled => .cancelled
  | .protocolFailed .deadlineExpired => .deadline
  | error => .transport error

/-- Forward one terminal signal whose session-handle contract carries no typed failure channel.
A typed refusal from the carrier is thrown rather than discarded. -/
private def signalUnit (operation : String) (outcome : Except Error Unit) : IO Unit :=
  match outcome with
  | .ok () => pure ()
  | .error error =>
      throw (IO.userError s!"TransportLeanin.H2: {operation} failed: {error.toString}")

/-- Wrap one submitted multiplexer handle as the session pool's stream handle. -/
private def adaptHandle (connection : Connection) (handle : Http.H2.StreamHandle) :
    Http.Session.StreamHandle Error :=
  { streamId? := pure (some handle.streamId)
    await := do
      match ← connection.await handle with
      | .error error => pure (.error (streamFailureOf error))
      | .ok result => pure (.ok (resultToResponse result))
    cancel := do
      signalUnit "cancelling the HTTP/2 stream" (← connection.cancel handle)
    deadline := do
      signalUnit "delivering the HTTP/2 stream deadline" (← connection.deadline handle) }

/-! ## Pool carrier -/

/-- The multiplexed-stream capability over a pinned H2 `Connection`: the peer's current
`MAX_CONCURRENT_STREAMS` read from the connection's multiplexer, and each request submitted through
`Connection.submit` with its handle adapted. -/
private def h2Multiplex : Http.Session.Pool.Multiplex Connection Error where
  maxConcurrentStreams? := fun connection =>
    Http.H2.Multiplexer.maxConcurrentStreams? connection.mux
  openStream := fun connection request => do
    match ← connection.submit request with
    | .error error => pure (.error error)
    | .ok handle => pure (.ok (adaptHandle connection handle))

/-- The pinned H2 route as an `Http.Session.Pool.Carrier`. `acquire` connects the pinned H2 route
for the request's origin (cleartext h2c over `http` only); `multiplex?` supplies the peer's
concurrent-stream limit and stream submission over the connection's multiplexer; `close` maps to
`Connection.close`; `reusable?` vetoes retention; and `exchange` refuses the legacy whole-response
route with `Error.protocolFailed (.invalidRequestBody detail)`, naming the route exclusivity.

Every carrier operation must be issued from the owner thread inside the caller's
`Runtime.withCarrierLoop` continuation, per the module's driver precondition. -/
def h2Carrier {cap : Nat} (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls) :
    Http.Session.Pool.Carrier Connection Error where
  acquire := fun request => connect config executor lp controls request
  exchange := fun _ _ => pure (.error (.protocolFailed (.invalidRequestBody
    "the pinned HTTP/2 pool carrier carries multiplexed streams only; the legacy whole-response exchange route is refused because the two routes use separate connection records")))
  reusable? := fun _ => pure (.ok false)
  close := fun connection => connection.close
  multiplex? := some h2Multiplex

/-- Observe the caller's owner worker at use time for `executor`/`lp`. At pinned LeanIn v0.23
there is no `Async.currentOwnerLane?` (leanin#249): on a driven lane this reads the public
`LeanIn.Sched.LaneProvenance.currentLane?` pair and pairs `Executor.ownerInstanceId executor` with
the normalized worker index; on `lp`'s owning thread inside `withCarrierLoop` it reads the public
`lp.ownerTid?`/`Runtime.Io.ownsCarrierLoop` and names worker 0 of that executor, matching the
route's owner-lane homing. It never uses `Ctx.worker?` (scheduling metadata, not identity). -/
def currentOwnerLane? {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) : IO (Option Http.Session.OwnerToken) := do
  let tid := (← IO.getTID).toNat
  let instanceId := LeanIn.Sched.Executor.ownerInstanceId executor
  let isCarrierOwner : IO Bool := do
    match ← lp.ownerTid? with
    | some owner => pure (owner == tid && (← LeanIn.Runtime.Io.ownsCarrierLoop))
    | none => pure false
  if ← isCarrierOwner then
    pure (some (Http.Session.OwnerToken.ofWorker instanceId 0))
  else
    match ← LeanIn.Sched.LaneProvenance.currentLane? with
    | some (laneInstance, index) =>
        if laneInstance == instanceId then
          pure (some (Http.Session.OwnerToken.ofWorker instanceId index))
        else
          pure none
    | none => pure none

/-- The `Http.Session.OwnerLane` observation built from `currentOwnerLane?`. -/
def ownerLane {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) : Http.Session.OwnerLane :=
  { current? := currentOwnerLane? executor lp }

/-- The pinned H2 pool as an `Http.Session.Pool.Pool`. The pool keys multiplexed connections per
`Key`: the canonical origin plus the owner token in `perOwner` mode, and the canonical origin
only in `shared` mode. It owns each connection through its mux generations, and
`Pool.Config.muxIdleTtlMs` controls its lifecycle: the default `0` removes and closes the
connection immediately when its active stream count reaches zero, while a positive value retains
the idle entry until the pool evicts and closes it on lazy reuse or `sweep`. The carrier supplies
an await-only multiplex capability that serves `openStream?` through
`Http.Session.Pool.toTransport` / `Http.Session.Session.openStream`, and refuses duplex and
subscription streams typed with `unsupportedKind`; its buffered routes have no exchange
implementation on this carrier (`exchange` refuses). Stream handles are owner-bound and re-observe
the owner lane at every operation. The caller supplies the carrier loop it owns and the executor
whose worker drives it, and must drive every operation from the loop's owner thread inside the
same `Runtime.withCarrierLoop` continuation. When `Config.ownerLane?` is `none`, this function
injects `some (ownerLane executor lp)`, so the default `perOwner` mode partitions connections per
observed worker with exactly one connection per key; a pool config whose `ownerLane?` stays
`none` uses the implicit session-owner fallback token. -/
def h2Pool {cap : Nat} (poolConfig : Http.Session.Pool.Config Error) (config : Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls) :
    IO (Http.Session.Pool Connection Error) :=
  let poolConfig :=
    match poolConfig.ownerLane? with
    | some _ => poolConfig
    | none => { poolConfig with ownerLane? := some (ownerLane executor lp) }
  Http.Session.Pool.new poolConfig (h2Carrier config executor lp controls)

end TransportLeanin.H2

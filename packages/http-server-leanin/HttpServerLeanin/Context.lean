/-
  The caller-owned runtime resources one serving loop exposes to its handlers.

  A `ServerContext` names the loop and executor the caller created with
  `LeanIn.Runtime.withCarrierLoop`, and the one client pool built by `TransportLeanin.pooledPool`
  for that same loop and executor. Its constructor is private to this module, so a context is
  built only by `ServerContext.create`, which creates the pool over the loop and executor it is
  given; the package creates neither the loop nor its executor. The caller owns the lifetime of
  the loop, the executor, the listener, the context, and the pool, and keeps all of them inside
  the `withCarrierLoop` continuation, because every pool operation runs on that loop.
-/
import Http.Session.Pool
import LeanIn.Runtime.Basic
import TransportLeanin.Pool

namespace HttpServerLeanin

/-- The client pool a serving loop carries, over the LeanIn adapter's carrier and error types. -/
abbrev ClientPool := Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error

/-- The caller-owned runtime resources of one serving loop. Every connection operation and the
handler's client pool use `loop` and `executor`; `pool` is the one built for that same pair. The
constructor is private, so a context cannot pair a loop and executor with a pool built for
another loop. -/
structure ServerContext (cap : Nat) where
  private mk ::
  /-- The carrier loop the caller created with `Runtime.withCarrierLoop`. -/
  loop : LeanIn.Runtime.Io.CarrierLoop
  /-- The executor whose worker drives `loop`. -/
  executor : LeanIn.Runtime.Executor cap
  /-- The one client pool built with `TransportLeanin.pooledPool` for `loop` and
  `executor`. -/
  pool : ClientPool

/-- Build the context of the caller's active loop: the client pool is built with
`TransportLeanin.pooledPool` over exactly that loop and executor, so the context cannot name
a pool that belongs to another pair.

The caller passes the loop it created with `Runtime.withCarrierLoop`, the executor whose worker
drives it, the pool's configuration, the adapter's `TransportLeanin.Config`, and the `Controls`
factory its runtime requires. The caller keeps the context, its pool, and the loop inside the same
continuation, because every pool operation runs on that loop. -/
def ServerContext.create {cap : Nat} (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error)
    (config : TransportLeanin.Config) (controls : IO TransportLeanin.Controls) :
    IO (ServerContext cap) := do
  let pool ← TransportLeanin.pooledPool poolConfig config executor loop controls
  pure { loop := loop, executor := executor, pool := pool }

end HttpServerLeanin

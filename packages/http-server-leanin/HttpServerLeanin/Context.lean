/-
  The caller-owned runtime resources one serving loop exposes to its handlers.

  A `ServerContext` names the loop and executor the caller created with
  `LeanIn.Runtime.withCarrierLoop`, and the one client pool built by
  `TransportLeanin.sharedPooledPool` for that same loop and executor. Its constructor is private to
  this module, so a context is built only by `ServerContext.create`, which creates the pool over the
  loop and executor it is given; the package creates neither the loop nor its executor. The caller
  that created the loop owns the lifetime of the loop, the executor, the context, and the pool, and
  keeps all of them inside the `withCarrierLoop` continuation, because every pool
  operation is pinned to worker 0 of that executor and runs on that loop.

  The shared pool supports the supplied loop's owner and a caller that owns no carrier loop: an
  owner-thread call drives worker 0 and the loop only until the operation completes, and a loopless
  non-carrier caller hands the operation to worker 0's lane and waits for the reply while the
  application keeps worker 0 and the loop actively driven. A caller that owns a different loop is
  refused, and a LeanIn carrier worker is not a supported caller.
-/
import Http.Session.Pool
import LeanIn.Runtime.Basic
import TransportLeanin.Pool

namespace HttpServerLeanin

/-- The client pool a serving loop carries, over the LeanIn adapter's carrier and error types. -/
abbrev ClientPool := Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error

/-- The caller-owned runtime resources of one serving loop. Every connection operation and the
handler's client pool are pinned to worker 0 of `executor` and run on `loop`; `pool` is the one
built for that same pair. The constructor is private, so a context cannot pair a loop and executor
with a pool built for another loop. -/
structure ServerContext (cap : Nat) where
  private mk ::
  /-- The carrier loop the caller created with `Runtime.withCarrierLoop`. -/
  loop : LeanIn.Runtime.Io.CarrierLoop
  /-- The executor whose worker drives `loop`. -/
  executor : LeanIn.Runtime.Executor cap
  /-- The one client pool built with `TransportLeanin.sharedPooledPool` for `loop` and
  `executor`. -/
  pool : ClientPool

/-- Build the context of the caller's active loop: the client pool is built with
`TransportLeanin.sharedPooledPool` over exactly that loop and executor, so the context cannot name
a pool that belongs to another pair.

The caller passes the loop it created with `Runtime.withCarrierLoop`, the executor whose worker
drives it, the pool's configuration, the adapter's `TransportLeanin.Config`, and the `Controls`
factory its runtime requires. The supported callers are that loop's owner and a caller that owns
no carrier loop: an owner-thread call drives worker 0 and the loop only until the operation
completes, and a loopless non-carrier caller hands the operation to worker 0's lane and waits
while the application keeps worker 0 and the loop actively driven. A caller that owns a different
loop is refused, and a LeanIn carrier worker is not a supported caller. The owning caller keeps
the context, its pool, and the loop inside the same continuation, because every pool operation is
pinned to worker 0 of that executor and runs on that loop. -/
def ServerContext.create {cap : Nat} (loop : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error)
    (config : TransportLeanin.Config) (controls : IO TransportLeanin.Controls) :
    IO (ServerContext cap) := do
  let pool ← TransportLeanin.sharedPooledPool poolConfig config executor loop controls
  pure { loop := loop, executor := executor, pool := pool }

end HttpServerLeanin

/-
  The caller-owned runtime resources one serving loop exposes to its handlers.

  A `ServerContext` names the loop and executor the caller created with
  `LeanIn.Runtime.withCarrierLoop`, and the one client pool built by
  `TransportLeanin.Pool.pooledPool` for that same loop and executor. This package neither
  creates nor retires any of them; the caller keeps the listener, the context, the pool, and
  the loop inside the `withCarrierLoop` continuation.
-/
import Http.Session.Pool
import LeanIn.Runtime.Basic
import TransportLeanin.Pool

namespace HttpServerLeanin

/-- The client pool a serving loop carries, over the LeanIn adapter's carrier and error types. -/
abbrev ClientPool := Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error

/-- The caller-owned runtime resources of one serving loop. Every connection operation and the
handler's client pool use `loop` and `executor`; `pool` is the one built for that same pair. -/
structure ServerContext (cap : Nat) where
  /-- The carrier loop the caller created with `Runtime.withCarrierLoop`. -/
  loop : LeanIn.Runtime.Io.CarrierLoop
  /-- The executor whose worker drives `loop`. -/
  executor : LeanIn.Runtime.Executor cap
  /-- The one client pool built with `TransportLeanin.Pool.pooledPool` for `loop` and
  `executor`. -/
  pool : ClientPool

end HttpServerLeanin

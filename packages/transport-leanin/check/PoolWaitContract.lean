/-
  Behavior contract for the shared pool's raw-`IO.Error` rethrow at the public pool entry.

  Actor: a Lean caller using the public `TransportLeanin.sharedPooledPool` entry on its
  own carrier loop inside `Runtime.withCarrierLoop`, with a caller-supplied `Config.resolver`
  that is the only injected program and its own `HarnessClock` controls.

  Boundary: the public shared-pool call's outcome channel at the caller; the injected resolver
  program throws a raw `IO.Error` while the connect runs on the pinned lane, and the caller
  observes that exact error rethrown unchanged from the pool call.

  Scenario `pool-wait-raw-error-rethrown`: a request through `Http.Session.Pool.send` on a
  `sharedPooledPool` built over a resolver whose lookup action throws `IO.userError` with a
  fixed message. The resolver program is entered, and the caller observes the exact
  `IO.userError` with the same message, not a typed pool failure, a response, or a different
  error variant.

  Why: an injected step failure must reach the calling thread on its own IO channel unchanged
  rather than being replaced by the pool's typed failure channel.

  Each row opens its own `Runtime.withCarrierLoop` bound to its own `HarnessClock`, and the
  executable exits nonzero when any assertion fails.
-/
import TransportLeanin
import TransportLeanin.Pool
import Http.Session.Pool
import Http.Value
import LeanIn.Net.Resolver
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic

open Http
open TransportLeanin

namespace TransportLeaninPoolWaitContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool := do
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    IO.println s!"FAIL {label}: expected {repr expected}, got {repr actual}"
    pure false

def checkThat (label detail : String) (condition : Bool) : IO Bool := do
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    IO.println s!"FAIL {label}: {detail}"
    pure false

/-- The fixed message of the injected raw `IO.Error`; the observed and injected operands are
bound to this one value. -/
def injectedMessage : String :=
  "the injected resolver program threw this raw IO.Error"

/-- The request the shared pool acquires for: its URL renders and has a canonical origin, so
the acquire reaches the injected resolver before any carrier is built. -/
def poolWaitRequest : Request :=
  { method := .get
    url := { scheme := "http", host := "pool-wait.example", port := some 80, path := "/raw-error" } }

/-- The caller-supplied resolver program: it records entry and throws the injected raw error from
its lookup step. -/
def throwingResolver (entered : IO.Ref Bool) (error : IO.Error) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun _ _ => do
        entered.set true
        throw error⟩ }

/-- `pool-wait-raw-error-rethrown`: the caller observes the injected `IO.Error` rethrown
unchanged on its channel. -/
def rawErrorRethrownRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "pool-wait-raw-error-rethrown"
  let hc ← LeanIn.Runtime.HarnessClock.new
  let controls ← harnessControlsOf e hc
  let entered ← IO.mkRef false
  let injected : IO.Error := IO.userError injectedMessage
  let resolver := throwingResolver entered injected
  let config : Config :=
    { clientKind := .pinned
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
      resolver := resolver }
  let idleSince ← IO.mkRef (0 : Nat)
  let pool ← sharedPooledPool
    { maxIdlePerOrigin := 0, idleTtlMs := 0, now := idleSince.get }
    config e lp (pure controls)
  let outcome : Except IO.Error (Except Error Response) ←
    try pure (.ok (← Http.Session.Pool.send pool poolWaitRequest))
    catch error => pure (.error error)
  let mut ok := true
  ok := (← checkThat s!"{label}: the injected resolver program is entered"
    "the resolver lookup step did not run" (← entered.get)) && ok
  ok := (← match outcome with
    | .error error =>
        match error with
        | .userError actual =>
            checkEq
              s!"{label}: the caller observes the injected IO.userError message unchanged"
              injectedMessage actual
        | other =>
            checkThat
              s!"{label}: the caller observes the injected IO.userError message unchanged"
              s!"the pool call raised a different IO.Error variant: {toString other}" false
    | .ok (.error typed) =>
        checkThat
          s!"{label}: the caller observes the injected IO.userError message unchanged"
          s!"the pool call returned the typed failure {reprStr typed}" false
    | .ok (.ok response) =>
        checkThat
          s!"{label}: the caller observes the injected IO.userError message unchanged"
          s!"the pool call returned a response with status {response.status.code}" false) && ok
  ok := (← checkEq s!"{label}: the observed error renders as the injected error"
    (toString injected) (match outcome with
      | .error error => toString error
      | .ok _ => "<no raised IO.Error>")) && ok
  pure ok

def run : IO UInt32 := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let ok ← LeanIn.Runtime.withCarrierLoop fun lp => rawErrorRethrownRow lp e
  LeanIn.Runtime.Io.stop
  IO.println (if ok then
    "PASS transport-leanin-pool-wait-contract: all assertions passed"
  else
    "FAIL transport-leanin-pool-wait-contract: one or more assertions failed")
  pure (if ok then 0 else 1)

end TransportLeaninPoolWaitContract

def main : IO UInt32 := TransportLeaninPoolWaitContract.run

/-
  Behavior contract for the connect-side resolution race at the public connect entry.

  Actor: a Lean caller driving `TransportLeanin.connect` on its own carrier loop inside
  `Runtime.withCarrierLoop`, with a caller-supplied recording `Config.resolver` and its own
  `HarnessClock` controls per row.

  Boundary: the public host-connect entry `TransportLeanin.connect` with the default `.pinned`
  client kind; the lookup is the injected `Config.resolver`, and the observable outcomes are the
  resolver's own record and the typed connect result.

  Scenario `connect-race-deadline-expires`: the resolver parks forever and the connect carries a
  1 ms budget. The connect fails with the typed deadline refusal
  `Error.connectFailed "connect: the deadline expired"`; the resolver record holds exactly one
  requested lookup and no delivered answer. No socket is opened.

  Scenario `connect-race-lookup-wins`: the resolver delivers one loopback listener address and
  the connect completes with a live `.pinned` `Connection` that closes cleanly; the resolver
  record holds one requested lookup followed by one delivered answer.

  Scenario `connect-race-loser-cancelled`: the resolver parks past the budget and registers its
  child's cancellation; the resolution child is cancelled and its cancellation observer runs
  before the typed deadline failure returns, and the typed failure is the deadline child's
  winning outcome.

  Each row opens its own `Runtime.withCarrierLoop` bound to its own `HarnessClock`, and the
  executable exits nonzero when any assertion fails.
-/
import TransportLeanin
import Http.Value
import LeanIn.Net.Resolver
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace TransportLeaninConnectResolutionRaceContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def runEA (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) :
    IO (Except Error α) :=
  LeanIn.Runtime.runOn lp e program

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

/-- The request the connect entry validates before opening a carrier; no exchange starts. -/
def raceRequest : Request :=
  { method := .get
    url := { scheme := "http", host := "connect-race.test", port := some 80, path := "/" } }

/-- One observed crossing of the recording resolver. -/
inductive ResolverEvent where
  | requested
  | delivered
  | childCancelled
  | childSettled
  deriving BEq, Repr

def ResolverEvent.tag : ResolverEvent → String
  | .requested => "resolve-requested"
  | .delivered => "resolution-delivered"
  | .childCancelled => "resolution-child-cancelled"
  | .childSettled => "resolution-child-settled"

/-- The recording resolver's ordered log. -/
abbrev ResolverLog := IO.Ref (Array ResolverEvent)

def recordEvent (log : ResolverLog) (event : ResolverEvent) : IO Unit :=
  log.modify fun events => events.push event

def recordingParkResolver (log : ResolverLog) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun _ ctx => do
        recordEvent log .requested
        let _ ← LeanIn.Runtime.Leaf.watchCancel ctx.cancel (recordEvent log .childCancelled)
        -- A finalizer slot registers the child's settlement completion; the cancelled handle's
        -- cell settles only once the slot is accounted, so the public entry returns after this
        -- record when the race awaits its loser.
        let _ ← LeanIn.Task.Cancel.registerCleanup ctx.cancel fun done => do
          recordEvent log .childSettled
          done (.ok ())
        pure ()⟩ }

def recordingServingResolver (log : ResolverLog)
    (records : Array LeanIn.Net.Resolved) : LeanIn.Net.Resolver :=
  { resolve := fun _ _ =>
      ⟨fun k ctx => do
        recordEvent log .requested
        recordEvent log .delivered
        k (.ok records) ctx⟩ }

/-- A loopback address resolved record for the configured port. -/
def loopbackResolved (port : Nat) : LeanIn.Net.Resolved :=
  LeanIn.Net.Resolved.ofAddress (LeanIn.Runtime.loopback port.toUInt16)

/-- The caller's controls over a fresh harness clock bound to the executor's shared wake. -/
def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  Controls.withoutStop hooks clock

def tags (log : ResolverLog) : IO (List String) := do
  let events ← log.get
  pure (events.toList.map ResolverEvent.tag)

/-- `connect-race-deadline-expires`: a parked resolver racing a 1 ms budget returns the typed
connect-deadline refusal, socket-free, with one requested lookup and no delivery. -/
def deadlineExpiresRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "connect-race-deadline-expires"
  let hc ← LeanIn.Runtime.HarnessClock.new
  let controls ← harnessControlsOf e hc
  let log ← IO.mkRef (#[] : Array ResolverEvent)
  let config : Config :=
    { clientKind := .pinned
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 1
      resolver := recordingParkResolver log }
  let outcome ← runEA lp e (TransportLeanin.connect config raceRequest controls)
  let mut ok := true
  match outcome with
  | .error error =>
      ok := (← checkEq
        s!"{label}: the connect fails with the typed connect-deadline refusal"
        (Error.connectFailed "connect: the deadline expired") error) && ok
  | .ok connection => do
      let _ ← runEA lp e (Connection.close connection)
      ok := (← checkThat
        s!"{label}: the connect fails with the typed connect-deadline refusal"
        "the connect returned a live connection instead"
        false) && ok
  let observed ← tags log
  ok := (← checkEq
    s!"{label}: the resolver recorded one requested lookup, no delivery, and the cancelled child's settlement"
    ["resolve-requested", "resolution-child-cancelled", "resolution-child-settled"] observed) && ok
  pure ok

/-- `connect-race-lookup-wins`: a resolver delivering one loopback listener address completes the
connect with a live pinned connection that closes cleanly. -/
def lookupWinsRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "connect-race-lookup-wins"
  let hc ← LeanIn.Runtime.HarnessClock.new
  let controls ← harnessControlsOf e hc
  let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
  let address ← LeanIn.Runtime.Listener.sockName listener
  let port : Nat :=
    match address with
    | .v4 a => a.port.toNat
    | .v6 a => a.port.toNat
  let log ← IO.mkRef (#[] : Array ResolverEvent)
  let records : Array LeanIn.Net.Resolved := #[loopbackResolved port]
  let config : Config :=
    { clientKind := .pinned
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
      resolver := recordingServingResolver log records }
  let outcome ← runEA lp e (TransportLeanin.connect config raceRequest controls)
  let mut ok := true
  match outcome with
  | .error error => do
      LeanIn.Runtime.Listener.close listener
      let _ ← LeanIn.Runtime.Io.driveOnce false
      let _ ← LeanIn.Runtime.Io.driveOnce false
      ok := (← checkThat
        s!"{label}: the lookup wins and the connect returns a connection"
        s!"the connect failed as {reprStr error}"
        false) && ok
  | .ok connection => do
      ok := (← checkEq
        s!"{label}: the connection is the pinned client kind"
        ClientKind.pinned (Connection.clientKind connection)) && ok
      match ← runEA lp e (Connection.close connection) with
      | .ok (.ok ()) =>
          ok := (← checkThat
            s!"{label}: the carrier closes without an error"
            "close reported an error"
            true) && ok
      | other => do
          ok := (← checkThat
            s!"{label}: the carrier closes without an error"
            s!"close reported {reprStr other}"
            false) && ok
      LeanIn.Runtime.Listener.close listener
      let _ ← LeanIn.Runtime.Io.driveOnce false
      let _ ← LeanIn.Runtime.Io.driveOnce false
  let observed ← tags log
  ok := (← checkEq
    s!"{label}: the resolver recorded one requested lookup followed by one delivered answer"
    ["resolve-requested", "resolution-delivered"] observed) && ok
  pure ok

/-- `connect-race-loser-cancelled`: with the lookup parked past the budget, the resolution
child's cancellation is observed before the typed deadline failure returns, and the returned
failure is the deadline child's winning outcome. -/
def loserCancelledRow (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor) : IO Bool := do
  let label := "connect-race-loser-cancelled"
  let hc ← LeanIn.Runtime.HarnessClock.new
  let controls ← harnessControlsOf e hc
  let log ← IO.mkRef (#[] : Array ResolverEvent)
  let config : Config :=
    { clientKind := .pinned
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 1
      resolver := recordingParkResolver log }
  let outcome ← runEA lp e (TransportLeanin.connect config raceRequest controls)
  -- The observation point after the public entry returns: the connect failed typed and the
  -- resolution child's cancellation was already recorded before this read.
  let observed ← tags log
  let mut ok := true
  match outcome with
  | .error error =>
      ok := (← checkEq
        s!"{label}: the deadline child's expiry is the returned typed deadline failure"
        (Error.connectFailed "connect: the deadline expired") error) && ok
  | .ok connection => do
      let _ ← runEA lp e (Connection.close connection)
      ok := (← checkThat
        s!"{label}: the deadline child's expiry is the returned typed deadline failure"
        "the connect returned a live connection instead"
        false) && ok
  ok := (← checkEq
    s!"{label}: the resolution loser is cancelled and settled before the public entry returns"
    ["resolve-requested", "resolution-child-cancelled", "resolution-child-settled"] observed) && ok
  pure ok

def run : IO UInt32 := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let mut ok := true
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => deadlineExpiresRow lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => lookupWinsRow lp e) && ok
  ok := (← LeanIn.Runtime.withCarrierLoop fun lp => loserCancelledRow lp e) && ok
  LeanIn.Runtime.Io.stop
  IO.println (if ok then
    "PASS transport-leanin-connect-race-contract: all scenarios passed"
  else
    "FAIL transport-leanin-connect-race-contract: one or more scenarios failed")
  pure (if ok then 0 else 1)

end TransportLeaninConnectResolutionRaceContract

def main : IO UInt32 := TransportLeaninConnectResolutionRaceContract.run

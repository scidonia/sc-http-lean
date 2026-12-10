/-
  Focused structural check for the resolver/deadline children of the connect race.

  Actor: a deterministic in-process caller.
  Boundary: the production race helper that `connectPinnedHost` drives, reached through the one
  unsupported `TransportLeanin.InternalTesting.raceResolution` seam because no public `Config` or
  `Controls` input injects the race's children and no public boundary exposes their handles.

The winning child queues one item through `ctx.resumeShared` during its first step and returns
without completing. That queued item sets a marker and throws one exact sentinel `IO.Error`.
The sibling parks on an unresolved gate with its own cancellation token. `Runtime.race` cancels
and settles its handle; this check leaves the gate unresolved and does not exercise a late wake.
The race must publish the sentinel as the winner's `Except.error` value without letting an
exception escape `Runtime.runOn`; both spawned handles' `Join` cells must hold their settled
values, and only the cancelled loser's token may be set.

  No network, DNS, real clock, sleep, or `PinnedClient` is used.
-/
import TransportLeanin

open TransportLeanin

namespace ConnectRaceCleanupCheck

/-- Report one assertion in the check's own format. -/
def check (label : String) (ok : Bool) : IO Bool := do
  IO.println s!"{(if ok then "PASS" else "FAIL")} {label}"
  pure ok

/-- Compare two `IO.Error` values by constructor and payload. Core offers no `BEq` for `IO.Error`,
and `IO.Error.toString` is a rendering rather than an identity — it renders `userError msg` as `msg`
alone — so equal renderings do not imply equal errors. -/
def sameError (expected observed : IO.Error) : Bool :=
  match expected, observed with
  | .alreadyExists ef ec ed, .alreadyExists af ac ad => ef == af && ec == ac && ed == ad
  | .otherError ec ed, .otherError ac ad => ec == ac && ed == ad
  | .resourceBusy ec ed, .resourceBusy ac ad => ec == ac && ed == ad
  | .resourceVanished ec ed, .resourceVanished ac ad => ec == ac && ed == ad
  | .unsupportedOperation ec ed, .unsupportedOperation ac ad => ec == ac && ed == ad
  | .hardwareFault ec ed, .hardwareFault ac ad => ec == ac && ed == ad
  | .unsatisfiedConstraints ec ed, .unsatisfiedConstraints ac ad => ec == ac && ed == ad
  | .illegalOperation ec ed, .illegalOperation ac ad => ec == ac && ed == ad
  | .protocolError ec ed, .protocolError ac ad => ec == ac && ed == ad
  | .timeExpired ec ed, .timeExpired ac ad => ec == ac && ed == ad
  | .interrupted ef ec ed, .interrupted af ac ad => ef == af && ec == ac && ed == ad
  | .noFileOrDirectory ef ec ed, .noFileOrDirectory af ac ad => ef == af && ec == ac && ed == ad
  | .invalidArgument ef ec ed, .invalidArgument af ac ad => ef == af && ec == ac && ed == ad
  | .permissionDenied ef ec ed, .permissionDenied af ac ad => ef == af && ec == ac && ed == ad
  | .resourceExhausted ef ec ed, .resourceExhausted af ac ad => ef == af && ec == ac && ed == ad
  | .inappropriateType ef ec ed, .inappropriateType af ac ad => ef == af && ec == ac && ed == ad
  | .noSuchThing ef ec ed, .noSuchThing af ac ad => ef == af && ec == ac && ed == ad
  | .unexpectedEof, .unexpectedEof => true
  | .userError ed, .userError ad => ed == ad
  | _, _ => false

/-- The winning child: queue one item on the shared route during the first step, then return
without completing, so only the queued item's failure can settle this child's handle. -/
def winnerProgram (marker : IO.Ref Bool) (sentinel : IO.Error) : LeanIn.Task.Async Unit :=
  ⟨fun _ ctx => do
    BaseIO.toIO (ctx.resumeShared
      (LeanIn.Task.Item.stamp
        (LeanIn.Task.Item.ofAction (do
          marker.set true
          throw sentinel))
        ctx.cancel))
    pure ()⟩

/-- The losing child parks on an unresolved gate. Its await registration carries the child's
cancellation token, and `Runtime.race` cancels and settles the handle. This check deliberately leaves
the gate unresolved, so it does not exercise a late wake. -/
def parkedProgram : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let gate ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    (LeanIn.Task.Async.await (⟨gate, ctx.cancel⟩ : LeanIn.Task.Task Unit)).step k ctx⟩

def run : IO UInt32 := do
  let sentinel : IO.Error :=
    IO.userError "transport-leanin connect-race cleanup sentinel"
  let marker ← IO.mkRef false
  let hooks ← LeanIn.Runtime.Hooks.new
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let raced? ←
    try
      let raced ← LeanIn.Runtime.withCarrierLoop fun lp =>
        LeanIn.Runtime.runOn lp e
          (TransportLeanin.InternalTesting.raceResolution hooks () (winnerProgram marker sentinel)
            parkedProgram)
      pure (some raced)
    catch error => do
      IO.println
        s!"FAIL connect-race cleanup: no exception escapes the run; observed {error}"
      pure none
  match raced? with
  | none =>
      LeanIn.Runtime.Io.stop
      pure 1
  | some (resolutionHandle, deadlineHandle, (winnerIndex, outcome)) => do
      let markerFired ← marker.get
      let resolutionCell ← resolutionHandle.cell.value?
      let deadlineCell ← deadlineHandle.cell.value?
      let winnerTokenSet ← BaseIO.toIO (LeanIn.Task.Cancel.isSet resolutionHandle.token)
      let loserTokenSet ← BaseIO.toIO (LeanIn.Task.Cancel.isSet deadlineHandle.token)
      let sentinelAsValue :=
        match outcome with
        | .error error => sameError sentinel error
        | .ok () => false
      let winnerCellExact :=
        match resolutionCell with
        | some (.error error) => sameError sentinel error
        | _ => false
      let loserCellCancelled :=
        match deadlineCell with
        | some (.ok ()) => true
        | _ => false
      let mut ok := true
      ok := (← check "connect-race cleanup: the throwing child wins the race"
        (winnerIndex == 0)) && ok
      ok := (← check "connect-race cleanup: the queued item ran and set its marker"
        markerFired) && ok
      ok := (← check "connect-race cleanup: the sentinel is the race's error value"
        sentinelAsValue) && ok
      ok := (← check "connect-race cleanup: the winner's handle settles with the sentinel"
        winnerCellExact) && ok
      ok := (← check "connect-race cleanup: the loser's handle settles as cancelled"
        loserCellCancelled) && ok
      ok := (← check "connect-race cleanup: the winner's cancellation token is not set"
        (!winnerTokenSet)) && ok
      ok := (← check "connect-race cleanup: the cancelled loser's token is set"
        loserTokenSet) && ok
      LeanIn.Runtime.Io.stop
      pure (if ok then 0 else 1)

end ConnectRaceCleanupCheck

def main : IO UInt32 := ConnectRaceCleanupCheck.run

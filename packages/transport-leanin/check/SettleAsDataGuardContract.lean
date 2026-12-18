/-
  Behavior contract for the item guard on the resolution race's spawned children.

  Actor: a deterministic in-process caller driving the production connect-race helper over an
  injected resolution child and a parked deadline child.

  Boundary: the production connect-race helper at the package-local test seam
  `TransportLeanin.InternalTesting.raceResolution`. No public `Config` or `Controls` input injects
  the race's children or exposes their handles, so the seam is the boundary the existing
  connect-race cleanup check already uses. Observations are the returned handles and their
  `cell.value?`, the returned winner index and outcome, and the child cancellation tokens.

  Scenario `settle-guard-first-step-raw-error`: the resolution child's first step throws one fixed
  raw `IO.Error`. No exception escapes the run; the child wins the race with the injected error as
  its outcome and settles its handle with the same error; the cancelled deadline child settles with
  the caller-supplied `Unit` value, and only its token is set.

  Scenario `settle-guard-route-pushed-raw-error`: the resolution child's first step queues one
  cancel-less item through the child context's shared route and returns without completing; the
  queued item sets a marker and throws one fixed raw `IO.Error`. The queued item runs, no exception
  escapes the run, and the child wins the race and settles its handle with the injected error, with
  the deadline child cancelled as above.

  No socket, DNS, real clock, sleep, wall-time wait, or external file is used. The executable prints
  one `PASS`/`FAIL` line per assertion and exits nonzero when any assertion fails.

  No `lake_exe` target exists for this check, so it runs through `lake env lean ... --run` after
  `lake build TransportLeanin`. From the repository root:

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build TransportLeanin &&
      lake env lean \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
        --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
        --run check/SettleAsDataGuardContract.lean'
-/
import TransportLeanin

open TransportLeanin

namespace SettleAsDataGuardContract

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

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

/-- The first-step child: record that its step was entered, then throw the raw error. -/
def firstStepProgram (entered : IO.Ref Bool) (sentinel : IO.Error) : LeanIn.Task.Async Unit :=
  ⟨fun _ _ => do
    entered.set true
    throw sentinel⟩

/-- The route-pushed child: queue one cancel-less item through the child context's shared route,
stamped with the child's token, then return from the first step without completing. Only the
queued item's failure can settle this child's handle. -/
def routePushedProgram (marker : IO.Ref Bool) (sentinel : IO.Error) : LeanIn.Task.Async Unit :=
  ⟨fun _ ctx => do
    BaseIO.toIO (ctx.resumeShared
      (LeanIn.Task.Item.stamp
        (LeanIn.Task.Item.ofAction (do
          marker.set true
          throw sentinel))
        ctx.cancel))
    pure ()⟩

/-- The losing child parks on an unresolved gate. Its await registration carries the child's
cancellation token, and the race cancels and settles the handle. This check deliberately leaves the
gate unresolved, so it does not exercise a late wake. -/
def parkedProgram : LeanIn.Task.Async Unit :=
  ⟨fun k ctx => do
    let gate ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
    (LeanIn.Task.Async.await (⟨gate, ctx.cancel⟩ : LeanIn.Task.Task Unit)).step k ctx⟩

/-- `settle-guard-first-step-raw-error`: a raw `IO.Error` thrown by the resolution child's first
step stays that child's settled value and the race's outcome, without escaping the run. -/
def firstStepRow (e : CheckExecutor) : IO Bool := do
  let label := "settle-guard-first-step-raw-error"
  let sentinel : IO.Error :=
    IO.userError "transport-leanin settle guard first-step sentinel"
  let entered ← IO.mkRef false
  let hooks ← LeanIn.Runtime.Hooks.new
  let raced? ←
    try
      let raced ← LeanIn.Runtime.withCarrierLoop fun lp =>
        LeanIn.Runtime.runOn lp e
          (TransportLeanin.InternalTesting.raceResolution hooks () (firstStepProgram entered sentinel)
            parkedProgram)
      pure (some raced)
    catch error => do
      IO.println s!"FAIL {label}: no exception escapes the run; observed {error}"
      pure none
  match raced? with
  | none => pure false
  | some (resolutionHandle, deadlineHandle, (winnerIndex, outcome)) => do
      let enteredFired ← entered.get
      let resolutionCell ← resolutionHandle.cell.value?
      let deadlineCell ← deadlineHandle.cell.value?
      let winnerTokenSet ← BaseIO.toIO (LeanIn.Task.Cancel.isSet resolutionHandle.token)
      let loserTokenSet ← BaseIO.toIO (LeanIn.Task.Cancel.isSet deadlineHandle.token)
      let outcomeExact :=
        match outcome with
        | .error error => sameError sentinel error
        | .ok () => false
      let resolutionCellExact :=
        match resolutionCell with
        | some (.error error) => sameError sentinel error
        | _ => false
      let deadlineCellCancelled :=
        match deadlineCell with
        | some (.ok ()) => true
        | _ => false
      let mut ok := true
      ok := (← check s!"{label}: the resolution child's step was entered"
        enteredFired) && ok
      ok := (← check s!"{label}: the throwing child wins the race"
        (winnerIndex == 0)) && ok
      ok := (← check s!"{label}: the sentinel is the race's error value"
        outcomeExact) && ok
      ok := (← check s!"{label}: the winner's handle settles with the sentinel"
        resolutionCellExact) && ok
      ok := (← check s!"{label}: the loser's handle settles as cancelled"
        deadlineCellCancelled) && ok
      ok := (← check s!"{label}: the winner's cancellation token is not set"
        (!winnerTokenSet)) && ok
      ok := (← check s!"{label}: the cancelled loser's token is set"
        loserTokenSet) && ok
      pure ok

/-- `settle-guard-route-pushed-raw-error`: a raw `IO.Error` thrown by an item the resolution child
pushes through its shared route runs that item, stays the child's settled value and the race's
outcome, and does not escape the run. -/
def routePushedRow (e : CheckExecutor) : IO Bool := do
  let label := "settle-guard-route-pushed-raw-error"
  let sentinel : IO.Error :=
    IO.userError "transport-leanin settle guard route-push sentinel"
  let marker ← IO.mkRef false
  let hooks ← LeanIn.Runtime.Hooks.new
  let raced? ←
    try
      let raced ← LeanIn.Runtime.withCarrierLoop fun lp =>
        LeanIn.Runtime.runOn lp e
          (TransportLeanin.InternalTesting.raceResolution hooks ()
            (routePushedProgram marker sentinel) parkedProgram)
      pure (some raced)
    catch error => do
      IO.println s!"FAIL {label}: no exception escapes the run; observed {error}"
      pure none
  match raced? with
  | none => pure false
  | some (resolutionHandle, deadlineHandle, (winnerIndex, outcome)) => do
      let markerFired ← marker.get
      let resolutionCell ← resolutionHandle.cell.value?
      let deadlineCell ← deadlineHandle.cell.value?
      let winnerTokenSet ← BaseIO.toIO (LeanIn.Task.Cancel.isSet resolutionHandle.token)
      let loserTokenSet ← BaseIO.toIO (LeanIn.Task.Cancel.isSet deadlineHandle.token)
      let outcomeExact :=
        match outcome with
        | .error error => sameError sentinel error
        | .ok () => false
      let resolutionCellExact :=
        match resolutionCell with
        | some (.error error) => sameError sentinel error
        | _ => false
      let deadlineCellCancelled :=
        match deadlineCell with
        | some (.ok ()) => true
        | _ => false
      let mut ok := true
      ok := (← check s!"{label}: the queued item ran and set its marker"
        markerFired) && ok
      ok := (← check s!"{label}: the throwing child wins the race"
        (winnerIndex == 0)) && ok
      ok := (← check s!"{label}: the sentinel is the race's error value"
        outcomeExact) && ok
      ok := (← check s!"{label}: the winner's handle settles with the sentinel"
        resolutionCellExact) && ok
      ok := (← check s!"{label}: the loser's handle settles as cancelled"
        deadlineCellCancelled) && ok
      ok := (← check s!"{label}: the winner's cancellation token is not set"
        (!winnerTokenSet)) && ok
      ok := (← check s!"{label}: the cancelled loser's token is set"
        loserTokenSet) && ok
      pure ok

def run : IO UInt32 := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let mut ok := true
  ok := (← firstStepRow e) && ok
  ok := (← routePushedRow e) && ok
  LeanIn.Runtime.Io.stop
  IO.println (if ok then
    "PASS settle-as-data-guard-contract: all scenarios passed"
  else
    "FAIL settle-as-data-guard-contract: one or more scenarios failed")
  pure (if ok then 0 else 1)

end SettleAsDataGuardContract

def main : IO UInt32 := SettleAsDataGuardContract.run

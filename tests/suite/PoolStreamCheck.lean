/-
  The focused pooled-streaming check.

  Creates the same LeanIn executor the conformance suite creates, builds one `Std.Async` and one
  LeanIn pooled streaming lane through `SuitePool`'s shared constructors, and runs only the
  pooled streaming and buffered compatibility cases plus the generic W3 fake no-reuse control.
  It exists so those cases can be measured without the rest of the suite.

  `--std-only` runs the `Std.Async` lane, the fake-carrier cases, the generic no-reuse control,
  and the companion check that a route with no streamed lane reports a named `GAP`, without
  starting a LeanIn executor, so those lanes can be measured independently of LeanIn runtime
  availability. The default invocation is unchanged and still runs both adapters.

  The runtime stop runs on every path that starts the executor, so a failing lane factory or case
  leaves no live executor.
-/
import PoolCases
import LeanIn.Sched.Executor
import LeanIn.Runtime.Io

/-- Run the focused pooled-streaming cases on one 256-item LeanIn executor and return 0 only when
every case passed. -/
private def runBothAdapters : IO UInt32 := do
  let result ←
    try
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let std ← SuitePool.makeStdStreamLane
      LeanIn.Runtime.withCarrierLoop fun lp => do
        let leanin ← SuitePool.makeLeanInStreamLane lp executor
        let ok ← SuitePool.runP1StreamCases std leanin
        pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL pool-stream-bootstrap: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  pure result

/-- A `Std.Async` route with no streamed lane, used only by the companion check that the absent
lane is reported as a named `GAP`. The runner's GAP branch runs before any transport is acquired,
so the factory below exists to satisfy the route record and is never called by that check. -/
private def stdGapRoutes : SuitePool.Routes TransportStd.Error where
  label := "std"
  make := do
    let pool ← TransportStd.pooledPool { maxIdlePerOrigin := 1 } {}
    pure (Http.Session.Pool.toTransport pool)

/-- Run the `Std.Async` lane and the fake-carrier cases only, without creating a LeanIn executor.
The runner-owned groups supply the streamed and buffered-compatibility cases, the fake
typed-read-failure cleanup, the buffered fallback, and the generic no-reuse control; a separate
no-lane route is the companion check that a missing streamed lane is reported as a named `GAP`. -/
private def runStdOnly : IO UInt32 := do
  try
    let std ← SuitePool.makeStdStreamLane
    let mut ok := true
    ok := (← SuitePool.runStreamLane "std" std) && ok
    ok := (← SuitePool.runFakeStreamCases) && ok
    ok := (← SuitePool.runStream stdGapRoutes) && ok
    ok := (← SuitePool.w3NoReuseCase) && ok
    pure (if ok then 0 else 1)
  catch error => do
    IO.println s!"FAIL pool-stream-bootstrap: {error}"
    pure 1

/-- The LeanIn route for the focused `POOL1-leanin` case: one fresh pooled transport whose
carrier operations submit on the caller's loop. -/
private def leaninPool1Routes (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor 256) : SuitePool.Routes TransportLeanin.Error where
  label := "leanin"
  make := do
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let controls : IO TransportLeanin.Controls := TransportLeanin.Controls.withoutStop hooks clock
    let pool ← TransportLeanin.pooledPool { maxIdlePerOrigin := 1 }
      { connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000 } executor lp controls
    pure (Http.Session.Pool.toTransport pool)
  wireFailure? := fun error =>
    match error with
    | .protocolFailed (.wire wire) => some wire
    | _ => none

/-- Run only the existing `POOL1-leanin` case under one caller-owned carrier loop, so its two
sequential public session calls reuse one connected carrier across separate `runOn` submissions.
The case binds both responses to the peer's parsed records: exactly one accept, and request
ordinals 1 and 2 for `/fixed` and `/fixed2` bound to that accept. -/
private def runLeaninPool1 : IO UInt32 := do
  let result ←
    try
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      LeanIn.Runtime.withCarrierLoop fun lp => do
        let ok ← SuitePool.pool1 (leaninPool1Routes lp executor)
        pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL POOL1-leanin: {error}"
      pure 1
  LeanIn.Runtime.Io.stop
  pure result

/-- Run the focused pooled-streaming check. The default runs both adapter lanes; `--std-only`
runs the `Std.Async` and fake-carrier lanes alone; `--leanin-pool1` runs only the existing
`POOL1-leanin` case on one caller-owned carrier loop. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | ["--std-only"] => runStdOnly
  | ["--leanin-pool1"] => runLeaninPool1
  | _ => runBothAdapters

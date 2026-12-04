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
      let leanin ← SuitePool.makeLeanInStreamLane executor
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

/-- Run the focused pooled-streaming check. The default runs both adapter lanes; `--std-only`
runs the `Std.Async` and fake-carrier lanes alone. -/
def main (args : List String) : IO UInt32 :=
  match args with
  | ["--std-only"] => runStdOnly
  | _ => runBothAdapters

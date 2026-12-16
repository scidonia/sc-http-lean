/-
  The shared timing harness for the micro-benchmarks.

  Each executable drives fixed in-memory workloads on a native binary. A run makes two
  separately timed passes per declared arm, with the arms alternating (A B A B for two arms;
  the single arm twice for a one-arm executable), and prints one
  `bench <exe-name> <arm> <pass> ns/op=<n>` line per (arm, pass). Passes are never averaged: a
  pass reports its own elapsed nanoseconds divided by its own call count.

  The workload receives the iteration index and selects its input with it, so the Lean compiler
  cannot lift a closed pure computation out of the loop and time a cached result.
-/

namespace Bench

/-- Calls per timed pass. Fixed so the printed ns/op is comparable between runs. -/
def iterations : Nat := 10000

/-- Timed passes per arm. -/
def passes : Nat := 2

/-- One measured arm: its output label, the cheap sanity precondition checked before each of
its timed passes, and the operation it times. `op` returns 1 when its result passed the
workload's sanity check and 0 otherwise. -/
structure Arm where
  name : String
  precondition : IO Unit
  op : Nat → Nat

/-- Time `iterations` calls to `op` in one pass, passing each call its iteration index. `op`
returns 1 when its result passed the workload's sanity check and 0 otherwise; its result is
folded into a checksum so the calls are not discarded, and the sum is returned so the caller
can require every call to stay honest. -/
def timePass (op : Nat → Nat) : IO (Nat × Nat) := do
  let mut sink := 0
  let start ← IO.monoNanosNow
  for i in [0:iterations] do
    sink := sink + op i
  let stop ← IO.monoNanosNow
  return (stop - start, sink)

/-- Run `passes` separately timed passes of each arm in order, checking an arm's `precondition`
before each of its passes and requiring every timed call to return 1. Prints
`bench <name> <arm> <pass> ns/op=<n>` per pass and returns exit code 0 on success, 1 on any
failed precondition or sanity check. -/
def run (name : String) (arms : Array Arm) : IO UInt32 := do
  for pass in [1:(passes + 1)] do
    for arm in arms do
      try
        arm.precondition
      catch e =>
        IO.eprintln s!"FAIL {name} {arm.name} pass {pass}: {e.toString}"
        return 1
      let (elapsed, sink) ← timePass arm.op
      if sink != iterations then
        IO.eprintln
          s!"FAIL {name} {arm.name} pass {pass}: {iterations - sink} of {iterations} calls failed"
        return 1
      IO.println s!"bench {name} {arm.name} {pass} ns/op={elapsed / iterations}"
  return 0

end Bench

/-
  The conformance suite entry point.

  One invocation loads the tracked response fixtures, compiles and starts the tracked loopback
  fixture peer, runs every engine, policy, `std`, `leanin`, and `curl` case, stops the peer, and
  returns a nonzero exit status when any case's assertion failed. Each case prints exactly one
  `PASS`, `FAIL`, or `GAP` line; `GAP` names a capability the public surface cannot observe and
  is not a pass.

  Build and run from `tests/suite`:
    nix develop "path:<root>" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'

  The suite invocation is not wrapped in a timeout. The two stalled-peer deadline cases each run
  as a guarded child invoked under `timeout --kill-after=1s 10s`, so a regression that hangs one
  of those cases fails that case instead of hanging the suite. That guard is a process bound, not
  behaviour evidence for the case.
-/
import SuiteReport
import Peer
import LeanIn.Sched.Executor
import LeanIn.Runtime.Io
import EngineCases
import StdCases
import LeaninCases
import CurlCases

open SuiteReport

namespace SuiteMain

def loadFixtures (fixturesDir : System.FilePath) : IO SuiteEngine.Fixtures := do
  let fixed ← SuitePeer.readResponse fixturesDir "fixed.http"
  let chunked ← SuitePeer.readResponse fixturesDir "chunked.http"
  let close ← SuitePeer.readResponse fixturesDir "close.http"
  let nobody204 ← SuitePeer.readResponse fixturesDir "nobody204.http"
  let nobody304 ← SuitePeer.readResponse fixturesDir "nobody304.http"
  let head ← SuitePeer.readResponse fixturesDir "head.http"
  let malformed ← SuitePeer.readResponse fixturesDir "malformed.http"
  let redirect ← SuitePeer.readResponse fixturesDir "redirect.http"
  pure { fixed, chunked, close, nobody204, nobody304, head, malformed, redirect }

/-- The first nonempty line of captured output, so a guarded child contributes one case row. -/
def oneLine (text : String) : Option String :=
  (text.splitOn "\n").find? fun line => !(line.trimAscii.toString.isEmpty)

/-- Run one stalled-peer deadline case in a child invocation under the ten-second guard. The
child is the same suite executable; `/proc/$PPID/exe` is this process's binary, resolved inside
the shell before `timeout` replaces it. A timeout or a child without a PASS/FAIL row becomes one
FAIL row for the case. -/
def guardDeadline (kind : String) (port : Nat) : IO Bool := do
  let script :=
    "exec timeout --kill-after=1s 10s \"/proc/$PPID/exe\" --deadline-case "
      ++ kind ++ " \"$1\""
  let output? ←
    try
      let output ← IO.Process.output {
        cmd := "bash"
        args := #["-c", script, "http-suite-deadline", toString port] }
      pure (some output)
    catch error => do
      IO.println s!"FAIL {kind}-deadline: the ten-second process guard could not start: {error}"
      pure none
  match output? with
  | none => pure false
  | some output =>
    if output.exitCode == 124 then do
      IO.println s!"FAIL {kind}-deadline: the ten-second process guard expired"
      pure false
    else
      match oneLine output.stdout with
      | none => do
        IO.println
          s!"FAIL {kind}-deadline: the guarded case exited {output.exitCode} without a result"
        pure false
      | some line => do
        IO.println line
        pure (output.exitCode == 0 && line.startsWith "PASS ")

def runAll : IO Bool := do
  let fixturesDir ← SuitePeer.locateFixtures
  let fixtures ← loadFixtures fixturesDir
  let peer ← SuitePeer.start fixturesDir
  SuitePeer.withCleanup (do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let mut ok := true
    ok := (← SuiteEngine.run fixtures) && ok
    ok := (← SuiteStd.run peer.port) && ok
    ok := (← guardDeadline "std" peer.port) && ok
    ok := (← SuiteLeanin.run executor peer.port) && ok
    ok := (← SuiteCurl.run peer.port) && ok
    ok := (← guardDeadline "curl" peer.port) && ok
    pure ok) #[
    ("fixture peer", peer.stop),
    ("LeanIn runtime", LeanIn.Runtime.Io.stop)]

/-- Run one guarded deadline case in the child invocation. The child starts no fixture peer: it
uses the port the parent passes and prints exactly the case's `runCase` row. -/
def runDeadlineChild (kind portText : String) : IO UInt32 := do
  match portText.toNat? with
  | none => do
    IO.println s!"FAIL {kind}-deadline: the guarded case received an invalid port"
    pure 1
  | some port =>
    let ok ←
      match kind with
      | "std" => SuiteStd.deadlineCase port
      | "curl" => SuiteCurl.deadlineCase port
      | other => do
        IO.println s!"FAIL {other}-deadline: unknown guarded case"
        pure false
    pure (if ok then 0 else 1)

end SuiteMain

def main (args : List String) : IO UInt32 :=
  match args with
  | ["--deadline-case", kind, portText] => SuiteMain.runDeadlineChild kind portText
  | _ => do
    try
      let ok ← SuiteMain.runAll
      pure (if ok then 0 else 1)
    catch error => do
      IO.println s!"FAIL suite-bootstrap: {error}"
      pure 1

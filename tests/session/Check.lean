/-
  Session effect checks: driving one pooled session from a caller whose own monad is not `IO`, and
  driving an equivalent pooled session directly in `IO`.

  Actor: an application caller whose outer monad is not `IO`. Boundary: one public
  `Http.Session.Session.runIO` invocation, with the session's transport built by
  `Http.Session.Pool.toTransport` over an in-memory `Pool.Carrier` that serves one fixed response.
  The caller supplies the call-scoped lift from `IO` to its own monad; the check observes the
  response that monad carries, that the lift ran, and that a plain `IO` caller still gets the same
  response from `Http.Session.Session.run`.

  The carrier never opens a socket, reads a clock, or draws randomness: `now` is the literal `0`,
  the response is fixed, and the only effect besides the test's own bookkeeping is the in-memory
  handoff. The `IO` control builds its own session over the same in-memory carrier fixture and the
  same fixed response, so both cases are bound to the same fixture rather than to two peers.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/session/Check.lean
-/
import Http.Session
import Http.Session.Pool

open Http

namespace SessionIOCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance in
this toolchain, so byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## The caller's monad

The application caller's effect is `StateT Nat IO`: a genuine monad whose state is the number of
times the caller's call-scoped bridge ran. The bridge increments that state and then executes the
whole `IO` action `runIO` hands it, so the state carried out of the run is the invocation count. -/

def liftToCaller : {α : Type} → IO α → StateT Nat IO α :=
  fun {_α} action state => do
    let incremented := state + 1
    let value ← action
    pure (value, incremented)

/-! ## Fixtures -/

/-- The complete response the in-memory carrier serves: a fixed status, one framing header, and a
body the pool's reuse decision accepts. -/
def fixedResponse : IO Response := do
  let contentLength ←
    match Header.of? "Content-Length" "5" with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the fixed response header is invalid: {reprStr error}")
  pure {
    version := Version.http11
    status := { code := 200 }
    headers := #[contentLength]
    body := "hello".toUTF8 }

/-- One ordinary GET against a loopback literal. The in-memory carrier never dials it; the URL
only gives the pool a canonical origin and the session a base for redirect resolution. -/
def demoRequest : IO Request := do
  match Url.parse? "http://127.0.0.1:8080/" with
  | some url => pure { method := .get, url }
  | none => throw (IO.userError "the demo request URL is not representable")

/-- A session over an in-memory carrier. Every carrier operation is `IO`, as the pool's seam
requires, and every one of them returns its answer without an external effect. -/
def makeSession : IO (Http.Session.Session Nat) := do
  let response ← fixedResponse
  let carrier : Http.Session.Pool.Carrier Nat Nat := {
    acquire := fun _ => pure (.ok 0),
    exchange := fun _ _ => pure (.ok response),
    reusable? := fun _ => pure (.ok true),
    close := fun _ => pure none }
  let config : Http.Session.Pool.Config Nat :=
    { maxIdlePerOrigin := 1, now := pure 0 }
  let pool ← Http.Session.Pool.new config carrier
  pure {
    config := { classify := fun _ => .permanent },
    transport := Http.Session.Pool.toTransport pool }

/-! ## Assertions -/

/-- The response the session returned is the fixed response in every field, so a lookalike that
differs in status, version, framing, or bytes fails. -/
def checkResponse (label : String) (expected actual : Response) : IO Bool := do
  let versionOk ← checkEq (label ++ ": version") expected.version actual.version
  let statusOk ← checkEq (label ++ ": status") expected.status actual.status
  let headersOk ← checkEq (label ++ ": headers") expected.headers actual.headers
  let bodyOk ← checkEqBytes (label ++ ": body") expected.body actual.body
  pure (versionOk && statusOk && headersOk && bodyOk)

def checkOutcome (label : String) (expected : Response)
    (outcome : Except (Http.Session.Failure Nat) Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label s!"the session reported {repr failure}"
      pure false
  | .ok response => checkResponse label expected response

/-- The bridged case: one `runIO` call carries the pooled session's run in `StateT Nat IO`, the
caller's bridge increments the caller's state exactly once, and the run result carries the fixed
response. -/
def checkBridgedRun : IO Bool := do
  let expected ← fixedResponse
  let session ← makeSession
  let request ← demoRequest
  let (lifted, callCount) ←
    Http.Session.Session.runIO liftToCaller session request 0
  let bridgeOk ←
    checkEq "runIO applies the caller's bridge exactly once per call" 1 callCount
  let outcomeOk ←
    checkOutcome "runIO returns the exact peer response in the caller's monad" expected lifted
  pure (bridgeOk && outcomeOk)

/-- The control case: the unchanged `Session.run` still drives a pooled session in `IO` and
returns the fixed response. It builds its own session over the same carrier fixture, so it does
not depend on the bridged case. -/
def checkDirectRun : IO Bool := do
  let expected ← fixedResponse
  let session ← makeSession
  let request ← demoRequest
  let outcome ← Http.Session.Session.run session request
  checkOutcome "run still returns the exact peer response in IO" expected outcome

end SessionIOCheck

open SessionIOCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkBridgedRun) && allOk
  allOk := (← checkDirectRun) && allOk
  if allOk then
    IO.println "session effect check: all assertions passed"
  else
    throw (IO.userError "session effect check: at least one assertion failed")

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

/-! ## Bounded whole-response route

The bounded driver's fixtures are in-memory send functions: each records the limit the session
handed it and the path it was asked to send, then answers from a fixed script. No socket, clock,
randomness, or external service takes part, and the selected limit is observable exactly where the
session passes it down. -/

/-- One bounded attempt as the session made it: the selected limit and the path it sent. -/
abbrev BoundedAttempt := Nat × String

/-- A fixed response with `Content-Length` matching `body`. -/
def bodyResponse (body : ByteArray) : IO Response := do
  let contentLength ←
    match Header.of? "Content-Length" (toString body.size) with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the body fixture's Content-Length is invalid: {reprStr error}")
  pure { status := { code := 200 }, headers := #[contentLength], body }

/-- A 302 whose `Location` the session resolves against the request URL. -/
def redirectResponse (location : String) : IO Response := do
  let locationHeader ←
    match Header.of? "Location" location with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the redirect fixture's Location is invalid: {reprStr error}")
  pure { status := { code := 302 }, headers := #[locationHeader] }

/-- A GET against the fixture origin at `path`. -/
def pathRequest (path : String) : IO Request := do
  match Url.parse? s!"http://127.0.0.1:8080{path}" with
  | some url => pure { method := .get, url }
  | none => throw (IO.userError s!"the fixture URL for {path} is not representable")

/-- The exact `Then` assertions for a bounded session failure: the typed body-too-large failure
for `expectedLimit`, reached through the transport failure the adapter reported. -/
def checkBoundedSessionFailure (label : String) (expectedLimit : Nat)
    (outcome : Except (Http.Session.BoundedFailure (Http.Session.Failure Http.Wire.WireError))
      Response) : IO Bool :=
  match outcome with
  | .error (.error (.transport (.bodyTooLarge actual))) => do
      if actual == expectedLimit then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected bodyTooLarge {expectedLimit}, got bodyTooLarge {actual}"
        pure false
  | .error (.error (.transport error)) => do
      reportFailure label
        s!"expected bodyTooLarge {expectedLimit}, got the transport failure {reprStr error}"
      pure false
  | .error (.error (.unsupportedLocation value)) => do
      reportFailure label s!"expected bodyTooLarge {expectedLimit}, got unsupportedLocation {value}"
      pure false
  | .error (.error .invalidRetryBudget) => do
      reportFailure label s!"expected bodyTooLarge {expectedLimit}, got invalidRetryBudget"
      pure false
  | .error .cannotEnforceBodyBound => do
      reportFailure label
        s!"expected bodyTooLarge {expectedLimit}, got cannotEnforceBodyBound"
      pure false
  | .ok response => do
      reportFailure label
        s!"expected bodyTooLarge {expectedLimit}, got a {response.body.size}-octet response"
      pure false

/-- The `send` operation the bounded session must never call: reaching it is a failure of the
route, so it reports through an exception instead of inventing a response. -/
def forbiddenLegacySend : Request → IO (Except Http.Wire.WireError Response) :=
  fun _ => throw (IO.userError "the bounded route called the legacy send")

/-- S9's direct fixture: `/start` answers the redirect, the first `/next` attempt is a retryable
`headIncomplete`, and the replay answers `bodyTooLarge` exactly when the session's limit is below
the fixture's 33 octets. -/
def scriptedRedirectSend (attempts : IO.Ref (Array BoundedAttempt))
    (redirect finalResponse : Response) :
    Nat → Request → IO (Except (Http.Session.BoundedFailure Http.Wire.WireError) Response) :=
  fun limit request => do
    let path := request.url.path
    let prior ← attempts.get
    attempts.set (prior.push (limit, path))
    if path == "/start" then
      pure (.ok redirect)
    else if (prior.filter fun attempt => attempt.2 == "/next").isEmpty then
      pure (.error (.error .headIncomplete))
    else if limit < 33 then
      pure (.error (.error (.bodyTooLarge limit)))
    else
      pure (.ok finalResponse)

/-- The session's retry policy for S9: two attempts, a retryable `headIncomplete`, and a permanent
`bodyTooLarge`. -/
def boundedSessionConfig : Http.Session.Config Http.Wire.WireError where
  classify := fun error =>
    match error with
    | .headIncomplete => .retryable
    | _ => .permanent
  policy := { maxAttempts := 2 }

/-- The identity lift a caller whose own effect is `IO` supplies to the bounded session bridge. -/
def identityLift : {α : Type} → IO α → IO α := fun {_} action => action

/-- S9: the explicit limit reaches the direct entry's redirect and retry attempts, and the public
result carries that limit. The `runIOWithBodyLimit` bridge is exercised over a fresh callback with
the same 33-octet fixture. -/
def checkBoundedSessionLimit : IO Bool := do
  let attempts ← IO.mkRef #[]
  let redirect ← redirectResponse "/next"
  let finalResponse ← bodyResponse (ByteArray.mk (Array.replicate 33 (0x41 : UInt8)))
  let session : Http.Session.Session Http.Wire.WireError := {
    config := boundedSessionConfig
    transport := {
      send := forbiddenLegacySend
      sendBounded? := some (scriptedRedirectSend attempts redirect finalResponse) } }
  let request ← pathRequest "/start"
  let outcome ← Http.Session.Session.runWithBodyLimit session request 32
  let recorded ← attempts.get
  let expected : Array BoundedAttempt := #[(32, "/start"), (32, "/next"), (32, "/next")]
  let orderOk ← checkEq
    "S9: the selected limit reaches the redirect and both retry attempts" expected recorded
  let resultOk ← checkBoundedSessionFailure
    "S9: the direct bounded entry returns the typed bodyTooLarge 32" 32 outcome
  let ioAttempts ← IO.mkRef #[]
  let ioSession : Http.Session.Session Http.Wire.WireError := {
    config := boundedSessionConfig
    transport := {
      send := forbiddenLegacySend
      sendBounded? := some fun limit request => do
        ioAttempts.modify fun prior => prior.push (limit, request.url.path)
        if limit < 33 then
          pure (.error (.error (.bodyTooLarge limit)))
        else
          pure (.ok finalResponse) } }
  let ioRequest ← pathRequest "/bridged"
  let ioOutcome ← Http.Session.Session.runIOWithBodyLimit identityLift ioSession ioRequest 32
  let ioRecorded ← ioAttempts.get
  let bridgeOk ← checkEq
    "S9: runIOWithBodyLimit passes the selected limit to its one bounded attempt"
    #[(32, "/bridged")] ioRecorded
  let ioResultOk ← checkBoundedSessionFailure
    "S9: runIOWithBodyLimit returns the typed bodyTooLarge 32" 32 ioOutcome
  pure (orderOk && resultOk && bridgeOk && ioResultOk)

/-- S10: a carrier without `exchangeBounded?` refuses the bounded call with
`cannotEnforceBodyBound`, and the legacy exchange counter proves the refusal did not fall back. -/
def checkMissingBoundedCapability : IO Bool := do
  let exchanges ← IO.mkRef 0
  let response ← bodyResponse "legacy-control".toUTF8
  let carrier : Http.Session.Pool.Carrier Unit Nat := {
    acquire := fun _ => pure (.ok ())
    exchange := fun _ _ => do
      exchanges.modify fun count => count + 1
      pure (.ok response)
    reusable? := fun _ => pure (.ok true)
    close := fun _ => pure none }
  let config : Http.Session.Pool.Config Nat :=
    { maxIdlePerOrigin := 0, now := pure 0 }
  let pool ← Http.Session.Pool.new config carrier
  let request ← pathRequest "/legacy"
  let mut ok := true
  match ← Http.Session.Pool.send pool request with
  | .error error => do
      reportFailure "S10: the legacy send returns the fixed response" (toString error)
      ok := false
  | .ok legacyResponse => do
      ok := (← checkEqBytes
        "S10: the legacy send returns the fixed body" response.body legacyResponse.body) && ok
  ok := (← checkEq
    "S10: the legacy send performs exactly one exchange" 1 (← exchanges.get)) && ok
  match ← Http.Session.Pool.sendBounded pool request with
  | .error .cannotEnforceBodyBound => do
      IO.println "PASS S10: a carrier without bounded capability refuses the bounded call"
  | .error (.error error) => do
      reportFailure "S10: a carrier without bounded capability refuses the bounded call"
        s!"got the typed error {repr error}"
      ok := false
  | .ok boundedResponse => do
      reportFailure "S10: a carrier without bounded capability refuses the bounded call"
        s!"got a {boundedResponse.body.size}-octet response"
      ok := false
  ok := (← checkEq
    "S10: the refused bounded call performs no legacy exchange" 1 (← exchanges.get)) && ok
  pure ok

/-- S12: through `Pool.toTransport`, an omitted session limit reaches the carrier unchanged as
exactly `Http.Wire.defaultMaxBodyBytes`, and the bounded session returns the fixed response. -/
def checkOmittedSessionLimitThroughPool : IO Bool := do
  let limits ← IO.mkRef #[]
  let response ← fixedResponse
  let carrier : Http.Session.Pool.Carrier Unit Http.Wire.WireError := {
    acquire := fun _ => pure (.ok ())
    exchange := fun _ _ =>
      throw (IO.userError "S12: the bounded route called the legacy exchange")
    reusable? := fun _ => pure (.ok true)
    close := fun _ => pure none
    exchangeBounded? := some fun limit _ _ => do
      limits.modify fun prior => prior.push limit
      pure (.ok response) }
  let config : Http.Session.Pool.Config Http.Wire.WireError :=
    { maxIdlePerOrigin := 1, now := pure 0 }
  let pool ← Http.Session.Pool.new config carrier
  let session : Http.Session.Session Http.Wire.WireError := {
    config := { classify := fun _ => .permanent }
    transport := Http.Session.Pool.toTransport pool }
  let request ← pathRequest "/s12"
  let outcome ← Http.Session.Session.runWithBodyLimit session request
  let recordedOk ← checkEq
    "S12: the omitted session limit reaches the carrier as defaultMaxBodyBytes"
    #[Http.Wire.defaultMaxBodyBytes] (← limits.get)
  let responseOk ←
    match outcome with
    | .error failure => do
        reportFailure "S12: the bounded session returns the exact fixed response"
          s!"the session reported {repr failure}"
        pure false
    | .ok actual =>
        checkResponse "S12: the bounded session returns the exact fixed response" response actual
  pure (recordedOk && responseOk)

/-- S13: through `Pool.toTransport`, an explicit `4` reaches the carrier unchanged, and the
five-octet fixture yields exactly `bodyTooLarge 4` through the public session result. -/
def checkExplicitSessionLimitThroughPool : IO Bool := do
  let limits ← IO.mkRef #[]
  let response ← fixedResponse
  let selectedLimit := 4
  let carrier : Http.Session.Pool.Carrier Unit Http.Wire.WireError := {
    acquire := fun _ => pure (.ok ())
    exchange := fun _ _ =>
      throw (IO.userError "S13: the bounded route called the legacy exchange")
    reusable? := fun _ => pure (.ok true)
    close := fun _ => pure none
    exchangeBounded? := some fun limit _ _ => do
      limits.modify fun prior => prior.push limit
      if response.body.size > limit then
        pure (.error (.error (.bodyTooLarge limit)))
      else
        pure (.ok response) }
  let config : Http.Session.Pool.Config Http.Wire.WireError :=
    { maxIdlePerOrigin := 1, now := pure 0 }
  let pool ← Http.Session.Pool.new config carrier
  let session : Http.Session.Session Http.Wire.WireError := {
    config := { classify := fun _ => .permanent }
    transport := Http.Session.Pool.toTransport pool }
  let request ← pathRequest "/s13"
  let outcome ← Http.Session.Session.runWithBodyLimit session request selectedLimit
  let recordedOk ← checkEq
    "S13: the explicit session limit reaches the carrier unchanged"
    #[selectedLimit] (← limits.get)
  let resultOk ← checkBoundedSessionFailure
    "S13: the five-octet fixture yields the typed bodyTooLarge 4" selectedLimit outcome
  pure (recordedOk && resultOk)

/-- S14: a legacy-only carrier behind `Pool.toTransport` serves `Session.run` through one legacy
exchange, then refuses the bounded session entry with `cannotEnforceBodyBound` without a second
exchange. -/
def checkLegacyOnlySessionRefusal : IO Bool := do
  let exchanges ← IO.mkRef 0
  let response ← fixedResponse
  let carrier : Http.Session.Pool.Carrier Unit Nat := {
    acquire := fun _ => pure (.ok ())
    exchange := fun _ _ => do
      exchanges.modify fun count => count + 1
      pure (.ok response)
    reusable? := fun _ => pure (.ok true)
    close := fun _ => pure none }
  let config : Http.Session.Pool.Config Nat :=
    { maxIdlePerOrigin := 0, now := pure 0 }
  let pool ← Http.Session.Pool.new config carrier
  let session : Http.Session.Session Nat := {
    config := { classify := fun _ => .permanent }
    transport := Http.Session.Pool.toTransport pool }
  let request ← pathRequest "/s14"
  let control ← Http.Session.Session.run session request
  let controlOk ← checkOutcome
    "S14: the positive control returns the exact fixed response" response control
  let controlCountOk ← checkEq
    "S14: the positive control performs exactly one legacy exchange" 1 (← exchanges.get)
  let refusalOk ←
    match ← Http.Session.Session.runWithBodyLimit session request with
    | .error .cannotEnforceBodyBound => do
        IO.println "PASS S14: the bounded session refuses a legacy-only carrier"
        pure true
    | .error (.error failure) => do
        reportFailure "S14: the bounded session refuses a legacy-only carrier"
          s!"got the typed failure {repr failure}"
        pure false
    | .ok boundedResponse => do
        reportFailure "S14: the bounded session refuses a legacy-only carrier"
          s!"got a {boundedResponse.body.size}-octet response"
        pure false
  let countOk ← checkEq
    "S14: the refused bounded call performs no legacy exchange" 1 (← exchanges.get)
  pure (controlOk && controlCountOk && refusalOk && countOk)

end SessionIOCheck

open SessionIOCheck

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkBridgedRun) && allOk
  allOk := (← checkDirectRun) && allOk
  allOk := (← checkBoundedSessionLimit) && allOk
  allOk := (← checkMissingBoundedCapability) && allOk
  allOk := (← checkOmittedSessionLimitThroughPool) && allOk
  allOk := (← checkExplicitSessionLimitThroughPool) && allOk
  allOk := (← checkLegacyOnlySessionRefusal) && allOk
  if allOk then
    IO.println "session effect check: all assertions passed"
  else
    throw (IO.userError "session effect check: at least one assertion failed")

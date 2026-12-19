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

  The same invocation also carries the multiplexed-stream peer-limit scenario: an HTTP client
  caller submits two requests through the public `Http.H2.Multiplexer` over a scripted in-memory
  carrier whose server SETTINGS names `MAX_CONCURRENT_STREAMS=1`. The carrier records the request
  HEADERS frames the client emits. With stream 1 held open, the second request's HEADERS are
  withheld until stream 1's terminal response; after that response the queued stream's HEADERS are
  emitted and it completes. A control connection whose SETTINGS omits `MAX_CONCURRENT_STREAMS`
  shows the same detector observing both requests before either completes, so the detector is
  affirmed rather than merely reporting absence. No socket, clock, or external service takes part.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/session/Check.lean
-/
import Http.Session
import Http.Session.Pool
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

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
  | .error (.error (.signer signerError)) => do
      reportFailure label s!"expected bodyTooLarge {expectedLimit}, got signer {reprStr signerError}"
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

/-! ## Source-backed request route

The source route's fixtures are deterministic in-memory transports. A scripted body source records
its token, every open, every piece it reads, and the response event, so an assertion about an
unread tail is bound to the same request/source that produced the response. No thread, socket,
clock, or randomness takes part. -/

/-- One event a scripted source records, tagged with the source's token so reads and the response
event are bound to the same request/source. -/
abbrev SourceEvent := Nat × String

/-- A scripted body source and the observations a check compares: opens, reads, and the ordered
event log for the source's token. -/
structure SourceProbe where
  token : Nat
  opens : IO.Ref Nat
  reads : IO.Ref Nat
  events : IO.Ref (Array SourceEvent)

/-- One source built from `pieces`, with a token shared by every observation it records. -/
def makeSourceProbe (token : Nat) (pieces : Array ByteArray) : IO (BodySource × SourceProbe) := do
  let opens ← IO.mkRef 0
  let reads ← IO.mkRef 0
  let events ← IO.mkRef #[]
  let source : BodySource := {
    length := some (pieces.foldl (fun total piece => total + piece.size) 0)
    openReader := do
      opens.modify fun count => count + 1
      let cursor ← IO.mkRef 0
      pure { next := do
        let index ← cursor.get
        match pieces[index]? with
        | some piece => do
            cursor.set (index + 1)
            reads.modify fun count => count + 1
            events.modify fun prior => prior.push (token, s!"read {index}")
            pure (.piece piece)
        | none => do
            events.modify fun prior => prior.push (token, "end")
            pure .end } }
  pure (source, { token, opens, reads, events })

/-- Read a source to its end, as a legacy whole-body send does. The fuel keeps the loop obviously
total; the fixtures are far shorter than it. -/
def drainSource (source : BodySource) (fuel : Nat) : IO Unit := do
  let reader ← source.openReader
  let rec go (remaining : Nat) : IO Unit := do
    match remaining with
    | 0 => pure ()
    | remaining + 1 =>
      match ← reader.next with
      | .piece _ => go remaining
      | .end => pure ()
      | .error detail => throw (IO.userError detail)
  go fuel

/-- The exact `Then` assertion for a source-route success: the response is the scripted one in
every field. -/
def checkSourceOutcome {Error : Type} [Repr Error] (label : String) (expected : Response)
    (outcome : Except (Http.Session.SourceSendFailure Error) Response) : IO Bool :=
  match outcome with
  | .error failure => do
      reportFailure label s!"the session reported {repr failure}"
      pure false
  | .ok response => checkResponse label expected response

/-- A URL against the fixture origin at `path`. -/
def fixtureUrl (path : String) : IO Url := do
  match Url.parse? s!"http://127.0.0.1:8080{path}" with
  | some url => pure url
  | none => throw (IO.userError s!"the fixture URL for {path} is not representable")

/-- A request with the given method against the fixture origin at `path`. -/
def methodPathRequest (method : Method) (path : String) : IO Request := do
  let url ← fixtureUrl path
  pure { method, url }

/-- A source-backed request with the given method, path, and body source. -/
def sourcePathRequest (method : Method) (path : String) (source : BodySource) : IO Request := do
  let request ← methodPathRequest method path
  pure { request with bodySource := some source }

/-- A redirect response of `code` whose `Location` is `location`. -/
def codeLocationResponse (code : Nat) (location : String) : IO Response := do
  let locationHeader ←
    match Header.of? "Location" location with
    | .ok header => pure header
    | .error error =>
        throw (IO.userError s!"the redirect fixture's Location is invalid: {reprStr error}")
  pure { status := { code }, headers := #[locationHeader] }

/-- The session configuration the source fixtures use unless a retry decision is under test. -/
def permanentConfig : Http.Session.Config Nat where
  classify := fun _ => .permanent

/-- The typed transport failure the started-body case injects and classifies as retryable. -/
inductive SourceTestError where
  | sentinel
  | other
deriving Repr, BEq, DecidableEq

/-- What a recorded redirect trace result names, reduced to the fields a fixture can compare. -/
inductive RedirectSummary where
  | resolved (destinationPath : String)
  | unsupported
  | blocked (destinationPath : String)
deriving Repr, BEq, DecidableEq

def summarizeRedirect : Http.Session.RedirectTraceResult → RedirectSummary
  | .resolved destination _ => .resolved destination.path
  | .unsupported => .unsupported
  | .blocked destination => .blocked destination.path

/-- One redirect event as the fixture records it: the request it belongs to, the response's
status and raw `Location`, and what the session did with it. -/
structure RedirectTrace where
  requestPath : String
  status : Nat
  location : String
  result : RedirectSummary
deriving Repr, BEq, DecidableEq

/-- Record every redirect event for later comparison, discarding attempt events. -/
def recordRedirect (events : IO.Ref (Array RedirectTrace))
    (event : Http.Session.TraceEvent Nat) : IO Unit :=
  match event with
  | .redirect request response location result =>
      events.modify fun prior =>
        prior.push { requestPath := request.url.path, status := response.status.code,
                     location, result := summarizeRedirect result }
  | .attempt _ _ _ => pure ()

/-- One outgoing source-send attempt as the fixture observed it: the identity token assigned to
that hop, the URL the hop actually carried, and the token of the source the request delivered. -/
structure OutgoingHop where
  identity : Nat
  url : Url
  sourceToken : Nat

/-- Record one outgoing source-send attempt, whatever transport path served it, and return the
identity token its response binds to. -/
def recordOutgoingHop (outgoing : IO.Ref (Array OutgoingHop)) (sourceToken : Nat)
    (hop : Request) : IO Nat := do
  let prior ← outgoing.get
  let identity := prior.size
  outgoing.set (prior.push { identity, url := hop.url, sourceToken })
  pure identity

/-- Record that a response event belongs to the hop with `identity` and to the source token that
hop carried. -/
def recordResponseBinding (bindings : IO.Ref (Array (Nat × Nat)))
    (identity sourceToken : Nat) : IO Unit :=
  bindings.modify fun prior => prior.push (identity, sourceToken)

/-- C1: the route returns the scripted final response while the same request's source still has a
known tail unread, after the actual outgoing hop carried the submitted request's URL and the
response is bound to that hop's identity and source token; it records no read after the response
event. -/
def checkResponseBeforeSourceEnds : IO Bool := do
  let token := 4101
  let first := "first-chunk".toUTF8
  let tail := "tail-chunk".toUTF8
  let (source, probe) ← makeSourceProbe token #[first, tail]
  let expected ← fixedResponse
  let sourceAttempts ← IO.mkRef 0
  let outgoing ← IO.mkRef (#[] : Array OutgoingHop)
  let responseBindings ← IO.mkRef (#[] : Array (Nat × Nat))
  let request ← sourcePathRequest .post "/c1" source
  let session : Http.Session.Session Nat := {
    config := permanentConfig
    transport := {
      send := fun hop => do
        let identity ← recordOutgoingHop outgoing probe.token hop
        match hop.bodySource with
        | some bodySource => drainSource bodySource 16
        | none => pure ()
        recordResponseBinding responseBindings identity probe.token
        probe.events.modify fun prior => prior.push (probe.token, "response")
        pure (.ok expected)
      sendSource? := some fun hop => do
        sourceAttempts.modify fun count => count + 1
        let identity ← recordOutgoingHop outgoing probe.token hop
        match hop.bodySource with
        | some bodySource => do
            let reader ← bodySource.openReader
            match ← reader.next with
            | .piece _ => do
                recordResponseBinding responseBindings identity probe.token
                probe.events.modify fun prior => prior.push (probe.token, "response")
                pure { progress := .started, outcome := .ok expected }
            | .end => pure { progress := .notStarted, outcome := .error 0 }
            | .error _ => pure { progress := .notStarted, outcome := .error 0 }
        | none => pure { progress := .notStarted, outcome := .error 0 } } }
  let outcome ← Http.Session.Session.runWithBodySource session request
  let mut ok := true
  ok := (← checkSourceOutcome
    "C1: the route returns the scripted final response while the source is in progress"
    expected outcome) && ok
  ok := (← checkEq "C1: the source send is attempted exactly once" 1
    (← sourceAttempts.get)) && ok
  ok := (← checkEq "C1: the source tail remains unread when the response returns" 1
    (← probe.reads.get)) && ok
  let events ← probe.events.get
  ok := (← checkEq
    "C1: every recorded event belongs to the same request/source token" true
    (events.toList.all fun event => event.1 == probe.token)) && ok
  ok := (← checkEq
    "C1: the response event is the last event, with no read after it"
    (some (probe.token, "response")) events.toList.reverse.head?) && ok
  match (← outgoing.get)[0]? with
  | none => do
      reportFailure "C1: the source send records its outgoing hop"
        "the fixture recorded no outgoing hop"
      ok := false
  | some recordedHop => do
      ok := (← checkEq "C1: the outgoing hop carries the submitted request's URL"
        request.url recordedHop.url) && ok
      ok := (← checkEq "C1: the recorded hop carries the fixture source's token"
        probe.token recordedHop.sourceToken) && ok
      match (← responseBindings.get)[0]? with
      | none => do
          reportFailure "C1: the response event is bound to the outgoing hop"
            "the fixture recorded no response binding"
          ok := false
      | some (identity, sourceToken) => do
          ok := (← checkEq
            "C1: the response event's hop identity is the recorded outgoing hop's identity"
            recordedHop.identity identity) && ok
          ok := (← checkEq
            "C1: the response event's source token is the recorded hop's source token"
            recordedHop.sourceToken sourceToken) && ok
  pure ok

/-- C2/C13: a bodyless request still succeeds through the route and increments the legacy-send
counter, while a source request on a transport without the concurrent capability is refused
without a legacy fallback and without opening the source. -/
def checkMissingSourceCapability : IO Bool := do
  let expected ← fixedResponse
  let legacySends ← IO.mkRef 0
  let opens ← IO.mkRef 0
  let lazySource : BodySource := {
    openReader := do
      opens.modify fun count => count + 1
      pure { next := pure .end } }
  let bodyless ← methodPathRequest .get "/c2-control"
  let session : Http.Session.Session Nat := {
    config := permanentConfig
    transport := {
      send := fun _ => do
        legacySends.modify fun count => count + 1
        pure (.ok expected)
      sendSource? := none } }
  let control ← Http.Session.Session.runWithBodySource session bodyless
  let controlOk ← checkSourceOutcome
    "C2/C13: a bodyless request still succeeds through the source route" expected control
  let controlCountOk ← checkEq
    "C2/C13: the bodyless control is carried by the legacy send" 1
    (← legacySends.get)
  let sourceRequest ← sourcePathRequest .post "/c2-source" lazySource
  let refused ← Http.Session.Session.runWithBodySource session sourceRequest
  let refusalOk ←
    match refused with
    | .error .cannotSendSource => do
        IO.println "PASS C2: a source request without the concurrent capability is refused"
        pure true
    | .error failure => do
        reportFailure "C2: a source request without the concurrent capability is refused"
          s!"got the typed failure {repr failure}"
        pure false
    | .ok response => do
        reportFailure "C2: a source request without the concurrent capability is refused"
          s!"got a {response.body.size}-octet response"
        pure false
  let noFallbackOk ← checkEq
    "C2: the refused source request performs no legacy send" 1 (← legacySends.get)
  let noOpenOk ← checkEq
    "C2: the refused source request never opens the source" 0 (← opens.get)
  pure (controlOk && controlCountOk && refusalOk && noFallbackOk && noOpenOk)

/-- C12a: a nonempty buffered body with no source is refused as `.bufferedBody` and is not sent
through the legacy route, with an ordinary `run` call as the send-counter control. -/
def checkBufferedBodyRefusal : IO Bool := do
  let expected ← fixedResponse
  let legacySends ← IO.mkRef 0
  let url ← fixtureUrl "/c12a"
  let session : Http.Session.Session Nat := {
    config := permanentConfig
    transport := {
      send := fun _ => do
        legacySends.modify fun count => count + 1
        pure (.ok expected) } }
  let control ← Http.Session.Session.run session { method := .get, url }
  let controlOk ← checkOutcome
    "C12a: the positive control is carried by the counted legacy send" expected control
  let controlCountOk ← checkEq
    "C12a: the positive control performs exactly one legacy send" 1 (← legacySends.get)
  let request : Request := { method := .post, url, body := "buffered".toUTF8 }
  let refused ← Http.Session.Session.runWithBodySource session request
  let refusalOk ←
    match refused with
    | .error .bufferedBody => do
        IO.println "PASS C12a: a nonempty buffered body is refused with bufferedBody"
        pure true
    | .error failure => do
        reportFailure "C12a: a nonempty buffered body is refused with bufferedBody"
          s!"got the typed failure {repr failure}"
        pure false
    | .ok response => do
        reportFailure "C12a: a nonempty buffered body is refused with bufferedBody"
          s!"got a {response.body.size}-octet response"
        pure false
  let noSendOk ← checkEq
    "C12a: the buffered-body refusal performs no legacy send" 1 (← legacySends.get)
  pure (controlOk && controlCountOk && refusalOk && noSendOk)

/-- C12b: a request carrying both nonempty bytes and a source is refused as `.bodyConflict`, with
no legacy send and no source opened. -/
def checkConflictingBodyForms : IO Bool := do
  let expected ← fixedResponse
  let legacySends ← IO.mkRef 0
  let (source, probe) ← makeSourceProbe 4122 #["source-body".toUTF8]
  let url ← fixtureUrl "/c12b"
  let session : Http.Session.Session Nat := {
    config := permanentConfig
    transport := {
      send := fun _ => do
        legacySends.modify fun count => count + 1
        pure (.ok expected) } }
  let control ← Http.Session.Session.run session { method := .get, url }
  let controlOk ← checkOutcome
    "C12b: the positive control is carried by the counted legacy send" expected control
  let controlCountOk ← checkEq
    "C12b: the positive control performs exactly one legacy send" 1 (← legacySends.get)
  let request : Request := { method := .post, url, body := "buffered".toUTF8,
                             bodySource := some source }
  let refused ← Http.Session.Session.runWithBodySource session request
  let refusalOk ←
    match refused with
    | .error .bodyConflict => do
        IO.println "PASS C12b: conflicting body forms are refused with bodyConflict"
        pure true
    | .error failure => do
        reportFailure "C12b: conflicting body forms are refused with bodyConflict"
          s!"got the typed failure {repr failure}"
        pure false
    | .ok response => do
        reportFailure "C12b: conflicting body forms are refused with bodyConflict"
          s!"got a {response.body.size}-octet response"
        pure false
  let noSendOk ← checkEq
    "C12b: the conflicting-form refusal performs no legacy send" 1 (← legacySends.get)
  let noOpenOk ← checkEq
    "C12b: the conflicting-form refusal never opens the source" 0 (← probe.opens.get)
  pure (controlOk && controlCountOk && refusalOk && noSendOk && noOpenOk)

/-- C3/C14: a transport failure reported after a body byte was written is returned as
`.bodyStarted` carrying the exact inner error, with one source send and one open, under a policy
that would otherwise replay the idempotent request. -/
def checkFailureAfterBodyStarted : IO Bool := do
  let sourceAttempts ← IO.mkRef 0
  let legacyAttempts ← IO.mkRef 0
  let (source, probe) ← makeSourceProbe 4131 #["started-chunk".toUTF8]
  let request ← sourcePathRequest .get "/c3" source
  let session : Http.Session.Session SourceTestError := {
    config := {
      classify := fun error =>
        match error with
        | .sentinel => .retryable
        | .other => .permanent
      policy := { maxAttempts := 3 } }
    transport := {
      send := fun _ => do
        legacyAttempts.modify fun count => count + 1
        pure (.error .sentinel)
      sendSource? := some fun hop => do
        sourceAttempts.modify fun count => count + 1
        match hop.bodySource with
        | some bodySource => do
            let reader ← bodySource.openReader
            let _ ← reader.next
            pure { progress := .started, outcome := .error .sentinel }
        | none => pure { progress := .notStarted, outcome := .error .sentinel } } }
  let outcome ← Http.Session.Session.runWithBodySource session request
  let mut ok := true
  match outcome with
  | .error (.bodyStarted .sentinel) =>
      IO.println
        "PASS C3/C14: a started failure is wrapped as bodyStarted with the inner error"
  | .error failure => do
      reportFailure "C3/C14: a started failure is wrapped as bodyStarted with the inner error"
        s!"got the failure {repr failure}"
      ok := false
  | .ok response => do
      reportFailure "C3/C14: a started failure is wrapped as bodyStarted with the inner error"
        s!"got a {response.body.size}-octet response"
      ok := false
  ok := (← checkEq "C3: a started exchange is attempted once and not replayed" 1
    (← sourceAttempts.get)) && ok
  ok := (← checkEq "C3/C14: the source is opened exactly once for the one attempt" 1
    (← probe.opens.get)) && ok
  ok := (← checkEq "C3: a started exchange performs no legacy send" 0
    (← legacyAttempts.get)) && ok
  pure ok

/-! ### Redirect replay decision

The peer below is the only transport behaviour both redirect requests see. It records the request
it served, the status and raw `Location` it answered with, the state of that request's own source
when the answer was returned, and a redirect-follow counter that advances whenever it serves a
request for a destination it previously named in a `Location`. The caller makes the
body-dropping 303 request first and the body-preserving 307 request second, through the public
source route, so the 303's real follow establishes the detector before the 307 is judged. -/

/-- One request the redirect peer served: what arrived, what the peer answered, and the state of
the request's own source when the answer was returned. -/
structure PeerExchange where
  requestPath : String
  requestMethod : Method
  requestBodySize : Nat
  carriedSource : Bool
  responseStatus : Nat
  responseLocation : Option String
  sourceOpens : Nat
  sourceReads : Nat

/-- One scripted peer answer: the path it serves, the status and `Location` it sends, the response
value, and the source whose counters are sampled when the answer is produced. -/
structure PeerScript where
  path : String
  status : Nat
  location : Option String
  response : Response
  probe : Option SourceProbe

/-- The deterministic in-memory peer behind both redirect requests. -/
structure RedirectPeer where
  scripts : IO.Ref (Array PeerScript)
  exchanges : IO.Ref (Array PeerExchange)
  followTargets : IO.Ref (Array String)
  followSends : IO.Ref Nat
  fallback : Response

/-- The path a recorded `Location` names, derived by parsing the value the peer actually sent. -/
def locationPath? (location : String) : Option String :=
  (Url.parse? location).map fun target => target.path

/-- Record one served request, and remember the derived path of a `Location` the answer carried so
a later request for it counts as a redirect follow. -/
def peerRecord (peer : RedirectPeer) (hop : Request) (status : Nat)
    (location : Option String) (sourceOpens sourceReads : Nat) : IO Unit := do
  peer.exchanges.modify fun prior =>
    prior.push {
      requestPath := hop.url.path
      requestMethod := hop.method
      requestBodySize := hop.body.size
      carriedSource := hop.bodySource.isSome
      responseStatus := status
      responseLocation := location
      sourceOpens := sourceOpens
      sourceReads := sourceReads }
  match location with
  | some value =>
      match locationPath? value with
      | some path => peer.followTargets.modify fun prior => prior.push path
      | none => pure ()
  | none => pure ()

/-- Serve `hop` from the peer's script, or the fallback response for a path no script names. A
request for a previously sent destination counts as a redirect follow. -/
def peerServe (peer : RedirectPeer) (hop : Request) : IO Response := do
  let targets ← peer.followTargets.get
  if targets.contains hop.url.path then
    peer.followSends.modify fun count => count + 1
  let scripts ← peer.scripts.get
  match scripts.find? fun script => script.path == hop.url.path with
  | some script =>
      let (sourceOpens, sourceReads) ←
        match script.probe with
        | some probe => do pure (← probe.opens.get, ← probe.reads.get)
        | none => pure (0, 0)
      peerRecord peer hop script.status script.location sourceOpens sourceReads
      pure script.response
  | none =>
      peerRecord peer hop peer.fallback.status.code none 0 0
      pure peer.fallback

/-- C15/C16: the caller makes a body-dropping 303 request first and a body-preserving 307 request
second through the public source route, against one recording peer. The 303 must follow to the
path named by the `Location` the peer recorded, after that same request's source was pulled. The
307 must return the peer's own 307 response with a blocked trace for the recorded destination,
adding no follow-up request, no source reopen and no post-response pull. -/
def checkRedirectReplayDecision : IO Bool := do
  let controlFinal ← bodyResponse "control-follow".toUTF8
  let fallback ← bodyResponse "unexpected-follow".toUTF8
  let controlLocation := "http://127.0.0.1:8080/dropped-target"
  let targetLocation := "http://127.0.0.1:8080/blocked-target"
  let redirect303 ← codeLocationResponse 303 controlLocation
  let redirect307 ← codeLocationResponse 307 targetLocation
  let controlTarget ←
    match locationPath? controlLocation with
    | some path => pure path
    | none => throw (IO.userError s!"the 303 fixture Location {controlLocation} is not a URL")
  let (controlSource, controlProbe) ← makeSourceProbe 4151
    #["control-body".toUTF8, "control-tail".toUTF8]
  let (targetSource, targetProbe) ← makeSourceProbe 4171
    #["target-body".toUTF8, "target-tail".toUTF8]
  let traces ← IO.mkRef #[]
  let scripts ← IO.mkRef #[
    { path := "/dropping-start", status := 303, location := some controlLocation,
      response := redirect303, probe := some controlProbe },
    { path := controlTarget, status := 200, location := none,
      response := controlFinal, probe := none },
    { path := "/preserving-start", status := 307, location := some targetLocation,
      response := redirect307, probe := some targetProbe }]
  let peer : RedirectPeer := {
    scripts := scripts
    exchanges := ← IO.mkRef #[]
    followTargets := ← IO.mkRef #[]
    followSends := ← IO.mkRef 0
    fallback := fallback }
  let session : Http.Session.Session Nat := {
    config := { classify := fun _ => .permanent, trace := recordRedirect traces }
    transport := {
      send := fun hop => do
        match hop.bodySource with
        | some source => drainSource source 64
        | none => pure ()
        pure (.ok (← peerServe peer hop))
      sendSource? := some fun hop => do
        match hop.bodySource with
        | some source => do
            let reader ← source.openReader
            match ← reader.next with
            | .piece _ => do
                let response ← peerServe peer hop
                pure { progress := .started, outcome := .ok response }
            | .end => pure { progress := .notStarted, outcome := .error 0 }
            | .error _ => pure { progress := .notStarted, outcome := .error 0 }
        | none => pure { progress := .notStarted, outcome := .error 0 } } }
  let mut ok := true

  -- C16 positive control: the body-dropping 303 is followed first.
  let controlBaseline ← peer.followSends.get
  let controlRequest ← sourcePathRequest .post "/dropping-start" controlSource
  let controlOutcome ← Http.Session.Session.runWithBodySource session controlRequest
  let afterControl ← peer.followSends.get
  let controlExchanges ← peer.exchanges.get
  ok := (← checkSourceOutcome
    "C16: the 303 control returns the scripted follow-up response"
    controlFinal controlOutcome) && ok
  ok := (← checkTrue
    "C16: the 303 control advances the redirect-follow detector from its baseline"
    (afterControl > controlBaseline && afterControl > 0)) && ok
  match controlExchanges.zipIdx.findSome? (fun entry =>
      if entry.1.requestPath == "/dropping-start" then some entry else none) with
  | none => do
      reportFailure "C16: the peer records the 303 source request"
        "the recorded exchanges hold no request for /dropping-start"
      ok := false
  | some controlEntry => do
      let controlExchange := controlEntry.1
      let controlIndex := controlEntry.2
      ok := (← checkEq
        "C16: the peer answered that source request with the actual 303 status"
        303 controlExchange.responseStatus) && ok
      ok := (← checkTrue
        "C16: the peer recorded a nonzero pull from that request's own source before answering"
        (controlExchange.sourceReads > 0)) && ok
      match controlExchange.responseLocation with
      | none => do
          reportFailure "C16: the 303 response records a Location"
            "the peer recorded no Location for the 303 response"
          ok := false
      | some recordedLocation =>
          match locationPath? recordedLocation with
          | none => do
              reportFailure "C16: the recorded 303 Location names a target"
                s!"{recordedLocation} is not a representable URL"
              ok := false
          | some followPath =>
              match controlExchanges[controlIndex + 1]? with
              | none => do
                  reportFailure "C16: the peer captures the 303 follow-up"
                    "no request followed the recorded 303 response"
                  ok := false
              | some follow => do
                  ok := (← checkEq
                    "C16: the captured follow-up path equals the path of the recorded 303 Location"
                    followPath follow.requestPath) && ok
                  ok := (← checkEq
                    "C16: the recorded 303 Location is followed as a GET"
                    Method.get follow.requestMethod) && ok
                  ok := (← checkEq
                    "C16: the recorded 303 body drop sends an empty body"
                    0 follow.requestBodySize) && ok
                  ok := (← checkTrue
                    "C16: the recorded 303 body drop carries no body source"
                    (!follow.carriedSource)) && ok

  -- C15 target: the body-preserving 307 is judged after the control.
  let followSendsBeforeTarget ← peer.followSends.get
  let targetRequest ← sourcePathRequest .post "/preserving-start" targetSource
  let targetOutcome ← Http.Session.Session.runWithBodySource session targetRequest
  let followSendsAfterTarget ← peer.followSends.get
  let targetExchanges ← peer.exchanges.get
  match targetExchanges.zipIdx.findSome? (fun entry =>
      if entry.1.requestPath == "/preserving-start" then some entry else none) with
  | none => do
      reportFailure "C15: the peer records the 307 source request"
        "the recorded exchanges hold no request for /preserving-start"
      ok := false
  | some targetEntry => do
      let targetExchange := targetEntry.1
      ok := (← checkEq
        "C15: the peer answered that source request with the actual 307 status"
        307 targetExchange.responseStatus) && ok
      ok := (← checkTrue
        "C15: the peer recorded a nonzero pull from the 307 request's own source before blocking"
        (targetExchange.sourceReads > 0)) && ok
      ok := (← checkEq
        "C15: the 307 decision adds no source reopen after the recorded response"
        targetExchange.sourceOpens (← targetProbe.opens.get)) && ok
      ok := (← checkEq
        "C15: the 307 decision adds no post-response source pull"
        targetExchange.sourceReads (← targetProbe.reads.get)) && ok
      ok := (← checkEq
        "C15: the 307 adds no redirect follow-up send after the 303 control"
        followSendsBeforeTarget followSendsAfterTarget) && ok
      ok := (← checkTrue
        "C15: the 303 control kept the redirect-follow detector live and nonzero"
        (followSendsBeforeTarget > 0)) && ok
      ok := (← checkSourceOutcome
        "C15: the blocked 307 returns the peer's actual 307 response"
        redirect307 targetOutcome) && ok
      match targetExchange.responseLocation with
      | none => do
          reportFailure "C15: the 307 response records a Location"
            "the peer recorded no Location for the 307 response"
          ok := false
      | some recordedTargetLocation =>
          match locationPath? recordedTargetLocation with
          | none => do
              reportFailure "C15: the recorded 307 Location names a target"
                s!"{recordedTargetLocation} is not a representable URL"
              ok := false
          | some destinationPath =>
              let expectedTrace : RedirectTrace := {
                requestPath := targetExchange.requestPath
                status := targetExchange.responseStatus
                location := recordedTargetLocation
                result := .blocked destinationPath }
              ok := (← checkTrue
                "C15: the trace reports blocked for that same 307 and its recorded destination"
                ((← traces.get).toList.any fun trace => trace == expectedTrace)) && ok
  pure ok

end SessionIOCheck

/-! ## Peer stream-limit contract

The multiplexed-stream fixtures are one deterministic in-memory carrier per connection. `read`
blocks on a condition variable until the script supplies peer octets or ends the connection, and
`write` parses every complete outgoing frame, recording the stream identifier of each request
HEADERS frame the client emits. The detector therefore observes the client's own wire frames, not
a mock's report of them, and the same detector serves the limited case and the unlimited control.
No socket, clock, randomness, or external service takes part. -/

namespace PeerStreamLimit

open Http.H2

/-- One scripted connection's state: the peer octets the reader may still consume, whether the
peer ended the connection, the incoming write buffer a frame may straddle, whether the client
preface has been consumed, and the request HEADERS stream identifiers observed so far. -/
structure WireState where
  pending : ByteArray := ByteArray.empty
  eof : Bool := false
  buffer : ByteArray := ByteArray.empty
  prefaceSeen : Bool := false
  requestHeaders : Array UInt32 := #[]

/-- A deterministic in-memory carrier with a condition variable a script uses to release peer
octets and an observer uses to wait for a recorded frame. -/
structure WireGate where
  state : Std.Mutex WireState
  changed : Std.Condvar

/-- A gate whose reader already holds `initial` peer octets. -/
def WireGate.new (initial : ByteArray) : IO WireGate := do
  let state ← Std.Mutex.new ({ pending := initial } : WireState)
  let changed ← Std.Condvar.new
  pure { state, changed }

/-- Hand the reader `bytes` and wake every waiter. -/
def WireGate.release (gate : WireGate) (bytes : ByteArray) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with pending := state.pending ++ bytes }
    gate.changed.notifyAll

/-- End the connection after the octets the reader was already handed. -/
def WireGate.endOfStream (gate : WireGate) : IO Unit :=
  gate.state.atomically do
    let state ← get
    set { state with eof := true }
    gate.changed.notifyAll

/-- Read at most `count` octets, blocking while the reader has no octets and no end of stream. -/
def WireGate.read (gate : WireGate) (count : Nat) : IO (Except TransportError ByteArray) :=
  gate.state.atomicallyOnce gate.changed
    (pred := do
      let state ← get
      pure (state.pending.size > 0 || state.eof))
    (k := do
      let state ← get
      if state.pending.size > 0 then
        let take := min count state.pending.size
        let chunk := state.pending.extract 0 take
        set { state with pending := state.pending.extract take state.pending.size }
        pure (.ok chunk)
      else
        pure (.ok ByteArray.empty))

/-- Drop the client connection preface once its octets are complete. -/
def stripPreface (buffer : ByteArray) (seen : Bool) : ByteArray × Bool :=
  if seen then (buffer, true)
  else
    let preface := connectionPreface
    if buffer.size < preface.size then (buffer, false)
    else if buffer.extract 0 preface.size == preface then
      (buffer.extract preface.size buffer.size, true)
    else (buffer, true)

/-- Consume every complete frame in `buffer`, recording the stream identifier of each HEADERS
frame the client emits. An incomplete trailing frame stays buffered for the next write. -/
private partial def drainWrittenFrames (buffer : ByteArray) (headers : Array UInt32) :
    ByteArray × Array UInt32 :=
  if buffer.size < 9 then (buffer, headers)
  else
    match Codec.decodeHeader buffer with
    | .error _ => (buffer, headers)
    | .ok header =>
      let total := 9 + header.length
      if buffer.size < total then (buffer, headers)
      else
        let headers :=
          if header.frameType == .headers then headers.push header.streamId else headers
        drainWrittenFrames (buffer.extract total buffer.size) headers

/-- Record the client's outgoing frames and succeed without moving octets. -/
def WireGate.write (gate : WireGate) (bytes : ByteArray) : IO (Except TransportError Unit) := do
  gate.state.atomically do
    let state ← get
    let (buffer, prefaceSeen) := stripPreface (state.buffer ++ bytes) state.prefaceSeen
    let (buffer, requestHeaders) := drainWrittenFrames buffer state.requestHeaders
    set { state with buffer, prefaceSeen, requestHeaders }
    gate.changed.notifyAll
    pure (.ok ())

/-- The request HEADERS stream identifiers the client has emitted, in wire order. -/
def WireGate.observedRequestHeaders (gate : WireGate) : IO (Array UInt32) :=
  gate.state.atomically do
    let state ← get
    pure state.requestHeaders

/-- Block until the detector has recorded a request HEADERS frame for `streamId`, or the peer
ended the connection. This waits on recorded state, never on elapsed time. -/
def WireGate.awaitRequestHeaders (gate : WireGate) (streamId : UInt32) : IO Unit :=
  gate.state.atomicallyOnce gate.changed
    (pred := do
      let state ← get
      pure (state.requestHeaders.contains streamId || state.eof))
    (k := do
      pure ())

/-- The carrier this gate presents to the multiplexer. -/
def WireGate.carrier (gate : WireGate) : Carrier :=
  { write := gate.write, read := gate.read }

/-- Encode one frame, reporting a construction failure as a case setup error. -/
def encodeStreamLimitFrame (frame : Codec.Frame) : IO ByteArray := do
  match Codec.encode frame with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"the scripted frame did not encode: {reprStr error}")

/-- Encode a frame sequence for the reader or a response. -/
def encodeStreamLimitFrames (frames : Array Codec.Frame) : IO ByteArray := do
  let mut out := ByteArray.empty
  for frame in frames do
    out := out ++ (← encodeStreamLimitFrame frame)
  pure out

/-- The server's initial SETTINGS carrying exactly `settings`. -/
def peerInitialSettings (settings : Array Codec.Settings.Setting) : IO ByteArray := do
  match Codec.Settings.frame settings with
  | .ok frame => encodeStreamLimitFrame frame
  | .error error =>
    throw (IO.userError s!"the initial SETTINGS did not encode: {reprStr error}")

/-- A valid complete response head: `:status 200`, which the static table encodes by index. -/
def okStatusBlock : ByteArray :=
  (Codec.Hpack.encodeHeaderList #[⟨":status".toUTF8, "200".toUTF8⟩]
    Codec.Hpack.DynamicTable.empty .withoutIndexing false).1

/-- One complete response head on `streamId` that ends the stream. -/
def completeResponse (streamId : UInt32) : Codec.Frame :=
  ⟨.headers, Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders, streamId,
    okStatusBlock⟩

/-- A request to `path` on the in-memory target; the scripted peer decides the response. -/
def requestFor (path : String) : Http.Request :=
  { url := { scheme := "http", host := "h2.test", path } }

/-! ## Reporting -/

def passAssert (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  pure true

def failAssert (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  pure false

def assertEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then passAssert label
  else failAssert label s!"expected {repr expected}, got {repr actual}"

/-- A handle that must complete with a 200 response. -/
def checkCompleted (label : String) (handle : StreamHandle) : IO Bool := do
  match ← handle.await with
  | .ok result =>
    if result.status.code == 200 then passAssert label
    else failAssert label s!"expected status 200, got {result.status.code}"
  | .error error => failAssert label s!"the handle reported {repr error}"

/-- Start a multiplexer over a fresh gate whose reader has the server's SETTINGS and nothing
more. -/
def startMux (initial : ByteArray) : IO (Option (Multiplexer × WireGate)) := do
  let gate ← WireGate.new initial
  match ← Multiplexer.new (WireGate.carrier gate) with
  | .ok mux => pure (some (mux, gate))
  | .error error => do
    let _ ← failAssert "connection setup" s!"the multiplexer handshake was refused: {repr error}"
    pure none

/-- Submit one request, reporting a refusal. -/
def submitRequest (mux : Multiplexer) (path : String) : IO (Option StreamHandle) := do
  match ← Multiplexer.submit mux (requestFor path) with
  | .ok handle => pure (some handle)
  | .error error => do
    let _ ← failAssert "request submission" s!"{path} was refused: {repr error}"
    pure none

/-! ## The contract -/

/-- The limited case: with the peer's `MAX_CONCURRENT_STREAMS=1` and stream 1 held open, the
second request's HEADERS must not reach the wire. Once stream 1's terminal response arrives, the
queued request's HEADERS are emitted and it completes. -/
def checkPeerLimitCase : IO Bool := do
  match ← startMux (← peerInitialSettings
      #[{ id := .maxConcurrentStreams, value := 1 }]) with
  | none => pure false
  | some (mux, gate) => do
    let mut ok := true
    match ← submitRequest mux "/limited-first" with
    | none =>
      gate.endOfStream
      pure false
    | some first =>
      match ← submitRequest mux "/limited-second" with
      | none =>
        gate.endOfStream
        pure false
      | some second => do
        let observed ← gate.observedRequestHeaders
        ok := (← assertEq
          "a peer's MAX_CONCURRENT_STREAMS=1 withholds the second request's HEADERS until stream 1 ends"
          #[first.streamId] observed) && ok
        WireGate.release gate (← encodeStreamLimitFrames #[completeResponse first.streamId])
        ok := (← checkCompleted
          "stream 1 completes from the scripted terminal response" first) && ok
        gate.awaitRequestHeaders second.streamId
        let afterFirstEnds ← gate.observedRequestHeaders
        ok := (← assertEq
          "after stream 1 ends the queued second request's HEADERS are emitted"
          #[first.streamId, second.streamId] afterFirstEnds) && ok
        WireGate.release gate (← encodeStreamLimitFrames #[completeResponse second.streamId])
        ok := (← checkCompleted
          "the queued second stream completes once capacity frees" second) && ok
        gate.endOfStream
        pure ok

/-- The affirmative detector control: with no `MAX_CONCURRENT_STREAMS` in the peer's SETTINGS the
caller's cap is unlimited, so the same detector must record both request HEADERS before either
completes. This shows the detector reports emitted frames rather than merely their absence. -/
def checkUnlimitedControl : IO Bool := do
  match ← startMux (← peerInitialSettings #[]) with
  | none => pure false
  | some (mux, gate) => do
    match ← submitRequest mux "/unlimited-first" with
    | none =>
      gate.endOfStream
      pure false
    | some first =>
      match ← submitRequest mux "/unlimited-second" with
      | none =>
        gate.endOfStream
        pure false
      | some second => do
        let observed ← gate.observedRequestHeaders
        let ok ← assertEq
          "without MAX_CONCURRENT_STREAMS the same detector observes both requests before either completes"
          #[first.streamId, second.streamId] observed
        gate.endOfStream
        pure ok

/-- The peer stream-limit scenario: the limited case followed by its affirmative detector
control in the same invocation. -/
def checkPeerStreamLimit : IO Bool := do
  let limited ← checkPeerLimitCase
  let control ← checkUnlimitedControl
  pure (limited && control)

end PeerStreamLimit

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
  allOk := (← checkResponseBeforeSourceEnds) && allOk
  allOk := (← checkMissingSourceCapability) && allOk
  allOk := (← checkBufferedBodyRefusal) && allOk
  allOk := (← checkConflictingBodyForms) && allOk
  allOk := (← checkFailureAfterBodyStarted) && allOk
  allOk := (← checkRedirectReplayDecision) && allOk
  allOk := (← PeerStreamLimit.checkPeerStreamLimit) && allOk
  if allOk then
    IO.println "session effect check: all assertions passed"
  else
    throw (IO.userError "session effect check: at least one assertion failed")

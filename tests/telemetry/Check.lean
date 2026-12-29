/-
  HTTP telemetry seam checks: driving the public session entry points and the public
  `Http.Telemetry` value over deterministic in-memory transports and stream handles.

  Actor: an application caller supplying `Http.Session.Config` and an
  `Http.Telemetry.Observer` value to the public session routes. Boundary: one public session
  invocation (`Session.run`, `Session.runWithBodyLimit`, `Session.runWithBodySource`,
  `Session.openStreamWith`) or the public `Http.Telemetry` value itself, plus the compiler
  closure of the `Http` module tree.

  All transports, body sources, raw streams and observers are in-memory values. URLs are
  loopback literals used only for canonical origin and redirect resolution; no socket is opened,
  no clock is read, no randomness is drawn, and no external service is reached.

  Run from the repository root after building the library:
    nix develop "path:$PWD" -c lake env lean --run tests/telemetry/Check.lean
-/
import Http.Session
import Http.Telemetry
import Http.Protocol
import Http.Client.HeaderPolicy
import Http.Client.Profile
import Http.Client.Signer
import Lean

open Http

namespace TelemetryCheck

/-! ## Reporting -/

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

def checkBytesArray (label : String) (expected actual : Array ByteArray) : IO Bool := do
  let countOk ← checkEq (label ++ ": count") expected.size actual.size
  if !countOk then
    pure false
  else do
    let mut ok := true
    for i in List.range expected.size do
      let e := expected.getD i ByteArray.empty
      let a := actual.getD i ByteArray.empty
      ok := (← checkEqBytes (label ++ s!"[{i}]") e a) && ok
    pure ok

def indexOfEvent (needle : String) (events : Array String) : Option Nat :=
  events.toList.findIdx? fun event => event == needle

def checkBefore (label : String) (first second : Option Nat) : IO Bool :=
  match first, second with
  | some i, some j => checkTrue label (i < j)
  | none, _ => do
      reportFailure label "the first event was not recorded"
      pure false
  | _, none => do
      reportFailure label "the second event was not recorded"
      pure false

/-! ## Fixtures -/

inductive TestError where
  | sentinel
  | other
deriving Repr, BEq, DecidableEq

def methodLabel : Method → String
  | .get => "GET"
  | .head => "HEAD"
  | .post => "POST"
  | .put => "PUT"
  | .patch => "PATCH"
  | .delete => "DELETE"
  | .extension token => token.text

def headerArray (pairs : List (String × String)) : IO (Array Header) := do
  let mut headers := #[]
  for pair in pairs do
    let (name, value) := pair
    match Header.of? name value with
    | .ok header => headers := headers.push header
    | .error error =>
        throw (IO.userError s!"the header fixture {name} is invalid: {reprStr error}")
  pure headers

def parseUrl (text : String) : IO Url := do
  match Url.parse? text with
  | some url => pure url
  | none => throw (IO.userError s!"the fixture URL {text} is not representable")

def fixtureUrl (path : String) : IO Url :=
  parseUrl s!"http://127.0.0.1:8080{path}"

def pathRequest (path : String) : IO Request := do
  let url ← fixtureUrl path
  pure { method := .get, url }

def bodyResponse (body : ByteArray) : IO Response :=
  pure { version := Version.http11, status := { code := 200 }, body }

def responseWith (code : Nat) (body : ByteArray := ByteArray.empty)
    (location : Option String := none) : IO Response := do
  let headers ←
    match location with
    | some value => do
        let header ←
          match Header.of? "Location" value with
          | .ok header => pure header
          | .error error =>
              throw (IO.userError
                s!"the redirect fixture Location {value} is invalid: {reprStr error}")
        pure #[header]
    | none => pure #[]
  pure { version := Version.http11, status := { code }, headers, body }

def checkResponse (label : String) (expected actual : Response) : IO Bool := do
  let versionOk ← checkEq (label ++ ": version") expected.version actual.version
  let statusOk ← checkEq (label ++ ": status") expected.status actual.status
  let headersOk ← checkEq (label ++ ": headers") expected.headers actual.headers
  let bodyOk ← checkEqBytes (label ++ ": body") expected.body actual.body
  pure (versionOk && statusOk && headersOk && bodyOk)

def checkSameRequest (label : String) (expected actual : Request) : IO Bool := do
  let methodOk ← checkEq (label ++ ": method") expected.method actual.method
  let urlOk ← checkEq (label ++ ": url") expected.url actual.url
  let headersOk ← checkEq (label ++ ": headers") expected.headers actual.headers
  let bodyOk ← checkEqBytes (label ++ ": body") expected.body actual.body
  pure (methodOk && urlOk && headersOk && bodyOk)

def makePieceSource (pieces : Array ByteArray) : IO (BodySource × IO.Ref Nat) := do
  let opens ← IO.mkRef 0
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
            pure (.piece piece)
        | none => pure .end } }
  pure (source, opens)

def pullAll (source : BodySource) (fuel : Nat := 100) : IO (Array ByteArray) := do
  let reader ← source.openReader
  let rec go (remaining : Nat) (acc : Array ByteArray) : IO (Array ByteArray) :=
    match remaining with
    | 0 => pure acc
    | remaining + 1 => do
        match ← reader.next with
        | .piece piece => go remaining (acc.push piece)
        | .end => pure acc
        | .error detail => throw (IO.userError detail)
  go fuel #[]

def pullRequestPieces (request : Request) (fuel : Nat := 100) :
    IO (Array ByteArray) :=
  match request.bodySource with
  | some source => pullAll source fuel
  | none => pure #[]

def checkSourceRequest (label : String) (expectedMethod : Method) (expectedUrl : Url)
    (expectedHeaders : Array Header) (expectedPieces : Array ByteArray)
    (actual : Request) : IO Bool := do
  let methodOk ← checkEq (label ++ ": method") expectedMethod actual.method
  let urlOk ← checkEq (label ++ ": url") expectedUrl actual.url
  let headersOk ← checkEq (label ++ ": headers") expectedHeaders actual.headers
  let bodyOk ← checkEqBytes (label ++ ": whole body") ByteArray.empty actual.body
  match actual.bodySource with
  | none => do
      reportFailure (label ++ ": body source") "the request carries no body source"
      pure false
  | some source => do
      let expectedLength := expectedPieces.foldl (fun total piece => total + piece.size) 0
      let lengthOk ← checkEq (label ++ ": source length") (some expectedLength) source.length
      let pieces ← pullAll source
      let piecesOk ← checkBytesArray (label ++ ": source pieces") expectedPieces pieces
      pure (methodOk && urlOk && headersOk && bodyOk && lengthOk && piecesOk)

/-! ## Recording observer and configuration -/

def directionLabel : Http.Telemetry.PayloadDirection → String
  | .request => "request"
  | .response => "response"

def redirectKindLabel : Http.Telemetry.RedirectKind → String
  | .followed => "followed"
  | .notFollowed => "notFollowed"
  | .hopLimit => "hopLimit"
  | .blocked => "blocked"
  | .unsupportedLocation => "unsupportedLocation"

def decisionLabel : Http.Policy.Redirect.Decision → String
  | .follow _ => "follow"
  | .notFollowed (.hopLimit limit) => s!"hopLimit:{limit}"
  | .notFollowed (.notRedirect code) => s!"notRedirect:{code}"
  | .notFollowed (.unsupportedRedirectStatus code) => s!"unsupportedRedirectStatus:{code}"

def redirectResultLabel : Http.Session.RedirectTraceResult → String
  | .resolved destination decision => s!"resolved:{destination.path}:{decisionLabel decision}"
  | .unsupported => "unsupported"
  | .blocked destination => s!"blocked:{destination.path}"

def exceptLabel : Except TestError Response → String
  | .ok response => s!"ok:{response.status.code}"
  | .error _ => "error"

def streamExceptLabel : Except (Http.Session.StreamFailure TestError) Response → String
  | .ok response => s!"ok:{response.status.code}"
  | .error _ => "error"

def traceLabel : Http.Session.TraceEvent TestError → String
  | .attempt request number outcome =>
      s!"traceAttempt:{methodLabel request.method}:{request.url.path}:{number}:{exceptLabel outcome}"
  | .redirect request response location result =>
      s!"traceRedirect:{request.url.path}:{response.status.code}:{location}:{redirectResultLabel result}"

def streamTraceLabel : Http.Session.StreamTraceEvent TestError → String
  | .attempt request streamId outcome =>
      s!"streamTraceAttempt:{request.url.path}:{streamId}:{streamExceptLabel outcome}"

structure Recorder where
  order : IO.Ref (Array String)
  starts : IO.Ref (Array Http.Telemetry.ClientStart)
  hopContexts : IO.Ref (Array Http.Telemetry.HopContext)
  attemptContexts : IO.Ref (Array Http.Telemetry.AttemptContext)
  payloads : IO.Ref (Array Http.Telemetry.PayloadObservation)
  attempts : IO.Ref (Array Http.Telemetry.AttemptObservation)
  retries : IO.Ref (Array Http.Telemetry.RetryObservation)
  redirects : IO.Ref (Array Http.Telemetry.RedirectObservation)
  lifecycles : IO.Ref (Array Http.Telemetry.ClientLifecycle)
  servers : IO.Ref Nat
  zeroPayload : IO.Ref Bool

def Recorder.new : IO Recorder := do
  pure {
    order := ← IO.mkRef #[]
    starts := ← IO.mkRef #[]
    hopContexts := ← IO.mkRef #[]
    attemptContexts := ← IO.mkRef #[]
    payloads := ← IO.mkRef #[]
    attempts := ← IO.mkRef #[]
    retries := ← IO.mkRef #[]
    redirects := ← IO.mkRef #[]
    lifecycles := ← IO.mkRef #[]
    servers := ← IO.mkRef 0
    zeroPayload := ← IO.mkRef false }

def Recorder.observer (recorder : Recorder)
    (hopHeaders : Http.Telemetry.HopContext → Request → IO (Array Header) :=
      fun _ _ => pure #[])
    (attemptHeaders : Http.Telemetry.AttemptContext → Request → IO (Array Header) :=
      fun _ _ => pure #[]) : Http.Telemetry.Observer := {
  prepareHop := fun context request => do
    recorder.hopContexts.modify fun prior => prior.push context
    recorder.order.modify fun prior => prior.push s!"hop:{context.hop}"
    hopHeaders context request
  prepareAttempt := fun context request => do
    recorder.attemptContexts.modify fun prior => prior.push context
    recorder.order.modify fun prior =>
      prior.push s!"attemptPrep:{context.hop}:{context.attempt}"
    attemptHeaders context request
  onClientStart := fun start => do
    recorder.order.modify fun prior => prior.push "clientStart"
    recorder.starts.modify fun prior => prior.push start
  onAttempt := fun attempt => do
    recorder.order.modify fun prior =>
      prior.push s!"attempt:{attempt.hop}:{attempt.attempt}"
    recorder.attempts.modify fun prior => prior.push attempt
  onPayload := fun payload => do
    if payload.bytes == 0 then
      recorder.zeroPayload.modify fun _ => true
    recorder.order.modify fun prior =>
      prior.push
        s!"payload:{payload.hop}:{payload.attempt}:{directionLabel payload.direction}:{payload.bytes}"
    recorder.payloads.modify fun prior => prior.push payload
  onRetry := fun retry => do
    recorder.order.modify fun prior =>
      prior.push s!"retry:{retry.hop}:{retry.attempt}:{retry.delayMs}"
    recorder.retries.modify fun prior => prior.push retry
  onRedirect := fun redirect => do
    recorder.order.modify fun prior =>
      prior.push
        s!"redirect:{redirect.hop}:{redirect.status.code}:{redirectKindLabel redirect.kind}"
    recorder.redirects.modify fun prior => prior.push redirect
  onClientComplete := fun lifecycle => do
    recorder.order.modify fun prior => prior.push "clientComplete"
    recorder.lifecycles.modify fun prior => prior.push lifecycle
  onServerComplete := fun _ => do
    recorder.servers.modify fun count => count + 1 }

def Recorder.defaultConfig (recorder : Recorder)
    (classify : TestError → Http.Session.RetryClass := fun _ => .permanent)
    (policy : Http.Policy.Retry.Policy Nat := {})
    (profile : Option Http.Client.Profile := none)
    (ownerLane? : Option Http.Session.OwnerLane := none) :
    Http.Session.Config TestError := {
  classify := classify
  policy := policy
  sleep := fun delay => recorder.order.modify fun prior => prior.push s!"sleep:{delay}"
  jitter := pure 0
  trace := fun event => recorder.order.modify fun prior => prior.push (traceLabel event)
  streamTrace := fun event =>
    recorder.order.modify fun prior => prior.push (streamTraceLabel event)
  ownerLane? := ownerLane?
  profile := profile }

def Recorder.config (recorder : Recorder) (telemetry : Http.Telemetry.Observer)
    (classify : TestError → Http.Session.RetryClass := fun _ => .permanent)
    (policy : Http.Policy.Retry.Policy Nat := {})
    (profile : Option Http.Client.Profile := none)
    (ownerLane? : Option Http.Session.OwnerLane := none) :
    Http.Session.Config TestError := {
  recorder.defaultConfig classify policy profile ownerLane? with telemetry := telemetry }

def scriptedSend (recorder : Recorder) (requests : IO.Ref (Array Request))
    (script : IO.Ref (List (Except TestError Response))) :
    Request → IO (Except TestError Response) := fun request => do
  let earlier ← requests.get
  requests.modify fun prior => prior.push request
  recorder.order.modify fun prior =>
    prior.push s!"send:{earlier.size + 1}:{methodLabel request.method}:{request.url.path}"
  let items ← script.get
  match items with
  | next :: rest => do
      script.set rest
      pure next
  | [] => throw (IO.userError "the scripted transport ran out of responses")

def scriptedSendBounded (recorder : Recorder) (requests : IO.Ref (Array Request))
    (limits : IO.Ref (Array Nat))
    (script : IO.Ref (List (Except (Http.Session.BoundedFailure TestError) Response))) :
    Nat → Request → IO (Except (Http.Session.BoundedFailure TestError) Response) :=
  fun limit request => do
    requests.modify fun prior => prior.push request
    limits.modify fun prior => prior.push limit
    recorder.order.modify fun prior =>
      prior.push s!"sendBounded:{limit}:{methodLabel request.method}:{request.url.path}"
    let items ← script.get
    match items with
    | next :: rest => do
        script.set rest
        pure next
    | [] => throw (IO.userError "the scripted bounded transport ran out of responses")

def forbidSend (label : String) : Request → IO (Except TestError Response) :=
  fun _ => throw (IO.userError s!"{label}: the forbidden legacy send was reached")

def forbidBounded : Nat → Request → IO (Except (Http.Session.BoundedFailure TestError) Response) :=
  fun _ _ => throw (IO.userError "the forbidden bounded send was reached")

def sumBytesFor (payloads : Array Http.Telemetry.PayloadObservation)
    (hop attempt : Nat) : Http.Telemetry.PayloadBytes :=
  payloads.foldl (init := ({} : Http.Telemetry.PayloadBytes)) fun acc payload =>
    if payload.hop == hop && payload.attempt == attempt then
      match payload.direction with
      | .request => { acc with requestBytes := acc.requestBytes + payload.bytes }
      | .response => { acc with responseBytes := acc.responseBytes + payload.bytes }
    else acc

def sumAllBytes (payloads : Array Http.Telemetry.PayloadObservation) :
    Http.Telemetry.PayloadBytes :=
  payloads.foldl (init := ({} : Http.Telemetry.PayloadBytes)) fun acc payload =>
    match payload.direction with
    | .request => { acc with requestBytes := acc.requestBytes + payload.bytes }
    | .response => { acc with responseBytes := acc.responseBytes + payload.bytes }

def checkByteSums (label : String) (recorder : Recorder) : IO Bool := do
  let payloads ← recorder.payloads.get
  let attempts ← recorder.attempts.get
  let lifecycles ← recorder.lifecycles.get
  let mut ok := true
  for attempt in attempts do
    let expected := sumBytesFor payloads attempt.hop attempt.attempt
    ok := (← checkEq
      (label ++ s!" attempt {attempt.hop}/{attempt.attempt} bytes equal its payload increments")
      expected attempt.bytes) && ok
  let allBytes := sumAllBytes payloads
  for lifecycle in lifecycles do
    ok := (← checkEq
      (label ++ " lifecycle bytes equal the sum of payload increments")
      allBytes lifecycle.bytes) && ok
  pure ok

def checkNoCallbacks (label : String) (recorder : Recorder) : IO Bool := do
  let order ← recorder.order.get
  let starts ← recorder.starts.get
  let payloads ← recorder.payloads.get
  let attempts ← recorder.attempts.get
  let retries ← recorder.retries.get
  let redirects ← recorder.redirects.get
  let lifecycles ← recorder.lifecycles.get
  let serverCount ← recorder.servers.get
  let empty := order.isEmpty && starts.isEmpty && payloads.isEmpty && attempts.isEmpty
    && retries.isEmpty && redirects.isEmpty && lifecycles.isEmpty
    && serverCount == 0
  if empty then
    checkTrue (label ++ ": emits no callback and no trace") true
  else
    reportFailure (label ++ ": emits no callback and no trace")
      s!"order={repr order}, starts={starts.size}, payloads={payloads.size}, attempts={attempts.size}, retries={retries.size}, redirects={redirects.size}, lifecycles={lifecycles.size}, servers={serverCount}"
    pure false

def Recorder.invariants (label : String) (recorder : Recorder) : IO Bool := do
  let payloads ← recorder.payloads.get
  let starts ← recorder.starts.get
  let lifecycles ← recorder.lifecycles.get
  let servers ← recorder.servers.get
  let zeroPayload ← recorder.zeroPayload.get
  let order ← recorder.order.get
  let allPositive := payloads.all fun payload => payload.bytes > 0
  let mut ok := true
  ok := (← checkTrue (label ++ ": no zero-byte payload observation")
    (!zeroPayload && allPositive)) && ok
  ok := (← checkEq (label ++ ": Session never calls onServerComplete") 0 servers) && ok
  if !lifecycles.isEmpty then do
    ok := (← checkTrue (label ++ ": every lifecycle follows a client start")
      (!starts.isEmpty)) && ok
    ok := (← checkBefore (label ++ ": clientStart precedes clientComplete")
      (indexOfEvent "clientStart" order) (indexOfEvent "clientComplete" order)) && ok
  pure ok

/-- Derive the allocated client lifecycle token from the recorded `onClientStart`, assert it is
nonzero, and assert every recorded context, attempt and lifecycle for that logical request carries
the same token with the defaulted parent and destination role. -/
def checkSessionRequestId (label : String) (recorder : Recorder) : IO (Nat × Bool) := do
  let starts ← recorder.starts.get
  match starts[0]? with
  | none => do
      reportFailure (label ++ ": allocated requestId from onClientStart")
        "no onClientStart was recorded"
      pure (0, false)
  | some start => do
      let token := start.requestId
      let mut ok := true
      ok := (← checkTrue (label ++ ": allocated requestId is nonzero")
        (token != 0)) && ok
      let hops ← recorder.hopContexts.get
      let preps ← recorder.attemptContexts.get
      let attempts ← recorder.attempts.get
      let lifecycles ← recorder.lifecycles.get
      ok := (← checkTrue
        (label ++ ": every prepareHop carries the allocated requestId and defaulted parent and destinationRole")
        (hops.all fun context =>
          context.requestId == token && context.parent == none
            && context.destinationRole == none)) && ok
      ok := (← checkTrue
        (label ++ ": every prepareAttempt carries the allocated requestId and defaulted parent and destinationRole")
        (preps.all fun context =>
          context.requestId == token && context.parent == none
            && context.destinationRole == none)) && ok
      ok := (← checkTrue
        (label ++ ": every attempt observation carries the allocated requestId and defaulted parent and destinationRole")
        (attempts.all fun attempt =>
          attempt.requestId == token && attempt.parent == none
            && attempt.destinationRole == none)) && ok
      ok := (← checkTrue
        (label ++ ": every client lifecycle carries the allocated requestId and defaulted parent and destinationRole")
        (lifecycles.all fun lifecycle =>
          lifecycle.requestId == token && lifecycle.parent == none
            && lifecycle.destinationRole == none)) && ok
      pure (token, ok)

def prepSequence (events : Array String) : Array String :=
  events.filter fun event =>
    event == "clientStart" || event.startsWith "hop:" || event.startsWith "attemptPrep:"

def traceSequence (events : Array String) : Array String :=
  events.filter fun event =>
    event.startsWith "traceAttempt:" || event.startsWith "traceRedirect:"
      || event.startsWith "streamTraceAttempt:"

def streamTraceSequence (events : Array String) : Array String :=
  events.filter fun event => event.startsWith "streamTraceAttempt:"

def redirectSequence (events : Array String) : Array String :=
  events.filter fun event =>
    event.startsWith "traceRedirect:" || event.startsWith "redirect:"

/-! ## TS1: inert default and explicit empty observer -/

def checkTS1Inert : IO Bool := do
  let mut ok := true
  let url ← fixtureUrl "/inert"
  let request : Request := { method := .get, url }
  let hopHeaders ← Http.Telemetry.Observer.inert.prepareHop { hop := 0 } request
  ok := (← checkEq "TS1: inert prepareHop returns no headers"
    (#[] : Array Header) hopHeaders) && ok
  let attemptHeaders ←
    Http.Telemetry.Observer.inert.prepareAttempt { hop := 0, attempt := 1 } request
  ok := (← checkEq "TS1: inert prepareAttempt returns no headers"
    (#[] : Array Header) attemptHeaders) && ok
  let start : Http.Telemetry.ClientStart := { method := .get, url }
  let payload : Http.Telemetry.PayloadObservation :=
    { hop := 0, attempt := 1, direction := .response, bytes := 3 }
  let attempt : Http.Telemetry.AttemptObservation :=
    { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
      bytes := ({} : Http.Telemetry.PayloadBytes) }
  let retry : Http.Telemetry.RetryObservation :=
    { hop := 0, attempt := 1, delayMs := 10, outcome := .failure .transport }
  let redirect : Http.Telemetry.RedirectObservation :=
    { hop := 0, status := { code := 302 }, kind := .followed }
  let lifecycle : Http.Telemetry.ClientLifecycle :=
    { method := .get, url, outcome := .response ({ code := 200 } : Status),
      retries := 0, redirects := 0, bytes := ({} : Http.Telemetry.PayloadBytes) }
  let server : Http.Telemetry.ServerLifecycle :=
    { method := none, routeTemplate := some { text := "/users/{id}" },
      outcome := .response ({ code := 200 } : Status), bytes := ({} : Http.Telemetry.PayloadBytes) }
  let _ ← Http.Telemetry.Observer.inert.onClientStart start
  let _ ← Http.Telemetry.Observer.inert.onAttempt attempt
  let _ ← Http.Telemetry.Observer.inert.onPayload payload
  let _ ← Http.Telemetry.Observer.inert.onRetry retry
  let _ ← Http.Telemetry.Observer.inert.onRedirect redirect
  let _ ← Http.Telemetry.Observer.inert.onClientComplete lifecycle
  let _ ← Http.Telemetry.Observer.inert.onServerComplete server
  ok := (← checkTrue
    "TS1: inert observation callbacks complete and emit nothing" true) && ok
  ok := (← checkEq "TS1: server lifecycle carries the application route template"
    (some { text := "/users/{id}" } : Option Http.Telemetry.RouteTemplate)
    server.routeTemplate) && ok

  let baseHeaders ← headerArray [("X-Caller", "keep")]
  let expectedRun ← responseWith 200 "hello".toUTF8
  let expectedBounded ← responseWith 200 "bounded".toUTF8
  let expectedSource ← responseWith 200 "sourced".toUTF8
  let expectedStream ← responseWith 200 "streamed".toUTF8

  -- Whole-response route: default Config (no telemetry supplied) versus explicit telemetry := {}
  let runUrl ← fixtureUrl "/inert-run"
  let runRequest : Request :=
    { method := .post, url := runUrl, headers := baseHeaders, body := "payload".toUTF8 }
  let requestsDefault ← IO.mkRef #[]
  let requestsEmpty ← IO.mkRef #[]
  let scriptDefault ← IO.mkRef [.ok expectedRun]
  let scriptEmpty ← IO.mkRef [.ok expectedRun]
  let recDefault ← Recorder.new
  let recEmpty ← Recorder.new
  let sessionDefault : Http.Session.Session TestError := {
    config := recDefault.defaultConfig
    transport := { send := scriptedSend recDefault requestsDefault scriptDefault } }
  let sessionEmpty : Http.Session.Session TestError := {
    config := recEmpty.config {}
    transport := { send := scriptedSend recEmpty requestsEmpty scriptEmpty } }
  let outDefault ← Http.Session.Session.run sessionDefault runRequest
  let outEmpty ← Http.Session.Session.run sessionEmpty runRequest
  match outDefault, outEmpty with
  | .ok actualDefault, .ok actualEmpty => do
      ok := (← checkResponse "TS1: default run returns the baseline response"
        expectedRun actualDefault) && ok
      ok := (← checkResponse "TS1: run with telemetry := {} returns the baseline response"
        expectedRun actualEmpty) && ok
  | _, _ => do
      reportFailure "TS1: run returns the baseline response in both configurations"
        "one of the run calls did not return a response"
      ok := false
  let defaultRequests ← requestsDefault.get
  let emptyRequests ← requestsEmpty.get
  ok := (← checkEq "TS1: default run sends one request" 1 defaultRequests.size) && ok
  ok := (← checkEq "TS1: explicit empty observer run sends one request" 1 emptyRequests.size) && ok
  match defaultRequests[0]?, emptyRequests[0]? with
  | some a, some b => do
      ok := (← checkSameRequest "TS1: default run sends the caller request byte-identically"
        runRequest a) && ok
      ok := (← checkSameRequest
        "TS1: explicit empty observer sends the caller request byte-identically" runRequest b) && ok
      ok := (← checkSameRequest "TS1: both run configurations present identical requests" a b) && ok
  | _, _ => do
      reportFailure "TS1: run requests were captured" "one of the runs sent no request"
      ok := false
  ok := (← checkEq "TS1: default run trace equals the baseline trace"
    (#["traceAttempt:POST:/inert-run:1:ok:200"] : Array String)
    (traceSequence (← recDefault.order.get))) && ok
  ok := (← checkEq "TS1: explicit empty observer trace equals the baseline trace"
    (#["traceAttempt:POST:/inert-run:1:ok:200"] : Array String)
    (traceSequence (← recEmpty.order.get))) && ok

  -- Bounded route
  let boundedUrl ← fixtureUrl "/inert-bounded"
  let boundedRequest : Request :=
    { method := .post, url := boundedUrl, headers := baseHeaders,
      body := "bounded-body".toUTF8 }
  let boundedReqDefault ← IO.mkRef #[]
  let boundedReqEmpty ← IO.mkRef #[]
  let limitsDefault ← IO.mkRef #[]
  let limitsEmpty ← IO.mkRef #[]
  let boundedScriptDefault ← IO.mkRef [(.ok expectedBounded :
    Except (Http.Session.BoundedFailure TestError) Response)]
  let boundedScriptEmpty ← IO.mkRef [(.ok expectedBounded :
    Except (Http.Session.BoundedFailure TestError) Response)]
  let bRecDefault ← Recorder.new
  let bRecEmpty ← Recorder.new
  let bSessionDefault : Http.Session.Session TestError := {
    config := bRecDefault.defaultConfig
    transport := {
      send := forbidSend "TS1 bounded default"
      sendBounded? := some (scriptedSendBounded bRecDefault boundedReqDefault limitsDefault
        boundedScriptDefault) } }
  let bSessionEmpty : Http.Session.Session TestError := {
    config := bRecEmpty.config {}
    transport := {
      send := forbidSend "TS1 bounded explicit"
      sendBounded? := some (scriptedSendBounded bRecEmpty boundedReqEmpty limitsEmpty
        boundedScriptEmpty) } }
  let bOutDefault ← Http.Session.Session.runWithBodyLimit bSessionDefault boundedRequest 4096
  let bOutEmpty ← Http.Session.Session.runWithBodyLimit bSessionEmpty boundedRequest 4096
  match bOutDefault, bOutEmpty with
  | .ok actualDefault, .ok actualEmpty => do
      ok := (← checkResponse "TS1: default bounded run returns the baseline response"
        expectedBounded actualDefault) && ok
      ok := (← checkResponse "TS1: bounded run with telemetry := {} returns the baseline response"
        expectedBounded actualEmpty) && ok
  | _, _ => do
      reportFailure "TS1: bounded run returns the baseline response in both configurations"
        "one of the bounded run calls did not return a response"
      ok := false
  let bReqD ← boundedReqDefault.get
  let bReqE ← boundedReqEmpty.get
  ok := (← checkEq "TS1: bounded run sends one request" 1 bReqD.size) && ok
  ok := (← checkEq "TS1: bounded run with explicit empty observer sends one request"
    1 bReqE.size) && ok
  match bReqD[0]?, bReqE[0]? with
  | some a, some b => do
      ok := (← checkSameRequest
        "TS1: default bounded run sends the caller request byte-identically"
        boundedRequest a) && ok
      ok := (← checkSameRequest
        "TS1: explicit empty observer bounded run sends the caller request byte-identically"
        boundedRequest b) && ok
      ok := (← checkSameRequest
        "TS1: both bounded configurations present identical requests" a b) && ok
  | _, _ => do
      reportFailure "TS1: bounded requests were captured" "one of the runs sent no request"
      ok := false
  ok := (← checkEq "TS1: default bounded trace equals the baseline trace"
    (#["traceAttempt:POST:/inert-bounded:1:ok:200"] : Array String)
    (traceSequence (← bRecDefault.order.get))) && ok
  ok := (← checkEq "TS1: explicit empty bounded trace equals the baseline trace"
    (#["traceAttempt:POST:/inert-bounded:1:ok:200"] : Array String)
    (traceSequence (← bRecEmpty.order.get))) && ok

  -- Source route
  let sourceUrl ← fixtureUrl "/inert-source"
  let sourcePieces : Array ByteArray := #["ab".toUTF8, "cde".toUTF8]
  let sourceReqDefault ← IO.mkRef #[]
  let sourceReqEmpty ← IO.mkRef #[]
  let sRecDefault ← Recorder.new
  let sRecEmpty ← Recorder.new
  let sSourceDefault ← makePieceSource sourcePieces
  let sSourceEmpty ← makePieceSource sourcePieces
  let sourceRequestDefault : Request :=
    { method := .post, url := sourceUrl, headers := baseHeaders,
      bodySource := some sSourceDefault.1 }
  let sourceRequestEmpty : Request :=
    { method := .post, url := sourceUrl, headers := baseHeaders,
      bodySource := some sSourceEmpty.1 }
  let sSessionDefault : Http.Session.Session TestError := {
    config := sRecDefault.defaultConfig
    transport := {
      send := forbidSend "TS1 source default"
      sendSource? := some fun request => do
        sourceReqDefault.modify fun prior => prior.push request
        sRecDefault.order.modify fun prior =>
          prior.push s!"sendSource:{methodLabel request.method}:{request.url.path}"
        let _ ← pullRequestPieces request
        pure { progress := .started, outcome := .ok expectedSource } } }
  let sSessionEmpty : Http.Session.Session TestError := {
    config := sRecEmpty.config {}
    transport := {
      send := forbidSend "TS1 source explicit"
      sendSource? := some fun request => do
        sourceReqEmpty.modify fun prior => prior.push request
        sRecEmpty.order.modify fun prior =>
          prior.push s!"sendSource:{methodLabel request.method}:{request.url.path}"
        let _ ← pullRequestPieces request
        pure { progress := .started, outcome := .ok expectedSource } } }
  let sOutDefault ← Http.Session.Session.runWithBodySource sSessionDefault sourceRequestDefault
  let sOutEmpty ← Http.Session.Session.runWithBodySource sSessionEmpty sourceRequestEmpty
  match sOutDefault, sOutEmpty with
  | .ok actualDefault, .ok actualEmpty => do
      ok := (← checkResponse "TS1: default source run returns the baseline response"
        expectedSource actualDefault) && ok
      ok := (← checkResponse "TS1: source run with telemetry := {} returns the baseline response"
        expectedSource actualEmpty) && ok
  | _, _ => do
      reportFailure "TS1: source run returns the baseline response in both configurations"
        "one of the source runs did not return a response"
      ok := false
  let sReqD ← sourceReqDefault.get
  let sReqE ← sourceReqEmpty.get
  ok := (← checkEq "TS1: source run sends one request" 1 sReqD.size) && ok
  ok := (← checkEq "TS1: source run with explicit empty observer sends one request"
    1 sReqE.size) && ok
  match sReqD[0]?, sReqE[0]? with
  | some a, some b => do
      ok := (← checkSourceRequest
        "TS1: default source request is byte-identical to the caller request"
        .post sourceUrl baseHeaders sourcePieces a) && ok
      ok := (← checkSourceRequest
        "TS1: explicit empty observer source request is byte-identical to the caller request"
        .post sourceUrl baseHeaders sourcePieces b) && ok
  | _, _ => do
      reportFailure "TS1: source requests were captured" "one of the runs sent no request"
      ok := false
  ok := (← checkEq "TS1: default source trace equals the baseline trace"
    (#["traceAttempt:POST:/inert-source:1:ok:200"] : Array String)
    (traceSequence (← sRecDefault.order.get))) && ok
  ok := (← checkEq "TS1: explicit empty source trace equals the baseline trace"
    (#["traceAttempt:POST:/inert-source:1:ok:200"] : Array String)
    (traceSequence (← sRecEmpty.order.get))) && ok

  -- Unified stream route
  let streamUrl ← fixtureUrl "/inert-stream"
  let streamRequest : Request := { method := .get, url := streamUrl, headers := baseHeaders }
  let openDefault ← IO.mkRef #[]
  let openEmpty ← IO.mkRef #[]
  let streamRecDefault ← Recorder.new
  let streamRecEmpty ← Recorder.new
  let rawStream (record : IO.Ref (Array Request)) (recorder : Recorder) (request : Request) :
      Http.Session.StreamKind →
      IO (Except (Http.Session.StreamPolicyFailure TestError)
        (Http.Session.RawStream TestError)) :=
    fun _ => do
      record.modify fun prior => prior.push request
      recorder.order.modify fun prior =>
        prior.push s!"openStream:{methodLabel request.method}:{request.url.path}"
      pure (.ok {
        streamId? := pure (.ok (some (1 : UInt32)))
        await := pure (.ok expectedStream)
        next? := none
        complete? := some (pure (.ok ()))
        cancel := pure (.ok ())
        deadline := pure (.ok ()) })
  let stSessionDefault : Http.Session.Session TestError := {
    config := streamRecDefault.defaultConfig
    transport := {
      send := forbidSend "TS1 stream default"
      openStreamPolicy? := some (fun request kind =>
        rawStream openDefault streamRecDefault request kind) } }
  let stSessionEmpty : Http.Session.Session TestError := {
    config := streamRecEmpty.config {}
    transport := {
      send := forbidSend "TS1 stream explicit"
      openStreamPolicy? := some (fun request kind =>
        rawStream openEmpty streamRecEmpty request kind) } }
  let stDefault ← Http.Session.Session.openStreamWith stSessionDefault streamRequest .awaitOnly
  let stEmpty ← Http.Session.Session.openStreamWith stSessionEmpty streamRequest .awaitOnly
  match stDefault, stEmpty with
  | .ok handleDefault, .ok handleEmpty => do
      let resultDefault ← handleDefault.await
      let resultEmpty ← handleEmpty.await
      match resultDefault, resultEmpty with
      | .ok actualDefault, .ok actualEmpty => do
          ok := (← checkResponse
            "TS1: default openStreamWith await returns the baseline response"
            expectedStream actualDefault) && ok
          ok := (← checkResponse
            "TS1: openStreamWith with telemetry := {} returns the baseline response"
            expectedStream actualEmpty) && ok
      | _, _ => do
          reportFailure "TS1: stream await returns the baseline response in both configurations"
            "one of the stream awaits did not return a response"
          ok := false
  | _, _ => do
      reportFailure "TS1: openStreamWith opens in both configurations"
        "one of the stream openings returned an error"
      ok := false
  let openReqD ← openDefault.get
  let openReqE ← openEmpty.get
  ok := (← checkEq "TS1: default stream route opens one request" 1 openReqD.size) && ok
  ok := (← checkEq "TS1: explicit empty stream route opens one request" 1 openReqE.size) && ok
  match openReqD[0]?, openReqE[0]? with
  | some a, some b => do
      ok := (← checkSameRequest
        "TS1: default stream route presents the caller request byte-identically"
        streamRequest a) && ok
      ok := (← checkSameRequest
        "TS1: explicit empty stream route presents the caller request byte-identically"
        streamRequest b) && ok
  | _, _ => do
      reportFailure "TS1: stream requests were captured" "one of the stream runs opened no request"
      ok := false
  ok := (← checkEq "TS1: default stream trace equals the baseline trace"
    (#["streamTraceAttempt:/inert-stream:1:ok:200"] : Array String)
    (streamTraceSequence (← streamRecDefault.order.get))) && ok
  ok := (← checkEq "TS1: explicit empty stream trace equals the baseline trace"
    (#["streamTraceAttempt:/inert-stream:1:ok:200"] : Array String)
    (streamTraceSequence (← streamRecEmpty.order.get))) && ok
  pure ok

/-! ## TS2: preparation order and header injection -/

def checkTS2PreparationOrder : IO Bool := do
  let mut ok := true
  let baseHeaders ← headerArray
    [("X-Caller", "keep"), ("X-Hop", "caller-hop"), ("X-Trace", "caller-trace")]
  let hopInject0 ← headerArray [("X-Hop", "hop0")]
  let hopInject1 ← headerArray [("X-Hop", "hop1")]
  let att01 ← headerArray [("X-Trace", "a0-1")]
  let att02 ← headerArray [("X-Trace", "a0-2")]
  let att11 ← headerArray [("X-Trace", "a1-1")]
  let hopBase0 := Http.Client.HeaderPolicy.merge baseHeaders hopInject0
  let expectedHeaders01 := Http.Client.HeaderPolicy.merge hopBase0 att01
  let expectedHeaders02 := Http.Client.HeaderPolicy.merge hopBase0 att02
  let hopBase1 := Http.Client.HeaderPolicy.merge hopBase0 hopInject1
  let expectedHeaders11 := Http.Client.HeaderPolicy.merge hopBase1 att11
  let expectedPrep : Array String :=
    #["clientStart", "hop:0", "attemptPrep:0:1", "attemptPrep:0:2", "hop:1",
      "attemptPrep:1:1"]
  let expectedTrace : Array String :=
    #["traceAttempt:GET:/start:1:error", "traceAttempt:GET:/start:2:ok:302",
      "traceRedirect:/start:302:/next:resolved:/next:follow",
      "traceAttempt:GET:/next:1:ok:200"]
  let expectedStreamTrace : Array String :=
    #["streamTraceAttempt:/start:1:error", "streamTraceAttempt:/start:1:ok:302",
      "traceRedirect:/start:302:/next:resolved:/next:follow",
      "streamTraceAttempt:/next:1:ok:200"]
  let startUrl ← fixtureUrl "/start"
  let redirect302 ← responseWith 302 (location := some "/next")
  let final200 ← responseWith 200
  -- The recorder observer logs preparation; use the filtered order as the exact sequence.
  let checkRequests (label : String) (recorder : Recorder)
      (requests : Array Request) (expectedPaths : Array String) : IO Bool := do
    let mut result := true
    result := (← checkEq (label ++ ": preparation callback sequence")
      expectedPrep (prepSequence (← recorder.order.get))) && result
    result := (← checkEq (label ++ ": client start count") 1
      (← recorder.starts.get).size) && result
    result := (← checkEq (label ++ ": request count") expectedPaths.size requests.size) && result
    let expectedHeaders := #[expectedHeaders01, expectedHeaders02, expectedHeaders11]
    for i in List.range (min expectedPaths.size requests.size) do
      let request := requests.getD i { method := .get, url := startUrl }
      result := (← checkEq (label ++ s!" request {i} method") .get request.method) && result
      result := (← checkEq (label ++ s!" request {i} path")
        (expectedPaths.getD i "") request.url.path) && result
      result := (← checkEq (label ++ s!" request {i} headers")
        (expectedHeaders.getD i #[]) request.headers) && result
    result := (← checkEq (label ++ ": trace and redirect order")
      expectedTrace (traceSequence (← recorder.order.get))) && result
    pure result
  let checkStart (label : String) (recorder : Recorder) : IO Bool := do
    let (token, tokenOk) ← checkSessionRequestId label recorder
    let starts ← recorder.starts.get
    match starts[0]? with
    | none => do
        reportFailure (label ++ ": client start recorded") "no onClientStart was recorded"
        pure false
    | some start => do
        let fieldsOk ← checkEq (label ++ ": client start record")
          ({ method := Method.get, url := startUrl,
             protocol := (none : Option Http.Protocol.Selected),
             requestId := token, parent := none, destinationRole := none } :
              Http.Telemetry.ClientStart) start
        let order ← recorder.order.get
        let beforeOk ← checkBefore (label ++ ": client start precedes first hop")
          (indexOfEvent "clientStart" order) (indexOfEvent "hop:0" order)
        pure (tokenOk && fieldsOk && beforeOk)

  -- Session.run
  let runRec ← Recorder.new
  let runRequests ← IO.mkRef #[]
  let runScript ← IO.mkRef [.error TestError.sentinel, .ok redirect302, .ok final200]
  let runRequest : Request := { method := .get, url := startUrl, headers := baseHeaders }
  let runSession : Http.Session.Session TestError := {
    config := runRec.config (runRec.observer
      (hopHeaders := fun context _ => pure (if context.hop == 0 then hopInject0 else hopInject1))
      (attemptHeaders := fun context _ =>
        pure (match context.hop, context.attempt with
          | 0, 1 => att01
          | 0, _ => att02
          | _, _ => att11)))
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 200 })
    transport := { send := scriptedSend runRec runRequests runScript } }
  let runOutcome ← Http.Session.Session.run runSession runRequest
  match runOutcome with
  | .ok response =>
      ok := (← checkResponse "TS2: run returns the final response"
        final200 response) && ok
  | .error failure => do
      reportFailure "TS2: run returns the final response" (reprStr failure)
      ok := false
  let runReqArray ← runRequests.get
  ok := (← checkRequests "TS2 run" runRec runReqArray #["/start", "/start", "/next"]) && ok
  ok := (← checkStart "TS2 run" runRec) && ok

  -- Session.runWithBodyLimit
  let boundedRec ← Recorder.new
  let boundedRequests ← IO.mkRef #[]
  let boundedLimits ← IO.mkRef #[]
  let boundedScript ← IO.mkRef
    [(.error (.error TestError.sentinel) : Except (Http.Session.BoundedFailure TestError) Response),
      .ok redirect302, .ok final200]
  let boundedSession : Http.Session.Session TestError := {
    config := boundedRec.config (boundedRec.observer
      (hopHeaders := fun context _ => pure (if context.hop == 0 then hopInject0 else hopInject1))
      (attemptHeaders := fun context _ =>
        pure (match context.hop, context.attempt with
          | 0, 1 => att01
          | 0, _ => att02
          | _, _ => att11)))
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 200 })
    transport := {
      send := forbidSend "TS2 bounded"
      sendBounded? := some (scriptedSendBounded boundedRec boundedRequests boundedLimits
        boundedScript) } }
  let boundedOutcome ← Http.Session.Session.runWithBodyLimit boundedSession runRequest 1024
  match boundedOutcome with
  | .ok response => ok := (← checkResponse "TS2: bounded run returns the final response"
      final200 response) && ok
  | .error failure => do
      reportFailure "TS2: bounded run returns the final response" (reprStr failure)
      ok := false
  let boundedReqArray ← boundedRequests.get
  ok := (← checkRequests "TS2 bounded" boundedRec boundedReqArray
    #["/start", "/start", "/next"]) && ok
  ok := (← checkStart "TS2 bounded" boundedRec) && ok

  -- Session.runWithBodySource (bodyless request follows the legacy send)
  let sourceRec ← Recorder.new
  let sourceRequests ← IO.mkRef #[]
  let sourceScript ← IO.mkRef [.error TestError.sentinel, .ok redirect302, .ok final200]
  let sourceSession : Http.Session.Session TestError := {
    config := sourceRec.config (sourceRec.observer
      (hopHeaders := fun context _ => pure (if context.hop == 0 then hopInject0 else hopInject1))
      (attemptHeaders := fun context _ =>
        pure (match context.hop, context.attempt with
          | 0, 1 => att01
          | 0, _ => att02
          | _, _ => att11)))
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 200 })
    transport := {
      send := scriptedSend sourceRec sourceRequests sourceScript
      sendSource? := none } }
  let sourceOutcome ← Http.Session.Session.runWithBodySource sourceSession runRequest
  match sourceOutcome with
  | .ok response => ok := (← checkResponse "TS2: source run returns the final response"
      final200 response) && ok
  | .error failure => do
      reportFailure "TS2: source run returns the final response" (reprStr failure)
      ok := false
  let sourceReqArray ← sourceRequests.get
  ok := (← checkRequests "TS2 source" sourceRec sourceReqArray
    #["/start", "/start", "/next"]) && ok
  ok := (← checkStart "TS2 source" sourceRec) && ok

  -- Session.openStreamWith
  let streamRec ← Recorder.new
  let streamOpened ← IO.mkRef #[]
  let streamAttempt ← IO.mkRef 0
  let streamSession : Http.Session.Session TestError := {
    config := streamRec.config (streamRec.observer
      (hopHeaders := fun context _ => pure (if context.hop == 0 then hopInject0 else hopInject1))
      (attemptHeaders := fun context _ =>
        pure (match context.hop, context.attempt with
          | 0, 1 => att01
          | 0, _ => att02
          | _, _ => att11)))
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 200 })
    transport := {
      send := forbidSend "TS2 stream"
      openStreamPolicy? := some fun request _ => do
        streamOpened.modify fun prior => prior.push request
        streamRec.order.modify fun prior =>
          prior.push s!"openStream:{methodLabel request.method}:{request.url.path}"
        let index ← streamAttempt.get
        streamAttempt.set (index + 1)
        let outcome : Except (Http.Session.StreamPolicyFailure TestError) Response :=
          match index with
          | 0 => .error (.stream (.transport .sentinel))
          | 1 => .ok redirect302
          | _ => .ok final200
        pure (.ok {
          streamId? := pure (.ok (some (1 : UInt32)))
          await := pure outcome
          next? := none
          complete? := some (pure (.ok ()))
          cancel := pure (.ok ())
          deadline := pure (.ok ()) }) } }
  let streamOutcome ← Http.Session.Session.openStreamWith streamSession runRequest .awaitOnly
  match streamOutcome with
  | .error failure => do
      reportFailure "TS2: stream open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let awaited ← handle.await
      match awaited with
      | .ok response => ok := (← checkResponse
          "TS2: stream await returns the final response" final200 response) && ok
      | .error failure => do
          reportFailure "TS2: stream await returns the final response" (reprStr failure)
          ok := false
  let streamOrder ← streamRec.order.get
  ok := (← checkEq "TS2 stream: preparation callback sequence"
    expectedPrep (prepSequence streamOrder)) && ok
  ok := (← checkEq "TS2 stream: client start count" 1
    (← streamRec.starts.get).size) && ok
  ok := (← checkStart "TS2 stream" streamRec) && ok
  let streamReqArray ← streamOpened.get
  ok := (← checkEq "TS2 stream: opened request count" 3 streamReqArray.size) && ok
  let expectedHeaders := #[expectedHeaders01, expectedHeaders02, expectedHeaders11]
  let expectedPaths := #["/start", "/start", "/next"]
  for i in List.range (min expectedPaths.size streamReqArray.size) do
    let request := streamReqArray.getD i { method := .get, url := startUrl }
    ok := (← checkEq (label := s!"TS2 stream request {i} path")
      (expectedPaths.getD i "") request.url.path) && ok
    ok := (← checkEq (label := s!"TS2 stream request {i} headers")
      (expectedHeaders.getD i #[]) request.headers) && ok
  ok := (← checkEq "TS2 stream: trace and redirect order"
    expectedStreamTrace (traceSequence streamOrder)) && ok

  -- Empty hooks leave the request byte-identical to the caller request.
  let emptyRec ← Recorder.new
  let emptyRequests ← IO.mkRef #[]
  let emptyScript ← IO.mkRef [.ok final200]
  let emptyRequestUrl ← fixtureUrl "/unchanged"
  let emptyRequest : Request :=
    { method := .post, url := emptyRequestUrl, headers := baseHeaders, body := "body".toUTF8 }
  let emptySession : Http.Session.Session TestError := {
    config := emptyRec.config (emptyRec.observer)
    transport := { send := scriptedSend emptyRec emptyRequests emptyScript } }
  let _ ← Http.Session.Session.run emptySession emptyRequest
  let emptyReqArray ← emptyRequests.get
  match emptyReqArray[0]? with
  | some sent => do
      ok := (← checkSameRequest
        "TS2: empty preparation hooks leave the sent request byte-identical" emptyRequest sent) && ok
  | none => do
      reportFailure "TS2: empty preparation sent a request" "no request reached the transport"
      ok := false
  pure ok

/-! ## TS3: retry and redirect attempt observations -/

def checkTS3RetryRedirectObservations : IO Bool := do
  let mut ok := true
  let url ← fixtureUrl "/start"
  let redirect302 ← responseWith 302 (location := some "/next")
  let final200 ← responseWith 200
  let script ← IO.mkRef [.error TestError.sentinel, .ok redirect302, .ok final200]
  let requests ← IO.mkRef #[]
  let recorder ← Recorder.new
  let session : Http.Session.Session TestError := {
    config := recorder.config (recorder.observer)
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 250 })
    transport := { send := scriptedSend recorder requests script } }
  let request : Request := { method := .get, url }
  let outcome ← Http.Session.Session.run session request
  match outcome with
  | .ok response =>
      ok := (← checkResponse "TS3: run returns the final 200 response"
        final200 response) && ok
  | .error failure => do
      reportFailure "TS3: run returns the final 200 response" (reprStr failure)
      ok := false
  let (token, tokenOk) ← checkSessionRequestId "TS3" recorder
  ok := tokenOk && ok
  let expectedAttempts : Array Http.Telemetry.AttemptObservation := #[
    { hop := 0, attempt := 1, outcome := .failure .transport,
      bytes := ({} : Http.Telemetry.PayloadBytes), requestId := token },
    { hop := 0, attempt := 2, outcome := .response ({ code := 302 } : Status),
      bytes := ({} : Http.Telemetry.PayloadBytes), requestId := token },
    { hop := 1, attempt := 1, outcome := .response ({ code := 200 } : Status),
      bytes := ({} : Http.Telemetry.PayloadBytes), requestId := token }]
  ok := (← checkEq "TS3: attempt observation sequence"
    expectedAttempts (← recorder.attempts.get)) && ok
  let expectedRetries : Array Http.Telemetry.RetryObservation := #[
    { hop := 0, attempt := 1, delayMs := 250, outcome := .failure .transport }]
  ok := (← checkEq "TS3: retry observation sequence"
    expectedRetries (← recorder.retries.get)) && ok
  let expectedRedirects : Array Http.Telemetry.RedirectObservation := #[
    { hop := 0, status := { code := 302 }, kind := .followed }]
  ok := (← checkEq "TS3: redirect observation sequence"
    expectedRedirects (← recorder.redirects.get)) && ok
  let expectedLifecycles : Array Http.Telemetry.ClientLifecycle := #[
    { method := .get, url := url, outcome := .response ({ code := 200 } : Status),
      retries := 1, redirects := 1,
      bytes := ({} : Http.Telemetry.PayloadBytes), requestId := token }]
  ok := (← checkEq "TS3: terminal client lifecycle has retries 1, redirects 1 and response 200"
    expectedLifecycles (← recorder.lifecycles.get)) && ok
  let expectedTrace : Array String :=
    #["traceAttempt:GET:/start:1:error", "traceAttempt:GET:/start:2:ok:302",
      "traceRedirect:/start:302:/next:resolved:/next:follow",
      "traceAttempt:GET:/next:1:ok:200"]
  let order ← recorder.order.get
  ok := (← checkEq "TS3: Config.trace attempt and redirect sequence is unchanged"
    expectedTrace (traceSequence order)) && ok
  let retryIndex := indexOfEvent "retry:0:1:250" order
  ok := (← checkBefore "TS3: onRetry precedes the replay sleep"
    retryIndex (indexOfEvent "sleep:250" order)) && ok
  ok := (← checkBefore "TS3: onRetry precedes the replay attempt preparation"
    retryIndex (indexOfEvent "attemptPrep:0:2" order)) && ok
  ok := (← checkBefore "TS3: onRetry precedes the replay attempt observation"
    retryIndex (indexOfEvent "attempt:0:2" order)) && ok
  let traceRedirectIndex := indexOfEvent
    "traceRedirect:/start:302:/next:resolved:/next:follow" order
  let redirectIndex := indexOfEvent "redirect:0:302:followed" order
  ok := (← checkBefore "TS3: onRedirect follows the redirect trace event"
    traceRedirectIndex redirectIndex) && ok
  ok := (← checkBefore "TS3: onRedirect precedes the followed hop preparation"
    redirectIndex (indexOfEvent "hop:1" order)) && ok
  ok := (← checkByteSums "TS3" recorder) && ok
  ok := (← recorder.invariants "TS3" ) && ok
  pure ok

/-! ## TS4: redirect observations -/

def checkTS4RedirectObservations : IO Bool := do
  let mut ok := true
  let final200 ← responseWith 200
  -- Followed 302 to hop index 1.
  let followedRedirect ← responseWith 302 (location := some "/b")
  let followedRec ← Recorder.new
  let followedRequests ← IO.mkRef #[]
  let followedScript ← IO.mkRef [.ok followedRedirect, .ok final200]
  let followedSession : Http.Session.Session TestError := {
    config := followedRec.config (followedRec.observer)
    transport := { send := scriptedSend followedRec followedRequests followedScript } }
  let followedRequest ← pathRequest "/a"
  let followedOutcome ← Http.Session.Session.run followedSession followedRequest
  match followedOutcome with
  | .ok response =>
      ok := (← checkResponse "TS4: followed 302 returns the next hop response"
        final200 response) && ok
  | .error failure => do
      reportFailure "TS4: followed 302 returns the next hop response" (reprStr failure)
      ok := false
  ok := (← checkEq "TS4: followed 302 records redirected observation at hop 0"
    (#[
      { hop := 0, status := { code := 302 }, kind := .followed }] :
      Array Http.Telemetry.RedirectObservation) (← followedRec.redirects.get)) && ok
  ok := (← checkEq "TS4: followed 302 pairs the redirect trace and observation in order"
    #["traceRedirect:/a:302:/b:resolved:/b:follow", "redirect:0:302:followed"]
    (redirectSequence (← followedRec.order.get))) && ok
  let followedReqs ← followedRequests.get
  ok := (← checkEq "TS4: followed 302 sends the second hop at index 1"
    #["/a", "/b"] (followedReqs.map fun request => request.url.path)) && ok

  -- A followable 302 at the redirect cap reports hopLimit.
  let capRedirect ← responseWith 302 (location := some "/next")
  let capRec ← Recorder.new
  let capRequests ← IO.mkRef #[]
  let capScript ← IO.mkRef [.ok capRedirect]
  let capSession : Http.Session.Session TestError := {
    config := capRec.config (capRec.observer)
    redirectLimits := { maxRedirects := 0 }
    transport := { send := scriptedSend capRec capRequests capScript } }
  let capRequest ← pathRequest "/cap"
  let capOutcome ← Http.Session.Session.run capSession capRequest
  match capOutcome with
  | .ok response =>
      ok := (← checkEq "TS4: a 302 at the redirect cap returns that 302 response"
        ({ code := 302 } : Status) response.status) && ok
  | .error failure => do
      reportFailure "TS4: a 302 at the redirect cap returns that 302 response" (reprStr failure)
      ok := false
  ok := (← checkEq "TS4: redirect cap records hopLimit observation"
    (#[
      { hop := 0, status := { code := 302 }, kind := .hopLimit }] :
      Array Http.Telemetry.RedirectObservation) (← capRec.redirects.get)) && ok
  ok := (← checkEq "TS4: redirect cap pairs the redirect trace and hopLimit in order"
    #["traceRedirect:/cap:302:/next:resolved:/next:hopLimit:0", "redirect:0:302:hopLimit"]
    (redirectSequence (← capRec.order.get))) && ok

  -- The redirect policy's other notFollowed reasons are unreachable from session routes:
  -- a non-followable status emits no redirect trace or observation at all.
  let nonFollowableRequest ← pathRequest "/not-followable"
  let destination ← fixtureUrl "/nowhere"
  let notRedirect := Http.Policy.Redirect.decide
    ({} : Http.Policy.Redirect.Limits) 0 nonFollowableRequest { code := 200 } destination
  let notRedirectOk ←
    match notRedirect with
    | .notFollowed (.notRedirect 200) =>
        checkTrue "TS4: redirect policy maps 200 to notRedirect" true
    | _ => do
        reportFailure "TS4: redirect policy maps 200 to notRedirect"
          "the policy did not return .notFollowed (.notRedirect 200)"
        pure false
  ok := notRedirectOk && ok
  let unsupportedStatus := Http.Policy.Redirect.decide
    ({} : Http.Policy.Redirect.Limits) 0 nonFollowableRequest { code := 304 } destination
  let unsupportedStatusOk ←
    match unsupportedStatus with
    | .notFollowed (.unsupportedRedirectStatus 304) =>
        checkTrue "TS4: redirect policy maps 304 to unsupportedRedirectStatus" true
    | _ => do
        reportFailure "TS4: redirect policy maps 304 to unsupportedRedirectStatus"
          "the policy did not return .notFollowed (.unsupportedRedirectStatus 304)"
        pure false
  ok := unsupportedStatusOk && ok
  let response304 ← responseWith 304 (location := some "/nowhere")
  let response200 ← responseWith 200 (location := some "/nowhere")
  let nonFollowRec ← Recorder.new
  let nonFollowRequests ← IO.mkRef #[]
  let nonFollowScript ← IO.mkRef [.ok response304, .ok response200]
  let nonFollowSession : Http.Session.Session TestError := {
    config := nonFollowRec.config (nonFollowRec.observer)
    transport := { send := scriptedSend nonFollowRec nonFollowRequests nonFollowScript } }
  let _ ← Http.Session.Session.run nonFollowSession nonFollowableRequest
  let _ ← Http.Session.Session.run nonFollowSession nonFollowableRequest
  ok := (← checkEq "TS4: non-followable statuses emit no redirect observation"
    (#[] : Array Http.Telemetry.RedirectObservation) (← nonFollowRec.redirects.get)) && ok
  ok := (← checkEq "TS4: non-followable statuses emit no redirect trace or observation sequence"
    (#[] : Array String) (redirectSequence (← nonFollowRec.order.get))) && ok

  -- A followable response with an unrepresentable Location.
  let unsupportedRedirect ← responseWith 302 (location := some "http://")
  let unsupportedRec ← Recorder.new
  let unsupportedRequests ← IO.mkRef #[]
  let unsupportedScript ← IO.mkRef [.ok unsupportedRedirect]
  let unsupportedSession : Http.Session.Session TestError := {
    config := unsupportedRec.config (unsupportedRec.observer)
    transport := { send := scriptedSend unsupportedRec unsupportedRequests unsupportedScript } }
  let unsupportedRequest ← pathRequest "/bad"
  let unsupportedOutcome ← Http.Session.Session.run unsupportedSession unsupportedRequest
  let unsupportedOutcomeOk ←
    match unsupportedOutcome with
    | .error (.unsupportedLocation "http://") =>
        checkTrue "TS4: an unrepresentable Location returns unsupportedLocation" true
    | .error failure => do
        reportFailure "TS4: an unrepresentable Location returns unsupportedLocation"
          (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS4: an unrepresentable Location returns unsupportedLocation"
          "the session returned a response"
        pure false
  ok := unsupportedOutcomeOk && ok
  ok := (← checkEq "TS4: unrepresentable Location records unsupportedLocation observation"
    (#[
      { hop := 0, status := { code := 302 }, kind := .unsupportedLocation }] :
      Array Http.Telemetry.RedirectObservation) (← unsupportedRec.redirects.get)) && ok
  ok := (← checkEq "TS4: unrepresentable Location pairs trace and observation in order"
    #["traceRedirect:/bad:302:http://:unsupported", "redirect:0:302:unsupportedLocation"]
    (redirectSequence (← unsupportedRec.order.get))) && ok

  -- A started source body blocks a source-preserving redirect.
  let sourceRedirect ← responseWith 307 (location := some "/next")
  let sourceRec ← Recorder.new
  let sourcePieces : Array ByteArray := #["abc".toUTF8]
  let sourcePair ← makePieceSource sourcePieces
  let sourceUrl ← fixtureUrl "/source"
  let sourceRequest : Request :=
    { method := .post, url := sourceUrl, bodySource := some sourcePair.1 }
  let sourceSession : Http.Session.Session TestError := {
    config := sourceRec.config (sourceRec.observer)
    transport := {
      send := forbidSend "TS4 source"
      sendSource? := some fun request => do
        let _ ← pullRequestPieces request
        pure { progress := .started, outcome := .ok sourceRedirect } } }
  let sourceOutcome ← Http.Session.Session.runWithBodySource sourceSession sourceRequest
  match sourceOutcome with
  | .ok response =>
      ok := (← checkEq "TS4: a started source blocks a 307 redirect and returns the 307"
        ({ code := 307 } : Status) response.status) && ok
  | .error failure => do
      reportFailure "TS4: a started source blocks a 307 redirect and returns the 307"
        (reprStr failure)
      ok := false
  ok := (← checkEq "TS4: started source redirect records blocked observation"
    (#[
      { hop := 0, status := { code := 307 }, kind := .blocked }] :
      Array Http.Telemetry.RedirectObservation) (← sourceRec.redirects.get)) && ok
  ok := (← checkEq "TS4: started source redirect pairs blocked trace and observation in order"
    #["traceRedirect:/source:307:/next:blocked:/next", "redirect:0:307:blocked"]
    (redirectSequence (← sourceRec.order.get))) && ok

  -- A stream that delivered a payload event blocks a redirect.
  let streamRedirect ← responseWith 302 (location := some "/next")
  let streamRec ← Recorder.new
  let streamUrl ← fixtureUrl "/stream"
  let streamRequest : Request := { method := .get, url := streamUrl }
  let nextIndex ← IO.mkRef 0
  let streamSession : Http.Session.Session TestError := {
    config := streamRec.config (streamRec.observer)
    transport := {
      send := forbidSend "TS4 stream"
      openStreamPolicy? := some fun _ _ => do
        let events : Array Http.Session.StreamEvent := #[.data "abc".toUTF8]
        pure (.ok {
          streamId? := pure (.ok none)
          await := pure (.ok streamRedirect)
          next? := some do
            let index ← nextIndex.get
            nextIndex.set (index + 1)
            match events[index]? with
            | some event => pure (.ok (some event))
            | none => pure (.ok none)
          complete? := some (pure (.ok ()))
          cancel := pure (.ok ())
          deadline := pure (.ok ()) }) } }
  let streamOpen ← Http.Session.Session.openStreamWith streamSession streamRequest .streaming
  match streamOpen with
  | .error failure => do
      reportFailure "TS4: stream open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let first ← handle.next?
      ok := (← checkTrue "TS4: stream delivers its scripted payload event"
        (match first with | .ok (some _) => true | _ => false)) && ok
      let second ← handle.next?
      ok := (← checkTrue "TS4: stream ends after its scripted payload event"
        (match second with | .ok none => true | _ => false)) && ok
      let awaited ← handle.await
      match awaited with
      | .ok response =>
          ok := (← checkEq "TS4: a delivered stream blocks a redirect and returns the 302"
            ({ code := 302 } : Status) response.status) && ok
      | .error failure => do
          reportFailure "TS4: a delivered stream blocks a redirect and returns the 302"
            (reprStr failure)
          ok := false
  ok := (← checkEq "TS4: delivered stream redirect records blocked observation"
    (#[
      { hop := 0, status := { code := 302 }, kind := .blocked }] :
      Array Http.Telemetry.RedirectObservation) (← streamRec.redirects.get)) && ok
  ok := (← checkEq "TS4: delivered stream redirect pairs blocked trace and observation in order"
    #["traceRedirect:/stream:302:/next:blocked:/next", "redirect:0:302:blocked"]
    (redirectSequence (← streamRec.order.get))) && ok
  pure ok

/-! ## TS5: payload-byte accounting -/

def checkTS5ByteAccounting : IO Bool := do
  let mut ok := true
  let url ← fixtureUrl "/bytes"
  let requestBody := "abcd".toUTF8
  let response5 ← responseWith 200 "hello".toUTF8
  let response0 ← responseWith 200 ByteArray.empty
  let response33 ← responseWith 200 (ByteArray.mk (Array.replicate 33 (0x41 : UInt8)))

  -- Whole-body retry: a failed attempt reports no response bytes, the success reports both.
  let retryRec ← Recorder.new
  let retryRequests ← IO.mkRef #[]
  let retryScript ← IO.mkRef [.error TestError.sentinel, .ok response5]
  let retrySession : Http.Session.Session TestError := {
    config := retryRec.config (retryRec.observer)
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 10 })
    transport := { send := scriptedSend retryRec retryRequests retryScript } }
  let retryRequest : Request := { method := .get, url, body := requestBody }
  let _ ← Http.Session.Session.run retrySession retryRequest
  let (retryToken, retryTokenOk) ← checkSessionRequestId "TS5 whole-body retry" retryRec
  ok := retryTokenOk && ok
  let expectedRetryPayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 1, direction := .request, bytes := 4 },
    { hop := 0, attempt := 2, direction := .request, bytes := 4 },
    { hop := 0, attempt := 2, direction := .response, bytes := 5 }]
  ok := (← checkEq "TS5: whole-body retry payload increments"
    expectedRetryPayloads (← retryRec.payloads.get)) && ok
  let expectedRetryAttempts : Array Http.Telemetry.AttemptObservation := #[
    { hop := 0, attempt := 1, outcome := .failure .transport,
      bytes := { requestBytes := 4, responseBytes := 0 }, requestId := retryToken },
    { hop := 0, attempt := 2, outcome := .response ({ code := 200 } : Status),
      bytes := { requestBytes := 4, responseBytes := 5 }, requestId := retryToken }]
  ok := (← checkEq "TS5: whole-body retry attempt observations"
    expectedRetryAttempts (← retryRec.attempts.get)) && ok
  let expectedRetryLifecycles : Array Http.Telemetry.ClientLifecycle := #[
    { method := .get, url := url, outcome := .response ({ code := 200 } : Status),
      retries := 1, redirects := 0,
      bytes := { requestBytes := 8, responseBytes := 5 }, requestId := retryToken }]
  ok := (← checkEq "TS5: whole-body retry lifecycle bytes equal the sum over attempts"
    expectedRetryLifecycles (← retryRec.lifecycles.get)) && ok
  let retryOrder ← retryRec.order.get
  ok := (← checkBefore "TS5: whole-body attempt 1 request increment precedes the first send"
    (indexOfEvent "payload:0:1:request:4" retryOrder)
    (indexOfEvent "send:1:GET:/bytes" retryOrder)) && ok
  ok := (← checkBefore "TS5: whole-body attempt 2 request increment precedes the second send"
    (indexOfEvent "payload:0:2:request:4" retryOrder)
    (indexOfEvent "send:2:GET:/bytes" retryOrder)) && ok
  ok := (← checkBefore "TS5: whole-body response increment follows the attempt trace"
    (indexOfEvent "traceAttempt:GET:/bytes:2:ok:200" retryOrder)
    (indexOfEvent "payload:0:2:response:5" retryOrder)) && ok
  ok := (← checkBefore "TS5: whole-body response increment precedes the attempt observation"
    (indexOfEvent "payload:0:2:response:5" retryOrder)
    (indexOfEvent "attempt:0:2" retryOrder)) && ok
  ok := (← checkByteSums "TS5 whole-body retry" retryRec) && ok

  -- Whole-body response of size 0 emits no response increment.
  let zeroRec ← Recorder.new
  let zeroRequests ← IO.mkRef #[]
  let zeroScript ← IO.mkRef [.ok response0]
  let zeroSession : Http.Session.Session TestError := {
    config := zeroRec.config (zeroRec.observer)
    transport := { send := scriptedSend zeroRec zeroRequests zeroScript } }
  let _ ← Http.Session.Session.run zeroSession retryRequest
  let (zeroToken, zeroTokenOk) ← checkSessionRequestId "TS5 zero response" zeroRec
  ok := zeroTokenOk && ok
  ok := (← checkEq "TS5: a zero-length response emits only the request increment"
    (#[
      { hop := 0, attempt := 1, direction := .request, bytes := 4 }] :
      Array Http.Telemetry.PayloadObservation) (← zeroRec.payloads.get)) && ok
  ok := (← checkEq "TS5: a zero-length response attempt has zero response bytes"
    (#[
      { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
        bytes := { requestBytes := 4, responseBytes := 0 }, requestId := zeroToken }] :
      Array Http.Telemetry.AttemptObservation) (← zeroRec.attempts.get)) && ok
  ok := (← checkByteSums "TS5 zero response" zeroRec) && ok

  -- A bodyless request with a 33-octet response emits one response increment.
  let largeRec ← Recorder.new
  let largeRequests ← IO.mkRef #[]
  let largeScript ← IO.mkRef [.ok response33]
  let largeSession : Http.Session.Session TestError := {
    config := largeRec.config (largeRec.observer)
    transport := { send := scriptedSend largeRec largeRequests largeScript } }
  let largeRequest : Request := { method := .get, url }
  let _ ← Http.Session.Session.run largeSession largeRequest
  let (largeToken, largeTokenOk) ← checkSessionRequestId "TS5 large response" largeRec
  ok := largeTokenOk && ok
  ok := (← checkEq "TS5: a 33-octet response emits one 33-byte response increment"
    (#[
      { hop := 0, attempt := 1, direction := .response, bytes := 33 }] :
      Array Http.Telemetry.PayloadObservation) (← largeRec.payloads.get)) && ok
  ok := (← checkEq "TS5: the 33-octet attempt reports its response bytes"
    (#[
      { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
        bytes := { requestBytes := 0, responseBytes := 33 }, requestId := largeToken }] :
      Array Http.Telemetry.AttemptObservation) (← largeRec.attempts.get)) && ok
  ok := (← checkByteSums "TS5 large response" largeRec) && ok

  -- Bounded route: the whole-body request increment follows sendBounded? and precedes trace.
  let boundedRec ← Recorder.new
  let boundedRequests ← IO.mkRef #[]
  let boundedLimits ← IO.mkRef #[]
  let boundedScript ← IO.mkRef [(.ok response5 :
    Except (Http.Session.BoundedFailure TestError) Response)]
  let boundedSession : Http.Session.Session TestError := {
    config := boundedRec.config (boundedRec.observer)
    transport := {
      send := forbidSend "TS5 bounded"
      sendBounded? := some (scriptedSendBounded boundedRec boundedRequests boundedLimits
        boundedScript) } }
  let _ ← Http.Session.Session.runWithBodyLimit boundedSession retryRequest 100
  let (_, boundedTokenOk) ← checkSessionRequestId "TS5 bounded" boundedRec
  ok := boundedTokenOk && ok
  ok := (← checkEq "TS5: bounded route emits request then response increments"
    (#[
      { hop := 0, attempt := 1, direction := .request, bytes := 4 },
        { hop := 0, attempt := 1, direction := .response, bytes := 5 }] :
      Array Http.Telemetry.PayloadObservation) (← boundedRec.payloads.get)) && ok
  let boundedOrder ← boundedRec.order.get
  ok := (← checkBefore "TS5: bounded request increment follows sendBounded?"
    (indexOfEvent "sendBounded:100:GET:/bytes" boundedOrder)
    (indexOfEvent "payload:0:1:request:4" boundedOrder)) && ok
  ok := (← checkBefore "TS5: bounded request increment precedes the attempt trace"
    (indexOfEvent "payload:0:1:request:4" boundedOrder)
    (indexOfEvent "traceAttempt:GET:/bytes:1:ok:200" boundedOrder)) && ok
  ok := (← checkBefore "TS5: bounded response increment follows the attempt trace"
    (indexOfEvent "traceAttempt:GET:/bytes:1:ok:200" boundedOrder)
    (indexOfEvent "payload:0:1:response:5" boundedOrder)) && ok
  ok := (← checkBefore "TS5: bounded response increment precedes the attempt observation"
    (indexOfEvent "payload:0:1:response:5" boundedOrder)
    (indexOfEvent "attempt:0:1" boundedOrder)) && ok
  ok := (← checkByteSums "TS5 bounded" boundedRec) && ok

  -- Source route: each nonempty pulled piece is observed, and a retry pulls a fresh cursor.
  let sourceRec ← Recorder.new
  let sourcePieces : Array ByteArray := #["abc".toUTF8, "defg".toUTF8]
  let sourcePair ← makePieceSource sourcePieces
  let sourceUrl ← fixtureUrl "/source-bytes"
  let sourceRequest : Request :=
    { method := .get, url := sourceUrl, bodySource := some sourcePair.1 }
  let sourceResponse ← responseWith 200 "hi".toUTF8
  let sendCount ← IO.mkRef 0
  let sourceSession : Http.Session.Session TestError := {
    config := sourceRec.config (sourceRec.observer)
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 10 })
    transport := {
      send := forbidSend "TS5 source"
      sendSource? := some fun request => do
        let pieces ← pullRequestPieces request
        let _ := pieces
        let index ← sendCount.get
        sendCount.set (index + 1)
        if index == 0 then
          pure { progress := .notStarted, outcome := .error .sentinel }
        else
          pure { progress := .started, outcome := .ok sourceResponse } } }
  let _ ← Http.Session.Session.runWithBodySource sourceSession sourceRequest
  let (sourceToken, sourceTokenOk) ← checkSessionRequestId "TS5 source" sourceRec
  ok := sourceTokenOk && ok
  let expectedSourcePayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 1, direction := .request, bytes := 3 },
    { hop := 0, attempt := 1, direction := .request, bytes := 4 },
    { hop := 0, attempt := 2, direction := .request, bytes := 3 },
    { hop := 0, attempt := 2, direction := .request, bytes := 4 },
    { hop := 0, attempt := 2, direction := .response, bytes := 2 }]
  ok := (← checkEq "TS5: source pieces emit one request increment per pull and retry re-pulls"
    expectedSourcePayloads (← sourceRec.payloads.get)) && ok
  let expectedSourceAttempts : Array Http.Telemetry.AttemptObservation := #[
    { hop := 0, attempt := 1, outcome := .failure .transport,
      bytes := { requestBytes := 7, responseBytes := 0 }, requestId := sourceToken },
    { hop := 0, attempt := 2, outcome := .response ({ code := 200 } : Status),
      bytes := { requestBytes := 7, responseBytes := 2 }, requestId := sourceToken }]
  ok := (← checkEq "TS5: source attempt observations report pulled request bytes"
    expectedSourceAttempts (← sourceRec.attempts.get)) && ok
  let expectedSourceLifecycles : Array Http.Telemetry.ClientLifecycle := #[
    { method := .get, url := sourceUrl, outcome := .response ({ code := 200 } : Status),
      retries := 1, redirects := 0,
      bytes := { requestBytes := 14, responseBytes := 2 }, requestId := sourceToken }]
  ok := (← checkEq "TS5: source lifecycle bytes sum the increments across attempts"
    expectedSourceLifecycles (← sourceRec.lifecycles.get)) && ok
  ok := (← checkByteSums "TS5 source" sourceRec) && ok
  ok := (← checkEq "TS5: source is opened once per attempt" 2 (← sourcePair.2.get)) && ok
  pure ok

/-! ## Composable observer and user metric state -/

def composeObservers (first second : Http.Telemetry.Observer) :
    Http.Telemetry.Observer := {
  prepareHop := fun context request => do
    let a ← first.prepareHop context request
    let b ← second.prepareHop context request
    pure (a ++ b)
  prepareAttempt := fun context request => do
    let a ← first.prepareAttempt context request
    let b ← second.prepareAttempt context request
    pure (a ++ b)
  onClientStart := fun start => do
    first.onClientStart start
    second.onClientStart start
  onAttempt := fun attempt => do
    first.onAttempt attempt
    second.onAttempt attempt
  onPayload := fun payload => do
    first.onPayload payload
    second.onPayload payload
  onRetry := fun retry => do
    first.onRetry retry
    second.onRetry retry
  onRedirect := fun redirect => do
    first.onRedirect redirect
    second.onRedirect redirect
  onClientComplete := fun lifecycle => do
    first.onClientComplete lifecycle
    second.onClientComplete lifecycle
  onServerComplete := fun lifecycle => do
    first.onServerComplete lifecycle
    second.onServerComplete lifecycle }

structure UserMetrics where
  starts : IO.Ref Nat
  requestBytes : IO.Ref Nat
  responseBytes : IO.Ref Nat
  attemptCount : IO.Ref Nat
  attemptOutcomes : IO.Ref (Array Http.Telemetry.Outcome)
  completeOutcomes : IO.Ref (Array Http.Telemetry.Outcome)
  finalTotals : IO.Ref (Array Http.Telemetry.PayloadBytes)

def UserMetrics.new : IO UserMetrics := do
  pure {
    starts := ← IO.mkRef 0
    requestBytes := ← IO.mkRef 0
    responseBytes := ← IO.mkRef 0
    attemptCount := ← IO.mkRef 0
    attemptOutcomes := ← IO.mkRef #[]
    completeOutcomes := ← IO.mkRef #[]
    finalTotals := ← IO.mkRef #[] }

def UserMetrics.observer (metrics : UserMetrics) : Http.Telemetry.Observer := {
  onClientStart := fun _ => metrics.starts.modify fun count => count + 1
  onAttempt := fun attempt => do
    metrics.attemptCount.modify fun count => count + 1
    metrics.attemptOutcomes.modify fun prior => prior.push attempt.outcome
  onPayload := fun payload =>
    match payload.direction with
    | .request => metrics.requestBytes.modify fun total => total + payload.bytes
    | .response => metrics.responseBytes.modify fun total => total + payload.bytes
  onClientComplete := fun lifecycle => do
    metrics.completeOutcomes.modify fun prior => prior.push lifecycle.outcome
    metrics.finalTotals.modify fun prior => prior.push lifecycle.bytes }

def checkClientStart (label : String) (recorder : Recorder) (token : Nat)
    (expectedMethod : Method) (expectedUrl : Url) (expectedQueryRender : String) : IO Bool := do
  let starts ← recorder.starts.get
  match starts[0]? with
  | none => do
      reportFailure (label ++ ": client start") "no onClientStart was recorded"
      pure false
  | some start => do
      let countOk ← checkEq (label ++ ": onClientStart count") 1 starts.size
      let recordOk ← checkEq (label ++ ": client start record")
        ({ method := expectedMethod, url := expectedUrl,
           protocol := (none : Option Http.Protocol.Selected),
           requestId := token, parent := none, destinationRole := none } :
            Http.Telemetry.ClientStart) start
      let schemeOk ← checkEq (label ++ ": url scheme") expectedUrl.scheme start.url.scheme
      let hostOk ← checkEq (label ++ ": url host") expectedUrl.host start.url.host
      let portOk ← checkEq (label ++ ": url port") expectedUrl.port start.url.port
      let pathOk ← checkEq (label ++ ": url path") expectedUrl.path start.url.path
      let queryOk ← checkEq (label ++ ": url query") expectedUrl.query start.url.query
      let renderOk ← checkEq (label ++ ": query renders") expectedQueryRender
        start.url.query.render
      let protocolOk ← checkEq (label ++ ": protocol is none")
        (none : Option Http.Protocol.Selected) start.protocol
      let order ← recorder.order.get
      let beforeOk ← checkBefore (label ++ ": client start precedes first hop")
        (indexOfEvent "clientStart" order) (indexOfEvent "hop:0" order)
      pure (countOk && recordOk && schemeOk && hostOk && portOk && pathOk
        && queryOk && renderOk && protocolOk && beforeOk)

/-! ## TS7: client start, payload increments and stream accounting -/

def checkTS7ClientStartAndPayloads : IO Bool := do
  let mut ok := true
  -- Whole-body run with a URL carrying scheme, authority, port, path and query.
  let url ← parseUrl "http://127.0.0.1:8080/items?q=1&page=2&x=3"
  let response200 ← responseWith 200 "abcd".toUTF8
  let recWhole ← Recorder.new
  let metrics ← UserMetrics.new
  let requests ← IO.mkRef #[]
  let script ← IO.mkRef [.ok response200]
  let session : Http.Session.Session TestError := {
    config := recWhole.config (composeObservers recWhole.observer metrics.observer)
    transport := { send := scriptedSend recWhole requests script } }
  let request : Request := { method := .post, url, body := "12345".toUTF8 }
  let outcome ← Http.Session.Session.run session request
  match outcome with
  | .ok response =>
      ok := (← checkResponse "TS7: whole-body run returns the response" response200 response) && ok
  | .error failure => do
      reportFailure "TS7: whole-body run returns the response" (reprStr failure)
      ok := false
  let (wholeToken, wholeTokenOk) ← checkSessionRequestId "TS7 whole-body" recWhole
  ok := wholeTokenOk && ok
  ok := (← checkClientStart "TS7 whole-body" recWhole wholeToken .post url "?q=1&page=2&x=3") && ok
  let expectedPayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 1, direction := .request, bytes := 5 },
    { hop := 0, attempt := 1, direction := .response, bytes := 4 }]
  ok := (← checkEq "TS7: whole-body request and response increments"
    expectedPayloads (← recWhole.payloads.get)) && ok
  let expectedAttempts : Array Http.Telemetry.AttemptObservation := #[
    { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
      bytes := { requestBytes := 5, responseBytes := 4 }, requestId := wholeToken }]
  ok := (← checkEq "TS7: whole-body attempt observation bytes"
    expectedAttempts (← recWhole.attempts.get)) && ok
  let expectedLifecycles : Array Http.Telemetry.ClientLifecycle := #[
    { method := .post, url := url, outcome := .response ({ code := 200 } : Status),
      retries := 0, redirects := 0,
      bytes := { requestBytes := 5, responseBytes := 4 }, requestId := wholeToken }]
  ok := (← checkEq "TS7: whole-body terminal lifecycle bytes"
    expectedLifecycles (← recWhole.lifecycles.get)) && ok
  ok := (← checkByteSums "TS7 whole-body" recWhole) && ok
  ok := (← recWhole.invariants "TS7 whole-body") && ok
  ok := (← checkEq "TS7: composed user observer counts client starts"
    1 (← metrics.starts.get)) && ok
  ok := (← checkEq "TS7: composed user observer accumulates request counter"
    5 (← metrics.requestBytes.get)) && ok
  ok := (← checkEq "TS7: composed user observer accumulates response counter"
    4 (← metrics.responseBytes.get)) && ok
  ok := (← checkEq "TS7: composed user observer counts attempts"
    1 (← metrics.attemptCount.get)) && ok
  let metricAttemptOutcomes ← metrics.attemptOutcomes.get
  let metricCompleteOutcomes ← metrics.completeOutcomes.get
  let metricFinalTotals ← metrics.finalTotals.get
  ok := (← checkEq "TS7: composed user observer records attempt status"
    ([.response ({ code := 200 } : Status)] : List Http.Telemetry.Outcome)
    metricAttemptOutcomes.toList) && ok
  ok := (← checkEq "TS7: composed user observer records terminal status"
    ([.response ({ code := 200 } : Status)] : List Http.Telemetry.Outcome)
    metricCompleteOutcomes.toList) && ok
  ok := (← checkEq "TS7: composed user observer records final totals"
    ([{ requestBytes := 5, responseBytes := 4 }] : List Http.Telemetry.PayloadBytes)
    metricFinalTotals.toList) && ok

  -- Source pulls: one increment per nonempty piece, zero pieces omitted.
  let sourceRequestUrl ← parseUrl "http://127.0.0.1:8080/items?source=1"
  let sourcePieces : Array ByteArray := #["ab".toUTF8, ByteArray.empty, "cde".toUTF8]
  let sourcePair ← makePieceSource sourcePieces
  let sourceResponse ← responseWith 200 "z".toUTF8
  let sourceRec ← Recorder.new
  let sourceRequest : Request :=
    { method := .post, url := sourceRequestUrl, bodySource := some sourcePair.1 }
  let sourceSession : Http.Session.Session TestError := {
    config := sourceRec.config (sourceRec.observer)
    transport := {
      send := forbidSend "TS7 source"
      sendSource? := some fun request => do
        let _ ← pullRequestPieces request
        pure { progress := .started, outcome := .ok sourceResponse } } }
  let sourceOutcome ← Http.Session.Session.runWithBodySource sourceSession sourceRequest
  match sourceOutcome with
  | .ok response =>
      ok := (← checkResponse "TS7: source route returns the response"
        sourceResponse response) && ok
  | .error failure => do
      reportFailure "TS7: source route returns the response" (reprStr failure)
      ok := false
  let (sourceToken, sourceTokenOk) ← checkSessionRequestId "TS7 source" sourceRec
  ok := sourceTokenOk && ok
  ok := (← checkClientStart "TS7 source" sourceRec sourceToken .post sourceRequestUrl "?source=1")
    && ok
  let expectedSourcePayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 1, direction := .request, bytes := 2 },
    { hop := 0, attempt := 1, direction := .request, bytes := 3 },
    { hop := 0, attempt := 1, direction := .response, bytes := 1 }]
  ok := (← checkEq "TS7: source pulls emit request increments and omit the empty piece"
    expectedSourcePayloads (← sourceRec.payloads.get)) && ok
  ok := (← checkEq "TS7: source attempt bytes equal the pulled request and response bytes"
    (#[
      { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
        bytes := { requestBytes := 5, responseBytes := 1 }, requestId := sourceToken }] :
      Array Http.Telemetry.AttemptObservation) (← sourceRec.attempts.get)) && ok
  ok := (← checkEq "TS7: source lifecycle bytes equal the reported increments"
    (#[
      { method := .post, url := sourceRequestUrl,
        outcome := .response ({ code := 200 } : Status), retries := 0, redirects := 0,
        bytes := { requestBytes := 5, responseBytes := 1 }, requestId := sourceToken }] :
      Array Http.Telemetry.ClientLifecycle) (← sourceRec.lifecycles.get)) && ok
  ok := (← checkByteSums "TS7 source" sourceRec) && ok
  ok := (← sourceRec.invariants "TS7 source") && ok

  -- Streaming response: next? increments 5 then 7, retained await body of 12 is not re-counted.
  let streamUrl ← fixtureUrl "/stream?q=1&page=2&x=3"
  let streamRequest : Request := { method := .get, url := streamUrl }
  let retainedBody := "hello1234567".toUTF8
  let retainedResponse ← responseWith 200 retainedBody
  let streamRec ← Recorder.new
  let streamMetrics ← UserMetrics.new
  let eventIndex ← IO.mkRef 0
  let streamSession : Http.Session.Session TestError := {
    config := streamRec.config
      (composeObservers streamRec.observer streamMetrics.observer)
    transport := {
      send := forbidSend "TS7 stream"
      openStreamPolicy? := some fun _ _ => do
        let events : Array Http.Session.StreamEvent := #[
          .data "hello".toUTF8,
          .piece (.data "1234567".toUTF8)]
        pure (.ok {
          streamId? := pure (.ok none)
          await := pure (.ok retainedResponse)
          next? := some do
            let index ← eventIndex.get
            eventIndex.set (index + 1)
            match events[index]? with
            | some event => pure (.ok (some event))
            | none => pure (.ok none)
          complete? := some (pure (.ok ()))
          cancel := pure (.ok ())
          deadline := pure (.ok ()) }) } }
  let streamOpen ← Http.Session.Session.openStreamWith streamSession streamRequest .streaming
  match streamOpen with
  | .error failure => do
      reportFailure "TS7: streaming open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let first ← handle.next?
      ok := (← checkTrue "TS7: streaming first payload event is delivered"
        (match first with | .ok (some _) => true | _ => false)) && ok
      let second ← handle.next?
      ok := (← checkTrue "TS7: streaming second payload event is delivered"
        (match second with | .ok (some _) => true | _ => false)) && ok
      let third ← handle.next?
      ok := (← checkTrue "TS7: streaming ends after its payload events"
        (match third with | .ok none => true | _ => false)) && ok
      let awaited ← handle.await
      match awaited with
      | .ok response =>
          ok := (← checkResponse "TS7: streaming await returns the retained response"
            retainedResponse response) && ok
      | .error failure => do
          reportFailure "TS7: streaming await returns the retained response"
            (reprStr failure)
          ok := false
  let (streamToken, streamTokenOk) ← checkSessionRequestId "TS7 streaming" streamRec
  ok := streamTokenOk && ok
  ok := (← checkClientStart "TS7 streaming" streamRec streamToken .get streamUrl "?q=1&page=2&x=3")
    && ok
  let expectedStreamPayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 1, direction := .response, bytes := 5 },
    { hop := 0, attempt := 1, direction := .response, bytes := 7 }]
  ok := (← checkEq "TS7: streaming next? emits 5 then 7 and await adds no duplicate increment"
    expectedStreamPayloads (← streamRec.payloads.get)) && ok
  ok := (← checkEq "TS7: streaming attempt bytes sum to the 12 retained response bytes"
    (#[
      { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
        bytes := { requestBytes := 0, responseBytes := 12 }, requestId := streamToken }] :
      Array Http.Telemetry.AttemptObservation) (← streamRec.attempts.get)) && ok
  ok := (← checkEq "TS7: streaming lifecycle bytes equal the reported increments"
    (#[
      { method := .get, url := streamUrl,
        outcome := .response ({ code := 200 } : Status), retries := 0, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 12 }, requestId := streamToken }] :
      Array Http.Telemetry.ClientLifecycle) (← streamRec.lifecycles.get)) && ok
  ok := (← checkByteSums "TS7 streaming" streamRec) && ok
  ok := (← streamRec.invariants "TS7 streaming") && ok
  ok := (← checkEq "TS7: user observer accumulates streamed response counter"
    12 (← streamMetrics.responseBytes.get)) && ok
  let streamFinalTotals ← streamMetrics.finalTotals.get
  ok := (← checkEq "TS7: user observer records the terminal streaming totals"
    ([{ requestBytes := 0, responseBytes := 12 }] : List Http.Telemetry.PayloadBytes)
    streamFinalTotals.toList) && ok

  -- Subscription stream: message payload increments, zero-length message omitted.
  let subUrl ← fixtureUrl "/sub"
  let subRequest : Request := { method := .get, url := subUrl }
  let subResponse ← responseWith 200 "abcd".toUTF8
  let subRec ← Recorder.new
  let subIndex ← IO.mkRef 0
  let subSession : Http.Session.Session TestError := {
    config := subRec.config (subRec.observer)
    transport := {
      send := forbidSend "TS7 subscription"
      openStreamPolicy? := some fun _ _ => do
        let events : Array Http.Session.StreamEvent := #[
          .message "abcd".toUTF8,
          .message ByteArray.empty]
        pure (.ok {
          streamId? := pure (.ok none)
          await := pure (.ok subResponse)
          next? := some do
            let index ← subIndex.get
            subIndex.set (index + 1)
            match events[index]? with
            | some event => pure (.ok (some event))
            | none => pure (.ok none)
          complete? := some (pure (.ok ()))
          cancel := pure (.ok ())
          deadline := pure (.ok ()) }) } }
  let subOpen ← Http.Session.Session.openStreamWith subSession subRequest .subscription
  match subOpen with
  | .error failure => do
      reportFailure "TS7: subscription open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let first ← handle.next?
      ok := (← checkTrue "TS7: subscription first message event is delivered"
        (match first with | .ok (some _) => true | _ => false)) && ok
      let second ← handle.next?
      ok := (← checkTrue "TS7: subscription zero-length message event is delivered"
        (match second with | .ok (some _) => true | _ => false)) && ok
      let third ← handle.next?
      ok := (← checkTrue "TS7: subscription ends after its message events"
        (match third with | .ok none => true | _ => false)) && ok
      let awaited ← handle.await
      match awaited with
      | .ok response =>
          ok := (← checkResponse "TS7: subscription await returns the response"
            subResponse response) && ok
      | .error failure => do
          reportFailure "TS7: subscription await returns the response" (reprStr failure)
          ok := false
  let (subToken, subTokenOk) ← checkSessionRequestId "TS7 subscription" subRec
  ok := subTokenOk && ok
  ok := (← checkClientStart "TS7 subscription" subRec subToken .get subUrl "") && ok
  let expectedSubPayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 1, direction := .response, bytes := 4 }]
  ok := (← checkEq "TS7: subscription emits one response increment for the nonzero message"
    expectedSubPayloads (← subRec.payloads.get)) && ok
  ok := (← checkEq "TS7: subscription attempt bytes count the message once"
    (#[
      { hop := 0, attempt := 1, outcome := .response ({ code := 200 } : Status),
        bytes := { requestBytes := 0, responseBytes := 4 }, requestId := subToken }] :
      Array Http.Telemetry.AttemptObservation) (← subRec.attempts.get)) && ok
  ok := (← checkByteSums "TS7 subscription" subRec) && ok
  ok := (← subRec.invariants "TS7 subscription") && ok

  -- Replay resets per-attempt counters and reports the new attempt number.
  let replayUrl ← fixtureUrl "/replay"
  let replayRequest : Request := { method := .get, url := replayUrl }
  let replayResponse ← responseWith 200 "xyz".toUTF8
  let replayRec ← Recorder.new
  let replayAttempt ← IO.mkRef 0
  let replaySession : Http.Session.Session TestError := {
    config := replayRec.config (replayRec.observer)
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 10 })
    transport := {
      send := forbidSend "TS7 replay"
      openStreamPolicy? := some fun _ _ => do
        let index ← replayAttempt.get
        replayAttempt.set (index + 1)
        let outcome : Except (Http.Session.StreamPolicyFailure TestError) Response :=
          if index == 0 then .error (.stream (.transport .sentinel))
          else .ok replayResponse
        pure (.ok {
          streamId? := pure (.ok none)
          await := pure outcome
          next? := none
          complete? := some (pure (.ok ()))
          cancel := pure (.ok ())
          deadline := pure (.ok ()) }) } }
  let replayOpen ← Http.Session.Session.openStreamWith replaySession replayRequest .awaitOnly
  match replayOpen with
  | .error failure => do
      reportFailure "TS7: replay stream open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let awaited ← handle.await
      match awaited with
      | .ok response =>
          ok := (← checkResponse "TS7: replay await returns the second attempt response"
            replayResponse response) && ok
      | .error failure => do
          reportFailure "TS7: replay await returns the second attempt response"
            (reprStr failure)
          ok := false
  let (replayToken, replayTokenOk) ← checkSessionRequestId "TS7 replay" replayRec
  ok := replayTokenOk && ok
  let replayAttempts : Array Http.Telemetry.AttemptObservation := #[
    { hop := 0, attempt := 1, outcome := .failure .transport,
      bytes := { requestBytes := 0, responseBytes := 0 }, requestId := replayToken },
    { hop := 0, attempt := 2, outcome := .response ({ code := 200 } : Status),
      bytes := { requestBytes := 0, responseBytes := 3 }, requestId := replayToken }]
  ok := (← checkEq "TS7: replay restarts at attempt 2 with reset byte counters"
    replayAttempts (← replayRec.attempts.get)) && ok
  let replayPayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 0, attempt := 2, direction := .response, bytes := 3 }]
  ok := (← checkEq "TS7: replay payload increment names the new attempt"
    replayPayloads (← replayRec.payloads.get)) && ok
  ok := (← checkEq "TS7: replay lifecycle reports retries 1 and the new attempt bytes"
    (#[
      { method := .get, url := replayUrl,
        outcome := .response ({ code := 200 } : Status), retries := 1, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 3 }, requestId := replayToken }] :
      Array Http.Telemetry.ClientLifecycle) (← replayRec.lifecycles.get)) && ok
  ok := (← checkEq "TS7: replay preparation sequence"
    (#["clientStart", "hop:0", "attemptPrep:0:1", "attemptPrep:0:2"] :
      Array String) (prepSequence (← replayRec.order.get))) && ok
  ok := (← checkByteSums "TS7 replay" replayRec) && ok
  ok := (← replayRec.invariants "TS7 replay") && ok

  -- Followed stream redirect moves to hop 1 and restarts attempt numbering at 1.
  let redirectUrl ← fixtureUrl "/hop"
  let redirectRequest : Request := { method := .get, url := redirectUrl }
  let redirect302 ← responseWith 302 (location := some "/next")
  let next200 ← responseWith 200 "ok".toUTF8
  let redirectRec ← Recorder.new
  let redirectAttempt ← IO.mkRef 0
  let redirectSession : Http.Session.Session TestError := {
    config := redirectRec.config (redirectRec.observer)
    transport := {
      send := forbidSend "TS7 redirect"
      openStreamPolicy? := some fun _ _ => do
        let index ← redirectAttempt.get
        redirectAttempt.set (index + 1)
        let outcome : Except (Http.Session.StreamPolicyFailure TestError) Response :=
          if index == 0 then .ok redirect302 else .ok next200
        pure (.ok {
          streamId? := pure (.ok none)
          await := pure outcome
          next? := none
          complete? := some (pure (.ok ()))
          cancel := pure (.ok ())
          deadline := pure (.ok ()) }) } }
  let redirectOpen ← Http.Session.Session.openStreamWith redirectSession redirectRequest .streaming
  match redirectOpen with
  | .error failure => do
      reportFailure "TS7: redirect stream open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let awaited ← handle.await
      match awaited with
      | .ok response =>
          ok := (← checkResponse "TS7: stream redirect await returns the next hop response"
            next200 response) && ok
      | .error failure => do
          reportFailure "TS7: stream redirect await returns the next hop response"
            (reprStr failure)
          ok := false
  let (redirectToken, redirectTokenOk) ← checkSessionRequestId "TS7 redirect" redirectRec
  ok := redirectTokenOk && ok
  let redirectAttempts : Array Http.Telemetry.AttemptObservation := #[
    { hop := 0, attempt := 1, outcome := .response ({ code := 302 } : Status),
      bytes := { requestBytes := 0, responseBytes := 0 }, requestId := redirectToken },
    { hop := 1, attempt := 1, outcome := .response ({ code := 200 } : Status),
      bytes := { requestBytes := 0, responseBytes := 2 }, requestId := redirectToken }]
  ok := (← checkEq "TS7: followed stream redirect moves to hop 1 with attempt 1"
    redirectAttempts (← redirectRec.attempts.get)) && ok
  let redirectPayloads : Array Http.Telemetry.PayloadObservation := #[
    { hop := 1, attempt := 1, direction := .response, bytes := 2 }]
  ok := (← checkEq "TS7: followed stream redirect payload names hop 1 attempt 1"
    redirectPayloads (← redirectRec.payloads.get)) && ok
  ok := (← checkEq "TS7: followed stream redirect lifecycle reports redirects 1"
    (#[
      { method := .get, url := redirectUrl,
        outcome := .response ({ code := 200 } : Status), retries := 0, redirects := 1,
        bytes := { requestBytes := 0, responseBytes := 2 }, requestId := redirectToken }] :
      Array Http.Telemetry.ClientLifecycle) (← redirectRec.lifecycles.get)) && ok
  ok := (← checkEq "TS7: followed stream redirect preparation sequence"
    (#["clientStart", "hop:0", "attemptPrep:0:1", "hop:1", "attemptPrep:1:1"] :
      Array String) (prepSequence (← redirectRec.order.get))) && ok
  ok := (← checkEq "TS7: followed stream redirect records RedirectObservation followed"
    (#[{ hop := 0, status := { code := 302 }, kind := .followed }] :
      Array Http.Telemetry.RedirectObservation) (← redirectRec.redirects.get)) && ok
  ok := (← checkByteSums "TS7 redirect" redirectRec) && ok
  ok := (← redirectRec.invariants "TS7 redirect") && ok
  pure ok

/-! ## TS8: terminal outcomes and callback invariants -/

def checkTS8TerminalOutcomesAndInvariants : IO Bool := do
  let mut ok := true
  let url ← fixtureUrl "/terminal"
  let response200 ← responseWith 200
  -- Success maps to .response status.
  let successRec ← Recorder.new
  let successRequests ← IO.mkRef #[]
  let successScript ← IO.mkRef [.ok response200]
  let successSession : Http.Session.Session TestError := {
    config := successRec.config (successRec.observer)
    transport := { send := scriptedSend successRec successRequests successScript } }
  let successOutcome ← Http.Session.Session.run successSession { method := .get, url }
  let successOk ←
    match successOutcome with
    | .ok response => checkResponse "TS8: success run returns the response" response200 response
    | .error failure => do
        reportFailure "TS8: success run returns the response" (reprStr failure)
        pure false
  ok := successOk && ok
  let (successToken, successTokenOk) ← checkSessionRequestId "TS8 success" successRec
  ok := successTokenOk && ok
  ok := (← checkEq "TS8: success lifecycle outcome is .response 200"
    (#[
      { method := .get, url := url, outcome := .response ({ code := 200 } : Status),
        retries := 0, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 0 }, requestId := successToken }] :
      Array Http.Telemetry.ClientLifecycle) (← successRec.lifecycles.get)) && ok
  ok := (← successRec.invariants "TS8 success") && ok

  -- Transport failure maps to .failure .transport.
  let failureRec ← Recorder.new
  let failureRequests ← IO.mkRef #[]
  let failureScript ← IO.mkRef [.error TestError.sentinel]
  let failureSession : Http.Session.Session TestError := {
    config := failureRec.config (failureRec.observer)
    transport := { send := scriptedSend failureRec failureRequests failureScript } }
  let failureOutcome ← Http.Session.Session.run failureSession { method := .get, url }
  let failureOk ←
    match failureOutcome with
    | .error (.transport .sentinel) =>
        checkTrue "TS8: transport failure is preserved" true
    | .error failure => do
        reportFailure "TS8: transport failure is preserved" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: transport failure is preserved" "the session returned a response"
        pure false
  ok := failureOk && ok
  let (failureToken, failureTokenOk) ← checkSessionRequestId "TS8 transport failure" failureRec
  ok := failureTokenOk && ok
  ok := (← checkEq "TS8: transport failure lifecycle outcome is .failure .transport"
    (#[
      { method := .get, url := url, outcome := .failure .transport,
        retries := 0, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 0 }, requestId := failureToken }] :
      Array Http.Telemetry.ClientLifecycle) (← failureRec.lifecycles.get)) && ok
  ok := (← checkEq "TS8: transport failure attempt outcome is .failure .transport"
    (#[
      { hop := 0, attempt := 1, outcome := .failure .transport,
        bytes := { requestBytes := 0, responseBytes := 0 }, requestId := failureToken }] :
      Array Http.Telemetry.AttemptObservation) (← failureRec.attempts.get)) && ok
  ok := (← failureRec.invariants "TS8 transport failure") && ok

  -- Source .bodyStarted failure maps to .failure .transport and is not replayed.
  let startedUrl ← fixtureUrl "/body-started"
  let startedPieces : Array ByteArray := #["abc".toUTF8]
  let startedPair ← makePieceSource startedPieces
  let startedRequest : Request :=
    { method := .post, url := startedUrl, bodySource := some startedPair.1 }
  let startedRec ← Recorder.new
  let startedSession : Http.Session.Session TestError := {
    config := startedRec.config (startedRec.observer)
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 10 })
    transport := {
      send := forbidSend "TS8 started"
      sendSource? := some fun request => do
        let _ ← pullRequestPieces request
        pure { progress := .started, outcome := .error .sentinel } } }
  let startedOutcome ← Http.Session.Session.runWithBodySource startedSession startedRequest
  let startedOk ←
    match startedOutcome with
    | .error (.bodyStarted .sentinel) =>
        checkTrue "TS8: a source failure after body start returns bodyStarted" true
    | .error failure => do
        reportFailure "TS8: a source failure after body start returns bodyStarted"
          (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: a source failure after body start returns bodyStarted"
          "the session returned a response"
        pure false
  ok := startedOk && ok
  let (startedToken, startedTokenOk) ← checkSessionRequestId "TS8 bodyStarted" startedRec
  ok := startedTokenOk && ok
  ok := (← checkEq "TS8: bodyStarted lifecycle outcome is .failure .transport"
    (#[
      { method := .post, url := startedUrl, outcome := .failure .transport,
        retries := 0, redirects := 0,
        bytes := { requestBytes := 3, responseBytes := 0 }, requestId := startedToken }] :
      Array Http.Telemetry.ClientLifecycle) (← startedRec.lifecycles.get)) && ok
  ok := (← checkEq "TS8: bodyStarted attempt observation carries the pulled bytes"
    (#[
      { hop := 0, attempt := 1, outcome := .failure .transport,
        bytes := { requestBytes := 3, responseBytes := 0 }, requestId := startedToken }] :
      Array Http.Telemetry.AttemptObservation) (← startedRec.attempts.get)) && ok
  ok := (← checkEq "TS8: bodyStarted is not replayed" 0
    (← startedRec.retries.get).size) && ok
  ok := (← checkByteSums "TS8 bodyStarted" startedRec) && ok
  ok := (← startedRec.invariants "TS8 bodyStarted") && ok

  -- Pre-start bounded refusals: missing capability and zero budget emit no callbacks.
  let missingRec ← Recorder.new
  let missingSession : Http.Session.Session TestError := {
    config := missingRec.config (missingRec.observer)
    transport := { send := forbidSend "TS8 missing bounded" } }
  let missingOutcome ← Http.Session.Session.runWithBodyLimit missingSession { method := .get, url }
  let missingOk ←
    match missingOutcome with
    | .error .cannotEnforceBodyBound =>
        checkTrue "TS8: missing sendBounded? refuses with cannotEnforceBodyBound" true
    | .error (.error failure) => do
        reportFailure "TS8: missing sendBounded? refuses with cannotEnforceBodyBound"
          (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: missing sendBounded? refuses with cannotEnforceBodyBound"
          "the session returned a response"
        pure false
  ok := missingOk && ok
  ok := (← checkNoCallbacks "TS8: missing sendBounded? refusal" missingRec) && ok

  let zeroBudgetRec ← Recorder.new
  let zeroBudgetBoundedSession : Http.Session.Session TestError := {
    config := zeroBudgetRec.config (zeroBudgetRec.observer)
      (policy := { maxAttempts := 0 })
    transport := {
      send := forbidSend "TS8 zero budget bounded"
      sendBounded? := some forbidBounded } }
  let zeroBudgetBounded ←
    Http.Session.Session.runWithBodyLimit zeroBudgetBoundedSession { method := .get, url }
  let zeroBudgetBoundedOk ←
    match zeroBudgetBounded with
    | .error (.error .invalidRetryBudget) =>
        checkTrue "TS8: zero attempt budget refuses the bounded route" true
    | .error (.error failure) => do
        reportFailure "TS8: zero attempt budget refuses the bounded route" (reprStr failure)
        pure false
    | .error .cannotEnforceBodyBound => do
        reportFailure "TS8: zero attempt budget refuses the bounded route"
          "got cannotEnforceBodyBound"
        pure false
    | .ok _ => do
        reportFailure "TS8: zero attempt budget refuses the bounded route"
          "the session returned a response"
        pure false
  ok := zeroBudgetBoundedOk && ok
  ok := (← checkNoCallbacks "TS8: zero budget bounded refusal"
    zeroBudgetRec) && ok

  -- Signer/profile refusal before any callback, on every route.
  let badProfile : Http.Client.Profile := { auth := some (.bearer "bad\n") }
  let signerRec ← Recorder.new
  let signerRunSession : Http.Session.Session TestError := {
    config := signerRec.config (signerRec.observer) (profile := some badProfile)
    transport := { send := forbidSend "TS8 signer run" } }
  let signerRun ← Http.Session.Session.run signerRunSession { method := .get, url }
  let signerRunOk ←
    match signerRun with
    | .error (.signer (.header (.controlInValue "Authorization"))) =>
        checkTrue "TS8: run refuses a profile whose defaults fail header construction" true
    | .error failure => do
        reportFailure "TS8: run refuses a profile whose defaults fail header construction"
          (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: run refuses a profile whose defaults fail header construction"
          "the session returned a response"
        pure false
  ok := signerRunOk && ok
  let signerBoundedSession : Http.Session.Session TestError := {
    config := signerRec.config (signerRec.observer) (profile := some badProfile)
    transport := {
      send := forbidSend "TS8 signer bounded"
      sendBounded? := some forbidBounded } }
  let signerBounded ←
    Http.Session.Session.runWithBodyLimit signerBoundedSession { method := .get, url }
  let signerBoundedOk ←
    match signerBounded with
    | .error (.error (.signer (.header (.controlInValue "Authorization")))) =>
        checkTrue "TS8: bounded route refuses the failing profile" true
    | .error (.error failure) => do
        reportFailure "TS8: bounded route refuses the failing profile" (reprStr failure)
        pure false
    | .error .cannotEnforceBodyBound => do
        reportFailure "TS8: bounded route refuses the failing profile"
          "got cannotEnforceBodyBound"
        pure false
    | .ok _ => do
        reportFailure "TS8: bounded route refuses the failing profile"
          "the session returned a response"
        pure false
  ok := signerBoundedOk && ok
  let signerSourceSession : Http.Session.Session TestError := {
    config := signerRec.config (signerRec.observer) (profile := some badProfile)
    transport := {
      send := forbidSend "TS8 signer source"
      sendSource? := none } }
  let signerSource ← Http.Session.Session.runWithBodySource signerSourceSession
    { method := .get, url }
  let signerSourceOk ←
    match signerSource with
    | .error (.signer (.header (.controlInValue "Authorization"))) =>
        checkTrue "TS8: source route refuses the failing profile" true
    | .error failure => do
        reportFailure "TS8: source route refuses the failing profile" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: source route refuses the failing profile"
          "the session returned a response"
        pure false
  ok := signerSourceOk && ok
  let signerStreamSession : Http.Session.Session TestError := {
    config := signerRec.config (signerRec.observer) (profile := some badProfile)
    transport := {
      send := forbidSend "TS8 signer stream"
      openStreamPolicy? := some fun _ _ =>
        throw (IO.userError "the refused stream opener was called") } }
  let signerStream ← Http.Session.Session.openStreamWith signerStreamSession
    { method := .get, url } .awaitOnly
  let signerStreamOk ←
    match signerStream with
    | .error (.stream (.adapterFailure detail)) =>
        checkEq "TS8: stream route refuses the failing profile with the signer description"
          "signer: header controlInValue Authorization" detail
    | .error failure => do
        reportFailure "TS8: stream route refuses the failing profile"
          (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: stream route refuses the failing profile"
          "the stream opened"
        pure false
  ok := signerStreamOk && ok
  ok := (← checkNoCallbacks "TS8: failing profile refusal on all routes"
    signerRec) && ok

  -- Bounded per-send cannotEnforceBodyBound after start: no payload/trace/attempt, lifecycle refused.
  let refusedRec ← Recorder.new
  let refusedRequestUrl ← fixtureUrl "/bounded-refused"
  let refusedRequest : Request :=
    { method := .post, url := refusedRequestUrl, body := "body".toUTF8 }
  let refusedSession : Http.Session.Session TestError := {
    config := refusedRec.config (refusedRec.observer)
    transport := {
      send := forbidSend "TS8 bounded refused"
      sendBounded? := some fun _ _ => do
        refusedRec.order.modify fun prior => prior.push "sendBounded"
        pure (.error .cannotEnforceBodyBound) } }
  let refusedOutcome ← Http.Session.Session.runWithBodyLimit refusedSession refusedRequest 100
  let refusedOk ←
    match refusedOutcome with
    | .error .cannotEnforceBodyBound =>
        checkTrue "TS8: per-send cannotEnforceBodyBound is returned" true
    | .error (.error failure) => do
        reportFailure "TS8: per-send cannotEnforceBodyBound is returned" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: per-send cannotEnforceBodyBound is returned"
          "the session returned a response"
        pure false
  ok := refusedOk && ok
  let (refusedToken, refusedTokenOk) ← checkSessionRequestId "TS8 bounded refused" refusedRec
  ok := refusedTokenOk && ok
  ok := (← checkEq "TS8: per-send cannotEnforceBodyBound emits no payload increment"
    (#[] : Array Http.Telemetry.PayloadObservation) (← refusedRec.payloads.get)) && ok
  ok := (← checkEq "TS8: per-send cannotEnforceBodyBound emits no attempt observation"
    (#[] : Array Http.Telemetry.AttemptObservation) (← refusedRec.attempts.get)) && ok
  ok := (← checkEq "TS8: per-send cannotEnforceBodyBound emits no trace attempt event"
    (#[] : Array String) (traceSequence (← refusedRec.order.get))) && ok
  ok := (← checkEq "TS8: per-send cannotEnforceBodyBound completes with .failure .refused"
    (#[
      { method := .post, url := refusedRequestUrl, outcome := .failure .refused,
        retries := 0, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 0 }, requestId := refusedToken }] :
      Array Http.Telemetry.ClientLifecycle) (← refusedRec.lifecycles.get)) && ok
  let refusedOrder ← refusedRec.order.get
  ok := (← checkBefore "TS8: refused bounded attempt follows client start"
    (indexOfEvent "clientStart" refusedOrder)
    (indexOfEvent "clientComplete" refusedOrder)) && ok
  ok := (← checkTrue "TS8: refused bounded attempt reaches sendBounded?"
    ((indexOfEvent "sendBounded" refusedOrder).isSome)) && ok
  ok := (← refusedRec.invariants "TS8 bounded refused") && ok

  -- Source validation refusals and zero-budget run emit no callbacks.
  let validationRec ← Recorder.new
  let validationBase : Http.Session.Session TestError := {
    config := validationRec.config (validationRec.observer)
    transport := {
      send := forbidSend "TS8 validation"
      sendSource? := none } }
  let bufferedRequest : Request :=
    { method := .post, url := ← fixtureUrl "/buffered", body := "abc".toUTF8 }
  let bufferedOutcome ← Http.Session.Session.runWithBodySource validationBase bufferedRequest
  let bufferedOk ←
    match bufferedOutcome with
    | .error .bufferedBody => checkTrue "TS8: buffered body is refused" true
    | .error failure => do
        reportFailure "TS8: buffered body is refused" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: buffered body is refused" "the session returned a response"
        pure false
  ok := bufferedOk && ok
  let conflictPair ← makePieceSource #["abc".toUTF8]
  let conflictRequest : Request :=
    { method := .post, url := ← fixtureUrl "/conflict", body := "abc".toUTF8,
      bodySource := some conflictPair.1 }
  let conflictOutcome ← Http.Session.Session.runWithBodySource validationBase conflictRequest
  let conflictOk ←
    match conflictOutcome with
    | .error .bodyConflict => checkTrue "TS8: conflicting body forms are refused" true
    | .error failure => do
        reportFailure "TS8: conflicting body forms are refused" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: conflicting body forms are refused"
          "the session returned a response"
        pure false
  ok := conflictOk && ok
  let noSourcePair ← makePieceSource #["abc".toUTF8]
  let noSourceRequest : Request :=
    { method := .post, url := ← fixtureUrl "/no-source", bodySource := some noSourcePair.1 }
  let noSourceOutcome ← Http.Session.Session.runWithBodySource validationBase noSourceRequest
  let noSourceOk ←
    match noSourceOutcome with
    | .error .cannotSendSource => checkTrue "TS8: missing sendSource? refuses the source" true
    | .error failure => do
        reportFailure "TS8: missing sendSource? refuses the source" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: missing sendSource? refuses the source"
          "the session returned a response"
        pure false
  ok := noSourceOk && ok
  let zeroRunSession : Http.Session.Session TestError := {
    config := validationRec.config (validationRec.observer)
      (policy := { maxAttempts := 0 })
    transport := { send := forbidSend "TS8 zero budget run" } }
  let zeroRunOutcome ← Http.Session.Session.run zeroRunSession { method := .get, url }
  let zeroRunOk ←
    match zeroRunOutcome with
    | .error .invalidRetryBudget => checkTrue "TS8: zero attempt budget refuses run" true
    | .error failure => do
        reportFailure "TS8: zero attempt budget refuses run" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: zero attempt budget refuses run"
          "the session returned a response"
        pure false
  ok := zeroRunOk && ok
  ok := (← checkNoCallbacks "TS8: source validation and zero-budget refusals"
    validationRec) && ok

  -- Stream pre-start refusals: zero budget, owner guard and unsupported kind.
  let streamRefusalRec ← Recorder.new
  let streamZeroSession : Http.Session.Session TestError := {
    config := streamRefusalRec.config (streamRefusalRec.observer)
      (policy := { maxAttempts := 0 })
    transport := {
      send := forbidSend "TS8 stream zero budget"
      openStreamPolicy? := some fun _ _ =>
        throw (IO.userError "the zero-budget stream opener was called") } }
  let streamZero ← Http.Session.Session.openStreamWith streamZeroSession
    { method := .get, url } .awaitOnly
  let streamZeroOk ←
    match streamZero with
    | .error (.stream .invalidRetryBudget) =>
        checkTrue "TS8: zero attempt budget refuses a stream" true
    | .error failure => do
        reportFailure "TS8: zero attempt budget refuses a stream" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: zero attempt budget refuses a stream" "the stream opened"
        pure false
  ok := streamZeroOk && ok
  let streamGuardSession : Http.Session.Session TestError := {
    config := streamRefusalRec.config (streamRefusalRec.observer)
    transport := {
      send := forbidSend "TS8 stream guard"
      openStreamPolicy? := some fun _ _ =>
        throw (IO.userError "the guard-refused stream opener was called") } }
  let streamGuard ← Http.Session.Session.openStreamWith streamGuardSession
    { method := .get, url } .streaming
    { ownerGuard := .bound (Http.Session.OwnerToken.ofWorker 1 2) }
  let streamGuardOk ←
    match streamGuard with
    | .error (.refusal .unboundContext) =>
        checkTrue "TS8: owner-guard refusal opens no stream" true
    | .error failure => do
        reportFailure "TS8: owner-guard refusal opens no stream" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: owner-guard refusal opens no stream" "the stream opened"
        pure false
  ok := streamGuardOk && ok
  let streamKindSession : Http.Session.Session TestError := {
    config := streamRefusalRec.config (streamRefusalRec.observer)
    transport := { send := forbidSend "TS8 stream kind" } }
  let streamKind ← Http.Session.Session.openStreamWith streamKindSession
    { method := .get, url } .duplex
  let streamKindOk ←
    match streamKind with
    | .error (.refusal (.unsupportedKind .duplex)) =>
        checkTrue "TS8: unsupported stream kind is refused pre-start" true
    | .error failure => do
        reportFailure "TS8: unsupported stream kind is refused pre-start" (reprStr failure)
        pure false
    | .ok _ => do
        reportFailure "TS8: unsupported stream kind is refused pre-start" "the stream opened"
        pure false
  ok := streamKindOk && ok
  ok := (← checkNoCallbacks "TS8: stream pre-start refusals"
    streamRefusalRec) && ok

  -- Stream cancel and deadline signals at await map the terminal lifecycle outcome.
  let cancelledRec ← Recorder.new
  let cancelledResponse ← responseWith 200
  let cancelledSession : Http.Session.Session TestError := {
    config := cancelledRec.config (cancelledRec.observer)
    transport := {
      send := forbidSend "TS8 cancel"
      openStreamPolicy? := some fun _ _ => pure (.ok {
        streamId? := pure (.ok none)
        await := pure (.ok cancelledResponse)
        next? := none
        complete? := some (pure (.ok ()))
        cancel := pure (.ok ())
        deadline := pure (.ok ()) }) } }
  let cancelledOpen ← Http.Session.Session.openStreamWith cancelledSession
    { method := .get, url } .streaming
  match cancelledOpen with
  | .error failure => do
      reportFailure "TS8: cancel stream open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let cancelResult ← handle.cancel
      ok := (← checkTrue "TS8: stream cancel forwards successfully"
        (match cancelResult with | .ok () => true | _ => false)) && ok
      let awaited ← handle.await
      ok := (← checkTrue "TS8: stream await after cancel returns its result"
        (match awaited with | .ok _ => true | _ => false)) && ok
  let (cancelledToken, cancelledTokenOk) ←
    checkSessionRequestId "TS8 cancel at await" cancelledRec
  ok := cancelledTokenOk && ok
  ok := (← checkEq "TS8: cancel signal at await gives lifecycle .failure .cancelled"
    (#[
      { method := .get, url := url, outcome := .failure .cancelled,
        retries := 0, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 0 }, requestId := cancelledToken }] :
      Array Http.Telemetry.ClientLifecycle) (← cancelledRec.lifecycles.get)) && ok
  ok := (← cancelledRec.invariants "TS8 cancel at await") && ok

  let deadlineRec ← Recorder.new
  let deadlineSession : Http.Session.Session TestError := {
    config := deadlineRec.config (deadlineRec.observer)
    transport := {
      send := forbidSend "TS8 deadline"
      openStreamPolicy? := some fun _ _ => pure (.ok {
        streamId? := pure (.ok none)
        await := pure (.error (.stream (.transport .sentinel)))
        next? := none
        complete? := some (pure (.ok ()))
        cancel := pure (.ok ())
        deadline := pure (.ok ()) }) } }
  let deadlineOpen ← Http.Session.Session.openStreamWith deadlineSession
    { method := .get, url } .streaming
  match deadlineOpen with
  | .error failure => do
      reportFailure "TS8: deadline stream open succeeds" (reprStr failure)
      ok := false
  | .ok handle => do
      let deadlineResult ← handle.deadline
      ok := (← checkTrue "TS8: stream deadline forwards successfully"
        (match deadlineResult with | .ok () => true | _ => false)) && ok
      let awaited ← handle.await
      ok := (← checkTrue "TS8: stream await after deadline returns its result"
        (match awaited with | .error _ => true | .ok _ => false)) && ok
  let (deadlineToken, deadlineTokenOk) ←
    checkSessionRequestId "TS8 deadline at await" deadlineRec
  ok := deadlineTokenOk && ok
  ok := (← checkEq "TS8: deadline signal at await gives lifecycle .failure .deadline"
    (#[
      { method := .get, url := url, outcome := .failure .deadline,
        retries := 0, redirects := 0,
        bytes := { requestBytes := 0, responseBytes := 0 }, requestId := deadlineToken }] :
      Array Http.Telemetry.ClientLifecycle) (← deadlineRec.lifecycles.get)) && ok
  ok := (← deadlineRec.invariants "TS8 deadline at await") && ok

  -- Cancel or deadline without await emits no lifecycle.
  let noAwaitRec ← Recorder.new
  let noAwaitSession : Http.Session.Session TestError := {
    config := noAwaitRec.config (noAwaitRec.observer)
    transport := {
      send := forbidSend "TS8 no await"
      openStreamPolicy? := some fun _ _ => pure (.ok {
        streamId? := pure (.ok none)
        await := pure (.ok response200)
        next? := none
        complete? := some (pure (.ok ()))
        cancel := pure (.ok ())
        deadline := pure (.ok ()) }) } }
  let noAwaitCancel ← Http.Session.Session.openStreamWith noAwaitSession
    { method := .get, url } .streaming
  match noAwaitCancel with
  | .ok handle => do
      let _ ← handle.cancel
      pure ()
  | .error failure => do
      reportFailure "TS8: cancel-without-await stream opens" (reprStr failure)
      ok := false
  let noAwaitDeadline ← Http.Session.Session.openStreamWith noAwaitSession
    { method := .get, url } .streaming
  match noAwaitDeadline with
  | .ok handle => do
      let _ ← handle.deadline
      pure ()
  | .error failure => do
      reportFailure "TS8: deadline-without-await stream opens" (reprStr failure)
      ok := false
  ok := (← checkEq "TS8: cancel or deadline without await emits no lifecycle"
    (#[] : Array Http.Telemetry.ClientLifecycle) (← noAwaitRec.lifecycles.get)) && ok
  ok := (← checkEq "TS8: cancel or deadline without await calls no onServerComplete"
    0 (← noAwaitRec.servers.get)) && ok

  -- Retry and redirect callback order on the whole-response route.
  let orderRec ← Recorder.new
  let orderRequests ← IO.mkRef #[]
  let redirect302 ← responseWith 302 (location := some "/next")
  let orderScript ← IO.mkRef [.error TestError.sentinel, .ok redirect302, .ok response200]
  let orderSession : Http.Session.Session TestError := {
    config := orderRec.config (orderRec.observer)
      (classify := fun error => match error with
        | .sentinel => .retryable
        | .other => .permanent)
      (policy := { maxAttempts := 2, initialDelayMs := 50 })
    transport := { send := scriptedSend orderRec orderRequests orderScript } }
  let orderUrl ← fixtureUrl "/order"
  let _ ← Http.Session.Session.run orderSession { method := .get, url := orderUrl }
  let orderEvents ← orderRec.order.get
  ok := (← checkBefore "TS8: onRetry precedes the replay sleep"
    (indexOfEvent "retry:0:1:50" orderEvents) (indexOfEvent "sleep:50" orderEvents)) && ok
  ok := (← checkBefore "TS8: onRedirect follows the redirect trace event"
    (indexOfEvent "traceRedirect:/order:302:/next:resolved:/next:follow" orderEvents)
    (indexOfEvent "redirect:0:302:followed" orderEvents)) && ok
  let (_, orderTokenOk) ← checkSessionRequestId "TS8 retry redirect order" orderRec
  ok := orderTokenOk && ok
  ok := (← orderRec.invariants "TS8 retry redirect order") && ok
  pure ok

/-! ## TS9/DR1: TraceContext parse/format round-trip and validation -/

def checkTS9TraceContext : IO Bool := do
  let mut ok := true
  let traceId := "4bf92f3577b34da6a3ce929d0e0e4736"
  let spanId := "00f067aa0ba902b7"
  let traceparent := "00-" ++ traceId ++ "-" ++ spanId ++ "-01"
  let traceState := "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE"
  ok := (← checkTrue "TS9/DR1: validTraceState accepts the canonical tracestate control"
    (Http.Telemetry.TraceContext.validTraceState traceState)) && ok
  ok := (← checkTrue "TS9/DR1: validTraceState rejects empty text"
    (!Http.Telemetry.TraceContext.validTraceState "")) && ok
  match Http.Telemetry.TraceContext.parse? traceparent (some traceState) with
  | none => do
      reportFailure "TS9/DR1: valid traceparent parses with valid tracestate"
        "parse? returned none"
      ok := false
  | some ctx => do
      ok := (← checkEq "TS9/DR1: parse? yields canonical traceId" traceId ctx.traceId) && ok
      ok := (← checkEq "TS9/DR1: parse? yields canonical spanId" spanId ctx.spanId) && ok
      ok := (← checkEq "TS9/DR1: parse? yields sampled traceFlags" 1 ctx.traceFlags) && ok
      ok := (← checkEq "TS9/DR1: parse? carries valid tracestate unchanged"
        (some traceState) ctx.traceState) && ok
      let formatted := Http.Telemetry.TraceContext.format ctx
      ok := (← checkEq "TS9/DR1: format reproduces the exact traceparent"
        traceparent formatted) && ok
      ok := (← checkEq "TS9/DR1: parse? (format ctx) ctx.traceState == some ctx"
        (some ctx) (Http.Telemetry.TraceContext.parse? formatted ctx.traceState)) && ok
      ok := (← checkEq "TS9/DR1: ofParts? builds the same canonical value"
        (some ctx)
        (Http.Telemetry.TraceContext.ofParts? traceId spanId 1 (some traceState))) && ok
  match Http.Telemetry.TraceContext.parse? traceparent with
  | none => do
      reportFailure "TS9/DR1: valid traceparent without tracestate parses"
        "parse? returned none"
      ok := false
  | some ctx => do
      ok := (← checkEq "TS9/DR1: absent tracestate yields none"
        (none : Option String) ctx.traceState) && ok
      ok := (← checkEq "TS9/DR1: absent tracestate format round-trip"
        (some ctx)
        (Http.Telemetry.TraceContext.parse? (Http.Telemetry.TraceContext.format ctx)
          ctx.traceState)) && ok
  let normalizedEmpty := Http.Telemetry.TraceContext.parse? traceparent (some "")
  let normalizedWhitespace := Http.Telemetry.TraceContext.parse? traceparent (some " \t\r\n")
  let normalizedAbsent := Http.Telemetry.TraceContext.parse? traceparent none
  match normalizedEmpty, normalizedWhitespace, normalizedAbsent with
  | some emptyCtx, some wsCtx, some absentCtx => do
      ok := (← checkEq "TS9/DR1: absent tracestate parses as none"
        (none : Option String) absentCtx.traceState) && ok
      ok := (← checkEq "TS9/DR1: empty tracestate normalizes to none"
        (some absentCtx) (some emptyCtx)) && ok
      ok := (← checkEq "TS9/DR1: whitespace-only tracestate normalizes to none"
        (some absentCtx) (some wsCtx)) && ok
  | _, _, _ => do
      reportFailure "TS9/DR1: empty and whitespace-only tracestate parse to none-bearing values"
        "one of the normalized parses returned none"
      ok := false
  ok := (← checkEq "TS9/DR1: ofParts? defaults traceFlags to sampled 1 and state to none"
    (Http.Telemetry.TraceContext.parse? traceparent)
    (Http.Telemetry.TraceContext.ofParts? traceId spanId)) && ok
  ok := (← checkEq "TS9/DR1: ofParts? normalizes whitespace-only tracestate to none"
    (Http.Telemetry.TraceContext.ofParts? traceId spanId)
    (Http.Telemetry.TraceContext.ofParts? traceId spanId 1 (some "   "))) && ok
  let flagCases : List (String × Nat) :=
    [("00", 0), ("01", 1), ("09", 9), ("0a", 10), ("ff", 255)]
  for entry in flagCases do
    let (flagText, flagNat) := entry
    let tp := "00-" ++ traceId ++ "-" ++ spanId ++ "-" ++ flagText
    match Http.Telemetry.TraceContext.parse? tp with
    | none => do
        reportFailure s!"TS9/DR1: traceFlags {flagText} parse" "parse? returned none"
        ok := false
    | some ctx => do
        ok := (← checkEq s!"TS9/DR1: traceFlags {flagText} parses to {flagNat}"
          flagNat ctx.traceFlags) && ok
        ok := (← checkEq s!"TS9/DR1: format emits two lowercase hex digits for {flagNat}"
          tp (Http.Telemetry.TraceContext.format ctx)) && ok
        ok := (← checkEq s!"TS9/DR1: flags {flagText} round-trip"
          (some ctx)
          (Http.Telemetry.TraceContext.parse? (Http.Telemetry.TraceContext.format ctx)
            ctx.traceState)) && ok

  let traceIdUpper := "4BF92F3577B34DA6A3CE929D0E0E4736"
  let spanIdUpper := "00F067AA0BA902B7"
  let traceIdShort := "4bf92f3577b34da6a3ce929d0e0e473"
  let spanIdShort := "00f067aa0ba902b"
  let zero32 := String.ofList (List.replicate 32 '0')
  let zero16 := String.ofList (List.replicate 16 '0')
  let invalidTraceparents : List (String × String) := [
    ("uppercase traceId", "00-" ++ traceIdUpper ++ "-" ++ spanId ++ "-01"),
    ("uppercase spanId", "00-" ++ traceId ++ "-" ++ spanIdUpper ++ "-01"),
    ("uppercase flags", "00-" ++ traceId ++ "-" ++ spanId ++ "-0A"),
    ("version other than 00", "01-" ++ traceId ++ "-" ++ spanId ++ "-01"),
    ("short traceId", "00-" ++ traceIdShort ++ "-" ++ spanId ++ "-01"),
    ("long traceId", "00-" ++ traceId ++ "0-" ++ spanId ++ "-01"),
    ("short spanId", "00-" ++ traceId ++ "-" ++ spanIdShort ++ "-01"),
    ("long spanId", "00-" ++ traceId ++ "-" ++ spanId ++ "0-01"),
    ("all-zero traceId", "00-" ++ zero32 ++ "-" ++ spanId ++ "-01"),
    ("all-zero spanId", "00-" ++ traceId ++ "-" ++ zero16 ++ "-01"),
    ("non-hex flags", "00-" ++ traceId ++ "-" ++ spanId ++ "-0g"),
    ("one-digit flags", "00-" ++ traceId ++ "-" ++ spanId ++ "-1"),
    ("three-digit flags", "00-" ++ traceId ++ "-" ++ spanId ++ "-001"),
    ("extra field", traceparent ++ "-extra"),
    ("wrong separator", "00_" ++ traceId ++ "_" ++ spanId ++ "_01"),
    ("leading whitespace", " " ++ traceparent),
    ("trailing whitespace", traceparent ++ " "),
    ("internal whitespace", "00-" ++ traceId ++ "- " ++ spanId ++ "-01")
  ]
  for entry in invalidTraceparents do
    let (label, tp) := entry
    match Http.Telemetry.TraceContext.parse? tp with
    | none => ok := (← checkTrue s!"TS9/DR1: rejects traceparent with {label}" true) && ok
    | some ctx => do
        reportFailure s!"TS9/DR1: rejects traceparent with {label}" s!"parsed to {repr ctx}"
        ok := false

  let longValue := String.ofList (List.replicate 250 'b')
  let tooLongState :=
    "a=" ++ longValue ++ ",b=" ++ longValue ++ ",c=" ++ String.ofList (List.replicate 20 'd')
  let tooManyMembers := String.intercalate "," (List.replicate 33 "a=1")
  let invalidTracestates : List (String × String) := [
    ("empty member", "a=1,,b=2"),
    ("leading empty member", ",a=1"),
    ("trailing empty member", "a=1,"),
    ("control character", String.ofList ['a', '=', Char.ofNat 0, 'b']),
    ("newline", "a=b\nc"),
    ("non-ASCII value", String.ofList ['a', '=', Char.ofNat 233]),
    ("over 512 bytes", tooLongState),
    ("more than 32 members", tooManyMembers),
    ("leading whitespace", " a=1"),
    ("trailing whitespace", "a=1 "),
    ("whitespace after comma", "a=1, b=2"),
    ("uppercase key", "Bad=1"),
    ("invalid key character", "a b=1"),
    ("empty key", "=1"),
    ("missing equals", "abc"),
    ("multiple equals", "a=b=c"),
    ("overlong value", "a=" ++ String.ofList (List.replicate 257 'c'))
  ]
  for entry in invalidTracestates do
    let (label, text) := entry
    let parses := Http.Telemetry.TraceContext.parse? traceparent (some text)
    let validFlag := Http.Telemetry.TraceContext.validTraceState text
    if parses.isNone && !validFlag then
      ok := (← checkTrue s!"TS9/DR1: rejects invalid tracestate: {label}" true) && ok
    else do
      reportFailure s!"TS9/DR1: rejects invalid tracestate: {label}"
        s!"parse?={repr parses}, validTraceState={validFlag}"
      ok := false

  let invalidParts : List (String × Option Http.Telemetry.TraceContext) := [
    ("traceFlags > 255", Http.Telemetry.TraceContext.ofParts? traceId spanId 256),
    ("all-zero traceId", Http.Telemetry.TraceContext.ofParts? zero32 spanId 1),
    ("all-zero spanId", Http.Telemetry.TraceContext.ofParts? traceId zero16 1),
    ("uppercase traceId", Http.Telemetry.TraceContext.ofParts? traceIdUpper spanId 1),
    ("uppercase spanId", Http.Telemetry.TraceContext.ofParts? traceId spanIdUpper 1),
    ("short traceId", Http.Telemetry.TraceContext.ofParts? traceIdShort spanId 1),
    ("long traceId", Http.Telemetry.TraceContext.ofParts? (traceId ++ "0") spanId 1),
    ("short spanId", Http.Telemetry.TraceContext.ofParts? traceId spanIdShort 1),
    ("long spanId", Http.Telemetry.TraceContext.ofParts? traceId (spanId ++ "0") 1),
    ("invalid tracestate",
      Http.Telemetry.TraceContext.ofParts? traceId spanId 1 (some "Bad=1"))
  ]
  for entry in invalidParts do
    let (label, value) := entry
    match value with
    | none => ok := (← checkTrue s!"TS9/DR1: ofParts? rejects {label}" true) && ok
    | some built => do
        reportFailure s!"TS9/DR1: ofParts? rejects {label}" s!"built {repr built}"
        ok := false
  match Http.Telemetry.TraceContext.ofParts? traceId spanId 255 none with
  | none => do
      reportFailure "TS9/DR1: ofParts? accepts traceFlags 255 control"
        "ofParts? returned none"
      ok := false
  | some built => do
      ok := (← checkEq "TS9/DR1: ofParts? preserves traceFlags 255" 255 built.traceFlags) && ok
      ok := (← checkEq "TS9/DR1: ofParts? control formats with ff flags"
        ("00-" ++ traceId ++ "-" ++ spanId ++ "-ff")
        (Http.Telemetry.TraceContext.format built)) && ok
  pure ok

/-! ## TS10/DR2: DestinationRole bounds validation -/

def checkTS10DestinationRole : IO Bool := do
  let mut ok := true
  ok := (← checkEq "TS10/DR2: maxLength is 64"
    64 Http.Telemetry.DestinationRole.maxLength) && ok
  let role64 := String.ofList (List.replicate 64 'a')
  let validRoles : List String :=
    ["a", "Z", "0", "storage.read", "A-Z_a-z.0-9", role64]
  for text in validRoles do
    let label := reprStr text
    let role? := Http.Telemetry.DestinationRole.of? text
    let validFlag := Http.Telemetry.DestinationRole.valid text
    ok := (← checkTrue s!"TS10/DR2: accepts valid role {label}"
      (validFlag && role?.isSome)) && ok
    ok := (← checkEq s!"TS10/DR2: valid agrees with of? for valid role {label}"
      validFlag role?.isSome) && ok
    match role? with
    | some role =>
        ok := (← checkEq s!"TS10/DR2: accepted role {label} exposes equal text"
          text role.text) && ok
    | none => do
        reportFailure s!"TS10/DR2: accepted role {label} exposes equal text"
          "of? returned none"
        ok := false
  let invalidRoles : List (String × String) := [
    ("empty", ""),
    ("overlong 65 bytes", String.ofList (List.replicate 65 'a')),
    ("space", "role name"),
    ("tab", "role\tname"),
    ("newline", "role\nname"),
    ("control character", String.ofList ['r', 'o', 'l', 'e', Char.ofNat 0]),
    ("non-ASCII character", String.ofList ['r', 'o', 'l', 'e', Char.ofNat 233]),
    ("colon", "host:443"),
    ("slash", "storage/read"),
    ("question mark", "role?x=1"),
    ("ampersand", "role&x=1"),
    ("equals", "role=x"),
    ("percent", "role%20name"),
    ("at sign", "user@host"),
    ("plus", "role+name"),
    ("hash", "role#frag")
  ]
  for entry in invalidRoles do
    let (label, text) := entry
    let labelText := reprStr text
    let role? := Http.Telemetry.DestinationRole.of? text
    let validFlag := Http.Telemetry.DestinationRole.valid text
    ok := (← checkTrue s!"TS10/DR2: rejects {label} ({labelText})"
      (role?.isNone && !validFlag)) && ok
    ok := (← checkEq s!"TS10/DR2: valid agrees with of? for invalid {label}"
      validFlag role?.isSome) && ok
  pure ok

/-! ## TS11/DR3: additive defaulted fields and inert/session compatibility -/

def checkTS11AdditiveDefaults : IO Bool := do
  let mut ok := true
  let url ← fixtureUrl "/dr3"
  let status200 : Status := { code := 200 }
  let oldStart : Http.Telemetry.ClientStart :=
    { method := .get, url, protocol := (none : Option Http.Protocol.Selected) }
  let oldStartMinimal : Http.Telemetry.ClientStart := { method := .get, url }
  let explicitStart : Http.Telemetry.ClientStart :=
    { method := .get, url, protocol := none, requestId := 0,
      parent := none, destinationRole := none }
  ok := (← checkEq "TS11/DR3: old-shaped ClientStart defaults equal explicit defaults"
    explicitStart oldStart) && ok
  ok := (← checkEq "TS11/DR3: minimal old-shaped ClientStart defaults equal explicit defaults"
    explicitStart oldStartMinimal) && ok
  ok := (← checkEq "TS11/DR3: ClientStart default requestId" 0 oldStart.requestId) && ok
  ok := (← checkEq "TS11/DR3: ClientStart default parent"
    (none : Option Http.Telemetry.TraceContext) oldStart.parent) && ok
  ok := (← checkEq "TS11/DR3: ClientStart default destinationRole"
    (none : Option Http.Telemetry.DestinationRole) oldStart.destinationRole) && ok

  let oldHop : Http.Telemetry.HopContext := { hop := 2 }
  let explicitHop : Http.Telemetry.HopContext :=
    { hop := 2, requestId := 0, parent := none, destinationRole := none }
  ok := (← checkEq "TS11/DR3: old-shaped HopContext defaults equal explicit defaults"
    explicitHop oldHop) && ok
  ok := (← checkEq "TS11/DR3: HopContext default requestId" 0 oldHop.requestId) && ok
  ok := (← checkEq "TS11/DR3: HopContext default parent"
    (none : Option Http.Telemetry.TraceContext) oldHop.parent) && ok
  ok := (← checkEq "TS11/DR3: HopContext default destinationRole"
    (none : Option Http.Telemetry.DestinationRole) oldHop.destinationRole) && ok

  let oldAttemptContext : Http.Telemetry.AttemptContext := { hop := 1, attempt := 2 }
  let explicitAttemptContext : Http.Telemetry.AttemptContext :=
    { hop := 1, attempt := 2, requestId := 0, parent := none, destinationRole := none }
  ok := (← checkEq "TS11/DR3: old-shaped AttemptContext defaults equal explicit defaults"
    explicitAttemptContext oldAttemptContext) && ok
  ok := (← checkEq "TS11/DR3: AttemptContext default requestId"
    0 oldAttemptContext.requestId) && ok
  ok := (← checkEq "TS11/DR3: AttemptContext default parent"
    (none : Option Http.Telemetry.TraceContext) oldAttemptContext.parent) && ok
  ok := (← checkEq "TS11/DR3: AttemptContext default destinationRole"
    (none : Option Http.Telemetry.DestinationRole) oldAttemptContext.destinationRole) && ok

  let oldAttempt : Http.Telemetry.AttemptObservation :=
    { hop := 1, attempt := 2, outcome := .response status200,
      bytes := { requestBytes := 3, responseBytes := 4 } }
  let explicitAttempt : Http.Telemetry.AttemptObservation :=
    { hop := 1, attempt := 2, outcome := .response status200,
      bytes := { requestBytes := 3, responseBytes := 4 },
      requestId := 0, parent := none, destinationRole := none }
  ok := (← checkEq
    "TS11/DR3: old-shaped AttemptObservation defaults equal explicit defaults"
    explicitAttempt oldAttempt) && ok
  ok := (← checkEq "TS11/DR3: AttemptObservation default requestId"
    0 oldAttempt.requestId) && ok
  ok := (← checkEq "TS11/DR3: AttemptObservation default parent"
    (none : Option Http.Telemetry.TraceContext) oldAttempt.parent) && ok
  ok := (← checkEq "TS11/DR3: AttemptObservation default destinationRole"
    (none : Option Http.Telemetry.DestinationRole) oldAttempt.destinationRole) && ok

  let oldLifecycle : Http.Telemetry.ClientLifecycle :=
    { method := .get, url, outcome := .response status200, retries := 1, redirects := 1,
      bytes := { requestBytes := 3, responseBytes := 4 }, durationMs := none }
  let explicitLifecycle : Http.Telemetry.ClientLifecycle :=
    { method := .get, url, outcome := .response status200, retries := 1, redirects := 1,
      bytes := { requestBytes := 3, responseBytes := 4 }, durationMs := none,
      requestId := 0, parent := none, destinationRole := none }
  ok := (← checkEq
    "TS11/DR3: old-shaped ClientLifecycle defaults equal explicit defaults"
    explicitLifecycle oldLifecycle) && ok
  ok := (← checkEq "TS11/DR3: ClientLifecycle default requestId"
    0 oldLifecycle.requestId) && ok
  ok := (← checkEq "TS11/DR3: ClientLifecycle default parent"
    (none : Option Http.Telemetry.TraceContext) oldLifecycle.parent) && ok
  ok := (← checkEq "TS11/DR3: ClientLifecycle default destinationRole"
    (none : Option Http.Telemetry.DestinationRole) oldLifecycle.destinationRole) && ok

  let rendered : List String :=
    [reprStr oldStart, reprStr oldHop, reprStr oldAttemptContext, reprStr oldAttempt,
      reprStr oldLifecycle]
  ok := (← checkTrue "TS11/DR3: derived Repr renders all five old-shaped records"
    (rendered.all fun text => !text.isEmpty)) && ok
  let differingStart : Http.Telemetry.ClientStart := { method := .post, url }
  ok := (← checkTrue "TS11/DR3: ClientStart equality distinguishes existing fields"
    (oldStart != differingStart)) && ok
  ok := (← checkTrue "TS11/DR3: HopContext equality distinguishes existing fields"
    (oldHop != ({ hop := 3 } : Http.Telemetry.HopContext))) && ok

  -- Observer.inert retains defaults: no header injection even with populated contexts.
  match Http.Telemetry.TraceContext.parse? "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      Http.Telemetry.DestinationRole.of? "storage.read" with
  | some parent, some role => do
      let hopWithFields : Http.Telemetry.HopContext :=
        { hop := 1, requestId := 42, parent := some parent, destinationRole := some role }
      let attemptWithFields : Http.Telemetry.AttemptContext :=
        { hop := 1, attempt := 2, requestId := 42, parent := some parent,
          destinationRole := some role }
      let probeRequest : Request := { method := .get, url }
      let hopHeaders ← Http.Telemetry.Observer.inert.prepareHop hopWithFields probeRequest
      ok := (← checkEq
        "TS11/DR3: inert prepareHop injects no headers even with populated context"
        (#[] : Array Header) hopHeaders) && ok
      let attemptHeaders ←
        Http.Telemetry.Observer.inert.prepareAttempt attemptWithFields probeRequest
      ok := (← checkEq
        "TS11/DR3: inert prepareAttempt injects no headers even with populated context"
        (#[] : Array Header) attemptHeaders) && ok
  | _, _ => do
      reportFailure "TS11/DR3: inert observer probe fixtures parse"
        "the valid traceparent or destination role fixture was refused"
      ok := false
  let inertUrl ← fixtureUrl "/dr3-inert"
  let inertHeaders ← headerArray [("X-Caller", "keep")]
  let inertRequest : Request :=
    { method := .post, url := inertUrl, headers := inertHeaders, body := "body".toUTF8 }
  let inertResponse ← responseWith 200 "ok".toUTF8
  let inertRec ← Recorder.new
  let inertRequests ← IO.mkRef #[]
  let inertScript ← IO.mkRef [.ok inertResponse]
  let inertSession : Http.Session.Session TestError := {
    config := inertRec.config Http.Telemetry.Observer.inert
    transport := { send := scriptedSend inertRec inertRequests inertScript } }
  let inertOutcome ← Http.Session.Session.run inertSession inertRequest
  match inertOutcome with
  | .ok response =>
      ok := (← checkResponse "TS11/DR3: inert observer session returns the response"
        inertResponse response) && ok
  | .error failure => do
      reportFailure "TS11/DR3: inert observer session returns the response"
        (reprStr failure)
      ok := false
  let inertSent ← inertRequests.get
  match inertSent[0]? with
  | some sent =>
      ok := (← checkSameRequest
        "TS11/DR3: inert observer injects no headers into the sent request"
        inertRequest sent) && ok
  | none => do
      reportFailure "TS11/DR3: inert observer sends one request"
        "no request reached the transport"
      ok := false
  let inertCallbacksEmpty :=
    (← inertRec.starts.get).isEmpty && (← inertRec.hopContexts.get).isEmpty
      && (← inertRec.attemptContexts.get).isEmpty && (← inertRec.payloads.get).isEmpty
      && (← inertRec.attempts.get).isEmpty && (← inertRec.retries.get).isEmpty
      && (← inertRec.redirects.get).isEmpty && (← inertRec.lifecycles.get).isEmpty
      && (← inertRec.servers.get) == 0
  ok := (← checkTrue "TS11/DR3: inert observer emits no observation callbacks"
    inertCallbacksEmpty) && ok

  -- Session run delivers defaulted fields with existing fields and order intact.
  let sessionUrl ← parseUrl "http://127.0.0.1:8080/dr3?x=1"
  let sessionRequest : Request :=
    { method := .post, url := sessionUrl, body := "12345".toUTF8 }
  let sessionResponse ← responseWith 200 "abcd".toUTF8
  let recorder ← Recorder.new
  let requests ← IO.mkRef #[]
  let script ← IO.mkRef [.ok sessionResponse]
  let session : Http.Session.Session TestError := {
    config := recorder.config (recorder.observer)
    transport := { send := scriptedSend recorder requests script } }
  let outcome ← Http.Session.Session.run session sessionRequest
  match outcome with
  | .ok response =>
      ok := (← checkResponse "TS11/DR3: session run returns the response"
        sessionResponse response) && ok
  | .error failure => do
      reportFailure "TS11/DR3: session run returns the response" (reprStr failure)
      ok := false
  let (token, tokenOk) ← checkSessionRequestId "TS11/DR3 session" recorder
  ok := tokenOk && ok
  let starts ← recorder.starts.get
  ok := (← checkEq "TS11/DR3: session records one onClientStart" 1 starts.size) && ok
  match starts[0]? with
  | some start => do
      let expectedStart : Http.Telemetry.ClientStart :=
        { method := .post, url := sessionUrl, protocol := none,
          requestId := token, parent := none, destinationRole := none }
      ok := (← checkEq
        "TS11/DR3: onClientStart delivers the allocated requestId with existing method/url/protocol"
        expectedStart start) && ok
      ok := (← checkEq "TS11/DR3: onClientStart requestId is the allocated token"
        token start.requestId) && ok
      ok := (← checkEq "TS11/DR3: onClientStart parent default"
        (none : Option Http.Telemetry.TraceContext) start.parent) && ok
      ok := (← checkEq "TS11/DR3: onClientStart destinationRole default"
        (none : Option Http.Telemetry.DestinationRole) start.destinationRole) && ok
  | none => do
      reportFailure "TS11/DR3: session records onClientStart" "no start was recorded"
      ok := false
  let hopContexts ← recorder.hopContexts.get
  ok := (← checkEq "TS11/DR3: session records one prepareHop context"
    1 hopContexts.size) && ok
  match hopContexts[0]? with
  | some context => do
      let expectedHop : Http.Telemetry.HopContext :=
        { hop := 0, requestId := token, parent := none, destinationRole := none }
      ok := (← checkEq
        "TS11/DR3: prepareHop receives the allocated requestId and defaulted context fields"
        expectedHop context) && ok
      ok := (← checkEq "TS11/DR3: prepareHop requestId is the allocated token"
        token context.requestId) && ok
      ok := (← checkEq "TS11/DR3: prepareHop parent default"
        (none : Option Http.Telemetry.TraceContext) context.parent) && ok
      ok := (← checkEq "TS11/DR3: prepareHop destinationRole default"
        (none : Option Http.Telemetry.DestinationRole) context.destinationRole) && ok
  | none => do
      reportFailure "TS11/DR3: session records prepareHop" "no hop context was recorded"
      ok := false
  let attemptContexts ← recorder.attemptContexts.get
  ok := (← checkEq "TS11/DR3: session records one prepareAttempt context"
    1 attemptContexts.size) && ok
  match attemptContexts[0]? with
  | some context => do
      let expectedAttemptContext : Http.Telemetry.AttemptContext :=
        { hop := 0, attempt := 1, requestId := token, parent := none, destinationRole := none }
      ok := (← checkEq
        "TS11/DR3: prepareAttempt receives the allocated requestId and defaulted context fields"
        expectedAttemptContext context) && ok
      ok := (← checkEq "TS11/DR3: prepareAttempt requestId is the allocated token"
        token context.requestId) && ok
      ok := (← checkEq "TS11/DR3: prepareAttempt parent default"
        (none : Option Http.Telemetry.TraceContext) context.parent) && ok
      ok := (← checkEq "TS11/DR3: prepareAttempt destinationRole default"
        (none : Option Http.Telemetry.DestinationRole) context.destinationRole) && ok
  | none => do
      reportFailure "TS11/DR3: session records prepareAttempt"
        "no attempt context was recorded"
      ok := false
  let attempts ← recorder.attempts.get
  ok := (← checkEq "TS11/DR3: session records one onAttempt" 1 attempts.size) && ok
  match attempts[0]? with
  | some attempt => do
      let expectedAttempt : Http.Telemetry.AttemptObservation :=
        { hop := 0, attempt := 1, outcome := .response status200,
          bytes := { requestBytes := 5, responseBytes := 4 },
          requestId := token, parent := none, destinationRole := none }
      ok := (← checkEq
        "TS11/DR3: onAttempt delivers the allocated requestId with existing fields"
        expectedAttempt attempt) && ok
      ok := (← checkEq "TS11/DR3: onAttempt requestId is the allocated token"
        token attempt.requestId) && ok
      ok := (← checkEq "TS11/DR3: onAttempt parent default"
        (none : Option Http.Telemetry.TraceContext) attempt.parent) && ok
      ok := (← checkEq "TS11/DR3: onAttempt destinationRole default"
        (none : Option Http.Telemetry.DestinationRole) attempt.destinationRole) && ok
  | none => do
      reportFailure "TS11/DR3: session records onAttempt" "no attempt was recorded"
      ok := false
  let lifecycles ← recorder.lifecycles.get
  ok := (← checkEq "TS11/DR3: session records one onClientComplete"
    1 lifecycles.size) && ok
  match lifecycles[0]? with
  | some lifecycle => do
      let expectedLifecycle : Http.Telemetry.ClientLifecycle :=
        { method := .post, url := sessionUrl, outcome := .response status200,
          retries := 0, redirects := 0,
          bytes := { requestBytes := 5, responseBytes := 4 },
          durationMs := none, requestId := token, parent := none, destinationRole := none }
      ok := (← checkEq
        "TS11/DR3: onClientComplete delivers the allocated requestId with existing fields"
        expectedLifecycle lifecycle) && ok
      ok := (← checkEq "TS11/DR3: onClientComplete requestId is the allocated token"
        token lifecycle.requestId) && ok
      ok := (← checkEq "TS11/DR3: onClientComplete parent default"
        (none : Option Http.Telemetry.TraceContext) lifecycle.parent) && ok
      ok := (← checkEq "TS11/DR3: onClientComplete destinationRole default"
        (none : Option Http.Telemetry.DestinationRole) lifecycle.destinationRole) && ok
  | none => do
      reportFailure "TS11/DR3: session records onClientComplete"
        "no lifecycle was recorded"
      ok := false
  let order ← recorder.order.get
  ok := (← checkEq "TS11/DR3: preparation callback order is unchanged"
    (#["clientStart", "hop:0", "attemptPrep:0:1"] : Array String)
    (prepSequence order)) && ok
  ok := (← checkEq "TS11/DR3: attempt trace sequence is unchanged"
    (#["traceAttempt:POST:/dr3:1:ok:200"] : Array String)
    (traceSequence order)) && ok
  ok := (← checkBefore "TS11/DR3: onClientStart precedes prepareHop"
    (indexOfEvent "clientStart" order) (indexOfEvent "hop:0" order)) && ok
  ok := (← checkBefore "TS11/DR3: onAttempt precedes onClientComplete"
    (indexOfEvent "attempt:0:1" order) (indexOfEvent "clientComplete" order)) && ok
  ok := (← checkByteSums "TS11/DR3" recorder) && ok
  ok := (← recorder.invariants "TS11/DR3") && ok
  pure ok

/-! ## TS6: compiler-resolved import closure -/

private def httpModuleNames : IO (Array Lean.Name) := do
  let files ← System.FilePath.walkDir "Http"
  let names := files.filterMap fun file =>
    let path := file.toString
    if path.endsWith ".lean" then
      let stem := (path.dropEnd 5).toString
      some (String.intercalate "." (stem.splitOn "/")).toName
    else
      none
  if names.isEmpty then
    throw (IO.userError "no Lean modules were found under Http/")
  return names.push `Http

private def forbiddenModule (module : Lean.Name) : Bool :=
  let path := toString module
  path == "LeanIn" || path.startsWith "LeanIn."
    || path == "Std.Async" || path.startsWith "Std.Async."
    || path == "Otel" || path.startsWith "Otel."

unsafe def checkTS6ImportClosure : IO Bool := do
  Lean.initSearchPath (← Lean.findSysroot)
  let mut ok := true
  let modules ← httpModuleNames
  let hasTelemetryModule := modules.contains `Http.Telemetry
  if hasTelemetryModule then
    ok := (← checkTrue
      "TS6: module discovery includes Http.Telemetry under Http/" true) && ok
  else do
    reportFailure "TS6: module discovery includes Http.Telemetry under Http/"
      "Http.Telemetry was not discovered"
    ok := false
  let imports := modules.map fun module => ({ module := module } : Lean.Import)
  let env ← Lean.importModules imports {} (loadExts := false)
  let closure := env.header.moduleNames
  let required : Array Lean.Name :=
    #[`Http.Telemetry, `Http.Session, `Http.Value, `Http.Protocol]
  let missingRequired := required.filter fun module => !closure.contains module
  if missingRequired.isEmpty then
    ok := (← checkTrue
      "TS6: compiler-resolved closure contains Http.Telemetry, Http.Session, Http.Value and Http.Protocol"
      true) && ok
  else do
    reportFailure
      "TS6: compiler-resolved closure contains Http.Telemetry, Http.Session, Http.Value and Http.Protocol"
      s!"missing {String.intercalate ", " (missingRequired.toList.map toString)}"
    ok := false
  let missingDiscovered := modules.filter fun module => !closure.contains module
  if missingDiscovered.isEmpty then
    ok := (← checkTrue
      s!"TS6: compiler resolved all {modules.size} discovered Http modules" true) && ok
  else do
    reportFailure "TS6: compiler resolved every discovered Http module"
      s!"{missingDiscovered.size} missing, first {missingDiscovered[0]!}"
    ok := false
  let positives : Array Lean.Name := #[`LeanIn.Net.Tcp, `Std.Async, `Otel.Observer]
  let negativeControls : Array Lean.Name := #[`Http.Value, `Http.Protocol]
  let positivesFire := positives.all forbiddenModule
  let negativesFire := negativeControls.filter forbiddenModule
  if positivesFire && negativesFire.isEmpty then
    ok := (← checkTrue
      "TS6: forbidden-module detector fires on LeanIn, Std.Async and Otel and not on Http.Value or Http.Protocol"
      true) && ok
  else do
    reportFailure
      "TS6: forbidden-module detector fires on LeanIn, Std.Async and Otel and not on Http.Value or Http.Protocol"
      s!"positivesFire={positivesFire}, negativeHits={negativesFire.toList.map toString}"
    ok := false
  let offending := closure.filter forbiddenModule
  if offending.isEmpty then
    ok := (← checkTrue
      s!"TS6: the {closure.size}-module Http closure contains no LeanIn, Std.Async or Otel module"
      true) && ok
  else do
    reportFailure "TS6: the Http closure contains no LeanIn, Std.Async or Otel module"
      s!"found {String.intercalate ", " (offending.toList.map toString)}"
    ok := false
  pure ok

end TelemetryCheck

unsafe def main : IO Unit := do
  let ts1 ← TelemetryCheck.checkTS1Inert
  let ts2 ← TelemetryCheck.checkTS2PreparationOrder
  let ts3 ← TelemetryCheck.checkTS3RetryRedirectObservations
  let ts4 ← TelemetryCheck.checkTS4RedirectObservations
  let ts5 ← TelemetryCheck.checkTS5ByteAccounting
  let ts7 ← TelemetryCheck.checkTS7ClientStartAndPayloads
  let ts8 ← TelemetryCheck.checkTS8TerminalOutcomesAndInvariants
  let ts9 ← TelemetryCheck.checkTS9TraceContext
  let ts10 ← TelemetryCheck.checkTS10DestinationRole
  let ts11 ← TelemetryCheck.checkTS11AdditiveDefaults
  let ts6 ← TelemetryCheck.checkTS6ImportClosure
  let all := ts1 && ts2 && ts3 && ts4 && ts5 && ts6 && ts7 && ts8 && ts9 && ts10 && ts11
  if all then
    IO.println "http/telemetry check: all assertions passed"
  else
    throw (IO.userError "http/telemetry check: at least one assertion failed")

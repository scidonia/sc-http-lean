/-
  Focused contract for the `http-otel` package's pure public surface.

  Actor: an application caller using the public `HttpOtel` module values
  (`parseRouteTemplate?`, `validateRoute?`, `lookupHeader?`, `extractSpanContext`,
  `extractFromRequest`, `injectHeaders`, `compose`) over in-memory HTTP values.
  Boundary: the public `HttpOtel` module surface; no private state, socket, external service,
  real clock or LLM is reached. Expectations for W3C propagation are built with the pinned
  v0.4.0 `Otel.SpanContext`/`Otel.Observer` helpers rather than retyped trace bytes.

  Rows:
    F1  W3C propagation extraction, injection and refusal.
    F2  Route-template validation and refusal.
    F7  Observer composition order, header concatenation, exception propagation and
        disabled-adapter forwarding.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build http-otel-focused-contract && lake exe http-otel-focused-contract'
-/
import HttpOtel
import Http.Telemetry
import Http.Value
import Http.Protocol
import Otel.Observer

open Http
open HttpOtel

namespace FocusedContract

/-! ## Reporting -/

private def report (label : String) (ok : Bool) (detail : String := "") : IO Bool := do
  if ok then do
    IO.println s!"PASS {label}"
    pure true
  else do
    if detail.isEmpty then
      IO.println s!"FAIL {label}"
    else
      IO.println s!"FAIL {label}: {detail}"
    pure false

private def headerPairs (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name, header.value)

private def lookupExact (pairs : Array (String × String)) (name : String) : Option String :=
  pairs.findSome? fun (headerName, value) =>
    if headerName == name then some value else none

private def mkHeaders (pairs : List (String × String)) : IO (Array Header) := do
  let mut headers := #[]
  for (name, value) in pairs do
    match Header.of? name value with
    | .ok header => headers := headers.push header
    | .error error =>
      throw (IO.userError s!"invalid fixture header {name}: {reprStr error}")
  pure headers

private def fixtureRequest (path : String) (headers : Array Header := #[]) : Request :=
  { method := .get
    url := { scheme := "http", host := "example.invalid", port := some 80, path := path }
    headers := headers }

private def requestEqual (left right : Request) : Bool :=
  left.method == right.method && left.url == right.url &&
    left.headers == right.headers && left.body == right.body &&
    left.bodySource.isNone && right.bodySource.isNone

/-! ## F1: W3C propagation -/

private def checkF1 : IO Bool := do
  let mut ok := true
  let traceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let otherTraceparent := "00-11111111111111111111111111111111-2222222222222222-01"
  let tracestate := "rojo=00f067aa0ba902b7"
  let expected? := Otel.SpanContext.parse? traceparent tracestate
  match expected? with
  | none =>
    ok := (← report "F1.0-control-expected-parse" false
      "the pinned v0.4.0 parse? refused the valid control traceparent/tracestate") && ok
  | some expected =>
    ok := (← report "F1.0-control-expected-parse"
      (expected.traceState == tracestate)) && ok

    let canonicalPairs : Array (String × String) :=
      #[("traceparent", traceparent), ("tracestate", tracestate)]
    let lowercaseExpected? := Otel.Observer.extractSpanContext (lookupExact canonicalPairs)

    -- 1. Mixed-case header names with a non-trace header between them.
    let mixedPairs : Array (String × String) := #[
      ("X-NonTrace", "value"),
      ("TraceParent", traceparent),
      ("X-Between", "other"),
      ("TRACESTATE", tracestate)]
    let mixedExtracted? := HttpOtel.extractSpanContext mixedPairs
    ok := (← report "F1.1-extract-mixed-case" (mixedExtracted? == some expected)
      s!"expected {reprStr (some expected)}, got {reprStr mixedExtracted?}") && ok
    ok := (← report "F1.1-extract-lowercase-control"
      (lowercaseExpected? == some expected)
      s!"expected {reprStr (some expected)}, got {reprStr lowercaseExpected?}") && ok

    -- 2. Case-insensitive lookup returns the header values.
    ok := (← report "F1.2-lookup-header-case-insensitive"
      (HttpOtel.lookupHeader? mixedPairs "traceparent" == some traceparent &&
       HttpOtel.lookupHeader? mixedPairs "TRACESTATE" == some tracestate &&
       HttpOtel.lookupHeader? mixedPairs "absent" == none)) && ok

    -- 3. extractFromRequest agrees with extraction from the same header pairs.
    let requestHeaders ← mkHeaders mixedPairs.toList
    let request := fixtureRequest "/users/1" requestHeaders
    let fromRequest? := HttpOtel.extractFromRequest request
    ok := (← report "F1.3-extract-from-request" (fromRequest? == some expected)
      s!"expected {reprStr (some expected)}, got {reprStr fromRequest?}") && ok

    -- 4. Injection emits the expected W3C headers and round-trips to the same typed context.
    let injected := HttpOtel.injectHeaders expected
    let injectedNames := injected.map (fun header => header.name)
    let injectedValues := injected.map (fun header => header.value)
    match Otel.SpanContext.formatTraceparent? expected with
    | none =>
      ok := (← report "F1.4-inject-headers" false
        "the pinned formatter refused the valid expected context") && ok
    | some expectedTraceparent =>
      ok := (← report "F1.4-inject-headers"
        (injectedNames == #["traceparent", "tracestate"] &&
         injectedValues == #[expectedTraceparent, expected.traceState])
        s!"got names {reprStr injectedNames}, values {reprStr injectedValues}") && ok
      let roundTrip? := HttpOtel.extractSpanContext (headerPairs injected)
      ok := (← report "F1.4-inject-round-trip" (roundTrip? == some expected)
        s!"expected {reprStr (some expected)}, got {reprStr roundTrip?}") && ok

    -- 5. A valid context with empty tracestate injects only traceparent.
    match Otel.SpanContext.parse? traceparent "" with
    | none =>
      ok := (← report "F1.5-inject-empty-tracestate" false
        "the pinned parser refused a valid empty-tracestate context") && ok
    | some emptyStateCtx =>
      let emptyInjected := HttpOtel.injectHeaders emptyStateCtx
      let emptyNames := emptyInjected.map (fun header => header.name)
      match Otel.SpanContext.formatTraceparent? emptyStateCtx with
      | none =>
        ok := (← report "F1.5-inject-empty-tracestate" false
          "the pinned formatter refused the valid empty-tracestate context") && ok
      | some expectedTraceparent =>
        let emptyValues := emptyInjected.map (fun header => header.value)
        ok := (← report "F1.5-inject-empty-tracestate"
          (emptyNames == #["traceparent"] && emptyValues == #[expectedTraceparent])
          s!"got names {reprStr emptyNames}, values {reprStr emptyValues}") && ok
        let emptyRoundTrip? := HttpOtel.extractSpanContext (headerPairs emptyInjected)
        ok := (← report "F1.5-empty-tracestate-round-trip"
          (emptyRoundTrip? == some emptyStateCtx)
          s!"expected {reprStr (some emptyStateCtx)}, got {reprStr emptyRoundTrip?}") && ok

    -- 6. Duplicate header names: the first occurrence wins.
    let duplicatePairs : Array (String × String) := #[
      ("TraceParent", traceparent),
      ("TRACEPARENT", otherTraceparent),
      ("tracestate", tracestate)]
    let duplicateExtracted? := HttpOtel.extractSpanContext duplicatePairs
    ok := (← report "F1.6-duplicate-first-wins"
      (duplicateExtracted? == some expected)
      s!"expected first {reprStr (some expected)}, got {reprStr duplicateExtracted?}") && ok
    let firstInvalidPairs : Array (String × String) := #[
      ("TraceParent", "not-a-traceparent"),
      ("trAcEpArEnT", otherTraceparent)]
    let firstInvalidExtracted? := HttpOtel.extractSpanContext firstInvalidPairs
    ok := (← report "F1.6-duplicate-first-invalid-wins"
      (firstInvalidExtracted? == none)
      s!"expected none, got {reprStr firstInvalidExtracted?}") && ok

    -- 7. Refusals: malformed, non-00 version, zero ids, wrong length, invalid tracestate.
    let uppercaseTraceparent :=
      "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"
    let invalidCases : List (String × Array (String × String)) := [
      ("F1.7.1-missing-traceparent", #[("tracestate", tracestate)]),
      ("F1.7.2-uppercase-traceparent", #[("traceparent", uppercaseTraceparent)]),
      ("F1.7.3-malformed-hex",
        #[("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e473z-00f067aa0ba902b7-01")]),
      ("F1.7.4-nonzero-version",
        #[("traceparent", "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")]),
      ("F1.7.5-zero-traceid",
        #[("traceparent", "00-00000000000000000000000000000000-00f067aa0ba902b7-01")]),
      ("F1.7.6-zero-spanid",
        #[("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01")]),
      ("F1.7.7-malformed-length",
        #[("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1")]),
      ("F1.7.8-invalid-tracestate",
        #[("traceparent", traceparent), ("tracestate", "rojo")])]
    for (label, pairs) in invalidCases do
      let extracted? := HttpOtel.extractSpanContext pairs
      ok := (← report label (extracted? == none)
        s!"expected none, got {reprStr extracted?}") && ok

    -- 8. Injecting an invalid or zero-id context yields no headers.
    let invalidInjected := HttpOtel.injectHeaders Otel.SpanContext.invalid
    ok := (← report "F1.8-inject-invalid-context" (invalidInjected.isEmpty)
      s!"expected no headers, got {reprStr (headerPairs invalidInjected)}") && ok
    let zeroSpanCtx := { expected with spanId := Otel.SpanId.zero }
    let zeroSpanInjected := HttpOtel.injectHeaders zeroSpanCtx
    ok := (← report "F1.8-inject-zero-span-context" (zeroSpanInjected.isEmpty)
      s!"expected no headers, got {reprStr (headerPairs zeroSpanInjected)}") && ok
  pure ok

/-! ## F2: route-template validation -/

private def checkF2 : IO Bool := do
  let mut ok := true
  let validTemplates : List String :=
    ["/users/{id}", "/items/{item_id}", "/files/*", "/v1/orders"]
  let validControls := validTemplates.map fun template =>
    match HttpOtel.parseRouteTemplate? template with
    | some parsed =>
      parsed.value == template &&
        (match HttpOtel.validateRoute? (some { text := template }) with
         | some validated => validated.value == template
         | none => false)
    | none => false
  ok := (← report "F2.1-valid-templates-control" (validControls.all id)
    s!"templates {reprStr validTemplates}, checks {reprStr validControls}") && ok
  ok := (← report "F2.2-validate-none-is-none"
    (match HttpOtel.validateRoute? none with
     | none => true
     | some _ => false)) && ok
  let overlong := "/" ++ String.ofList (List.replicate 256 'a')
  let invalidTemplates : List (String × String) := [
    ("F2.3.1-identifier-segment", "/users/123"),
    ("F2.3.2-uuid-segment", "/users/550e8400-e29b-41d4-a716-446655440000"),
    ("F2.3.3-query", "/users/{id}?x=1"),
    ("F2.3.4-fragment", "/users/{id}#top"),
    ("F2.3.5-percent", "/users/%7Bid%7D"),
    ("F2.3.6-at-sign", "/users/alice@example.com"),
    ("F2.3.7-colon", "/users/alice:read"),
    ("F2.3.8-equals", "/users/id=123"),
    ("F2.3.9-double-slash", "/users//{id}"),
    ("F2.3.10-missing-leading-slash", "users/{id}"),
    ("F2.3.11-empty", ""),
    ("F2.3.12-overlong", overlong)]
  for (label, template) in invalidTemplates do
    let parsed? := HttpOtel.parseRouteTemplate? template
    let validated? := HttpOtel.validateRoute? (some { text := template })
    let refused :=
      (match parsed? with | none => true | some _ => false) &&
      (match validated? with | some _ => false | none => true)
    ok := (← report label refused
      s!"expected refusal, parse={reprStr (parsed?.map (fun r => r.value))}, validate={reprStr (validated?.map (fun r => r.value))}") && ok
  pure ok

/-! ## F7: observer composition -/

private structure Recorder where
  tag : String
  order : IO.Ref (Array String)
  hopHeaders : Array Header
  attemptHeaders : Array Header
  throwOn? : Option (String × String)
  hopArgs : IO.Ref (Array (Http.Telemetry.HopContext × Request))
  attemptArgs : IO.Ref (Array (Http.Telemetry.AttemptContext × Request))
  clientStarts : IO.Ref (Array Http.Telemetry.ClientStart)
  attempts : IO.Ref (Array Http.Telemetry.AttemptObservation)
  payloads : IO.Ref (Array Http.Telemetry.PayloadObservation)
  retries : IO.Ref (Array Http.Telemetry.RetryObservation)
  redirects : IO.Ref (Array Http.Telemetry.RedirectObservation)
  clientCompletes : IO.Ref (Array Http.Telemetry.ClientLifecycle)
  serverCompletes : IO.Ref (Array Http.Telemetry.ServerLifecycle)

private def Recorder.new (tag : String) (order : IO.Ref (Array String))
    (hopHeaders attemptHeaders : Array Header := #[])
    (throwOn? : Option (String × String) := none) : IO Recorder := do
  pure {
    tag := tag
    order := order
    hopHeaders := hopHeaders
    attemptHeaders := attemptHeaders
    throwOn? := throwOn?
    hopArgs := ← IO.mkRef #[]
    attemptArgs := ← IO.mkRef #[]
    clientStarts := ← IO.mkRef #[]
    attempts := ← IO.mkRef #[]
    payloads := ← IO.mkRef #[]
    retries := ← IO.mkRef #[]
    redirects := ← IO.mkRef #[]
    clientCompletes := ← IO.mkRef #[]
    serverCompletes := ← IO.mkRef #[] }

private def Recorder.throwsOn (recorder : Recorder) (callback : String) : Option String :=
  match recorder.throwOn? with
  | some (name, message) => if name == callback then some message else none
  | none => none

private def Recorder.observer (recorder : Recorder) : Http.Telemetry.Observer where
  prepareHop := fun hop request => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:prepareHop"
    recorder.hopArgs.modify fun prior => prior.push (hop, request)
    match recorder.throwsOn "prepareHop" with
    | some message => throw (IO.userError message)
    | none => pure recorder.hopHeaders
  prepareAttempt := fun attempt request => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:prepareAttempt"
    recorder.attemptArgs.modify fun prior => prior.push (attempt, request)
    match recorder.throwsOn "prepareAttempt" with
    | some message => throw (IO.userError message)
    | none => pure recorder.attemptHeaders
  onClientStart := fun start => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onClientStart"
    recorder.clientStarts.modify fun prior => prior.push start
    match recorder.throwsOn "onClientStart" with
    | some message => throw (IO.userError message)
    | none => pure ()
  onAttempt := fun observation => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onAttempt"
    recorder.attempts.modify fun prior => prior.push observation
    match recorder.throwsOn "onAttempt" with
    | some message => throw (IO.userError message)
    | none => pure ()
  onPayload := fun observation => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onPayload"
    recorder.payloads.modify fun prior => prior.push observation
    match recorder.throwsOn "onPayload" with
    | some message => throw (IO.userError message)
    | none => pure ()
  onRetry := fun observation => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onRetry"
    recorder.retries.modify fun prior => prior.push observation
    match recorder.throwsOn "onRetry" with
    | some message => throw (IO.userError message)
    | none => pure ()
  onRedirect := fun observation => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onRedirect"
    recorder.redirects.modify fun prior => prior.push observation
    match recorder.throwsOn "onRedirect" with
    | some message => throw (IO.userError message)
    | none => pure ()
  onClientComplete := fun lifecycle => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onClientComplete"
    recorder.clientCompletes.modify fun prior => prior.push lifecycle
    match recorder.throwsOn "onClientComplete" with
    | some message => throw (IO.userError message)
    | none => pure ()
  onServerComplete := fun lifecycle => do
    recorder.order.modify fun prior => prior.push s!"{recorder.tag}:onServerComplete"
    recorder.serverCompletes.modify fun prior => prior.push lifecycle
    match recorder.throwsOn "onServerComplete" with
    | some message => throw (IO.userError message)
    | none => pure ()

private def hopArgsEqual (actual : Array (Http.Telemetry.HopContext × Request))
    (expected : Http.Telemetry.HopContext × Request) : Bool :=
  actual.size == 1 &&
    match actual[0]? with
    | some (hop, request) => hop == expected.1 && requestEqual request expected.2
    | none => false

private def attemptArgsEqual (actual : Array (Http.Telemetry.AttemptContext × Request))
    (expected : Http.Telemetry.AttemptContext × Request) : Bool :=
  actual.size == 1 &&
    match actual[0]? with
    | some (attempt, request) => attempt == expected.1 && requestEqual request expected.2
    | none => false

private def checkF7 : IO Bool := do
  let mut ok := true
  let url : Url := { scheme := "http", host := "example.invalid", port := some 80, path := "/x" }
  let request := fixtureRequest "/users/1"
  let hop : Http.Telemetry.HopContext := { hop := 1 }
  let attempt : Http.Telemetry.AttemptContext := { hop := 0, attempt := 1 }
  let clientStart : Http.Telemetry.ClientStart :=
    { method := .post, url := url, protocol := some .http1 }
  let attemptObservation : Http.Telemetry.AttemptObservation :=
    { hop := 0, attempt := 1, outcome := .response { code := 200 },
      bytes := { requestBytes := 3, responseBytes := 5 } }
  let responseStatus : Http.Telemetry.Outcome := .response { code := 200 }
  let responseBytes : Http.Telemetry.PayloadBytes := { requestBytes := 3, responseBytes := 5 }
  let payloadObservation : Http.Telemetry.PayloadObservation :=
    { hop := 0, attempt := 1, direction := .request, bytes := 7 }
  let retryObservation : Http.Telemetry.RetryObservation :=
    { hop := 0, attempt := 1, delayMs := 10, outcome := .failure .timeout }
  let redirectObservation : Http.Telemetry.RedirectObservation :=
    { hop := 0, status := { code := 302 }, kind := .followed }
  let clientLifecycle : Http.Telemetry.ClientLifecycle :=
    { method := .post, url := url, outcome := responseStatus, retries := 1, redirects := 0,
      bytes := responseBytes, durationMs := some 12 }
  let serverLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .post, routeTemplate := some { text := "/users/{id}" },
      outcome := responseStatus, bytes := responseBytes, durationMs := some 5 }

  let firstHopHeaders ← mkHeaders [("X-Dup", "first-dup"), ("X-First", "1")]
  let secondHopHeaders ← mkHeaders
    [("X-Dup", "second-dup"), ("X-Order", "a"), ("X-First", "2")]
  let firstAttemptHeaders ← mkHeaders [("Authorization", "first-token")]
  let secondAttemptHeaders ← mkHeaders
    [("Authorization", "second-token"), ("X-Attempt", "2")]

  -- 1-9. Every callback records first then second and forwards its arguments unchanged.
  let order ← IO.mkRef (#[] : Array String)
  let first ← Recorder.new "first" order firstHopHeaders firstAttemptHeaders
  let second ← Recorder.new "second" order secondHopHeaders secondAttemptHeaders
  let composed := HttpOtel.compose first.observer second.observer

  let _ ← composed.prepareHop hop request
  ok := (← report "F7.1-prepareHop-order-and-args"
    ((← order.get) == #["first:prepareHop", "second:prepareHop"] &&
     hopArgsEqual (← first.hopArgs.get) (hop, request) &&
     hopArgsEqual (← second.hopArgs.get) (hop, request))) && ok

  let _ ← composed.prepareAttempt attempt request
  ok := (← report "F7.2-prepareAttempt-order-and-args"
    ((← order.get) ==
       #["first:prepareHop", "second:prepareHop",
         "first:prepareAttempt", "second:prepareAttempt"] &&
     attemptArgsEqual (← first.attemptArgs.get) (attempt, request) &&
     attemptArgsEqual (← second.attemptArgs.get) (attempt, request))) && ok

  composed.onClientStart clientStart
  ok := (← report "F7.3-onClientStart-order-and-args"
    ((← order.get).take 6 ==
       #["first:prepareHop", "second:prepareHop",
         "first:prepareAttempt", "second:prepareAttempt",
         "first:onClientStart", "second:onClientStart"] &&
     (← first.clientStarts.get) == #[clientStart] &&
     (← second.clientStarts.get) == #[clientStart])) && ok

  composed.onAttempt attemptObservation
  composed.onPayload payloadObservation
  composed.onRetry retryObservation
  composed.onRedirect redirectObservation
  composed.onClientComplete clientLifecycle
  composed.onServerComplete serverLifecycle
  ok := (← report "F7.4-all-callbacks-order-and-args"
    ((← order.get) ==
       #["first:prepareHop", "second:prepareHop",
         "first:prepareAttempt", "second:prepareAttempt",
         "first:onClientStart", "second:onClientStart",
         "first:onAttempt", "second:onAttempt",
         "first:onPayload", "second:onPayload",
         "first:onRetry", "second:onRetry",
         "first:onRedirect", "second:onRedirect",
         "first:onClientComplete", "second:onClientComplete",
         "first:onServerComplete", "second:onServerComplete"] &&
     (← first.attempts.get) == #[attemptObservation] &&
     (← second.attempts.get) == #[attemptObservation] &&
     (← first.payloads.get) == #[payloadObservation] &&
     (← second.payloads.get) == #[payloadObservation] &&
     (← first.retries.get) == #[retryObservation] &&
     (← second.retries.get) == #[retryObservation] &&
     (← first.redirects.get) == #[redirectObservation] &&
     (← second.redirects.get) == #[redirectObservation] &&
     (← first.clientCompletes.get) == #[clientLifecycle] &&
     (← second.clientCompletes.get) == #[clientLifecycle] &&
     (← first.serverCompletes.get) == #[serverLifecycle] &&
     (← second.serverCompletes.get) == #[serverLifecycle])) && ok

  -- 10-11. Header arrays concatenate first then second, preserving order and duplicates.
  ok := (← report "F7.5-prepareHop-header-concatenation"
    ((← composed.prepareHop hop request) == firstHopHeaders ++ secondHopHeaders)) && ok
  ok := (← report "F7.6-prepareAttempt-header-concatenation"
    ((← composed.prepareAttempt attempt request) ==
       firstAttemptHeaders ++ secondAttemptHeaders)) && ok

  -- 12-14. Empty arrays in either or both positions.
  let orderEmpty ← IO.mkRef (#[] : Array String)
  let firstEmptyHop ← Recorder.new "first" orderEmpty #[] firstAttemptHeaders
  let secondEmptyHop ← Recorder.new "second" orderEmpty secondHopHeaders #[]
  let emptyHopComposed := HttpOtel.compose firstEmptyHop.observer secondEmptyHop.observer
  ok := (← report "F7.7-first-empty-header-array"
    ((← emptyHopComposed.prepareHop hop request) == secondHopHeaders)) && ok
  ok := (← report "F7.8-second-empty-header-array"
    ((← emptyHopComposed.prepareAttempt attempt request) == firstAttemptHeaders)) && ok
  let orderBothEmpty ← IO.mkRef (#[] : Array String)
  let firstBothEmpty ← Recorder.new "first" orderBothEmpty #[] #[]
  let secondBothEmpty ← Recorder.new "second" orderBothEmpty #[] #[]
  let bothEmptyComposed := HttpOtel.compose firstBothEmpty.observer secondBothEmpty.observer
  ok := (← report "F7.9-both-empty-header-arrays"
    ((← bothEmptyComposed.prepareHop hop request).isEmpty &&
     (← bothEmptyComposed.prepareAttempt attempt request).isEmpty)) && ok

  -- 15. An exception from first in prepareHop propagates unchanged and skips second.
  let orderThrowHop ← IO.mkRef (#[] : Array String)
  let throwHopMessage := "first prepareHop boom"
  let firstThrowHop ← Recorder.new "first" orderThrowHop firstHopHeaders firstAttemptHeaders
    (some ("prepareHop", throwHopMessage))
  let secondThrowHop ← Recorder.new "second" orderThrowHop secondHopHeaders secondAttemptHeaders
  let throwHopComposed := HttpOtel.compose firstThrowHop.observer secondThrowHop.observer
  let mut hopMessage : Option String := none
  let mut hopOtherError := false
  try
    let _ ← throwHopComposed.prepareHop hop request
  catch error =>
    match error with
    | .userError message => hopMessage := some message
    | _ => hopOtherError := true
  ok := (← report "F7.10-prepareHop-exception-propagates"
    (hopMessage == some throwHopMessage && !hopOtherError &&
     (← orderThrowHop.get) == #["first:prepareHop"] &&
     (← secondThrowHop.hopArgs.get).isEmpty)) && ok

  -- 16. An exception from first in a second callback propagates unchanged and skips second.
  let orderThrowServer ← IO.mkRef (#[] : Array String)
  let throwServerMessage := "first onServerComplete boom"
  let firstThrowServer ← Recorder.new "first" orderThrowServer #[] #[]
    (some ("onServerComplete", throwServerMessage))
  let secondThrowServer ← Recorder.new "second" orderThrowServer #[] #[]
  let throwServerComposed := HttpOtel.compose firstThrowServer.observer secondThrowServer.observer
  let mut serverMessage : Option String := none
  let mut serverOtherError := false
  try
    throwServerComposed.onServerComplete serverLifecycle
  catch error =>
    match error with
    | .userError message => serverMessage := some message
    | _ => serverOtherError := true
  ok := (← report "F7.11-onServerComplete-exception-propagates"
    (serverMessage == some throwServerMessage && !serverOtherError &&
     (← orderThrowServer.get) == #["first:onServerComplete"] &&
     (← secondThrowServer.serverCompletes.get).isEmpty)) && ok

  -- 17. Succeeding control: without an exception, second runs after first.
  let orderControl ← IO.mkRef (#[] : Array String)
  let firstControl ← Recorder.new "first" orderControl firstHopHeaders firstAttemptHeaders
  let secondControl ← Recorder.new "second" orderControl secondHopHeaders secondAttemptHeaders
  let controlComposed := HttpOtel.compose firstControl.observer secondControl.observer
  let controlHeaders ← controlComposed.prepareHop hop request
  controlComposed.onServerComplete serverLifecycle
  ok := (← report "F7.12-succeeding-control-second-runs"
    (controlHeaders == firstHopHeaders ++ secondHopHeaders &&
     (← orderControl.get) ==
       #["first:prepareHop", "second:prepareHop",
         "first:onServerComplete", "second:onServerComplete"] &&
     (← secondControl.hopArgs.get).size == 1 &&
     (← secondControl.serverCompletes.get) == #[serverLifecycle])) && ok

  -- 18-19. Disabled/inert first observer does not suppress the application observer.
  let orderDisabled ← IO.mkRef (#[] : Array String)
  let secondDisabled ← Recorder.new "second" orderDisabled
    secondHopHeaders secondAttemptHeaders
  let disabledComposed := HttpOtel.compose Http.Telemetry.Observer.inert secondDisabled.observer
  let disabledHopHeaders ← disabledComposed.prepareHop hop request
  let disabledAttemptHeaders ← disabledComposed.prepareAttempt attempt request
  ok := (← report "F7.13-disabled-adapter-header-forwarding"
    (disabledHopHeaders == secondHopHeaders &&
     disabledAttemptHeaders == secondAttemptHeaders)) && ok
  disabledComposed.onClientStart clientStart
  disabledComposed.onAttempt attemptObservation
  disabledComposed.onPayload payloadObservation
  disabledComposed.onRetry retryObservation
  disabledComposed.onRedirect redirectObservation
  disabledComposed.onClientComplete clientLifecycle
  disabledComposed.onServerComplete serverLifecycle
  ok := (← report "F7.14-disabled-adapter-callback-forwarding"
    ((← orderDisabled.get) ==
       #["second:prepareHop", "second:prepareAttempt",
         "second:onClientStart",
         "second:onAttempt", "second:onPayload", "second:onRetry", "second:onRedirect",
         "second:onClientComplete", "second:onServerComplete"] &&
     hopArgsEqual (← secondDisabled.hopArgs.get) (hop, request) &&
     attemptArgsEqual (← secondDisabled.attemptArgs.get) (attempt, request) &&
     (← secondDisabled.clientStarts.get) == #[clientStart] &&
     (← secondDisabled.attempts.get) == #[attemptObservation] &&
     (← secondDisabled.payloads.get) == #[payloadObservation] &&
     (← secondDisabled.retries.get) == #[retryObservation] &&
     (← secondDisabled.redirects.get) == #[redirectObservation] &&
     (← secondDisabled.clientCompletes.get) == #[clientLifecycle] &&
     (← secondDisabled.serverCompletes.get) == #[serverLifecycle])) && ok

  pure ok

end FocusedContract

unsafe def main : IO Unit := do
  let f1 ← FocusedContract.checkF1
  let f2 ← FocusedContract.checkF2
  let f7 ← FocusedContract.checkF7
  if f1 && f2 && f7 then
    IO.println "http-otel focused contract: all assertions passed"
  else
    throw (IO.userError "http-otel focused contract: at least one assertion failed")

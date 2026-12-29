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
    F3  Typed v0.4.0 observer mapping through recording `Otel.Telemetry`/`withTelemetry`.
    F5  Client adapter over public `Http.Session` in-memory transport and direct callbacks,
        including the S2 Session seam rows (`CP-S2-session-token-existing-entry` and
        `CP-S2-session-calloptions`).
    F6  H1 generic server adapter and H2 completion adapter.
    F7  Observer composition order, header concatenation, exception propagation,
        disabled-adapter forwarding and full recording-handle composition.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build http-otel-focused-contract && lake exe http-otel-focused-contract'
-/
import HttpOtel
import Http.Telemetry
import Http.Session
import Http.Value
import Http.Protocol
import Otel.Observer

set_option maxRecDepth 10000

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

/-! ## Recording telemetry helpers -/

private structure InstrumentCall where
  kind : String
  name : String
  description : String
  unit : String

private inductive RecordedMetricValue where
  | number (value : Otel.MetricNumber)
  | float (value : Float)
deriving Repr

private structure MetricRecord where
  kind : String
  name : String
  value : RecordedMetricValue
  attributes : Otel.Attributes

private instance : Inhabited MetricRecord :=
  ⟨{ kind := "", name := "", value := .float 0.0, attributes := [] }⟩

private structure SpanStartRecord where
  index : Nat
  name : String
  parent? : Option Otel.SpanContext
  kind : Otel.SpanKind
  attributes : Otel.Attributes
  links : List Otel.Link
  context : Otel.SpanContext

private structure TelemetryProbe where
  telemetry : Otel.Telemetry
  meterCalls : IO.Ref (Array InstrumentCall)
  metricRecords : IO.Ref (Array MetricRecord)
  spanStarts : IO.Ref (Array SpanStartRecord)
  spanAttributes : IO.Ref (Array (Nat × Otel.Attributes))
  spanStatuses : IO.Ref (Array (Nat × Otel.Status))
  spanEnds : IO.Ref (Array Nat)
  logRecords : IO.Ref (Array Otel.LogRecord)
  monoReads : IO.Ref Nat
  monoStep : Nat
  nonRecording : IO.Ref Bool
  traceState : String
  clock : Otel.Clock

private def mkTelemetryProbe (monoStep : Nat := 500_000_000)
    (traceState : String := "vendor=state") : IO TelemetryProbe := do
  let baseTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let baseCtx := (Otel.SpanContext.parse? baseTraceparent traceState).getD
    { traceId := { hi := 1, lo := 2 }
      spanId := { value := 3 }
      flags := 1
      traceState := traceState }
  let meterCalls ← IO.mkRef (#[] : Array InstrumentCall)
  let metricRecords ← IO.mkRef (#[] : Array MetricRecord)
  let noteFactory (kind name description unit : String) : IO Unit := do
    meterCalls.modify fun xs =>
      xs.push { kind := kind, name := name, description := description, unit := unit }
  let meter : Otel.Meter :=
    { scope := { name := "http-otel-focused-contract" }
      counter := fun name opts => do
        noteFactory "counter" name opts.description opts.unit
        pure
          { record := fun number attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "counter", name := name,
                          value := .number number, attributes := attrs } }
      upDownCounter := fun name opts => do
        noteFactory "upDownCounter" name opts.description opts.unit
        pure
          { record := fun number attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "upDownCounter", name := name,
                          value := .number number, attributes := attrs } }
      gauge := fun name opts => do
        noteFactory "gauge" name opts.description opts.unit
        pure
          { record := fun number attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "gauge", name := name,
                          value := .number number, attributes := attrs } }
      histogram := fun name opts => do
        noteFactory "histogram" name opts.description opts.unit
        pure
          { record := fun value attrs =>
              metricRecords.modify fun xs =>
                xs.push { kind := "histogram", name := name,
                          value := .float value, attributes := attrs } } }
  let logRecords ← IO.mkRef (#[] : Array Otel.LogRecord)
  let logQueue : Otel.ExportQueue Otel.LogRecord :=
    { enqueue := fun record => do
        logRecords.modify fun xs => xs.push record
        pure true
      flush := pure ()
      shutdown := pure ()
      stats := pure ({} : Otel.ExportQueueStats) }
  let logger : Otel.Logger :=
    { scope := { name := "http-otel-focused-contract" }
      resource := {}
      clock := Otel.Clock.fixed 1000
      queue := some logQueue }
  let spanStarts ← IO.mkRef (#[] : Array SpanStartRecord)
  let spanAttributes ← IO.mkRef (#[] : Array (Nat × Otel.Attributes))
  let spanStatuses ← IO.mkRef (#[] : Array (Nat × Otel.Status))
  let spanEnds ← IO.mkRef (#[] : Array Nat)
  let spanSeq ← IO.mkRef (0 : Nat)
  let nonRecording ← IO.mkRef false
  let tracer : Otel.Tracer :=
    { isInert := false
      startSpanImpl := fun name parent? kind attributes links => do
        let seq ← spanSeq.get
        spanSeq.set (seq + 1)
        let recording ← nonRecording.get
        let index := seq
        let ctx : Otel.SpanContext :=
          if recording then
            Otel.SpanContext.invalid
          else
            let traceId :=
              match parent? with
              | some parent =>
                  if parent.isValid then parent.traceId else baseCtx.traceId
              | none => baseCtx.traceId
            let state :=
              match parent? with
              | some parent =>
                  if parent.traceState.isEmpty then traceState else parent.traceState
              | none => traceState
            { traceId := traceId
              spanId := { value := UInt64.ofNat (seq + 1) }
              flags := 1
              traceState := state }
        spanStarts.modify fun xs =>
          xs.push
            { index := index, name := name, parent? := parent?, kind := kind,
              attributes := attributes, links := links, context := ctx }
        if recording then
          pure
            { context := ctx
              isRecording := false
              recordAttribute := fun _ _ => pure ()
              recordAttributes := fun _ => pure ()
              recordEvent := fun _ _ => pure ()
              recordLink := fun _ _ => pure ()
              updateName := fun _ => pure ()
              setStatus := fun _ => pure ()
              recordException := fun _ _ _ _ => pure ()
              endSpan := pure () }
        else
          pure
            { context := ctx
              isRecording := true
              recordAttribute := fun key value =>
                spanAttributes.modify fun xs => xs.push (index, [(key, value)])
              recordAttributes := fun attrs => do
                if !attrs.isEmpty then
                  spanAttributes.modify fun xs => xs.push (index, attrs)
              recordEvent := fun _ _ => pure ()
              recordLink := fun _ _ => pure ()
              updateName := fun _ => pure ()
              setStatus := fun status =>
                spanStatuses.modify fun xs => xs.push (index, status)
              recordException := fun _ _ _ _ => pure ()
              endSpan := do
                spanEnds.modify fun xs => xs.push index } }
  let monoReads ← IO.mkRef (0 : Nat)
  let clock : Otel.Clock :=
    { nowUnixNanos := pure 1000
      monoNanos := do
        let n ← monoReads.get
        monoReads.set (n + 1)
        pure (n * monoStep) }
  let telemetry : Otel.Telemetry :=
    { tracer := tracer, logger := logger, meter := meter }
  pure
    { telemetry := telemetry
      meterCalls := meterCalls
      metricRecords := metricRecords
      spanStarts := spanStarts
      spanAttributes := spanAttributes
      spanStatuses := spanStatuses
      spanEnds := spanEnds
      logRecords := logRecords
      monoReads := monoReads
      monoStep := monoStep
      nonRecording := nonRecording
      traceState := traceState
      clock := clock }

private def observerOn (probe : TelemetryProbe) (slowThresholdMs : Nat := 1000) :
    IO Otel.Observer :=
  Otel.Observer.withTelemetry probe.telemetry
    { slowThresholdMs := slowThresholdMs, clock := probe.clock }

private structure Tripwire where
  observer : Otel.Observer
  starts : IO.Ref Nat
  metrics : IO.Ref Nat
  logs : IO.Ref Nat

private def mkTripwire : IO Tripwire := do
  let starts ← IO.mkRef (0 : Nat)
  let metrics ← IO.mkRef (0 : Nat)
  let logs ← IO.mkRef (0 : Nat)
  let observer : Otel.Observer :=
    { enabled := false
      startServerSpanImpl := fun _ => do
        starts.modify fun n => n + 1
        pure Otel.Observer.ObserverSpan.inert
      startClientSpanImpl := fun _ => do
        starts.modify fun n => n + 1
        pure Otel.Observer.ObserverSpan.inert
      recordMetricImpl := fun _ => metrics.modify fun n => n + 1
      logImpl := fun _ _ _ _ => logs.modify fun n => n + 1 }
  pure { observer := observer, starts := starts, metrics := metrics, logs := logs }

private def tripwireCalls (tripwire : Tripwire) : IO Nat := do
  pure ((← tripwire.starts.get) + (← tripwire.metrics.get) + (← tripwire.logs.get))

private def instrumentKey (call : InstrumentCall) : String :=
  s!"{call.kind}|{call.name}|{call.unit}"

private def valueEqualsNumber (value : RecordedMetricValue) (expected : Otel.MetricNumber) :
    Bool :=
  match value with
  | .number actual => actual == expected
  | .float _ => false

private def valueEqualsFloat (value : RecordedMetricValue) (expected : Float) : Bool :=
  match value with
  | .float actual => actual == expected
  | .number _ => false

private def metricIs (record : MetricRecord) (kind name : String)
    (number? : Option Otel.MetricNumber) (float? : Option Float)
    (attrs : Otel.Attributes) : Bool :=
  record.kind == kind && record.name == name && record.attributes == attrs &&
    (match number? with
     | some expected => valueEqualsNumber record.value expected
     | none => true) &&
    (match float? with
     | some expected => valueEqualsFloat record.value expected
     | none => true)

private def strAttr (key value : String) : String × Otel.Value := (key, .string value)
private def intAttr (key : String) (value : Nat) : String × Otel.Value :=
  (key, .int (Int.ofNat value))
private def doubleAttr (key : String) (value : Float) : String × Otel.Value :=
  (key, .double value)

private def findAttr? (attrs : Otel.Attributes) (key : String) : Option Otel.Value :=
  Otel.Attributes.find? attrs key

private def containsSubstring (haystack needle : String) : Bool :=
  !needle.isEmpty && (haystack.splitOn needle).length > 1

private partial def valueMentions (needle : String) : Otel.Value → Bool
  | .string text => containsSubstring text needle
  | .array elems => elems.any (valueMentions needle)
  | .kvlist entries =>
      entries.any fun entry =>
        containsSubstring entry.1 needle || valueMentions needle entry.2
  | _ => false

private def optionIsNone {α : Type} : Option α → Bool
  | none => true
  | some _ => false

private def attrsMention (attrs : Otel.Attributes) (needle : String) : Bool :=
  attrs.any fun entry =>
    containsSubstring entry.1 needle || valueMentions needle entry.2

private def probeMentions (probe : TelemetryProbe) (needle : String) : IO Bool := do
  let metrics ← probe.metricRecords.get
  let logs ← probe.logRecords.get
  let starts ← probe.spanStarts.get
  let endAttrs ← probe.spanAttributes.get
  let statuses ← probe.spanStatuses.get
  let metricHit := metrics.any fun record => attrsMention record.attributes needle
  let logHit := logs.any fun record =>
    valueMentions needle record.body || attrsMention record.attributes needle
  let startHit := starts.any fun start =>
    containsSubstring start.name needle || attrsMention start.attributes needle
  let endHit := endAttrs.any fun entry => attrsMention entry.2 needle
  let statusHit := statuses.any fun entry => containsSubstring entry.2.message needle
  pure (metricHit || logHit || startHit || endHit || statusHit)

private def probeSpanAttrs (probe : TelemetryProbe) (index : Nat) : IO Otel.Attributes := do
  let entries ← probe.spanAttributes.get
  pure (entries.foldl (init := ([] : Otel.Attributes)) fun acc entry =>
    if entry.1 == index then acc ++ entry.2 else acc)

private def probeSpanStatus? (probe : TelemetryProbe) (index : Nat) :
    IO (Option Otel.Status) := do
  let statuses ← probe.spanStatuses.get
  pure (statuses.findSome? fun entry =>
    if entry.1 == index then some entry.2 else none)

private def probeSpanStart? (probe : TelemetryProbe) (index : Nat) :
    IO (Option SpanStartRecord) := do
  pure (← probe.spanStarts.get)[index]?

/-! ## F3: typed v0.4.0 observer mapping -/

private def checkF3 : IO Bool := do
  let mut ok := true

  -- 1. Eight instruments with exact names and units, and no request.count counter.
  let instrumentProbe ← mkTelemetryProbe
  let _ ← Otel.Observer.withTelemetry instrumentProbe.telemetry
    { slowThresholdMs := 10_000, clock := instrumentProbe.clock }
  let calls ← instrumentProbe.meterCalls.get
  let expectedInstruments := #[
    "histogram|http.server.request.duration|s",
    "histogram|http.client.request.duration|s",
    "upDownCounter|http.server.active_requests|{request}",
    "upDownCounter|http.client.active_requests|{request}",
    "histogram|http.server.request.body.size|By",
    "histogram|http.server.response.body.size|By",
    "histogram|http.client.request.body.size|By",
    "histogram|http.client.response.body.size|By"]
  ok := (← report "F3.1-eight-instruments"
    (calls.map instrumentKey == expectedInstruments)
    s!"expected {reprStr expectedInstruments}, got {reprStr (calls.map instrumentKey)}") && ok
  ok := (← report "F3.1-no-request-count"
    (calls.all fun call => !containsSubstring call.name "request.count")) && ok
  ok := (← report "F3.1-no-work-on-creation"
    ((← instrumentProbe.metricRecords.get).isEmpty &&
     (← instrumentProbe.spanStarts.get).isEmpty &&
     (← instrumentProbe.logRecords.get).isEmpty &&
     (← instrumentProbe.monoReads.get) == 0)) && ok

  -- 2. HttpContext mapping: client URL/protocol/ports and server options/route template.
  let httpsDefault : Http.Url :=
    { scheme := "https", host := "api.example", port := none, path := "/orders" }
  let httpDefault : Http.Url :=
    { scheme := "http", host := "api.example", port := none, path := "/orders" }
  let explicitUrl : Http.Url :=
    { scheme := "https", host := "api.example", port := some 8443, path := "/orders" }
  let protocolOn? : Option Http.Protocol.Selected := some .http1
  let explicitCtx := HttpOtel.clientContext
    { method := .post, url := explicitUrl, protocol := protocolOn? }
  let expectedExplicitCtx : Otel.Observer.HttpContext :=
    { urlScheme := some "https", serverAddress := some "api.example",
      serverPort := some 8443, networkProtocolName := some "http",
      networkProtocolVersion := some "1.1", urlTemplate := none }
  ok := (← report "F3.2-client-context-explicit-port" (explicitCtx == expectedExplicitCtx)
    s!"expected {reprStr expectedExplicitCtx}, got {reprStr explicitCtx}") && ok
  let httpsCtx := HttpOtel.clientContext
    { method := .get, url := httpsDefault, protocol := none }
  let expectedHttpsCtx : Otel.Observer.HttpContext :=
    { urlScheme := some "https", serverAddress := some "api.example",
      serverPort := some 443 }
  ok := (← report "F3.2-client-context-scheme-default-https"
    (httpsCtx == expectedHttpsCtx)
    s!"expected {reprStr expectedHttpsCtx}, got {reprStr httpsCtx}") && ok
  let httpCtx := HttpOtel.clientContext
    { method := .get, url := httpDefault, protocol := none }
  let expectedHttpCtx : Otel.Observer.HttpContext :=
    { urlScheme := some "http", serverAddress := some "api.example",
      serverPort := some 80 }
  ok := (← report "F3.2-client-context-scheme-default-http"
    (httpCtx == expectedHttpCtx)
    s!"expected {reprStr expectedHttpCtx}, got {reprStr httpCtx}") && ok
  let protocolsOk :=
    [((some .http1 : Option Http.Protocol.Selected), (some "http", some "1.1")),
     ((some .http2 : Option Http.Protocol.Selected), (some "http", some "2")),
     ((some .http3 : Option Http.Protocol.Selected), (some "http", some "3")),
     ((none : Option Http.Protocol.Selected), (none, none))].all fun entry =>
      let ctx := HttpOtel.clientContext
        { method := .get, url := explicitUrl, protocol := entry.1 }
      ctx.networkProtocolName == entry.2.1 && ctx.networkProtocolVersion == entry.2.2 &&
        ctx.urlTemplate == none
  ok := (← report "F3.2-client-protocol-fields" protocolsOk) && ok

  let serverOptions : ServerOptions :=
    { scheme := "https", serverAddress? := some "srv.example",
      serverPort? := some 9443, protocolName := "h2c", protocolVersion := "2" }
  match HttpOtel.parseRouteTemplate? "/orders/{id}" with
  | none =>
    ok := (← report "F3.2-server-context-route-template" false
      "the expected valid route template did not parse") && ok
  | some route =>
    let serverCtx := HttpOtel.serverContext serverOptions (some route)
    let expectedServerCtx : Otel.Observer.HttpContext :=
      { urlScheme := some "https", serverAddress := some "srv.example",
        serverPort := some 9443, networkProtocolName := some "h2c",
        networkProtocolVersion := some "2", urlTemplate := some route }
    ok := (← report "F3.2-server-context-route-template"
      (serverCtx == expectedServerCtx)
      s!"expected {reprStr expectedServerCtx}, got {reprStr serverCtx}") && ok
    let invalidRoute? := HttpOtel.validateRoute? (some { text := "/orders/123?token=secret" })
    ok := (← report "F3.2-invalid-route-refused" (invalidRoute? == none)) && ok
    let omittedCtx := HttpOtel.serverContext serverOptions
      (HttpOtel.validateRoute? (some { text := "/orders/123?token=secret" }))
    ok := (← report "F3.2-invalid-route-omitted"
      (omittedCtx.urlTemplate == none)) && ok

    -- Server start attributes and metric attributes carry the validated context.
    let serverProbe ← mkTelemetryProbe
    let serverObserver ← observerOn serverProbe 10_000
    let serverAdapter ← ServerAdapter.new serverObserver serverOptions
    let serverStart : ServerStart :=
      { requestId := 1, method? := some .get,
        routeTemplate? := some { text := "/orders/{id}" }, headers := #[] }
    serverAdapter.onStart serverStart
    let expectedStartAttrs : Otel.Attributes := [
      strAttr "http.request.method" "GET",
      strAttr "http.route" "/orders/{id}",
      strAttr "url.scheme" "https",
      strAttr "server.address" "srv.example",
      intAttr "server.port" 9443,
      strAttr "network.protocol.name" "h2c",
      strAttr "network.protocol.version" "2",
      strAttr "url.template" "/orders/{id}"]
    let startMatches ← match (← probeSpanStart? serverProbe 0) with
      | some start => pure (start.attributes == expectedStartAttrs &&
          start.name == "GET /orders/{id}")
      | none => pure false
    ok := (← report "F3.2-server-start-attributes" startMatches
      s!"expected {reprStr expectedStartAttrs}") && ok
    serverAdapter.onComplete
      { start := serverStart,
        lifecycle :=
          { method := some .get, routeTemplate := some { text := "/orders/{id}" },
            outcome := .response { code := 200 },
            bytes := { requestBytes := 0, responseBytes := 0 } } }
    let expectedActiveAttrs : Otel.Attributes := [
      strAttr "http.request.method" "GET",
      strAttr "http.route" "/orders/{id}",
      strAttr "url.scheme" "https",
      strAttr "server.address" "srv.example",
      intAttr "server.port" 9443,
      strAttr "network.protocol.name" "h2c",
      strAttr "network.protocol.version" "2",
      strAttr "url.template" "/orders/{id}"]
    let metrics ← serverProbe.metricRecords.get
    let activeOk :=
      match metrics[1]? with
      | some record =>
          metricIs record "upDownCounter" "http.server.active_requests"
            (some (.int (-1))) none expectedActiveAttrs
      | none => false
    ok := (← report "F3.2-server-metric-attributes" activeOk
      s!"got {reprStr (metrics.map fun r => (r.name, r.attributes))}") && ok
    -- Client start attributes carry the mapped client context and no url.template.
    let clientProbe ← mkTelemetryProbe
    let clientObserver ← observerOn clientProbe 10_000
    let clientSpan ← Otel.Observer.startClientSpan clientObserver
      { method := "POST", http := explicitCtx }
    let expectedClientStartAttrs : Otel.Attributes := [
      strAttr "http.request.method" "POST",
      strAttr "url.scheme" "https",
      strAttr "server.address" "api.example",
      intAttr "server.port" 8443,
      strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1"]
    let clientStartMatches ← match (← probeSpanStart? clientProbe 0) with
      | some start => pure (start.attributes == expectedClientStartAttrs &&
          start.parent? == none && findAttr? start.attributes "url.template" == none)
      | none => pure false
    ok := (← report "F3.2-client-start-attributes" clientStartMatches
      s!"expected {reprStr expectedClientStartAttrs}") && ok
    -- End the client span so the probe is quiescent.
    Otel.Observer.endSpan clientSpan { statusCode := some 200 }

  -- 3. Outcome mapping: statuses and bounded failure kinds/messages.
  let responseOk := [200, 204, 302].all fun code =>
    let outcome : Http.Telemetry.Outcome := .response { code := code }
    HttpOtel.outcomeStatus? outcome == some code &&
      HttpOtel.errorType? outcome == none &&
      HttpOtel.outcomeMessage? outcome == none
  ok := (← report "F3.3-response-below-400-no-error" responseOk) && ok
  let responseErrors :=
    [(404, "404"), (503, "503")].all fun entry =>
      let outcome : Http.Telemetry.Outcome := .response { code := entry.1 }
      HttpOtel.outcomeStatus? outcome == some entry.1 &&
        HttpOtel.errorType? outcome == some entry.2 &&
        HttpOtel.outcomeMessage? outcome == none
  ok := (← report "F3.3-response-decimal-error-type" responseErrors) && ok
  let failureCases : List (Http.Telemetry.FailureKind × String × String) := [
    (.transport, "transport", "transport failure"),
    (.timeout, "timeout", "request timeout"),
    (.deadline, "deadline", "request deadline exceeded"),
    (.cancelled, "cancelled", "request cancelled"),
    (.signer, "signer", "request signing failed"),
    (.unsupportedLocation, "unsupported_location", "unsupported redirect location"),
    (.invalidRetryBudget, "invalid_retry_budget", "invalid retry budget"),
    (.bodyTooLarge, "body_too_large", "body too large"),
    (.unsupported, "unsupported", "unsupported operation"),
    (.parse, "http.parse_error", "request parse refused"),
    (.reset, "reset", "connection reset"),
    (.protocol, "protocol", "protocol error"),
    (.handler, "handler", "handler failure"),
    (.refused, "refused", "connection refused"),
    (.adapterFailure "raw secret https://internal.example/path?token=abc",
      "adapter_failure", "adapter failure"),
    (.other, "other", "request failed")]
  let failuresOk :=
    failureCases.all fun entry =>
      let outcome : Http.Telemetry.Outcome := .failure entry.1
      HttpOtel.outcomeStatus? outcome == none &&
        HttpOtel.errorType? outcome == some entry.2.1 &&
        HttpOtel.outcomeMessage? outcome == some entry.2.2
  ok := (← report "F3.3-failure-kinds-bounded-mapping" failuresOk) && ok
  let adapterFailureOutcome : Http.Telemetry.Outcome :=
    .failure (.adapterFailure "raw secret https://internal.example/path?token=abc")
  ok := (← report "F3.3-adapter-failure-detail-absent"
    (match HttpOtel.outcomeMessage? adapterFailureOutcome with
     | some message =>
         !containsSubstring message "raw" && !containsSubstring message "secret" &&
           !containsSubstring message "/path" && !containsSubstring message "https"
     | none => false)) && ok

  -- 4. Client resend count positive records; zero and server omit it.
  let resendProbe ← mkTelemetryProbe
  let resendObserver ← observerOn resendProbe 10_000
  let clientCtx := HttpOtel.clientContext
    { method := .get, url := httpDefault, protocol := none }
  let clientSpanA ← Otel.Observer.startClientSpan resendObserver
    { method := "GET", http := clientCtx }
  Otel.Observer.endSpan clientSpanA { statusCode := some 200, resendCount? := some 2 }
  let resendAttrs ← probeSpanAttrs resendProbe 0
  ok := (← report "F3.4-client-resend-positive"
    (resendAttrs == [intAttr "http.request.resend_count" 2])
    s!"got {reprStr resendAttrs}") && ok
  let clientSpanB ← Otel.Observer.startClientSpan resendObserver
    { method := "GET", http := clientCtx }
  Otel.Observer.endSpan clientSpanB { statusCode := some 200, resendCount? := some 0 }
  let zeroResendAttrs ← probeSpanAttrs resendProbe 1
  ok := (← report "F3.4-client-resend-zero-omitted" zeroResendAttrs.isEmpty
    s!"got {reprStr zeroResendAttrs}") && ok
  let serverCtxSpan ← Otel.Observer.startServerSpan resendObserver
    { method := "GET", http := HttpOtel.serverContext {} }
  Otel.Observer.endSpan serverCtxSpan { statusCode := some 200, resendCount? := some 3 }
  let serverResendAttrs ← probeSpanAttrs resendProbe 2
  ok := (← report "F3.4-server-resend-omitted" serverResendAttrs.isEmpty
    s!"got {reprStr serverResendAttrs}") && ok

  -- 5. Parse refusal through the server adapter.
  let parseProbe ← mkTelemetryProbe
  let parseObserver ← observerOn parseProbe 10_000
  let parseOptions : ServerOptions :=
    { scheme := "http", serverAddress? := some "srv.example",
      serverPort? := some 8080, protocolName := "http", protocolVersion := "1.1" }
  let parseAdapter ← ServerAdapter.new parseObserver parseOptions
  let parseStart : ServerStart :=
    { requestId := 1, parseRefusal := true, method? := some .post,
      routeTemplate? := some { text := "/secret?token=abc" },
      headers := #[("X-Raw", "header-secret")] }
  parseAdapter.onStart parseStart
  parseAdapter.onComplete
    { start := parseStart,
      lifecycle :=
        { method := some .post, routeTemplate := some { text := "/secret?token=abc" },
          outcome := .response { code := 400 },
          bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 12 } }
  let parseStartMatch ← match (← probeSpanStart? parseProbe 0) with
    | some start =>
        pure (start.name == "HTTP _OTHER" &&
          findAttr? start.attributes "http.request.method" == some (.string "_OTHER") &&
          findAttr? start.attributes "http.route" == none &&
          findAttr? start.attributes "url.template" == none &&
          findAttr? start.attributes "url.path" == none &&
          findAttr? start.attributes "url.query" == none)
    | none => pure false
  ok := (← report "F3.5-parse-refusal-start" parseStartMatch) && ok
  let parseMetrics ← parseProbe.metricRecords.get
  let parseMetricsOk :=
    parseMetrics.size == 5 &&
    parseMetrics.all fun record =>
      findAttr? record.attributes "http.request.method" == some (.string "_OTHER") &&
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none
  ok := (← report "F3.5-parse-refusal-metric-shape" parseMetricsOk
    s!"got {reprStr (parseMetrics.map fun r => (r.name, r.attributes))}") && ok
  let parseCompletionOk :=
    match parseMetrics[1]?, parseMetrics[2]?, parseMetrics[3]?, parseMetrics[4]? with
    | some active, some reqBody, some respBody, some duration =>
        metricIs active "upDownCounter" "http.server.active_requests"
          (some (.int (-1))) none active.attributes &&
        reqBody.kind == "histogram" &&
        reqBody.name == "http.server.request.body.size" &&
        valueEqualsFloat reqBody.value 0.0 &&
        findAttr? reqBody.attributes "http.response.status_code" == some (.int 400) &&
        findAttr? reqBody.attributes "error.type" == some (.string "http.parse_error") &&
        respBody.kind == "histogram" &&
        respBody.name == "http.server.response.body.size" &&
        valueEqualsFloat respBody.value 0.0 &&
        duration.kind == "histogram" &&
        duration.name == "http.server.request.duration" &&
        valueEqualsFloat duration.value 0.5 &&
        findAttr? duration.attributes "http.response.status_code" == some (.int 400) &&
        findAttr? duration.attributes "error.type" == some (.string "http.parse_error")
    | _, _, _, _ => false
  ok := (← report "F3.5-parse-refusal-completion" parseCompletionOk) && ok
  let parseEndAttrs ← probeSpanAttrs parseProbe 0
  let parseStatus? ← probeSpanStatus? parseProbe 0
  ok := (← report "F3.5-parse-refusal-span-end"
    (parseEndAttrs == [strAttr "error.type" "http.parse_error"] &&
     parseStatus? == some ({ code := .error, message := "request parse refused" } : Otel.Status))
    s!"attrs={reprStr parseEndAttrs} status={reprStr parseStatus?}") && ok
  let parseLogs ← parseProbe.logRecords.get
  let parseLogOk :=
    parseLogs.size == 1 &&
    parseLogs[0]!.severityNumber == Otel.Severity.error.number &&
    parseLogs[0]!.body == .string "request failed" &&
    findAttr? parseLogs[0]!.attributes "error.type" == some (.string "http.parse_error") &&
    findAttr? parseLogs[0]!.attributes "http.response.status_code" == some (.int 400) &&
    findAttr? parseLogs[0]!.attributes "http.route" == none &&
    findAttr? parseLogs[0]!.attributes "url.template" == none &&
    findAttr? parseLogs[0]!.attributes "error.message" == some (.string "request parse refused")
  ok := (← report "F3.5-parse-refusal-error-log" parseLogOk
    s!"got {reprStr parseLogs.size} logs") && ok
  ok := (← report "F3.5-parse-refusal-no-raw-path"
    (!(← probeMentions parseProbe "secret") &&
     !(← probeMentions parseProbe "/secret") &&
     !(← probeMentions parseProbe "token"))) && ok

  -- 6. Body-size histograms, active requests, duration seconds and logs.
  let valueProbe ← mkTelemetryProbe (monoStep := 1_500_000_000)
  let valueObserver ← observerOn valueProbe 10_000
  match HttpOtel.parseRouteTemplate? "/items/{id}" with
  | none =>
    ok := (← report "F3.6-body-size-and-active" false
      "the expected valid route template did not parse") && ok
  | some route =>
    let serverVals := HttpOtel.serverContext
      { scheme := "http", serverAddress? := some "srv.example",
        serverPort? := some 8080, protocolName := "http", protocolVersion := "1.1" }
      (some route)
    let clientVals := HttpOtel.clientContext
      { method := .post, url := explicitUrl, protocol := none }
    Otel.Observer.recordMetric valueObserver
      (.bodySize .server .request "GET" (some route) (some 200) 0 serverVals none)
    Otel.Observer.recordMetric valueObserver
      (.bodySize .server .response "GET" (some route) (some 200) 11 serverVals none)
    Otel.Observer.recordMetric valueObserver
      (.bodySize .client .request "POST" none (some 201) 7 clientVals none)
    Otel.Observer.recordMetric valueObserver
      (.bodySize .client .response "POST" none (some 201) 23 clientVals none)
    let bodyRecords ← valueProbe.metricRecords.get
    let expectedBodyRecords := [
      ("http.server.request.body.size", 0.0, [strAttr "http.request.method" "GET",
        strAttr "http.route" "/items/{id}", intAttr "http.response.status_code" 200,
        strAttr "url.scheme" "http", strAttr "server.address" "srv.example",
        intAttr "server.port" 8080, strAttr "network.protocol.name" "http",
        strAttr "network.protocol.version" "1.1", strAttr "url.template" "/items/{id}"]),
      ("http.server.response.body.size", 11.0, [strAttr "http.request.method" "GET",
        strAttr "http.route" "/items/{id}", intAttr "http.response.status_code" 200,
        strAttr "url.scheme" "http", strAttr "server.address" "srv.example",
        intAttr "server.port" 8080, strAttr "network.protocol.name" "http",
        strAttr "network.protocol.version" "1.1", strAttr "url.template" "/items/{id}"]),
      ("http.client.request.body.size", 7.0, [strAttr "http.request.method" "POST",
        intAttr "http.response.status_code" 201, strAttr "url.scheme" "https",
        strAttr "server.address" "api.example", intAttr "server.port" 8443]),
      ("http.client.response.body.size", 23.0, [strAttr "http.request.method" "POST",
        intAttr "http.response.status_code" 201, strAttr "url.scheme" "https",
        strAttr "server.address" "api.example", intAttr "server.port" 8443])]
    let bodyOk :=
      bodyRecords.size == 4 &&
      expectedBodyRecords.all fun expected =>
        bodyRecords.any fun record =>
          metricIs record "histogram" expected.1 none (some expected.2.1) expected.2.2
    ok := (← report "F3.6-four-body-size-histograms-including-zero" bodyOk
      s!"got {reprStr (bodyRecords.map fun r => (r.name, r.value))}") && ok

    -- Active requests ±1 with method/route/http attributes and context-only optional form.
    Otel.Observer.recordMetric valueObserver
      (.activeRequests .server 1 (some "GET") (some route) serverVals)
    Otel.Observer.recordMetric valueObserver
      (.activeRequests .server (-1) (some "GET") (some route) serverVals)
    Otel.Observer.recordMetric valueObserver
      (.activeRequests .server 1 none none serverVals)
    let activeRecords ← valueProbe.metricRecords.get
    let activeSlice := activeRecords.extract 4 activeRecords.size
    let activeLabels : Otel.Attributes := [
      strAttr "http.request.method" "GET", strAttr "http.route" "/items/{id}",
      strAttr "url.scheme" "http", strAttr "server.address" "srv.example",
      intAttr "server.port" 8080, strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1", strAttr "url.template" "/items/{id}"]
    let contextOnly : Otel.Attributes := [
      strAttr "url.scheme" "http", strAttr "server.address" "srv.example",
      intAttr "server.port" 8080, strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1", strAttr "url.template" "/items/{id}"]
    let activeOk :=
      activeSlice.size == 3 &&
      metricIs activeSlice[0]! "upDownCounter" "http.server.active_requests"
        (some (.int 1)) none activeLabels &&
      metricIs activeSlice[1]! "upDownCounter" "http.server.active_requests"
        (some (.int (-1))) none activeLabels &&
      metricIs activeSlice[2]! "upDownCounter" "http.server.active_requests"
        (some (.int 1)) none contextOnly
    ok := (← report "F3.6-active-requests-plus-minus-attributes" activeOk
      s!"got {reprStr (activeSlice.map fun r => (r.value, r.attributes))}") && ok

    -- Duration seconds from the controlled clock advance on recording span end.
    let durationSpan ← Otel.Observer.startServerSpan valueObserver
      { method := "GET", route? := some route, http := serverVals }
    Otel.Observer.endSpan durationSpan { statusCode := some 200 }
    let allValueRecords ← valueProbe.metricRecords.get
    let durationRecord? := allValueRecords.findSome? fun record =>
      if record.name == "http.server.request.duration" then some record else none
    let durationAttrs : Otel.Attributes := [
      strAttr "http.request.method" "GET", strAttr "http.route" "/items/{id}",
      intAttr "http.response.status_code" 200,
      strAttr "url.scheme" "http", strAttr "server.address" "srv.example",
      intAttr "server.port" 8080, strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1", strAttr "url.template" "/items/{id}"]
    let durationOk :=
      match durationRecord? with
      | some record =>
          metricIs record "histogram" "http.server.request.duration"
            none (some 1.5) durationAttrs
      | none => false
    ok := (← report "F3.6-duration-seconds-controlled-clock" durationOk) && ok
    ok := (← report "F3.6-clocking-two-reads"
      ((← valueProbe.monoReads.get) == 2)) && ok

  -- Failure log and error message at endSpan, not slow below threshold.
  let failLogProbe ← mkTelemetryProbe (monoStep := 500_000_000)
  let failLogObserver ← observerOn failLogProbe 1000
  let failSpanA ← Otel.Observer.startServerSpan failLogObserver
    { method := "POST", http := HttpOtel.serverContext {} }
  Otel.Observer.endSpan failSpanA
    { statusCode := some 503, errorType? := some "503" }
  let failSpanB ← Otel.Observer.startServerSpan failLogObserver
    { method := "POST", http := HttpOtel.serverContext {} }
  Otel.Observer.endSpan failSpanB
    { error? := some "request timeout", errorType? := some "timeout" }
  let failLogs ← failLogProbe.logRecords.get
  let failSpanContext :=
    match (← probeSpanStart? failLogProbe 0) with
    | some start => some start.context
    | none => none
  let failLogOk :=
    failLogs.size == 2 &&
    failLogs[0]!.severityNumber == Otel.Severity.error.number &&
    failLogs[0]!.body == .string "request failed" &&
    failLogs[0]!.spanContext == failSpanContext &&
    findAttr? failLogs[0]!.attributes "http.response.status_code" == some (.int 503) &&
    findAttr? failLogs[0]!.attributes "error.type" == some (.string "503") &&
    findAttr? failLogs[0]!.attributes "duration_ms" == some (.double 500.0) &&
    findAttr? failLogs[0]!.attributes "error.message" == none &&
    failLogs[1]!.severityNumber == Otel.Severity.error.number &&
    failLogs[1]!.body == .string "request failed" &&
    findAttr? failLogs[1]!.attributes "error.type" == some (.string "timeout") &&
    findAttr? failLogs[1]!.attributes "error.message" == some (.string "request timeout") &&
    findAttr? failLogs[1]!.attributes "http.response.status_code" == none
  ok := (← report "F3.6-failure-error-log-at-endspan" failLogOk
    s!"got {reprStr failLogs.size} logs") && ok
  let failStatusA? ← probeSpanStatus? failLogProbe 0
  let failStatusB? ← probeSpanStatus? failLogProbe 1
  ok := (← report "F3.6-failure-span-status"
    (failStatusA? == some ({ code := .error, message := "" } : Otel.Status) &&
     failStatusB? == some ({ code := .error, message := "request timeout" } : Otel.Status))
    s!"statuses {reprStr failStatusA?} {reprStr failStatusB?}") && ok

  -- Slow log at/above threshold, none below threshold.
  let slowProbe ← mkTelemetryProbe (monoStep := 2_000_000_000)
  let slowObserver ← observerOn slowProbe 1000
  let slowSpan ← Otel.Observer.startServerSpan slowObserver
    { method := "GET", http := HttpOtel.serverContext {} }
  Otel.Observer.endSpan slowSpan { statusCode := some 200 }
  let slowLogs ← slowProbe.logRecords.get
  let slowOk :=
    slowLogs.size == 1 &&
    slowLogs[0]!.severityNumber == Otel.Severity.warn.number &&
    slowLogs[0]!.body == .string "request slow" &&
    findAttr? slowLogs[0]!.attributes "duration_ms" == some (.double 2000.0) &&
    findAttr? slowLogs[0]!.attributes "error.type" == none
  ok := (← report "F3.6-slow-warning-log-above-threshold" slowOk
    s!"got {reprStr slowLogs.size} logs") && ok
  let boundaryProbe ← mkTelemetryProbe (monoStep := 1_000_000_000)
  let boundaryObserver ← observerOn boundaryProbe 1000
  let boundarySpan ← Otel.Observer.startServerSpan boundaryObserver
    { method := "GET", http := HttpOtel.serverContext {} }
  Otel.Observer.endSpan boundarySpan { statusCode := some 200 }
  let boundaryLogs ← boundaryProbe.logRecords.get
  ok := (← report "F3.6-slow-warning-log-at-threshold"
    (boundaryLogs.size == 1 && boundaryLogs[0]!.body == .string "request slow" &&
     boundaryLogs[0]!.severityNumber == Otel.Severity.warn.number)) && ok
  let belowProbe ← mkTelemetryProbe (monoStep := 999_000_000)
  let belowObserver ← observerOn belowProbe 1000
  let belowSpan ← Otel.Observer.startServerSpan belowObserver
    { method := "GET", http := HttpOtel.serverContext {} }
  Otel.Observer.endSpan belowSpan { statusCode := some 200 }
  ok := (← report "F3.6-slow-warning-log-below-threshold"
    ((← belowProbe.logRecords.get).isEmpty)) && ok

  -- 7. Disabled and inert zero-work.
  let disabledProbe ← mkTelemetryProbe
  let disabledObserver ← Otel.Observer.withTelemetry disabledProbe.telemetry
    { enabled := false, slowThresholdMs := 10_000, clock := disabledProbe.clock }
  ok := (← report "F3.7-disabled-creates-no-instruments"
    (!disabledObserver.enabled &&
     (← disabledProbe.meterCalls.get).isEmpty &&
     (← disabledProbe.metricRecords.get).isEmpty &&
     (← disabledProbe.spanStarts.get).isEmpty &&
     (← disabledProbe.logRecords.get).isEmpty)) && ok
  let _ ← Otel.Observer.startClientSpan disabledObserver { method := "GET" }
  let _ ← Otel.Observer.startServerSpan disabledObserver { method := "GET" }
  Otel.Observer.recordMetric disabledObserver
    (.activeRequests .server 1 none none {})
  Otel.Observer.log disabledObserver .error "disabled" [] none
  ok := (← report "F3.7-disabled-observer-zero-work"
    ((← disabledProbe.metricRecords.get).isEmpty &&
     (← disabledProbe.spanStarts.get).isEmpty &&
     (← disabledProbe.logRecords.get).isEmpty &&
     (← disabledProbe.spanEnds.get).isEmpty &&
     (← disabledProbe.monoReads.get) == 0)) && ok
  let tripwire ← mkTripwire
  let tripwireClient ← ClientAdapter.new tripwire.observer
  let traceparentHeader := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let disabledReqHeaders ← mkHeaders [("traceparent", traceparentHeader)]
  let disabledReq := fixtureRequest "/x" disabledReqHeaders
  let disabledHop ← tripwireClient.observer.prepareHop { hop := 0 } disabledReq
  let disabledAttempt ← tripwireClient.observer.prepareAttempt
    { hop := 0, attempt := 1 } disabledReq
  tripwireClient.observer.onClientStart
    { method := .get, url := disabledReq.url, protocol := none }
  tripwireClient.observer.onClientComplete
    { method := .get, url := disabledReq.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  let tripwireServer ← ServerAdapter.new tripwire.observer {}
  let tripwireStart : ServerStart :=
    { requestId := 1, method? := some .get, routeTemplate? := some { text := "/x/{id}" } }
  tripwireServer.onStart tripwireStart
  let disabledLocal? ← tripwireServer.localContext tripwireStart
  tripwireServer.onComplete
    { start := tripwireStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/x/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  let tripwireH2 := ServerH2Adapter.new tripwire.observer {}
  tripwireH2.onComplete
    { method := some .get, routeTemplate := some { text := "/x/{id}" },
      outcome := .response { code := 200 }, bytes := {}, durationMs := some 10 }
  ok := (← report "F3.7-inert-adapter-zero-work"
    (disabledHop.isEmpty && disabledAttempt.isEmpty && optionIsNone disabledLocal? &&
     (← tripwireCalls tripwire) == 0)) && ok

  -- 8. Non-recording and unsampled zero-work.
  let nonRecProbe ← mkTelemetryProbe
  nonRecProbe.nonRecording.set true
  let nonRecObserver ← observerOn nonRecProbe 10_000
  let nonRecClient ← ClientAdapter.new nonRecObserver
  let nonRecReq := fixtureRequest "/nonrecording" #[]
  nonRecClient.observer.onClientStart
    { method := .get, url := nonRecReq.url, protocol := none }
  let nonRecHop ← nonRecClient.observer.prepareHop { hop := 0 } nonRecReq
  nonRecClient.observer.onClientComplete
    { method := .get, url := nonRecReq.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := { requestBytes := 3, responseBytes := 4 } }
  let nonRecServer ← ServerAdapter.new nonRecObserver {}
  let nonRecStart : ServerStart :=
    { requestId := 1, method? := some .get, routeTemplate? := some { text := "/users/{id}" } }
  nonRecServer.onStart nonRecStart
  let nonRecLocal? ← nonRecServer.localContext nonRecStart
  nonRecServer.onComplete
    { start := nonRecStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := { requestBytes := 3, responseBytes := 4 } } }
  ok := (← report "F3.8-nonrecording-zero-work"
    ((← nonRecProbe.spanStarts.get).size == 2 &&
     nonRecHop.isEmpty && optionIsNone nonRecLocal? &&
     (← nonRecProbe.metricRecords.get).isEmpty &&
     (← nonRecProbe.logRecords.get).isEmpty &&
     (← nonRecProbe.spanEnds.get).isEmpty &&
     (← nonRecProbe.spanAttributes.get).isEmpty &&
     (← nonRecProbe.monoReads.get) == 0)) && ok
  let unsampledProbe ← mkTelemetryProbe
  let unsampledObserver ← observerOn unsampledProbe 10_000
  let unsampledTraceparent :=
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
  let unsampledCtx? := Otel.SpanContext.parse? unsampledTraceparent ""
  ok := (← report "F3.8-unsampled-control"
    (match unsampledCtx? with
     | some ctx =>
         Otel.Observer.gate unsampledObserver (some ctx) == .unsampled &&
           ctx.isValid && !ctx.isSampled
     | none => false)) && ok
  let unsampledServer ← ServerAdapter.new unsampledObserver {}
  let unsampledStart : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" },
      headers := #[("traceparent", unsampledTraceparent)] }
  unsampledServer.onStart unsampledStart
  let unsampledLocal? ← unsampledServer.localContext unsampledStart
  unsampledServer.onComplete
    { start := unsampledStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  ok := (← report "F3.8-unsampled-zero-work"
    (optionIsNone unsampledLocal? &&
     (← unsampledProbe.spanStarts.get).isEmpty &&
     (← unsampledProbe.metricRecords.get).isEmpty &&
     (← unsampledProbe.logRecords.get).isEmpty &&
     (← unsampledProbe.spanEnds.get).isEmpty &&
     (← unsampledProbe.spanAttributes.get).isEmpty &&
     (← unsampledProbe.monoReads.get) == 0)) && ok

  pure ok

/-! ## F5: client adapter over public `Http.Session` -/

private inductive TransportReply where
  | respond (status : Nat) (body : ByteArray := .empty)
      (location? : Option String := none)
  | fail (message : String)

private structure ScriptedTransport where
  requests : IO.Ref (Array Request)
  transport : Http.Session.Transport String

private def mkScriptedTransport (replies : List TransportReply) : IO ScriptedTransport := do
  let requests ← IO.mkRef (#[] : Array Request)
  let remaining ← IO.mkRef replies
  let transport : Http.Session.Transport String :=
    { send := fun request => do
        requests.modify fun xs => xs.push request
        match (← remaining.get).head? with
        | none => pure (.ok ({ status := { code := 200 } } : Response))
        | some reply => do
            remaining.modify fun xs => xs.tail
            match reply with
            | .respond status body location? => do
                let mut headers := #[]
                match location? with
                | some value =>
                    match Header.of? "Location" value with
                    | .ok header => headers := headers.push header
                    | .error error =>
                        throw (IO.userError s!"invalid scripted Location: {reprStr error}")
                | none => pure ()
                pure (.ok
                  ({ status := { code := status }, headers := headers, body := body } : Response))
            | .fail message => pure (.error message) }
  pure { requests := requests, transport := transport }

private structure ScriptedStreamTransport where
  requests : IO.Ref (Array Request)
  transport : Http.Session.Transport String

private def mkScriptedStreamTransport (replies : List TransportReply) : IO ScriptedStreamTransport := do
  let requests ← IO.mkRef (#[] : Array Request)
  let remaining ← IO.mkRef replies
  let nextResponse : IO (Except String Response) := do
    match (← remaining.get).head? with
    | none => pure (.ok ({ status := { code := 200 } } : Response))
    | some reply => do
        remaining.modify fun xs => xs.tail
        match reply with
        | .respond status body location? => do
            let mut headers := #[]
            match location? with
            | some value =>
                match Header.of? "Location" value with
                | .ok header => headers := headers.push header
                | .error error =>
                    throw (IO.userError s!"invalid scripted Location: {reprStr error}")
            | none => pure ()
            pure (.ok
              ({ status := { code := status }, headers := headers, body := body } : Response))
        | .fail message => pure (.error message)
  let transport : Http.Session.Transport String :=
    { send := fun request => do
        requests.modify fun xs => xs.push request
        nextResponse
      openStream? := some fun request => do
        requests.modify fun xs => xs.push request
        match ← nextResponse with
        | .error message => pure (.error (.transport message))
        | .ok response =>
            pure (.ok
              ({ streamId? := pure (some 7)
                 await := pure (.ok response)
                 cancel := pure ()
                 deadline := pure () } : Http.Session.StreamHandle String)) }
  pure { requests := requests, transport := transport }

private structure SessionRecorder where
  starts : IO.Ref (Array Http.Telemetry.ClientStart)
  hopArgs : IO.Ref (Array (Http.Telemetry.HopContext × Request))
  attemptArgs : IO.Ref (Array (Http.Telemetry.AttemptContext × Request))
  attemptObs : IO.Ref (Array Http.Telemetry.AttemptObservation)
  completes : IO.Ref (Array Http.Telemetry.ClientLifecycle)

private def SessionRecorder.new : IO SessionRecorder := do
  pure
    { starts := ← IO.mkRef (#[] : Array Http.Telemetry.ClientStart)
      hopArgs := ← IO.mkRef (#[] : Array (Http.Telemetry.HopContext × Request))
      attemptArgs := ← IO.mkRef (#[] : Array (Http.Telemetry.AttemptContext × Request))
      attemptObs := ← IO.mkRef (#[] : Array Http.Telemetry.AttemptObservation)
      completes := ← IO.mkRef (#[] : Array Http.Telemetry.ClientLifecycle) }

private def SessionRecorder.observer (recorder : SessionRecorder) :
    Http.Telemetry.Observer where
  onClientStart := fun start => recorder.starts.modify fun xs => xs.push start
  prepareHop := fun ctx request => do
    recorder.hopArgs.modify fun xs => xs.push (ctx, request)
    pure #[]
  prepareAttempt := fun ctx request => do
    recorder.attemptArgs.modify fun xs => xs.push (ctx, request)
    pure #[]
  onAttempt := fun observation =>
    recorder.attemptObs.modify fun xs => xs.push observation
  onClientComplete := fun lifecycle =>
    recorder.completes.modify fun xs => xs.push lifecycle

private def recCarries (token : Nat)
    (parent : Option Http.Telemetry.TraceContext)
    (role : Option Http.Telemetry.DestinationRole)
    (recorder : SessionRecorder) : IO Bool := do
  let starts ← recorder.starts.get
  let hops ← recorder.hopArgs.get
  let attempts ← recorder.attemptArgs.get
  let observations ← recorder.attemptObs.get
  let completes ← recorder.completes.get
  pure ((starts.all fun start =>
      start.requestId == token && start.parent == parent &&
        start.destinationRole == role) &&
    (hops.all fun (ctx, _) =>
      ctx.requestId == token && ctx.parent == parent &&
        ctx.destinationRole == role) &&
    (attempts.all fun (ctx, _) =>
      ctx.requestId == token && ctx.parent == parent &&
        ctx.destinationRole == role) &&
    (observations.all fun observation =>
      observation.requestId == token && observation.parent == parent &&
        observation.destinationRole == role) &&
    (completes.all fun lifecycle =>
      lifecycle.requestId == token && lifecycle.parent == parent &&
        lifecycle.destinationRole == role))

private def noInjectedHeaders (request? : Option Request) : Bool :=
  match request? with
  | none => false
  | some request =>
      request.header? "traceparent" == none && request.header? "tracestate" == none

private def mkSession (transport : Http.Session.Transport String)
    (observer : Http.Telemetry.Observer)
    (policy : Http.Policy.Retry.Policy Nat := {})
    (classify : String → Http.Session.RetryClass := fun _ => .permanent)
    (maxRedirects : Nat := 10) : Http.Session.Session String :=
  { config :=
      { classify := classify
        policy := policy
        telemetry := observer }
    transport := transport
    redirectLimits := { maxRedirects := maxRedirects } }

private def mkRequest (method : Method) (path : String)
    (body : ByteArray := .empty) (headers : Array Header := #[]) : Request :=
  { method := method
    url := { scheme := "http", host := "example.invalid", port := some 80, path := path }
    headers := headers
    body := body }

private def requestWithTraceparent (request : Request) (ctx : Otel.SpanContext) :
    IO Request := do
  match Otel.SpanContext.formatTraceparent? ctx with
  | none => throw (IO.userError "expected a valid span context for request headers")
  | some traceparent =>
      let pairs :=
        if ctx.traceState.isEmpty then [("traceparent", traceparent)]
        else [("traceparent", traceparent), ("tracestate", ctx.traceState)]
      let headers ← mkHeaders pairs
      pure { request with headers := headers }

private def checkF5 : IO Bool := do
  let mut ok := true

  -- 1. One client span per logical request through the public session.
  let probe1 ← mkTelemetryProbe
  let obs1 ← observerOn probe1 10_000
  let adapter1 ← ClientAdapter.new obs1
  let scripted1 ← mkScriptedTransport [.respond 200 ("ok".toUTF8)]
  let session1 := mkSession scripted1.transport adapter1.observer
  let req1 := mkRequest .post "/orders" ("abc".toUTF8)
  let result1 ← Http.Session.Session.run session1 req1
  let result1Ok :=
    match result1 with
    | .ok response => response.status.code == 200
    | .error _ => false
  let ctx1 := HttpOtel.clientContext
    { method := .post, url := req1.url, protocol := none }
  let startAttrs1 : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let completeAttrs1 : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    intAttr "http.response.status_code" 200,
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let records1 ← probe1.metricRecords.get
  let metrics1Ok :=
    records1.size == 5 &&
    metricIs records1[0]! "upDownCounter" "http.client.active_requests"
      (some (.int 1)) none startAttrs1 &&
    metricIs records1[1]! "upDownCounter" "http.client.active_requests"
      (some (.int (-1))) none startAttrs1 &&
    metricIs records1[2]! "histogram" "http.client.request.body.size"
      none (some 3.0) completeAttrs1 &&
    metricIs records1[3]! "histogram" "http.client.response.body.size"
      none (some 2.0) completeAttrs1 &&
    metricIs records1[4]! "histogram" "http.client.request.duration"
      none (some 0.5) completeAttrs1
  let start1Ok ← match (← probeSpanStart? probe1 0) with
    | some start =>
        pure (start.name == "HTTP POST" && start.kind == .client &&
          start.parent? == none && start.context.isValid &&
          start.attributes == startAttrs1)
    | none => pure false
  let status1? ← probeSpanStatus? probe1 0
  let endAttrs1 ← probeSpanAttrs probe1 0
  ok := (← report "F5.1-session-one-span"
    (result1Ok && start1Ok && metrics1Ok &&
     (← probe1.spanStarts.get).size == 1 &&
     (← probe1.spanEnds.get) == #[0] &&
     status1? == some ({ code := .ok } : Otel.Status) &&
     endAttrs1.isEmpty &&
     (← probe1.logRecords.get).isEmpty)) && ok
  ok := (← report "F5.1-client-context-mapping"
    (ctx1 == { urlScheme := some "http", serverAddress := some "example.invalid",
               serverPort := some 80 })) && ok
  -- Inert/disabled adapter makes every callback a no-op and injects nothing.
  let probeDis ← mkTelemetryProbe
  let obsDis ← Otel.Observer.withTelemetry probeDis.telemetry
    { enabled := false, slowThresholdMs := 10_000, clock := probeDis.clock }
  let adapterDis ← ClientAdapter.new obsDis
  let scriptedDis ← mkScriptedTransport [.respond 200 ("ok".toUTF8)]
  let sessionDis := mkSession scriptedDis.transport adapterDis.observer
  let resultDis ← Http.Session.Session.run sessionDis (mkRequest .get "/disabled")
  let resultDisOk :=
    match resultDis with
    | .ok response => response.status.code == 200
    | .error _ => false
  let disabledCaptured? := (← scriptedDis.requests.get)[0]?
  let disabledHeadersOk :=
    match disabledCaptured? with
    | some request =>
        request.header? "traceparent" == none && request.header? "tracestate" == none
    | none => false
  let inertHeaders ← mkHeaders
    [("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")]
  let inertReq := mkRequest .get "/inert" .empty inertHeaders
  let inertHop ← adapterDis.observer.prepareHop { hop := 0 } inertReq
  let inertAttempt ← adapterDis.observer.prepareAttempt
    { hop := 0, attempt := 1 } inertReq
  let convenienceInert ← HttpOtel.clientObserver Otel.Observer.inert
  let convenienceHop ← convenienceInert.prepareHop { hop := 0 } inertReq
  ok := (← report "F5.1-inert-disabled-zero-work"
    (resultDisOk && disabledHeadersOk && inertHop.isEmpty &&
     inertAttempt.isEmpty && convenienceHop.isEmpty &&
     (← probeDis.meterCalls.get).isEmpty &&
     (← probeDis.metricRecords.get).isEmpty &&
     (← probeDis.spanStarts.get).isEmpty &&
     (← probeDis.spanEnds.get).isEmpty &&
     (← probeDis.logRecords.get).isEmpty &&
     (← probeDis.monoReads.get) == 0)) && ok

  -- 2. W3C injection on hop 0 / attempt 1 / retry / redirect.
  let probe2 ← mkTelemetryProbe
  let obs2 ← observerOn probe2 10_000
  let adapter2 ← ClientAdapter.new obs2
  let scripted2 ← mkScriptedTransport [.respond 200 ("ok".toUTF8)]
  let session2 := mkSession scripted2.transport adapter2.observer
  let _ ← Http.Session.Session.run session2 (mkRequest .get "/trace")
  let ctx2? ← do
    match (← probeSpanStart? probe2 0) with
    | some start => pure (some start.context)
    | none => pure none
  let captured2? := (← scripted2.requests.get)[0]?
  let injection2Ok :=
    match ctx2?, captured2? with
    | some ctx, some request =>
        Otel.SpanContext.formatTraceparent? ctx == some ((request.header? "traceparent").getD "") &&
        (if ctx.traceState.isEmpty then request.header? "tracestate" == none
         else request.header? "tracestate" == some ctx.traceState) &&
        HttpOtel.extractFromRequest request == some ctx &&
        (match request.header? "traceparent" with
         | some traceparent => Otel.SpanContext.parse? traceparent ctx.traceState == some ctx
         | none => false)
    | _, _ => false
  ok := (← report "F5.2-inject-hop0-attempt1" injection2Ok) && ok
  ok := (← report "F5.2-inject-hop0-no-trace-parent"
    (match captured2? with
     | some request => request.header? "traceparent" != none
     | none => false)) && ok

  -- Retry injects on both attempts and still starts one span with resend count.
  let probe3 ← mkTelemetryProbe
  let obs3 ← observerOn probe3 10_000
  let adapter3 ← ClientAdapter.new obs3
  let scripted3 ← mkScriptedTransport
    [.fail "transient", .respond 200 ("ok".toUTF8)]
  let policy3 : Http.Policy.Retry.Policy Nat :=
    { maxAttempts := 2, initialDelayMs := 0, maxDelayMs := 0 }
  let session3 := mkSession scripted3.transport adapter3.observer policy3
    (fun _ => .retryable)
  let result3 ← Http.Session.Session.run session3 (mkRequest .get "/retry")
  let result3Ok :=
    match result3 with
    | .ok response => response.status.code == 200
    | .error _ => false
  let ctx3? ← do
    match (← probeSpanStart? probe3 0) with
    | some start => pure (some start.context)
    | none => pure none
  let captured3 ← scripted3.requests.get
  let retryInjectionOk :=
    match ctx3? with
    | some ctx =>
        captured3.size == 2 &&
        captured3.all fun request => HttpOtel.extractFromRequest request == some ctx
    | none => false
  let retryEndAttrs3 ← probeSpanAttrs probe3 0
  let records3 ← probe3.metricRecords.get
  let retryAttrs3 : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    intAttr "http.response.status_code" 200,
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let retryMetricsOk :=
    records3.size == 5 &&
    metricIs records3[2]! "histogram" "http.client.request.body.size"
      none (some 0.0) retryAttrs3 &&
    metricIs records3[3]! "histogram" "http.client.response.body.size"
      none (some 2.0) retryAttrs3 &&
    metricIs records3[4]! "histogram" "http.client.request.duration"
      none (some 0.5) retryAttrs3
  ok := (← report "F5.2-inject-retry-attempts"
    (result3Ok && retryInjectionOk && retryMetricsOk &&
     (← probe3.spanStarts.get).size == 1 &&
     (← probe3.spanEnds.get) == #[0])) && ok
  ok := (← report "F5.4-resend-count-positive"
    (retryEndAttrs3 == [intAttr "http.request.resend_count" 1])
    s!"got {reprStr retryEndAttrs3}") && ok

  -- Redirect hop injection and single logical span.
  let probe4 ← mkTelemetryProbe
  let obs4 ← observerOn probe4 10_000
  let adapter4 ← ClientAdapter.new obs4
  let scripted4 ← mkScriptedTransport
    [.respond 302 .empty (some "/next"), .respond 200 ("done".toUTF8)]
  let session4 := mkSession scripted4.transport adapter4.observer
  let result4 ← Http.Session.Session.run session4 (mkRequest .get "/start")
  let result4Ok :=
    match result4 with
    | .ok response => response.status.code == 200
    | .error _ => false
  let ctx4? ← do
    match (← probeSpanStart? probe4 0) with
    | some start => pure (some start.context)
    | none => pure none
  let captured4 ← scripted4.requests.get
  let redirectInjectionOk :=
    match ctx4? with
    | some ctx =>
        captured4.size == 2 &&
        captured4.all fun request => HttpOtel.extractFromRequest request == some ctx
    | none => false
  let redirectPathOk :=
    match captured4[1]? with
    | some request => request.url.path == "/next"
    | none => false
  let redirectEndAttrs4 ← probeSpanAttrs probe4 0
  let records4 ← probe4.metricRecords.get
  let redirectBodyOk :=
    records4.any fun record =>
      record.name == "http.client.response.body.size" &&
        valueEqualsFloat record.value 4.0
  ok := (← report "F5.2-inject-redirect-hop"
    (result4Ok && redirectInjectionOk && redirectPathOk &&
     (← probe4.spanStarts.get).size == 1 &&
     (← probe4.spanEnds.get) == #[0] &&
     redirectEndAttrs4.isEmpty && redirectBodyOk)) && ok
  ok := (← report "F5.4-redirect-single-span-no-resend"
    (redirectEndAttrs4.isEmpty && (← probe4.spanStarts.get).size == 1)) && ok

  -- No injection without a recording entry, disabled, or non-recording.
  let probe5 ← mkTelemetryProbe
  let obs5 ← observerOn probe5 10_000
  let adapter5 ← ClientAdapter.new obs5
  let validTraceparent :=
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let validHeader ← mkHeaders [("traceparent", validTraceparent)]
  let reqWithHeader := mkRequest .get "/none" .empty validHeader
  let noEntryHop ← adapter5.observer.prepareHop { hop := 0 } reqWithHeader
  let noEntryAttempt ← adapter5.observer.prepareAttempt
    { hop := 0, attempt := 1 } reqWithHeader
  let url5 := (mkRequest .get "/none").url
  adapter5.observer.onClientStart { method := .get, url := url5, protocol := none }
  let ctx5? ← do
    match (← probeSpanStart? probe5 0) with
    | some start => pure (some start.context)
    | none => pure none
  let afterCompleteReq ←
    match ctx5? with
    | some ctx => requestWithTraceparent (mkRequest .get "/none") ctx
    | none => pure reqWithHeader
  adapter5.observer.onClientComplete
    { method := .get, url := url5, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  let afterCompleteHop ← adapter5.observer.prepareHop { hop := 1 } afterCompleteReq
  let afterCompleteAttempt ← adapter5.observer.prepareAttempt
    { hop := 0, attempt := 1 } afterCompleteReq
  ok := (← report "F5.2-no-entry-no-injection"
    (noEntryHop.isEmpty && noEntryAttempt.isEmpty &&
     afterCompleteHop.isEmpty && afterCompleteAttempt.isEmpty)) && ok
  let tripwire ← mkTripwire
  let disabledAdapter ← ClientAdapter.new tripwire.observer
  let disabledAdapterHop ← disabledAdapter.observer.prepareHop
    { hop := 0 } reqWithHeader
  let disabledAdapterAttempt ← disabledAdapter.observer.prepareAttempt
    { hop := 0, attempt := 1 } reqWithHeader
  disabledAdapter.observer.onClientStart
    { method := .get, url := url5, protocol := none }
  disabledAdapter.observer.onClientComplete
    { method := .get, url := url5, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  ok := (← report "F5.2-disabled-no-injection"
    (disabledAdapterHop.isEmpty && disabledAdapterAttempt.isEmpty &&
     (← tripwireCalls tripwire) == 0)) && ok

  -- 3. Header-first correlation and TID + method/URL fallback.
  let probe6 ← mkTelemetryProbe
  let obs6 ← observerOn probe6 10_000
  let adapter6 ← ClientAdapter.new obs6
  let urlA := (mkRequest .get "/a").url
  let urlB := (mkRequest .post "/b").url
  adapter6.observer.onClientStart { method := .get, url := urlA, protocol := none }
  adapter6.observer.onClientStart { method := .post, url := urlB, protocol := none }
  let ctxA? ← do
    match (← probeSpanStart? probe6 0) with
    | some start => pure (some start.context)
    | none => pure none
  let ctxB? ← do
    match (← probeSpanStart? probe6 1) with
    | some start => pure (some start.context)
    | none => pure none
  match ctxA?, ctxB? with
  | some ctxA, some ctxB =>
      let headerSelectionReq ← requestWithTraceparent (mkRequest .get "/a") ctxB
      let headerSelection ←
        adapter6.observer.prepareHop { hop := 1 } headerSelectionReq
      let fallbackA ← adapter6.observer.prepareHop { hop := 0 } (mkRequest .get "/a")
      let fallbackAttemptA ← adapter6.observer.prepareAttempt
        { hop := 0, attempt := 1 } (mkRequest .get "/a")
      let fallbackB ← adapter6.observer.prepareHop { hop := 0 } (mkRequest .post "/b")
      let noMatch ← adapter6.observer.prepareHop { hop := 0 } (mkRequest .get "/missing")
      ok := (← report "F5.3-header-first-correlation"
        (headerSelection == HttpOtel.injectHeaders ctxB &&
         headerSelection != HttpOtel.injectHeaders ctxA &&
         HttpOtel.injectHeaders ctxB != HttpOtel.injectHeaders ctxA)) && ok
      ok := (← report "F5.3-tid-method-url-fallback"
        (fallbackA == HttpOtel.injectHeaders ctxA &&
         fallbackAttemptA == HttpOtel.injectHeaders ctxA &&
         fallbackB == HttpOtel.injectHeaders ctxB &&
         noMatch.isEmpty)) && ok
      ok := (← report "F5.3-header-first-distinct-contexts"
        (ctxA.traceId == ctxB.traceId && ctxA.spanId != ctxB.spanId))
  | _, _ =>
      ok := (← report "F5.3-header-first-correlation" false
        "expected two recording client spans") && ok

  -- Same-TID same-method+URL overlap: deterministic oldest matching completion.
  let probe7 ← mkTelemetryProbe
  let obs7 ← observerOn probe7 10_000
  let adapter7 ← ClientAdapter.new obs7
  let overlapUrl := (mkRequest .get "/overlap").url
  adapter7.observer.onClientStart
    { method := .get, url := overlapUrl, protocol := none }
  adapter7.observer.onClientStart
    { method := .get, url := overlapUrl, protocol := none }
  let ctxFirst? ← do
    match (← probeSpanStart? probe7 0) with
    | some start => pure (some start.context)
    | none => pure none
  let ctxSecond? ← do
    match (← probeSpanStart? probe7 1) with
    | some start => pure (some start.context)
    | none => pure none
  match ctxFirst?, ctxSecond? with
  | some _, some ctxSecond =>
      let headerWinsReq ← requestWithTraceparent (mkRequest .get "/overlap") ctxSecond
      let headerWins ← adapter7.observer.prepareHop { hop := 0 } headerWinsReq
      let lifecycle7 : Http.Telemetry.ClientLifecycle :=
        { method := .get, url := overlapUrl, outcome := .response { code := 200 },
          retries := 0, redirects := 0, bytes := {} }
      adapter7.observer.onClientComplete lifecycle7
      let endsAfterFirst ← probe7.spanEnds.get
      adapter7.observer.onClientComplete lifecycle7
      let endsAfterSecond ← probe7.spanEnds.get
      let metricsAfterSecond ← probe7.metricRecords.get
      adapter7.observer.onClientComplete lifecycle7
      let endsAfterThird ← probe7.spanEnds.get
      let metricsAfterThird ← probe7.metricRecords.get
      ok := (← report "F5.3-overlap-header-selected-context"
        (headerWins == HttpOtel.injectHeaders ctxSecond)) && ok
      ok := (← report "F5.3-overlap-oldest-matching-completion"
        (endsAfterFirst == #[0] && endsAfterSecond == #[0, 1] &&
         endsAfterThird == #[0, 1])) && ok
      ok := (← report "F5.4-repeated-completion-no-op"
        (metricsAfterThird.size == metricsAfterSecond.size)) && ok
  | _, _ =>
      ok := (← report "F5.3-overlap-oldest-matching-completion" false
        "expected two recording client spans") && ok

  -- Completion TID fallback with a differing method/URL on the same task.
  let probe8 ← mkTelemetryProbe
  let obs8 ← observerOn probe8 10_000
  let adapter8 ← ClientAdapter.new obs8
  let tidUrl := (mkRequest .get "/tid").url
  adapter8.observer.onClientStart
    { method := .get, url := tidUrl, protocol := none }
  let otherUrl := (mkRequest .head "/different").url
  adapter8.observer.onClientComplete
    { method := .head, url := otherUrl, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  ok := (← report "F5.4-completion-tid-fallback"
    ((← probe8.spanEnds.get) == #[0] &&
     (← probe8.spanStarts.get).size == 1)) && ok

  -- 5. Completion ordering and values.
  let probe9 ← mkTelemetryProbe
  let obs9 ← observerOn probe9 10_000
  let adapter9 ← ClientAdapter.new obs9
  let scripted9 ← mkScriptedTransport [.respond 404 ("oops".toUTF8)]
  let session9 := mkSession scripted9.transport adapter9.observer
  let req9 := mkRequest .post "/orders" ("abc".toUTF8)
  let result9 ← Http.Session.Session.run session9 req9
  let result9Ok :=
    match result9 with
    | .ok response => response.status.code == 404
    | .error _ => false
  let startAttrs9 : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let errorAttrs9 : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    intAttr "http.response.status_code" 404,
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80,
    strAttr "error.type" "404"]
  let records9 ← probe9.metricRecords.get
  let metrics9Ok :=
    records9.size == 5 &&
    metricIs records9[0]! "upDownCounter" "http.client.active_requests"
      (some (.int 1)) none startAttrs9 &&
    metricIs records9[1]! "upDownCounter" "http.client.active_requests"
      (some (.int (-1))) none startAttrs9 &&
    metricIs records9[2]! "histogram" "http.client.request.body.size"
      none (some 3.0) errorAttrs9 &&
    metricIs records9[3]! "histogram" "http.client.response.body.size"
      none (some 4.0) errorAttrs9 &&
    metricIs records9[4]! "histogram" "http.client.request.duration"
      none (some 0.5) errorAttrs9
  let endAttrs9 ← probeSpanAttrs probe9 0
  let status9? ← probeSpanStatus? probe9 0
  ok := (← report "F5.5-completion-ordering-404"
    (result9Ok && metrics9Ok &&
     endAttrs9 == [strAttr "error.type" "404"] &&
     status9? == some ({ code := .ok } : Otel.Status) &&
     (← probe9.logRecords.get).isEmpty)) && ok

  -- Zero-byte bodies are both recorded when recording.
  let probe10 ← mkTelemetryProbe
  let obs10 ← observerOn probe10 10_000
  let adapter10 ← ClientAdapter.new obs10
  let scripted10 ← mkScriptedTransport [.respond 200 .empty]
  let session10 := mkSession scripted10.transport adapter10.observer
  let _ ← Http.Session.Session.run session10 (mkRequest .get "/zero")
  let records10 ← probe10.metricRecords.get
  let zeroBodiesOk :=
    records10.size == 5 &&
    records10[2]!.name == "http.client.request.body.size" &&
    valueEqualsFloat records10[2]!.value 0.0 &&
    records10[3]!.name == "http.client.response.body.size" &&
    valueEqualsFloat records10[3]!.value 0.0 &&
    records10[1]!.name == "http.client.active_requests"
  ok := (← report "F5.5-zero-body-histograms-recorded"
    (zeroBodiesOk && (← probe10.logRecords.get).isEmpty)) && ok

  -- Failure outcome: bounded transport error, error log, raw transport text absent.
  let probe11 ← mkTelemetryProbe
  let obs11 ← observerOn probe11 10_000
  let adapter11 ← ClientAdapter.new obs11
  let scripted11 ← mkScriptedTransport [.fail "raw-transport-secret"]
  let policy11 : Http.Policy.Retry.Policy Nat := { maxAttempts := 1 }
  let session11 := mkSession scripted11.transport adapter11.observer policy11
  let result11 ← Http.Session.Session.run session11 (mkRequest .get "/fail")
  let result11Ok :=
    match result11 with
    | .error (.transport message) => message == "raw-transport-secret"
    | _ => false
  let errorAttrs11 : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80,
    strAttr "error.type" "transport"]
  let records11 ← probe11.metricRecords.get
  let metrics11Ok :=
    records11.size == 5 &&
    records11[0]!.name == "http.client.active_requests" &&
    records11[1]!.name == "http.client.active_requests" &&
    valueEqualsNumber records11[1]!.value (.int (-1)) &&
    metricIs records11[2]! "histogram" "http.client.request.body.size"
      none (some 0.0) errorAttrs11 &&
    metricIs records11[3]! "histogram" "http.client.response.body.size"
      none (some 0.0) errorAttrs11 &&
    metricIs records11[4]! "histogram" "http.client.request.duration"
      none (some 0.5) errorAttrs11
  let endAttrs11 ← probeSpanAttrs probe11 0
  let status11? ← probeSpanStatus? probe11 0
  let logs11 ← probe11.logRecords.get
  let failureLogOk :=
    logs11.size == 1 &&
    logs11[0]!.severityNumber == Otel.Severity.error.number &&
    logs11[0]!.body == .string "request failed" &&
    findAttr? logs11[0]!.attributes "error.type" == some (.string "transport") &&
    findAttr? logs11[0]!.attributes "error.message" == some (.string "transport failure") &&
    findAttr? logs11[0]!.attributes "http.response.status_code" == none
  ok := (← report "F5.5-failure-bounded-mapping-and-log"
    (result11Ok && metrics11Ok &&
     endAttrs11 == [strAttr "error.type" "transport"] &&
     status11? == some ({ code := .error, message := "transport failure" } : Otel.Status) &&
     failureLogOk &&
     !(← probeMentions probe11 "raw-transport-secret") &&
     !(← probeMentions probe11 "secret"))) && ok

  -- 5xx status logs an error and keeps decimal error.type.
  let probe12 ← mkTelemetryProbe
  let obs12 ← observerOn probe12 10_000
  let adapter12 ← ClientAdapter.new obs12
  let scripted12 ← mkScriptedTransport [.respond 503 ("x".toUTF8)]
  let session12 := mkSession scripted12.transport adapter12.observer
  let result12 ← Http.Session.Session.run session12 (mkRequest .get "/fail503")
  let result12Ok :=
    match result12 with
    | .ok response => response.status.code == 503
    | .error _ => false
  let endAttrs12 ← probeSpanAttrs probe12 0
  let status12? ← probeSpanStatus? probe12 0
  let logs12 ← probe12.logRecords.get
  let log12Ok :=
    logs12.size == 1 &&
    logs12[0]!.severityNumber == Otel.Severity.error.number &&
    logs12[0]!.body == .string "request failed" &&
    findAttr? logs12[0]!.attributes "http.response.status_code" == some (.int 503) &&
    findAttr? logs12[0]!.attributes "error.type" == some (.string "503") &&
    findAttr? logs12[0]!.attributes "error.message" == none
  ok := (← report "F5.5-status-503-error-log"
    (result12Ok && endAttrs12 == [strAttr "error.type" "503"] &&
     status12? == some ({ code := .error, message := "" } : Otel.Status) &&
     log12Ok)) && ok

  -- Slow log from endSpan only; callback bytes/retries ignored in favour of lifecycle.
  let probe13 ← mkTelemetryProbe (monoStep := 1_500_000_000)
  let obs13 ← observerOn probe13 1000
  let adapter13 ← ClientAdapter.new obs13
  let url13 := (mkRequest .get "/slow").url
  adapter13.observer.onClientStart
    { method := .get, url := url13, protocol := none }
  adapter13.observer.onAttempt
    { hop := 0, attempt := 1, outcome := .response { code := 200 },
      bytes := { requestBytes := 99, responseBytes := 99 } }
  adapter13.observer.onPayload
    { hop := 0, attempt := 1, direction := .request, bytes := 99 }
  adapter13.observer.onRetry
    { hop := 0, attempt := 1, delayMs := 1, outcome := .failure .timeout }
  adapter13.observer.onRedirect
    { hop := 0, status := { code := 302 }, kind := .followed }
  let beforeCompleteMetrics ← probe13.metricRecords.get
  let beforeCompleteLogs ← probe13.logRecords.get
  let beforeCompleteEnds ← probe13.spanEnds.get
  let nonTerminalOk :=
    beforeCompleteMetrics.size == 1 &&
    beforeCompleteMetrics[0]!.name == "http.client.active_requests" &&
    beforeCompleteLogs.isEmpty && beforeCompleteEnds.isEmpty
  adapter13.observer.onClientComplete
    { method := .get, url := url13, outcome := .response { code := 200 },
      retries := 2, redirects := 1,
      bytes := { requestBytes := 11, responseBytes := 22 } }
  let records13 ← probe13.metricRecords.get
  let completionAttrs13 : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    intAttr "http.response.status_code" 200,
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let completion13Ok :=
    records13.size == 5 &&
    metricIs records13[2]! "histogram" "http.client.request.body.size"
      none (some 11.0) completionAttrs13 &&
    metricIs records13[3]! "histogram" "http.client.response.body.size"
      none (some 22.0) completionAttrs13 &&
    metricIs records13[4]! "histogram" "http.client.request.duration"
      none (some 1.5) completionAttrs13
  let endAttrs13 ← probeSpanAttrs probe13 0
  let logs13 ← probe13.logRecords.get
  let slow13Ok :=
    logs13.size == 1 &&
    logs13[0]!.severityNumber == Otel.Severity.warn.number &&
    logs13[0]!.body == .string "request slow" &&
    findAttr? logs13[0]!.attributes "duration_ms" == some (.double 1500.0)
  ok := (← report "F5.5-callbacks-no-adapter-records"
    (nonTerminalOk && beforeCompleteEnds.isEmpty)) && ok
  ok := (← report "F5.5-lifecycle-bytes-retries-order"
    (completion13Ok &&
     endAttrs13 == [intAttr "http.request.resend_count" 2] &&
     slow13Ok &&
     (← probe13.spanEnds.get) == #[0])) && ok

  -- 6. Inert/disabled and non-recording zero-work.
  let tripwireClient ← mkTripwire
  let adapterTripwire ← ClientAdapter.new tripwireClient.observer
  let tripwireReq ← mkHeaders [("traceparent", validTraceparent)]
  let tripwireRequest := mkRequest .get "/trip" .empty tripwireReq
  let tripHop ← adapterTripwire.observer.prepareHop { hop := 0 } tripwireRequest
  let tripAttempt ← adapterTripwire.observer.prepareAttempt
    { hop := 0, attempt := 1 } tripwireRequest
  adapterTripwire.observer.onClientStart
    { method := .get, url := tripwireRequest.url, protocol := none }
  adapterTripwire.observer.onClientComplete
    { method := .get, url := tripwireRequest.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  ok := (← report "F5.6-disabled-adapter-zero-work"
    (tripHop.isEmpty && tripAttempt.isEmpty &&
     (← tripwireCalls tripwireClient) == 0)) && ok
  let probeNR ← mkTelemetryProbe
  probeNR.nonRecording.set true
  let obsNR ← observerOn probeNR 10_000
  let adapterNR ← ClientAdapter.new obsNR
  let scriptedNR ← mkScriptedTransport [.respond 200 ("ok".toUTF8)]
  let sessionNR := mkSession scriptedNR.transport adapterNR.observer
  let resultNR ← Http.Session.Session.run sessionNR (mkRequest .get "/nonrecording")
  let resultNROk :=
    match resultNR with
    | .ok response => response.status.code == 200
    | .error _ => false
  let capturedNR? := (← scriptedNR.requests.get)[0]?
  let nrHeadersOk :=
    match capturedNR? with
    | some request =>
        request.header? "traceparent" == none && request.header? "tracestate" == none
    | none => false
  let adapterNRDirect ← ClientAdapter.new obsNR
  adapterNRDirect.observer.onClientStart
    { method := .get, url := (mkRequest .get "/nr2").url, protocol := none }
  let nrHop ← adapterNRDirect.observer.prepareHop { hop := 0 } (mkRequest .get "/nr2")
  let nrStarts ← probeNR.spanStarts.get
  let nrMetrics ← probeNR.metricRecords.get
  let nrEnds ← probeNR.spanEnds.get
  let nrAttrs ← probeNR.spanAttributes.get
  let nrStatuses ← probeNR.spanStatuses.get
  let nrLogs ← probeNR.logRecords.get
  let nrReads ← probeNR.monoReads.get
  ok := (← report "F5.6-nonrecording-zero-work"
    (resultNROk && nrHeadersOk && nrHop.isEmpty &&
     nrStarts.size == 2 && nrMetrics.isEmpty && nrEnds.isEmpty &&
     nrAttrs.isEmpty && nrStatuses.isEmpty && nrLogs.isEmpty && nrReads == 0)) && ok

  -- CP-S2-session-token-existing-entry: existing positional Session entries allocate and
  -- carry a nonzero lifecycle token through start, hop, attempt, observation and completion.
  let recRun ← SessionRecorder.new
  let scriptedRun ← mkScriptedStreamTransport [.respond 200 ("ok".toUTF8)]
  let sessionRun := mkSession scriptedRun.transport recRun.observer
  let runRequest := mkRequest .get "/session-token"
  let runResult ← Http.Session.Session.run sessionRun runRequest
  let runResultOk :=
    match runResult with
    | .ok response => response.status.code == 200
    | .error _ => false
  let runStarts ← recRun.starts.get
  let runToken := (runStarts[0]?).map (fun start => start.requestId) |>.getD 0
  let runHops ← recRun.hopArgs.get
  let runAttempts ← recRun.attemptArgs.get
  let runObs ← recRun.attemptObs.get
  let runCompletes ← recRun.completes.get
  let runCarryOk ← recCarries runToken none none recRun
  let runWireOk := noInjectedHeaders (← scriptedRun.requests.get)[0]?
  let runOk :=
    runResultOk && runStarts.size == 1 && runToken != 0 &&
    runHops.size == 1 && runAttempts.size == 1 && runObs.size == 1 &&
    runCompletes.size == 1 && runCarryOk && runWireOk
  let recStream ← SessionRecorder.new
  let scriptedStream ← mkScriptedStreamTransport [.respond 200 ("stream".toUTF8)]
  let sessionStream := mkSession scriptedStream.transport recStream.observer
  let streamRequest := mkRequest .get "/session-stream"
  let streamOpened ← Http.Session.Session.openStream sessionStream streamRequest
  let streamResultOk ←
    match streamOpened with
    | .error _ => pure false
    | .ok handle => do
        let awaited ← handle.await
        pure (match awaited with
          | .ok response => response.status.code == 200 && response.body == "stream".toUTF8
          | .error _ => false)
  let streamStarts ← recStream.starts.get
  let streamToken := (streamStarts[0]?).map (fun start => start.requestId) |>.getD 0
  let streamHops ← recStream.hopArgs.get
  let streamAttempts ← recStream.attemptArgs.get
  let streamObs ← recStream.attemptObs.get
  let streamCompletes ← recStream.completes.get
  let streamCarryOk ← recCarries streamToken none none recStream
  let streamWireOk := noInjectedHeaders (← scriptedStream.requests.get)[0]?
  let streamOk :=
    streamResultOk && streamStarts.size == 1 && streamToken != 0 &&
    streamHops.size == 1 && streamAttempts.size == 1 && streamObs.size == 1 &&
    streamCompletes.size == 1 && streamCarryOk && streamWireOk
  let distinctTokensOk := runToken != 0 && streamToken != 0 && runToken != streamToken
  ok := (← report "CP-S2-session-token-existing-entry"
    (runOk && streamOk && distinctTokensOk)
    s!"runOk={runOk} streamOk={streamOk} distinct={distinctTokensOk} \
       runToken={runToken} streamToken={streamToken} \
       runStarts={runStarts.size} runCompletes={runCompletes.size} \
       streamStarts={streamStarts.size} streamCompletes={streamCompletes.size}") && ok

  -- CP-S2-session-calloptions: additive per-call Session.CallOptions supplies token,
  -- parent and destination role through every Session entry.
  let callParent? := Http.Telemetry.TraceContext.ofParts?
    "55555555555555555555555555555555" "5555555555555555" 1 none
  let callRole? := Http.Telemetry.DestinationRole.of? "storage.read"
  match callParent?, callRole? with
  | some callParent, some callRole => do
      let optionsParentRole : Http.Session.CallOptions :=
        { parent := some callParent, destinationRole := some callRole }
      let recOpt ← SessionRecorder.new
      let scriptedOpt ← mkScriptedStreamTransport [.respond 200 ("ok".toUTF8)]
      let sessionOpt := mkSession scriptedOpt.transport recOpt.observer
      let optResult ← Http.Session.Session.run sessionOpt
        (mkRequest .get "/call-options") optionsParentRole
      let optResultOk :=
        match optResult with
        | .ok response => response.status.code == 200
        | .error _ => false
      let optStarts ← recOpt.starts.get
      let optToken := (optStarts[0]?).map (fun start => start.requestId) |>.getD 0
      let optHops ← recOpt.hopArgs.get
      let optAttempts ← recOpt.attemptArgs.get
      let optObs ← recOpt.attemptObs.get
      let optCompletes ← recOpt.completes.get
      let optCarryOk ← recCarries optToken (some callParent) (some callRole) recOpt
      let optOk :=
        optResultOk && optToken != 0 && optStarts.size == 1 &&
        optHops.size == 1 && optAttempts.size == 1 && optObs.size == 1 &&
        optCompletes.size == 1 && optCarryOk
      -- Some 0 allocates a nonzero token distinct from an earlier allocated token.
      let recZero ← SessionRecorder.new
      let scriptedZero ← mkScriptedStreamTransport [.respond 200 ("ok".toUTF8)]
      let sessionZero := mkSession scriptedZero.transport recZero.observer
      let zeroOptions : Http.Session.CallOptions :=
        { requestId? := some 0, parent := some callParent,
          destinationRole := some callRole }
      let zeroResult ← Http.Session.Session.run sessionZero
        (mkRequest .get "/call-zero") zeroOptions
      let zeroResultOk :=
        match zeroResult with
        | .ok response => response.status.code == 200
        | .error _ => false
      let zeroStarts ← recZero.starts.get
      let zeroToken := (zeroStarts[0]?).map (fun start => start.requestId) |>.getD 0
      let zeroHops ← recZero.hopArgs.get
      let zeroAttempts ← recZero.attemptArgs.get
      let zeroObs ← recZero.attemptObs.get
      let zeroCompletes ← recZero.completes.get
      let zeroCarryOk ← recCarries zeroToken (some callParent) (some callRole) recZero
      let zeroOk :=
        zeroResultOk && zeroToken != 0 && zeroToken != optToken &&
        zeroStarts.size == 1 && zeroHops.size == 1 && zeroAttempts.size == 1 &&
        zeroObs.size == 1 && zeroCompletes.size == 1 && zeroCarryOk
      -- Caller-supplied nonzero token is honored on every record.
      let recSupplied ← SessionRecorder.new
      let scriptedSupplied ← mkScriptedStreamTransport [.respond 200 ("ok".toUTF8)]
      let sessionSupplied := mkSession scriptedSupplied.transport recSupplied.observer
      let suppliedOptions : Http.Session.CallOptions :=
        { requestId? := some 424242, parent := some callParent,
          destinationRole := some callRole }
      let suppliedResult ← Http.Session.Session.run sessionSupplied
        (mkRequest .get "/call-supplied") suppliedOptions
      let suppliedResultOk :=
        match suppliedResult with
        | .ok response => response.status.code == 200
        | .error _ => false
      let suppliedStarts ← recSupplied.starts.get
      let suppliedHops ← recSupplied.hopArgs.get
      let suppliedAttempts ← recSupplied.attemptArgs.get
      let suppliedObs ← recSupplied.attemptObs.get
      let suppliedCompletes ← recSupplied.completes.get
      let suppliedCarryOk ← recCarries 424242 (some callParent) (some callRole) recSupplied
      let suppliedOk :=
        suppliedResultOk && suppliedStarts.size == 1 && suppliedHops.size == 1 &&
        suppliedAttempts.size == 1 && suppliedObs.size == 1 &&
        suppliedCompletes.size == 1 && suppliedCarryOk
      -- Streaming route with caller-supplied token, parent and role.
      let recStreamOpt ← SessionRecorder.new
      let scriptedStreamOpt ← mkScriptedStreamTransport [.respond 200 ("stream".toUTF8)]
      let sessionStreamOpt := mkSession scriptedStreamOpt.transport recStreamOpt.observer
      let streamOptions : Http.Session.CallOptions :=
        { requestId? := some 7777, parent := some callParent,
          destinationRole := some callRole }
      let streamOpenedOpt ← Http.Session.Session.openStream sessionStreamOpt
        (mkRequest .get "/call-stream") streamOptions
      let streamOptResultOk ←
        match streamOpenedOpt with
        | .error _ => pure false
        | .ok handle => do
            let awaited ← handle.await
            pure (match awaited with
              | .ok response => response.status.code == 200
              | .error _ => false)
      let streamOptStarts ← recStreamOpt.starts.get
      let streamOptHops ← recStreamOpt.hopArgs.get
      let streamOptAttempts ← recStreamOpt.attemptArgs.get
      let streamOptObs ← recStreamOpt.attemptObs.get
      let streamOptCompletes ← recStreamOpt.completes.get
      let streamOptCarryOk ← recCarries 7777 (some callParent) (some callRole) recStreamOpt
      let streamOptOk :=
        streamOptResultOk && streamOptStarts.size == 1 && streamOptHops.size == 1 &&
        streamOptAttempts.size == 1 && streamOptObs.size == 1 &&
        streamOptCompletes.size == 1 && streamOptCarryOk
      -- Defaulted source-compatible positional calls and explicit empty options.
      let recDefault ← SessionRecorder.new
      let scriptedDefault ← mkScriptedStreamTransport
        [.respond 200 ("ok".toUTF8), .respond 200 ("stream".toUTF8)]
      let sessionDefault := mkSession scriptedDefault.transport recDefault.observer
      let defaultRun ← Http.Session.Session.run sessionDefault (mkRequest .get "/default-run")
      let defaultRunOk :=
        match defaultRun with
        | .ok response => response.status.code == 200
        | .error _ => false
      let defaultStream ← Http.Session.Session.openStream sessionDefault
        (mkRequest .get "/default-stream")
      let defaultStreamOk ←
        match defaultStream with
        | .error _ => pure false
        | .ok handle => do
            let awaited ← handle.await
            pure (match awaited with
              | .ok response => response.status.code == 200
              | .error _ => false)
      let recEmpty ← SessionRecorder.new
      let scriptedEmpty ← mkScriptedStreamTransport [.respond 200 ("ok".toUTF8)]
      let sessionEmpty := mkSession scriptedEmpty.transport recEmpty.observer
      let emptyResult ← Http.Session.Session.run sessionEmpty
        (mkRequest .get "/call-empty") ({} : Http.Session.CallOptions)
      let emptyResultOk :=
        match emptyResult with
        | .ok response => response.status.code == 200
        | .error _ => false
      let emptyStarts ← recEmpty.starts.get
      let emptyToken := (emptyStarts[0]?).map (fun start => start.requestId) |>.getD 0
      let emptyHops ← recEmpty.hopArgs.get
      let emptyAttempts ← recEmpty.attemptArgs.get
      let emptyObs ← recEmpty.attemptObs.get
      let emptyCompletes ← recEmpty.completes.get
      let emptyCarryOk ← recCarries emptyToken none none recEmpty
      let emptyOk :=
        emptyResultOk && emptyToken != 0 && emptyStarts.size == 1 &&
        emptyHops.size == 1 && emptyAttempts.size == 1 && emptyObs.size == 1 &&
        emptyCompletes.size == 1 && emptyCarryOk
      let okRow := optOk && zeroOk && suppliedOk && streamOptOk &&
        defaultRunOk && defaultStreamOk && emptyOk
      ok := (← report "CP-S2-session-calloptions" okRow
        s!"opt={optOk} zero={zeroOk} supplied={suppliedOk} stream={streamOptOk} \
           defaultRun={defaultRunOk} defaultStream={defaultStreamOk} empty={emptyOk} \
           optToken={optToken} zeroToken={zeroToken}") && ok
  | _, _ =>
      ok := (← report "CP-S2-session-calloptions" false
        "TraceContext.ofParts? or DestinationRole.of? refused a fixture value") && ok

  pure ok

/-! ## F6: H1 generic server adapter and H2 completion adapter -/

private def checkF6 : IO Bool := do
  let mut ok := true

  -- 1. H1 requestId keying, start/complete matching, repeated and unknown no-ops.
  let probe1 ← mkTelemetryProbe
  let obs1 ← observerOn probe1 10_000
  let adapter1 ← ServerAdapter.new obs1 {}
  let start1 : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapter1.onStart start1
  let defaultStartAttrs : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/users/{id}",
    strAttr "url.scheme" "http",
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "1.1",
    strAttr "url.template" "/users/{id}"]
  let defaultCompleteAttrs : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/users/{id}",
    intAttr "http.response.status_code" 200,
    strAttr "url.scheme" "http",
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "1.1",
    strAttr "url.template" "/users/{id}"]
  let start1Ok ← match (← probeSpanStart? probe1 0) with
    | some start =>
        pure (start.name == "GET /users/{id}" && start.kind == .server &&
          start.attributes == defaultStartAttrs)
    | none => pure false
  adapter1.onComplete
    { start := start1,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 2, responseBytes := 3 } } }
  let records1 ← probe1.metricRecords.get
  let metrics1Ok :=
    records1.size == 5 &&
    metricIs records1[0]! "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none defaultStartAttrs &&
    metricIs records1[1]! "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none defaultStartAttrs &&
    metricIs records1[2]! "histogram" "http.server.request.body.size"
      none (some 2.0) defaultCompleteAttrs &&
    metricIs records1[3]! "histogram" "http.server.response.body.size"
      none (some 3.0) defaultCompleteAttrs &&
    metricIs records1[4]! "histogram" "http.server.request.duration"
      none (some 0.5) defaultCompleteAttrs
  ok := (← report "F6.1-h1-start-complete-keyed"
    (start1Ok && metrics1Ok &&
     (← probe1.spanStarts.get).size == 1 &&
     (← probe1.spanEnds.get) == #[0] &&
     (← probe1.logRecords.get).isEmpty)) && ok
  let metricsAfterFirst ← probe1.metricRecords.get
  let endsAfterFirst ← probe1.spanEnds.get
  let start0? := (← probe1.spanStarts.get)[0]?
  let endAttrs1 ← probeSpanAttrs probe1 0
  ok := (← report "F6.1-h1-span-no-error-end"
    (endAttrs1.isEmpty &&
     (match start0? with | some _ => true | none => false))) && ok
  adapter1.onComplete
    { start := start1,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 2, responseBytes := 3 } } }
  let unknownStart : ServerStart :=
    { requestId := 99, method? := some .get,
      routeTemplate? := some { text := "/unknown/{id}" } }
  adapter1.onComplete
    { start := unknownStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/unknown/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  ok := (← report "F6.1-h1-repeated-unknown-completion-no-op"
    ((← probe1.metricRecords.get).size == metricsAfterFirst.size &&
     (← probe1.spanEnds.get) == endsAfterFirst)) && ok
  let start10 : ServerStart :=
    { requestId := 10, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  let start11 : ServerStart :=
    { requestId := 11, method? := some .post,
      routeTemplate? := some { text := "/users/{id}" } }
  adapter1.onStart start10
  adapter1.onStart start11
  adapter1.onComplete
    { start := start11,
      lifecycle :=
        { method := some .post, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  adapter1.onComplete
    { start := start10,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  ok := (← report "F6.1-h1-requestid-matches-span"
    ((← probe1.spanEnds.get) == #[0, 2, 1])) && ok

  -- 2. Parent extraction, typed context and route template; invalid route omitted.
  let probe2 ← mkTelemetryProbe
  let obs2 ← observerOn probe2 10_000
  let options2 : ServerOptions :=
    { scheme := "https", serverAddress? := some "srv.local",
      serverPort? := some 8443, protocolName := "h2c", protocolVersion := "2" }
  let adapter2 ← ServerAdapter.new obs2 options2
  let parentTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let parentTracestate := "rojo=00f067aa0ba902b7"
  let parentCtx? := Otel.SpanContext.parse? parentTraceparent parentTracestate
  let start2 : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/orders/{id}" },
      headers := #[("TraceParent", parentTraceparent), ("TRACESTATE", parentTracestate)] }
  adapter2.onStart start2
  let span2? ← probeSpanStart? probe2 0
  let parentOk :=
    match parentCtx?, span2? with
    | some parent, some start =>
        start.parent? == some parent &&
          start.context.traceId == parent.traceId &&
          start.context.spanId != parent.spanId
    | _, _ => false
  ok := (← report "F6.2-parent-extraction-and-child-relation" parentOk) && ok
  let startAttrs2 : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/orders/{id}",
    strAttr "url.scheme" "https",
    strAttr "server.address" "srv.local",
    intAttr "server.port" 8443,
    strAttr "network.protocol.name" "h2c",
    strAttr "network.protocol.version" "2",
    strAttr "url.template" "/orders/{id}"]
  let start2AttrsOk ← match span2? with
    | some start => pure (start.name == "GET /orders/{id}" &&
        start.attributes == startAttrs2)
    | none => pure false
  ok := (← report "F6.2-server-context-and-template-start" start2AttrsOk) && ok
  adapter2.onComplete
    { start := start2,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/orders/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 4, responseBytes := 5 } } }
  let completeAttrs2 : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/orders/{id}",
    intAttr "http.response.status_code" 200,
    strAttr "url.scheme" "https",
    strAttr "server.address" "srv.local",
    intAttr "server.port" 8443,
    strAttr "network.protocol.name" "h2c",
    strAttr "network.protocol.version" "2",
    strAttr "url.template" "/orders/{id}"]
  let records2 ← probe2.metricRecords.get
  let activeAttrs2Expected : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/orders/{id}",
    strAttr "url.scheme" "https",
    strAttr "server.address" "srv.local",
    intAttr "server.port" 8443,
    strAttr "network.protocol.name" "h2c",
    strAttr "network.protocol.version" "2",
    strAttr "url.template" "/orders/{id}"]
  let metrics2Ok :=
    records2.size == 5 &&
    metricIs records2[1]! "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none activeAttrs2Expected &&
    metricIs records2[2]! "histogram" "http.server.request.body.size"
      none (some 4.0) completeAttrs2 &&
    metricIs records2[3]! "histogram" "http.server.response.body.size"
      none (some 5.0) completeAttrs2 &&
    metricIs records2[4]! "histogram" "http.server.request.duration"
      none (some 0.5) completeAttrs2
  ok := (← report "F6.2-server-metric-context-and-template" metrics2Ok
    s!"got {reprStr (records2.map fun r => (r.name, r.attributes))}") && ok
  let invalidStart2 : ServerStart :=
    { requestId := 2, method? := some .get,
      routeTemplate? := some { text := "/orders/123?token=secret" } }
  adapter2.onStart invalidStart2
  let invalidSpan? ← probeSpanStart? probe2 1
  let invalidStartOk :=
    match invalidSpan? with
    | some start =>
        start.name == "HTTP GET" &&
        start.attributes == [strAttr "http.request.method" "GET",
          strAttr "url.scheme" "https", strAttr "server.address" "srv.local",
          intAttr "server.port" 8443, strAttr "network.protocol.name" "h2c",
          strAttr "network.protocol.version" "2"] &&
        findAttr? start.attributes "http.route" == none &&
        findAttr? start.attributes "url.template" == none
    | none => false
  ok := (← report "F6.2-invalid-route-omitted-start" invalidStartOk) && ok
  adapter2.onComplete
    { start := invalidStart2,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/orders/123?token=secret" },
          outcome := .response { code := 200 }, bytes := {} } }
  let rawMentioned ← probeMentions probe2 "secret"
  let rawPathMentioned ← probeMentions probe2 "/orders/123"
  let records2Tail ← probe2.metricRecords.get
  let invalidMetricsOk :=
    records2Tail.size == 10 &&
    (records2Tail.toList.drop 5).all fun record =>
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none
  ok := (← report "F6.2-invalid-route-omitted-metrics"
    (invalidMetricsOk && !rawMentioned && !rawPathMentioned)) && ok

  -- 3. localContext installs the matching TraceContext, and none for refused/unknown cases.
  let probe3 ← mkTelemetryProbe
  let obs3 ← observerOn probe3 10_000
  let adapter3 ← ServerAdapter.new obs3 {}
  let start3 : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapter3.onStart start3
  let span3? ← probeSpanStart? probe3 0
  let local3? ← adapter3.localContext start3
  let localOk :=
    match span3?, local3? with
    | some start, some loc =>
        let expectedTc := Otel.LeanIn.toTraceContext start.context
        loc.traceContext == expectedTc &&
          loc.traceContext.traceIdHi == start.context.traceId.hi &&
          loc.traceContext.traceIdLo == start.context.traceId.lo &&
          loc.traceContext.spanId == start.context.spanId.value &&
          loc.traceContext.flags == start.context.flags &&
          loc.traceContext.traceState == start.context.traceState &&
          loc.trace == (Otel.SpanContext.formatTraceparent? start.context).getD "" &&
          Otel.LeanIn.spanContextOfLocal loc == start.context
    | _, _ => false
  ok := (← report "F6.3-local-context-equals-span-trace-context" localOk) && ok
  let unknownLocal? ← adapter3.localContext { start3 with requestId := 42 }
  adapter3.onComplete
    { start := start3,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  let afterCompleteLocal? ← adapter3.localContext start3
  let parseStart3 : ServerStart :=
    { requestId := 2, parseRefusal := true, method? := some .get,
      routeTemplate? := some { text := "/users/123" } }
  adapter3.onStart parseStart3
  let parseLocal? ← adapter3.localContext parseStart3
  ok := (← report "F6.3-local-context-none-unknown-complete-parse"
    (optionIsNone unknownLocal? && optionIsNone afterCompleteLocal? &&
     optionIsNone parseLocal?)) && ok
  let adapter3Inert ← ServerAdapter.new Otel.Observer.inert {}
  let inertLocal? ← adapter3Inert.localContext start3
  ok := (← report "F6.3-local-context-none-disabled"
    (optionIsNone inertLocal?)) && ok
  let probeNR ← mkTelemetryProbe
  probeNR.nonRecording.set true
  let obsNR ← observerOn probeNR 10_000
  let adapterNR ← ServerAdapter.new obsNR {}
  adapterNR.onStart start3
  let nrLocal? ← adapterNR.localContext start3
  ok := (← report "F6.3-local-context-none-nonrecording"
    (optionIsNone nrLocal? && (← probeNR.spanStarts.get).size == 1 &&
     (← probeNR.metricRecords.get).isEmpty &&
     (← probeNR.spanEnds.get).isEmpty)) && ok
  let probeUS ← mkTelemetryProbe
  let obsUS ← observerOn probeUS 10_000
  let adapterUS ← ServerAdapter.new obsUS {}
  let unsampledTraceparent :=
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
  let usStart : ServerStart :=
    { requestId := 3, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" },
      headers := #[("traceparent", unsampledTraceparent)] }
  adapterUS.onStart usStart
  let usLocal? ← adapterUS.localContext usStart
  ok := (← report "F6.3-local-context-none-unsampled"
    (optionIsNone usLocal? && (← probeUS.spanStarts.get).isEmpty)) && ok

  -- 4. Parse refusal through H1 regardless of lifecycle outcome.
  let parseOptions : ServerOptions :=
    { scheme := "http", serverAddress? := some "srv.example",
      serverPort? := some 8080, protocolName := "http", protocolVersion := "1.1" }
  let parseOutcomes : List (String × Http.Telemetry.Outcome) := [
    ("response400", .response { code := 400 }),
    ("failureparse", .failure .parse)]
  for (variant, outcome) in parseOutcomes do
    let pProbe ← mkTelemetryProbe
    let pObs ← observerOn pProbe 10_000
    let pAdapter ← ServerAdapter.new pObs parseOptions
    let pStart : ServerStart :=
      { requestId := 1, parseRefusal := true, method? := some .post,
        routeTemplate? := some { text := "/secret?token=abc" },
        headers := #[("X-Raw", "header-secret")] }
    pAdapter.onStart pStart
    pAdapter.onComplete
      { start := pStart,
        lifecycle :=
          { method := some .post, routeTemplate := some { text := "/secret?token=abc" },
            outcome := outcome, bytes := { requestBytes := 4, responseBytes := 6 },
            durationMs := some 9 } }
    let pSpan? ← probeSpanStart? pProbe 0
    let pStartAttrs : Otel.Attributes := [
      strAttr "http.request.method" "_OTHER",
      strAttr "url.scheme" "http",
      strAttr "server.address" "srv.example",
      intAttr "server.port" 8080,
      strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1"]
    let pStartOk :=
      match pSpan? with
      | some start =>
          start.name == "HTTP _OTHER" && start.attributes == pStartAttrs &&
            findAttr? start.attributes "http.route" == none &&
            findAttr? start.attributes "url.template" == none
      | none => false
    let pCompleteAttrs : Otel.Attributes := [
      strAttr "http.request.method" "_OTHER",
      intAttr "http.response.status_code" 400,
      strAttr "url.scheme" "http",
      strAttr "server.address" "srv.example",
      intAttr "server.port" 8080,
      strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1",
      strAttr "error.type" "http.parse_error"]
    let pRecords ← pProbe.metricRecords.get
    let pMetricsOk :=
      pRecords.size == 5 &&
      metricIs pRecords[0]! "upDownCounter" "http.server.active_requests"
        (some (.int 1)) none pStartAttrs &&
      metricIs pRecords[1]! "upDownCounter" "http.server.active_requests"
        (some (.int (-1))) none pStartAttrs &&
      metricIs pRecords[2]! "histogram" "http.server.request.body.size"
        none (some 4.0) pCompleteAttrs &&
      metricIs pRecords[3]! "histogram" "http.server.response.body.size"
        none (some 6.0) pCompleteAttrs &&
      metricIs pRecords[4]! "histogram" "http.server.request.duration"
        none (some 0.5) pCompleteAttrs &&
      pRecords.all fun record =>
        findAttr? record.attributes "http.route" == none &&
        findAttr? record.attributes "url.template" == none
    let pEndAttrs ← probeSpanAttrs pProbe 0
    let pStatus? ← probeSpanStatus? pProbe 0
    let pLogs ← pProbe.logRecords.get
    let pLogAttrs : Otel.Attributes := [
      strAttr "http.request.method" "_OTHER",
      intAttr "http.response.status_code" 400,
      strAttr "url.scheme" "http",
      strAttr "server.address" "srv.example",
      intAttr "server.port" 8080,
      strAttr "network.protocol.name" "http",
      strAttr "network.protocol.version" "1.1",
      strAttr "error.type" "http.parse_error",
      doubleAttr "duration_ms" 500.0,
      strAttr "error.message" "request parse refused"]
    let pLogOk :=
      pLogs.size == 1 &&
      pLogs[0]!.severityNumber == Otel.Severity.error.number &&
      pLogs[0]!.body == .string "request failed" &&
      pLogs[0]!.attributes == pLogAttrs
    let pNoRaw :=
      !(← probeMentions pProbe "secret") &&
      !(← probeMentions pProbe "header-secret") &&
      !(← probeMentions pProbe "/secret")
    ok := (← report s!"F6.4-parse-refusal-{variant}"
      (pStartOk && pMetricsOk &&
       pEndAttrs == [strAttr "error.type" "http.parse_error"] &&
       pStatus? == some ({ code := .error, message := "request parse refused" } : Otel.Status) &&
       pLogOk && pNoRaw &&
       (← pProbe.spanEnds.get) == #[0] &&
       (← pProbe.monoReads.get) == 2)) && ok

  -- 5. H1 ordering, zero bytes, slow and failure logs, decimal statuses.
  let probe5 ← mkTelemetryProbe
  let obs5 ← observerOn probe5 10_000
  let adapter5 ← ServerAdapter.new obs5 {}
  let start5 : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapter5.onStart start5
  adapter5.onComplete
    { start := start5,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 5, responseBytes := 0 } } }
  let records5 ← probe5.metricRecords.get
  let order5Ok :=
    records5.size == 5 &&
    records5[0]!.name == "http.server.active_requests" &&
    records5[1]!.name == "http.server.active_requests" &&
    metricIs records5[2]! "histogram" "http.server.request.body.size"
      none (some 5.0) defaultCompleteAttrs &&
    metricIs records5[3]! "histogram" "http.server.response.body.size"
      none (some 0.0) defaultCompleteAttrs &&
    metricIs records5[4]! "histogram" "http.server.request.duration"
      none (some 0.5) defaultCompleteAttrs
  ok := (← report "F6.5-completion-order-and-zero-response-body"
    (order5Ok && (← probe5.logRecords.get).isEmpty)) && ok
  let start5b : ServerStart :=
    { requestId := 2, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapter5.onStart start5b
  adapter5.onComplete
    { start := start5b,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  let records5b ← probe5.metricRecords.get
  let zeroBothOk :=
    records5b.size == 10 &&
    metricIs records5b[7]! "histogram" "http.server.request.body.size"
      none (some 0.0) defaultCompleteAttrs &&
    metricIs records5b[8]! "histogram" "http.server.response.body.size"
      none (some 0.0) defaultCompleteAttrs
  ok := (← report "F6.5-completion-both-zero-bodies-recorded" zeroBothOk) && ok

  let slowProbe ← mkTelemetryProbe (monoStep := 1_500_000_000)
  let slowObs ← observerOn slowProbe 1000
  let slowAdapter ← ServerAdapter.new slowObs {}
  let slowStart : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  slowAdapter.onStart slowStart
  slowAdapter.onComplete
    { start := slowStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  let slowLogs ← slowProbe.logRecords.get
  let slowOk :=
    slowLogs.size == 1 &&
    slowLogs[0]!.severityNumber == Otel.Severity.warn.number &&
    slowLogs[0]!.body == .string "request slow" &&
    findAttr? slowLogs[0]!.attributes "duration_ms" == some (.double 1500.0)
  let slowRecords ← slowProbe.metricRecords.get
  let slowDurationOk :=
    slowRecords.size == 5 &&
    valueEqualsFloat slowRecords[4]!.value 1.5 &&
    slowRecords[4]!.name == "http.server.request.duration"
  ok := (← report "F6.5-slow-log-and-duration-seconds"
    (slowOk && slowDurationOk)) && ok

  let failProbe ← mkTelemetryProbe
  let failObs ← observerOn failProbe 10_000
  let failAdapter ← ServerAdapter.new failObs {}
  let failStart : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  failAdapter.onStart failStart
  failAdapter.onComplete
    { start := failStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .failure .timeout, bytes := { requestBytes := 2, responseBytes := 3 } } }
  let failAttrs : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/users/{id}",
    strAttr "url.scheme" "http",
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "1.1",
    strAttr "url.template" "/users/{id}"]
  let failBodyAttrs : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/users/{id}",
    strAttr "url.scheme" "http",
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "1.1",
    strAttr "url.template" "/users/{id}",
    strAttr "error.type" "timeout"]
  let failRecords ← failProbe.metricRecords.get
  let failMetricsOk :=
    failRecords.size == 5 &&
    metricIs failRecords[1]! "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none failAttrs &&
    metricIs failRecords[2]! "histogram" "http.server.request.body.size"
      none (some 2.0) failBodyAttrs &&
    metricIs failRecords[3]! "histogram" "http.server.response.body.size"
      none (some 3.0) failBodyAttrs &&
    metricIs failRecords[4]! "histogram" "http.server.request.duration"
      none (some 0.5) failBodyAttrs
  let failEndAttrs ← probeSpanAttrs failProbe 0
  let failStatus? ← probeSpanStatus? failProbe 0
  let failLogs ← failProbe.logRecords.get
  let failLogAttrs : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    strAttr "http.route" "/users/{id}",
    strAttr "url.scheme" "http",
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "1.1",
    strAttr "url.template" "/users/{id}",
    strAttr "error.type" "timeout",
    doubleAttr "duration_ms" 500.0,
    strAttr "error.message" "request timeout"]
  let failLogOk :=
    failLogs.size == 1 &&
    failLogs[0]!.severityNumber == Otel.Severity.error.number &&
    failLogs[0]!.body == .string "request failed" &&
    failLogs[0]!.attributes == failLogAttrs
  ok := (← report "F6.5-failure-bounded-mapping-and-error-log"
    (failMetricsOk &&
     failEndAttrs == [strAttr "error.type" "timeout"] &&
     failStatus? == some ({ code := .error, message := "request timeout" } : Otel.Status) &&
     failLogOk)) && ok

  -- Decimal status mappings for 404 (no error log) and 503 (error log).
  let statusProbe ← mkTelemetryProbe
  let statusObs ← observerOn statusProbe 10_000
  let statusAdapter ← ServerAdapter.new statusObs {}
  let statusStart404 : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  statusAdapter.onStart statusStart404
  statusAdapter.onComplete
    { start := statusStart404,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 404 }, bytes := {} } }
  let status404Attrs ← probeSpanAttrs statusProbe 0
  let status404Status? ← probeSpanStatus? statusProbe 0
  let logs404 ← statusProbe.logRecords.get
  ok := (← report "F6.5-status-404-decimal-no-error-log"
    (status404Attrs == [strAttr "error.type" "404"] &&
     status404Status? == some ({ code := .ok } : Otel.Status) &&
     logs404.isEmpty)) && ok
  let statusStart503 : ServerStart :=
    { requestId := 2, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  statusAdapter.onStart statusStart503
  statusAdapter.onComplete
    { start := statusStart503,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 503 }, bytes := {} } }
  let status503Attrs ← probeSpanAttrs statusProbe 1
  let status503Status? ← probeSpanStatus? statusProbe 1
  let logs503 ← statusProbe.logRecords.get
  let log503 :=
    logs503.size == 1 &&
    logs503[0]!.severityNumber == Otel.Severity.error.number &&
    logs503[0]!.body == .string "request failed" &&
    findAttr? logs503[0]!.attributes "http.response.status_code" == some (.int 503) &&
    findAttr? logs503[0]!.attributes "error.type" == some (.string "503") &&
    findAttr? logs503[0]!.attributes "error.message" == none
  ok := (← report "F6.5-status-503-decimal-error-log"
    (status503Attrs == [strAttr "error.type" "503"] &&
     status503Status? == some ({ code := .error, message := "" } : Otel.Status) &&
     log503)) && ok

  -- 6. Disabled/inert, unsampled parent and non-recording start zero-work.
  let tripwire ← mkTripwire
  let tripAdapter ← ServerAdapter.new tripwire.observer {}
  let tripStart : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/raw/123?secret" } }
  tripAdapter.onStart tripStart
  let tripLocal? ← tripAdapter.localContext tripStart
  tripAdapter.onComplete
    { start := tripStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/raw/123?secret" },
          outcome := .response { code := 200 }, bytes := {} } }
  ok := (← report "F6.6-disabled-adapter-zero-work"
    (optionIsNone tripLocal? && (← tripwireCalls tripwire) == 0)) && ok
  let probeUS ← mkTelemetryProbe
  let obsUS ← observerOn probeUS 10_000
  let adapterUS ← ServerAdapter.new obsUS {}
  let usTraceparent :=
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
  let usStart : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" },
      headers := #[("TraceParent", usTraceparent)] }
  adapterUS.onStart usStart
  let usLocal? ← adapterUS.localContext usStart
  adapterUS.onComplete
    { start := usStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  ok := (← report "F6.6-unsampled-parent-zero-work"
    (optionIsNone usLocal? &&
     (← probeUS.spanStarts.get).isEmpty &&
     (← probeUS.metricRecords.get).isEmpty &&
     (← probeUS.logRecords.get).isEmpty &&
     (← probeUS.spanEnds.get).isEmpty &&
     (← probeUS.spanAttributes.get).isEmpty &&
     (← probeUS.monoReads.get) == 0)) && ok
  let probeNR ← mkTelemetryProbe
  probeNR.nonRecording.set true
  let obsNR ← observerOn probeNR 10_000
  let adapterNR ← ServerAdapter.new obsNR {}
  let nrStart : ServerStart :=
    { requestId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapterNR.onStart nrStart
  let nrLocal? ← adapterNR.localContext nrStart
  adapterNR.onComplete
    { start := nrStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := { requestBytes := 3, responseBytes := 4 } } }
  ok := (← report "F6.6-nonrecording-zero-work"
    (optionIsNone nrLocal? &&
     (← probeNR.spanStarts.get).size == 1 &&
     (← probeNR.metricRecords.get).isEmpty &&
     (← probeNR.logRecords.get).isEmpty &&
     (← probeNR.spanEnds.get).isEmpty &&
     (← probeNR.spanAttributes.get).isEmpty &&
     (← probeNR.spanStatuses.get).isEmpty &&
     (← probeNR.monoReads.get) == 0)) && ok

  -- 7-9. H2 completion-only adapter.
  let h2Probe ← mkTelemetryProbe
  let h2Obs ← observerOn h2Probe 1000
  let h2Options : ServerOptions :=
    { scheme := "https", serverAddress? := some "h2.local",
      serverPort? := some 8443, protocolName := "http", protocolVersion := "2" }
  let h2Adapter := ServerH2Adapter.new h2Obs h2Options
  let h2Lifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .post, routeTemplate := some { text := "/items/{id}" },
      outcome := .response { code := 201 },
      bytes := { requestBytes := 12, responseBytes := 34 }, durationMs := some 1234 }
  h2Adapter.onComplete h2Lifecycle
  let h2ExpectedAttrs : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    strAttr "http.route" "/items/{id}",
    intAttr "http.response.status_code" 201,
    strAttr "url.scheme" "https",
    strAttr "server.address" "h2.local",
    intAttr "server.port" 8443,
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "2",
    strAttr "url.template" "/items/{id}"]
  let h2DurationExpected : Float := (1234.0 : Float) / 1000.0
  let h2Records ← h2Probe.metricRecords.get
  let h2Ok :=
    h2Records.size == 3 &&
    metricIs h2Records[0]! "histogram" "http.server.request.duration"
      none (some h2DurationExpected) h2ExpectedAttrs &&
    metricIs h2Records[1]! "histogram" "http.server.request.body.size"
      none (some 12.0) h2ExpectedAttrs &&
    metricIs h2Records[2]! "histogram" "http.server.response.body.size"
      none (some 34.0) h2ExpectedAttrs &&
    (← h2Probe.spanStarts.get).isEmpty &&
    (← h2Probe.spanEnds.get).isEmpty &&
    (← h2Probe.spanAttributes.get).isEmpty &&
    (← h2Probe.logRecords.get).isEmpty &&
    (← h2Probe.monoReads.get) == 0 &&
    h2Records.all fun record => record.name != "http.server.active_requests"
  ok := (← report "F6.7-h2-request-duration-seconds-and-bodies" h2Ok
    s!"got {reprStr (h2Records.map fun r => (r.name, r.value, r.attributes))}") && ok

  -- Zero bodies, invalid route omitted and status 503 decimal error type.
  let h2Probe2 ← mkTelemetryProbe
  let h2Obs2 ← observerOn h2Probe2 1000
  let h2Adapter2 := ServerH2Adapter.new h2Obs2 h2Options
  let h2Lifecycle2 : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some { text := "/items/123?token=secret" },
      outcome := .response { code := 503 },
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 0 }
  h2Adapter2.onComplete h2Lifecycle2
  let h2Attrs2 : Otel.Attributes := [
    strAttr "http.request.method" "GET",
    intAttr "http.response.status_code" 503,
    strAttr "url.scheme" "https",
    strAttr "server.address" "h2.local",
    intAttr "server.port" 8443,
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "2",
    strAttr "error.type" "503"]
  let h2Records2 ← h2Probe2.metricRecords.get
  let h2ZeroOk :=
    h2Records2.size == 3 &&
    metricIs h2Records2[0]! "histogram" "http.server.request.duration"
      none (some 0.0) h2Attrs2 &&
    metricIs h2Records2[1]! "histogram" "http.server.request.body.size"
      none (some 0.0) h2Attrs2 &&
    metricIs h2Records2[2]! "histogram" "http.server.response.body.size"
      none (some 0.0) h2Attrs2 &&
    h2Records2.all fun record =>
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none
  ok := (← report "F6.7-h2-zero-bodies-invalid-route-status"
    (h2ZeroOk && !(← probeMentions h2Probe2 "secret") &&
     (← h2Probe2.logRecords.get).isEmpty)) && ok

  -- H2 parse refusal lifecycle.
  let h2ParseProbe ← mkTelemetryProbe
  let h2ParseObs ← observerOn h2ParseProbe 10_000
  let h2ParseAdapter := ServerH2Adapter.new h2ParseObs h2Options
  let h2ParseLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := none, routeTemplate := none, outcome := .failure .parse,
      bytes := { requestBytes := 9, responseBytes := 8 }, durationMs := some 1234 }
  h2ParseAdapter.onComplete h2ParseLifecycle
  let h2ParseAttrs : Otel.Attributes := [
    strAttr "http.request.method" "_OTHER",
    intAttr "http.response.status_code" 400,
    strAttr "url.scheme" "https",
    strAttr "server.address" "h2.local",
    intAttr "server.port" 8443,
    strAttr "network.protocol.name" "http",
    strAttr "network.protocol.version" "2",
    strAttr "error.type" "http.parse_error"]
  let h2ParseRecords ← h2ParseProbe.metricRecords.get
  let h2ParseOk :=
    h2ParseRecords.size == 3 &&
    metricIs h2ParseRecords[0]! "histogram" "http.server.request.duration"
      none (some h2DurationExpected) h2ParseAttrs &&
    metricIs h2ParseRecords[1]! "histogram" "http.server.request.body.size"
      none (some 0.0) h2ParseAttrs &&
    metricIs h2ParseRecords[2]! "histogram" "http.server.response.body.size"
      none (some 0.0) h2ParseAttrs &&
    h2ParseRecords.all fun record =>
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none &&
      findAttr? record.attributes "http.request.method" == some (.string "_OTHER") &&
      findAttr? record.attributes "http.response.status_code" == some (.int 400) &&
      findAttr? record.attributes "error.type" == some (.string "http.parse_error")
  ok := (← report "F6.8-h2-parse-refusal" h2ParseOk
    s!"got {reprStr (h2ParseRecords.map fun r => (r.name, r.value, r.attributes))}") && ok
  ok := (← report "F6.8-h2-parse-refusal-no-spans-logs"
    ((← h2ParseProbe.spanStarts.get).isEmpty &&
     (← h2ParseProbe.spanEnds.get).isEmpty &&
     (← h2ParseProbe.logRecords.get).isEmpty &&
     (← h2ParseProbe.monoReads.get) == 0)) && ok

  -- H2 failure lifecycle has no error/slow log even above threshold and no span/active.
  let h2FailProbe ← mkTelemetryProbe
  let h2FailObs ← observerOn h2FailProbe 1000
  let h2FailAdapter := ServerH2Adapter.new h2FailObs h2Options
  let h2FailLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .get, routeTemplate := some { text := "/items/{id}" },
      outcome := .failure .timeout,
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 5000 }
  h2FailAdapter.onComplete h2FailLifecycle
  let h2FailRecords ← h2FailProbe.metricRecords.get
  let h2FailOk :=
    h2FailRecords.size == 3 &&
    h2FailRecords.all (fun record => record.name != "http.server.active_requests") &&
    valueEqualsFloat h2FailRecords[0]!.value 5.0 &&
    findAttr? h2FailRecords[0]!.attributes "error.type" == some (.string "timeout") &&
    findAttr? h2FailRecords[0]!.attributes "http.response.status_code" == none
  ok := (← report "F6.9-h2-no-span-active-or-logs"
    (h2FailOk &&
     (← h2FailProbe.spanStarts.get).isEmpty &&
     (← h2FailProbe.spanEnds.get).isEmpty &&
     (← h2FailProbe.logRecords.get).isEmpty &&
     (← h2FailProbe.monoReads.get) == 0)) && ok

  -- Seam observers fire only onServerComplete.
  let seamProbe ← mkTelemetryProbe
  let seamObs ← observerOn seamProbe 10_000
  let seamAdapter := ServerH2Adapter.new seamObs h2Options
  let seam := seamAdapter.observer
  let seamReq := mkRequest .get "/seam"
  let seamHop ← seam.prepareHop { hop := 0 } seamReq
  let seamAttempt ← seam.prepareAttempt { hop := 0, attempt := 1 } seamReq
  seam.onClientStart { method := .get, url := seamReq.url, protocol := none }
  seam.onAttempt
    { hop := 0, attempt := 1, outcome := .response { code := 200 }, bytes := {} }
  seam.onPayload
    { hop := 0, attempt := 1, direction := .request, bytes := 1 }
  seam.onRetry
    { hop := 0, attempt := 1, delayMs := 1, outcome := .failure .timeout }
  seam.onRedirect
    { hop := 0, status := { code := 302 }, kind := .followed }
  seam.onClientComplete
    { method := .get, url := seamReq.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  let seamMetricsBefore ← seamProbe.metricRecords.get
  let seamStartsBefore ← seamProbe.spanStarts.get
  let seamLogsBefore ← seamProbe.logRecords.get
  let seamBeforeOk :=
    seamHop.isEmpty && seamAttempt.isEmpty &&
    seamMetricsBefore.isEmpty && seamStartsBefore.isEmpty && seamLogsBefore.isEmpty
  seam.onServerComplete h2Lifecycle
  ok := (← report "F6.9-h2-seam-only-on-server-complete"
    (seamBeforeOk && (← seamProbe.metricRecords.get).size == 3 &&
     (← seamProbe.spanStarts.get).isEmpty &&
     (← seamProbe.logRecords.get).isEmpty)) && ok
  let seamProbe2 ← mkTelemetryProbe
  let seamObs2 ← observerOn seamProbe2 10_000
  let seam2 := HttpOtel.serverH2Observer seamObs2 h2Options
  let seam2Hop ← seam2.prepareHop { hop := 0 } seamReq
  seam2.onClientStart { method := .get, url := seamReq.url, protocol := none }
  seam2.onClientComplete
    { method := .get, url := seamReq.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  let seam2BeforeOk := seam2Hop.isEmpty &&
    (← seamProbe2.metricRecords.get).isEmpty
  seam2.onServerComplete h2Lifecycle
  ok := (← report "F6.9-h2-convenience-observer"
    (seam2BeforeOk && (← seamProbe2.metricRecords.get).size == 3)) && ok

  -- Disabled H2 observer performs zero route validation or metric work (tripwire observation).
  let h2Tripwire ← mkTripwire
  let h2TripAdapter := ServerH2Adapter.new h2Tripwire.observer h2Options
  h2TripAdapter.onComplete
    { method := some .get, routeTemplate := some { text := "/raw/123?secret" },
      outcome := .response { code := 200 }, bytes := { requestBytes := 1, responseBytes := 2 },
      durationMs := some 1234 }
  let h2TripwireSeam := h2TripAdapter.observer
  h2TripwireSeam.onServerComplete
    { method := some .get, routeTemplate := some { text := "/raw/123?secret" },
      outcome := .response { code := 200 }, bytes := { requestBytes := 1, responseBytes := 2 },
      durationMs := some 1234 }
  let h2DisabledProbe ← mkTelemetryProbe
  let h2DisabledObs ← Otel.Observer.withTelemetry h2DisabledProbe.telemetry
    { enabled := false, clock := h2DisabledProbe.clock }
  let h2DisabledAdapter := ServerH2Adapter.new h2DisabledObs h2Options
  h2DisabledAdapter.onComplete h2Lifecycle
  ok := (← report "F6.9-h2-disabled-zero-work"
    ((← tripwireCalls h2Tripwire) == 0 &&
     (← h2DisabledProbe.meterCalls.get).isEmpty &&
     (← h2DisabledProbe.metricRecords.get).isEmpty &&
     (← h2DisabledProbe.logRecords.get).isEmpty &&
     (← h2DisabledProbe.spanStarts.get).isEmpty)) && ok

  pure ok

/-! ## F7: full composition with recording OTel handles -/

private def checkF7Full : IO Bool := do
  let mut ok := true
  let probe ← mkTelemetryProbe
  let adapterObserver ← observerOn probe 10_000
  let adapter ← ClientAdapter.new adapterObserver
  let appCounter ← probe.telemetry.meter.counter "app.http.payload.bytes"
    { description := "Application payload bytes", unit := "By" }
  let appHistogram ← probe.telemetry.meter.histogram "app.client.total_bytes"
    { description := "Application terminal bytes", unit := "By" }
  let appGauge ← probe.telemetry.meter.gauge "app.client.status_code"
    { description := "Application terminal status code" }
  let appHeader ← mkHeaders [("X-App-Observer", "app")]
  let appObserver : Http.Telemetry.Observer :=
    { prepareHop := fun _ _ => pure appHeader
      onPayload := fun observation => do
        let direction :=
          match observation.direction with
          | .request => "request"
          | .response => "response"
        appCounter.add observation.bytes.toFloat
          [strAttr "app.direction" direction]
      onClientComplete := fun lifecycle => do
        let total := lifecycle.bytes.requestBytes + lifecycle.bytes.responseBytes
        let statusCode :=
          match lifecycle.outcome with
          | .response status => status.code
          | .failure _ => 0
        let errorType := (HttpOtel.errorType? lifecycle.outcome).getD ""
        appHistogram.record total.toFloat
          [strAttr "app.method" lifecycle.method.toString,
           intAttr "app.status_code" statusCode,
           strAttr "app.error_type" errorType]
        appGauge.recordInt (Int.ofNat statusCode)
          [strAttr "app.method" lifecycle.method.toString]
        Otel.Observer.log adapterObserver .info "application completed"
          [intAttr "app.total_bytes" total, intAttr "app.status_code" statusCode] none }
  let composed := HttpOtel.compose adapter.observer appObserver
  let scripted ← mkScriptedTransport [.respond 200 ("hello".toUTF8)]
  let session := mkSession scripted.transport composed
  let request := mkRequest .post "/orders" ("abc".toUTF8)
  let result ← Http.Session.Session.run session request
  let resultOk :=
    match result with
    | .ok response => response.status.code == 200
    | .error _ => false
  let startAttrs : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let completeAttrs : Otel.Attributes := [
    strAttr "http.request.method" "POST",
    intAttr "http.response.status_code" 200,
    strAttr "url.scheme" "http",
    strAttr "server.address" "example.invalid",
    intAttr "server.port" 80]
  let records ← probe.metricRecords.get
  let expectedSequence :=
    records.size == 9 &&
    metricIs records[0]! "upDownCounter" "http.client.active_requests"
      (some (.int 1)) none startAttrs &&
    metricIs records[1]! "counter" "app.http.payload.bytes"
      (some (.double 3.0)) none [strAttr "app.direction" "request"] &&
    metricIs records[2]! "counter" "app.http.payload.bytes"
      (some (.double 5.0)) none [strAttr "app.direction" "response"] &&
    metricIs records[3]! "upDownCounter" "http.client.active_requests"
      (some (.int (-1))) none startAttrs &&
    metricIs records[4]! "histogram" "http.client.request.body.size"
      none (some 3.0) completeAttrs &&
    metricIs records[5]! "histogram" "http.client.response.body.size"
      none (some 5.0) completeAttrs &&
    metricIs records[6]! "histogram" "http.client.request.duration"
      none (some 0.5) completeAttrs &&
    metricIs records[7]! "histogram" "app.client.total_bytes"
      none (some 8.0) [strAttr "app.method" "POST", intAttr "app.status_code" 200,
        strAttr "app.error_type" ""] &&
    metricIs records[8]! "gauge" "app.client.status_code"
      (some (.int 200)) none [strAttr "app.method" "POST"]
  ok := (← report "F7.1-composed-adapter-and-app-metrics-order"
    (resultOk && expectedSequence &&
     (records.filter fun record => record.name.startsWith "http.").size == 5)
    s!"got {reprStr (records.map fun r => (r.kind, r.name, r.attributes))}") && ok
  let startMatches ← match (← probeSpanStart? probe 0) with
    | some start =>
        pure (start.name == "HTTP POST" && start.kind == .client &&
          start.context.isValid && start.attributes == startAttrs)
    | none => pure false
  let status? ← probeSpanStatus? probe 0
  let endAttrs ← probeSpanAttrs probe 0
  let spanContext? ← do
    match (← probeSpanStart? probe 0) with
    | some start => pure (some start.context)
    | none => pure none
  ok := (← report "F7.1-adapter-span-preserved"
    (startMatches && (← probe.spanStarts.get).size == 1 &&
     (← probe.spanEnds.get) == #[0] &&
     status? == some ({ code := .ok } : Otel.Status) &&
     endAttrs.isEmpty)) && ok
  let logs ← probe.logRecords.get
  let appLogOk :=
    logs.size == 1 &&
    logs[0]!.severityNumber == Otel.Severity.info.number &&
    logs[0]!.body == .string "application completed" &&
    logs[0]!.attributes ==
      [intAttr "app.total_bytes" 8, intAttr "app.status_code" 200] &&
    logs[0]!.spanContext == none
  let meterCalls ← probe.meterCalls.get
  let appInstrumentsOk :=
    meterCalls.any fun call =>
      call.name == "app.http.payload.bytes" && call.kind == "counter" &&
        call.unit == "By" &&
    meterCalls.any fun call =>
      call.name == "app.client.total_bytes" && call.kind == "histogram" &&
        call.unit == "By" &&
    meterCalls.any fun call =>
      call.name == "app.client.status_code" && call.kind == "gauge"
  ok := (← report "F7.2-application-log-and-custom-instruments"
    (appLogOk && appInstrumentsOk)) && ok
  let captured? := (← scripted.requests.get)[0]?
  let capturedOk :=
    match captured?, spanContext? with
    | some captured, some ctx =>
        HttpOtel.extractFromRequest captured == some ctx &&
        captured.header? "X-App-Observer" == some "app"
    | _, _ => false
  ok := (← report "F7.2-application-payload-and-header-forwarded"
    (capturedOk &&
     (records.filter fun record => record.name == "app.http.payload.bytes").size == 2 &&
     (records.filter fun record => record.name == "http.client.request.body.size").size == 1 &&
     (records.filter fun record => record.name == "http.client.response.body.size").size == 1)) && ok

  -- Direct composed prepareHop concatenates adapter headers first, app headers second.
  let directUrl := (mkRequest .get "/compose-header").url
  adapter.observer.onClientStart
    { method := .get, url := directUrl, protocol := none }
  let directSpan? ← do
    match (← probeSpanStart? probe 1) with
    | some start => pure (some start.context)
    | none => pure none
  let directHop ← composed.prepareHop { hop := 0 }
    (mkRequest .get "/compose-header")
  let headerConcatOk :=
    match directSpan? with
    | some ctx => directHop == HttpOtel.injectHeaders ctx ++ appHeader
    | none => false
  ok := (← report "F7.3-compose-header-concatenation"
    headerConcatOk) && ok

  -- Exception propagation from the second observer skips its records.
  let throwProbe ← mkTelemetryProbe
  let throwObs ← observerOn throwProbe 10_000
  let throwAdapter ← ClientAdapter.new throwObs
  let throwMessage := "application payload boom"
  let throwingApp : Http.Telemetry.Observer :=
    { onPayload := fun _ => throw (IO.userError throwMessage) }
  let composedThrow := HttpOtel.compose throwAdapter.observer throwingApp
  let mut caught : Option String := none
  let mut otherError := false
  try
    composedThrow.onPayload
      { hop := 0, attempt := 1, direction := .request, bytes := 1 }
  catch error =>
    match error with
    | .userError message => caught := some message
    | _ => otherError := true
  ok := (← report "F7.3-composed-exception-propagates"
    (caught == some throwMessage && !otherError &&
     (← throwProbe.metricRecords.get).isEmpty &&
     (← throwProbe.spanStarts.get).isEmpty &&
     (← throwProbe.logRecords.get).isEmpty)) && ok

  pure ok

end FocusedContract

unsafe def main : IO Unit := do
  let f1 ← FocusedContract.checkF1
  let f2 ← FocusedContract.checkF2
  let f3 ← FocusedContract.checkF3
  let f5 ← FocusedContract.checkF5
  let f6 ← FocusedContract.checkF6
  let f7 ← FocusedContract.checkF7
  let f7Full ← FocusedContract.checkF7Full
  if f1 && f2 && f3 && f5 && f6 && f7 && f7Full then
    IO.println "http-otel focused contract: all assertions passed"
  else
    throw (IO.userError "http-otel focused contract: at least one assertion failed")

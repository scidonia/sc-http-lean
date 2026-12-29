/-
  Client parenting contract for the `http-otel` package's public client adapter and mapping.

  Actor: an application caller invoking the public `HttpOtel.ClientAdapter` /
  `HttpOtel.clientObserver` `Http.Telemetry.Observer` callbacks with public seam records, and
  calling public `HttpOtel.Mapping.clientContext` with public `Http.Telemetry.ClientStart` values.

  Boundary: public `HttpOtel` observer callbacks and mapping, observed through a scripted
  in-memory `Otel.Observer` probe. No private state, network, external process, clock read or LLM
  is reached.

  Rows:
    CP-S2-parent-map                 client start maps a supplied seam parent into the started
                                     client span's parent span context; absent parent is root.
    CP-S2-token-injection-complete   same-task/same-method/URL requests keyed by requestId token:
                                     W3C injection from the child span, completion by token,
                                     repeated/unknown token no-ops, token-zero legacy fallback.
    CP-S2-role-redaction             destination-role mapping exports only bounded role text;
                                     default mapping and mention detector controls.
    CP-S2-unsampled-inert            disabled, non-recording and unsampled-parent no-work, with
                                     a sampled-parent affirmative control.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build http-otel-client-parenting-contract && lake exe http-otel-client-parenting-contract'
-/
import HttpOtel
import Http.Telemetry
import Http.Value
import Http.Protocol
import Otel.Observer

set_option maxRecDepth 10000

open Http
open HttpOtel

namespace ClientParentingContract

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

private def containsSubstring (haystack needle : String) : Bool :=
  !needle.isEmpty && (haystack.splitOn needle).length > 1

private partial def valueMentions (needle : String) : Otel.Value → Bool
  | .string text => containsSubstring text needle
  | .int value => containsSubstring (toString value) needle
  | .array elems => elems.any (valueMentions needle)
  | .kvlist entries =>
      entries.any fun entry =>
        containsSubstring entry.1 needle || valueMentions needle entry.2
  | _ => false

private def attrsMention (attrs : Otel.Attributes) (needle : String) : Bool :=
  attrs.any fun entry =>
    containsSubstring entry.1 needle || valueMentions needle entry.2

private def findAttr? (attrs : Otel.Attributes) (key : String) : Option Otel.Value :=
  Otel.Attributes.find? attrs key

/-! ## Scripted recording prose -/

private structure SpanStartRecord where
  index : Nat
  name : String
  parent? : Option Otel.SpanContext
  kind : Otel.SpanKind
  attributes : Otel.Attributes
  links : List Otel.Link
  context : Otel.SpanContext

private instance : Inhabited SpanStartRecord :=
  ⟨{ index := 0, name := "", parent? := none, kind := .client,
     attributes := [], links := [], context := Otel.SpanContext.invalid }⟩

private structure MetricRecord where
  kind : String
  name : String
  value : String
  attributes : Otel.Attributes

private instance : Inhabited MetricRecord :=
  ⟨{ kind := "", name := "", value := "", attributes := [] }⟩

private structure Probe where
  observer : Otel.Observer
  spanStarts : IO.Ref (Array SpanStartRecord)
  spanAttributes : IO.Ref (Array (Nat × Otel.Attributes))
  spanStatuses : IO.Ref (Array (Nat × Otel.Status))
  spanEnds : IO.Ref (Array Nat)
  metricRecords : IO.Ref (Array MetricRecord)
  logRecords : IO.Ref (Array Otel.LogRecord)
  monoReads : IO.Ref Nat
  nonRecording : IO.Ref Bool

private def mkProbe (monoStep : Nat := 500_000_000) : IO Probe := do
  let baseTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let baseCtx := (Otel.SpanContext.parse? baseTraceparent "vendor=state").getD
    { traceId := { hi := 1, lo := 2 }
      spanId := { value := 3 }
      flags := 1
      traceState := "vendor=state" }
  let metricRecords ← IO.mkRef (#[] : Array MetricRecord)
  let logRecords ← IO.mkRef (#[] : Array Otel.LogRecord)
  let spanStarts ← IO.mkRef (#[] : Array SpanStartRecord)
  let spanAttributes ← IO.mkRef (#[] : Array (Nat × Otel.Attributes))
  let spanStatuses ← IO.mkRef (#[] : Array (Nat × Otel.Status))
  let spanEnds ← IO.mkRef (#[] : Array Nat)
  let spanSeq ← IO.mkRef (0 : Nat)
  let nonRecording ← IO.mkRef false
  let meter : Otel.Meter :=
    { scope := { name := "http-otel-client-parenting-contract" }
      counter := fun name _ =>
        pure { record := fun _ attrs =>
          metricRecords.modify fun xs =>
            xs.push { kind := "counter", name := name, value := "number", attributes := attrs } }
      upDownCounter := fun name _ =>
        pure { record := fun _ attrs =>
          metricRecords.modify fun xs =>
            xs.push { kind := "upDownCounter", name := name, value := "number",
                      attributes := attrs } }
      gauge := fun name _ =>
        pure { record := fun _ attrs =>
          metricRecords.modify fun xs =>
            xs.push { kind := "gauge", name := name, value := "number", attributes := attrs } }
      histogram := fun name _ =>
        pure { record := fun _ attrs =>
          metricRecords.modify fun xs =>
            xs.push { kind := "histogram", name := name, value := "float", attributes := attrs } } }
  let logQueue : Otel.ExportQueue Otel.LogRecord :=
    { enqueue := fun record => do
        logRecords.modify fun xs => xs.push record
        pure true
      flush := pure ()
      shutdown := pure ()
      stats := pure ({} : Otel.ExportQueueStats) }
  let logger : Otel.Logger :=
    { scope := { name := "http-otel-client-parenting-contract" }
      resource := {}
      clock := Otel.Clock.fixed 1000
      queue := some logQueue }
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
              | some parent => if parent.isValid then parent.traceId else baseCtx.traceId
              | none => baseCtx.traceId
            let state :=
              match parent? with
              | some parent =>
                  if parent.traceState.isEmpty then "vendor=state" else parent.traceState
              | none => "vendor=state"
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
  let observer ← Otel.Observer.withTelemetry telemetry
    { slowThresholdMs := 1000, clock := clock }
  pure
    { observer := observer
      spanStarts := spanStarts
      spanAttributes := spanAttributes
      spanStatuses := spanStatuses
      spanEnds := spanEnds
      metricRecords := metricRecords
      logRecords := logRecords
      monoReads := monoReads
      nonRecording := nonRecording }

private def probeMentions (probe : Probe) (needle : String) : IO Bool := do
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

private structure DisabledTripwire where
  observer : Otel.Observer
  calls : IO.Ref Nat

private def mkDisabledTripwire : IO DisabledTripwire := do
  let calls ← IO.mkRef (0 : Nat)
  let bump := calls.modify fun n => n + 1
  let observer : Otel.Observer :=
    { enabled := false
      startServerSpanImpl := fun _ => do bump; pure Otel.Observer.ObserverSpan.inert
      startClientSpanImpl := fun _ => do bump; pure Otel.Observer.ObserverSpan.inert
      recordMetricImpl := fun _ => bump
      logImpl := fun _ _ _ _ => bump }
  pure { observer := observer, calls := calls }

/-! ## Fixture helpers -/

private def fixtureUrl (path : String) : Http.Url :=
  { scheme := "http", host := "example.invalid", port := some 80, path := path }

private def fixtureRequest (method : Method) (path : String) : Http.Request :=
  { method := method, url := fixtureUrl path }

private def mkHeader (name value : String) : IO Http.Header := do
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error => throw (IO.userError s!"invalid fixture header {name}: {reprStr error}")

private def requestWithParent (request : Http.Request)
    (ctx : Otel.SpanContext) : IO Http.Request := do
  match Otel.SpanContext.formatTraceparent? ctx with
  | none => throw (IO.userError "expected a valid parent span context for request headers")
  | some traceparent => do
      let headers ←
        if ctx.traceState.isEmpty then
          pure #[← mkHeader "traceparent" traceparent]
        else do
          let tp ← mkHeader "traceparent" traceparent
          let ts ← mkHeader "tracestate" ctx.traceState
          pure #[tp, ts]
      pure { request with headers := headers }

private def mappedParent? (ctx : Http.Telemetry.TraceContext) :
    Option Otel.SpanContext :=
  Otel.SpanContext.parse? (Http.Telemetry.TraceContext.format ctx)
    (ctx.traceState.getD "")

/-! ## CP-S2-parent-map -/

private def checkParentMap : IO Bool := do
  let mut ok := true
  let parent1? := Http.Telemetry.TraceContext.ofParts?
    "11111111111111111111111111111111" "1111111111111111" 1 (some "vendor=state")
  let parent2? := Http.Telemetry.TraceContext.ofParts?
    "22222222222222222222222222222222" "2222222222222222" 1 none
  match parent1?, parent2? with
  | some parent1, some parent2 => do
      let expected1? := mappedParent? parent1
      let expected2? := mappedParent? parent2
      match expected1?, expected2? with
      | some expected1, some expected2 => do
          let probe1 ← mkProbe
          let adapter1 ← ClientAdapter.new probe1.observer
          adapter1.observer.onClientStart
            { method := .post, url := fixtureUrl "/orders", protocol := some .http2,
              requestId := 1001, parent := some parent1 }
          let starts1 ← probe1.spanStarts.get
          let start1Ok :=
            starts1.size == 1 &&
            starts1[0]!.parent? == some expected1 &&
            starts1[0]!.context.traceId == expected1.traceId &&
            starts1[0]!.context.spanId != expected1.spanId &&
            starts1[0]!.context.isValid &&
            starts1[0]!.context.traceState == expected1.traceState
          let probe2 ← mkProbe
          let adapter2 ← ClientAdapter.new probe2.observer
          adapter2.observer.onClientStart
            { method := .get, url := fixtureUrl "/second", protocol := none,
              requestId := 1002, parent := some parent2 }
          let starts2 ← probe2.spanStarts.get
          let start2Ok :=
            starts2.size == 1 &&
            starts2[0]!.parent? == some expected2 &&
            starts2[0]!.context.traceId == expected2.traceId &&
            starts2[0]!.context.spanId != expected2.spanId &&
            expected2.traceState.isEmpty
          let probeRoot ← mkProbe
          let adapterRoot ← ClientAdapter.new probeRoot.observer
          adapterRoot.observer.onClientStart
            { method := .get, url := fixtureUrl "/root", protocol := none,
              requestId := 1003, parent := none }
          let startsRoot ← probeRoot.spanStarts.get
          let rootOk :=
            startsRoot.size == 1 &&
            startsRoot[0]!.parent? == none &&
            startsRoot[0]!.context.isValid
          let okRow := start1Ok && start2Ok && rootOk
          ok := (← report "CP-S2-parent-map" okRow
            s!"start1Ok={start1Ok} start2Ok={start2Ok} rootOk={rootOk} \
               starts1={reprStr (starts1.map fun s => s.parent?)}") && ok
      | _, _ =>
          ok := (← report "CP-S2-parent-map" false
            "the pinned W3C parser refused a fixture parent") && ok
  | _, _ =>
      ok := (← report "CP-S2-parent-map" false
        "TraceContext.ofParts? refused a fixture parent") && ok
  pure ok

/-! ## CP-S2-token-injection-complete -/

private def checkTokenInjectionComplete : IO Bool := do
  let mut ok := true
  let parentA? := Http.Telemetry.TraceContext.ofParts?
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" "aaaaaaaaaaaaaaaa" 1 none
  let parentB? := Http.Telemetry.TraceContext.ofParts?
    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" "bbbbbbbbbbbbbbbb" 1 none
  match parentA?, parentB? with
  | some parentA, some parentB => do
      let parentCtxA? := mappedParent? parentA
      match parentCtxA? with
      | none =>
          ok := (← report "CP-S2-token-injection-complete" false
            "the pinned W3C parser refused fixture parent A") && ok
      | some parentCtxA => do
          let probe ← mkProbe
          let adapter ← ClientAdapter.new probe.observer
          let request := fixtureRequest .get "/shared"
          let sharedUrl := request.url
          adapter.observer.onClientStart
            { method := .get, url := sharedUrl, protocol := none,
              requestId := 1001, parent := some parentA }
          adapter.observer.onClientStart
            { method := .get, url := sharedUrl, protocol := none,
              requestId := 1002, parent := some parentB }
          let starts ← probe.spanStarts.get
          match starts[0]?, starts[1]? with
          | some startA, some startB => do
              let ctxA := startA.context
              let ctxB := startB.context
              let distinctOk :=
                starts.size == 2 && ctxA.spanId != ctxB.spanId &&
                ctxA.traceId == parentCtxA.traceId
              let requestWithUpstream ← requestWithParent request parentCtxA
              let hopA ← adapter.observer.prepareHop
                { hop := 0, requestId := 1001 } requestWithUpstream
              let attemptA ← adapter.observer.prepareAttempt
                { hop := 0, attempt := 1, requestId := 1001 } requestWithUpstream
              let hopB ← adapter.observer.prepareHop
                { hop := 0, requestId := 1002 } requestWithUpstream
              let attemptB ← adapter.observer.prepareAttempt
                { hop := 0, attempt := 1, requestId := 1002 } requestWithUpstream
              let injectA := HttpOtel.injectHeaders ctxA
              let injectB := HttpOtel.injectHeaders ctxB
              let injectParent := HttpOtel.injectHeaders parentCtxA
              let injectionOk :=
                hopA == injectA && attemptA == injectA &&
                hopB == injectB && attemptB == injectB &&
                injectA != injectB && injectA != injectParent &&
                hopA != injectParent && hopB != injectParent
              let metricsBeforeComplete ← probe.metricRecords.get
              let lifecycleB : Http.Telemetry.ClientLifecycle :=
                { method := .get, url := sharedUrl, outcome := .response { code := 200 },
                  retries := 0, redirects := 0, bytes := {}, requestId := 1002 }
              adapter.observer.onClientComplete lifecycleB
              let endsAfterB ← probe.spanEnds.get
              let metricsAfterB ← probe.metricRecords.get
              let hopAStill ← adapter.observer.prepareHop
                { hop := 0, requestId := 1001 } requestWithUpstream
              let hopBafter ← adapter.observer.prepareHop
                { hop := 0, requestId := 1002 } requestWithUpstream
              let metricsShapeOk :=
                metricsAfterB.size > metricsBeforeComplete.size &&
                metricsAfterB.any fun record =>
                  record.name == "http.client.response.body.size" &&
                  findAttr? record.attributes "http.request.method" == some (.string "GET") &&
                  findAttr? record.attributes "http.response.status_code" ==
                    some (.int 200) &&
                  findAttr? record.attributes "server.address" ==
                    some (.string "example.invalid")
              adapter.observer.onClientComplete lifecycleB
              let endsAfterRepeatB ← probe.spanEnds.get
              let metricsAfterRepeatB ← probe.metricRecords.get
              let unknownLifecycle : Http.Telemetry.ClientLifecycle :=
                { method := .get, url := sharedUrl, outcome := .response { code := 200 },
                  retries := 0, redirects := 0, bytes := {}, requestId := 1003 }
              adapter.observer.onClientComplete unknownLifecycle
              let endsAfterUnknown ← probe.spanEnds.get
              let metricsAfterUnknown ← probe.metricRecords.get
              let lifecycleA : Http.Telemetry.ClientLifecycle :=
                { method := .get, url := sharedUrl, outcome := .response { code := 200 },
                  retries := 0, redirects := 0, bytes := {}, requestId := 1001 }
              adapter.observer.onClientComplete lifecycleA
              let endsAfterA ← probe.spanEnds.get
              adapter.observer.onClientComplete lifecycleA
              let endsAfterRepeatA ← probe.spanEnds.get
              let hopAAfter ← adapter.observer.prepareHop
                { hop := 0, requestId := 1001 } requestWithUpstream
              let completionOk :=
                endsAfterB == #[1] &&
                hopAStill == injectA && hopBafter.isEmpty &&
                endsAfterRepeatB == #[1] &&
                metricsAfterRepeatB.size == metricsAfterB.size &&
                endsAfterUnknown == #[1] &&
                metricsAfterUnknown.size == metricsAfterB.size &&
                endsAfterA == #[1, 0] &&
                endsAfterRepeatA == #[1, 0] &&
                hopAAfter.isEmpty
              -- Token-zero legacy fallback: entries keyed by tid/method/URL still inject.
              let probeLegacy ← mkProbe
              let adapterLegacy ← ClientAdapter.new probeLegacy.observer
              let legacyRequest := fixtureRequest .get "/legacy"
              adapterLegacy.observer.onClientStart
                { method := .get, url := legacyRequest.url, protocol := none }
              let legacyStarts ← probeLegacy.spanStarts.get
              let legacyOk ←
                match legacyStarts[0]? with
                | some start =>
                    let expected := HttpOtel.injectHeaders start.context
                    let hop ← adapterLegacy.observer.prepareHop { hop := 0 } legacyRequest
                    let attempt ← adapterLegacy.observer.prepareAttempt
                      { hop := 0, attempt := 1 } legacyRequest
                    pure (hop == expected && attempt == expected && !expected.isEmpty)
                | none => pure false
              let okRow := distinctOk && injectionOk && metricsShapeOk && completionOk &&
                legacyOk
              ok := (← report "CP-S2-token-injection-complete" okRow
                s!"distinct={distinctOk} injection={injectionOk} metricsShape={metricsShapeOk} \
                   completion={completionOk} legacy={legacyOk} endsAfterB={reprStr endsAfterB} \
                   endsAfterA={reprStr endsAfterA}") && ok
          | _, _ =>
              ok := (← report "CP-S2-token-injection-complete" false
                s!"expected two recording spans, got {starts.size}") && ok
  | _, _ =>
      ok := (← report "CP-S2-token-injection-complete" false
        "TraceContext.ofParts? refused a fixture parent") && ok
  pure ok

/-! ## CP-S2-role-redaction -/

private def checkRoleRedaction : IO Bool := do
  let mut ok := true
  let role? := Http.Telemetry.DestinationRole.of? "storage.read"
  match role? with
  | none =>
      ok := (← report "CP-S2-role-redaction" false
        "DestinationRole.of? refused the fixture role") && ok
  | some role => do
      let url : Http.Url :=
        { scheme := "https", host := "secret-host.example", port := some 8443,
          path := "/private/signed", query := Http.Query.raw "token=SECRET" }
      let expectedRole : Otel.Observer.HttpContext :=
        { urlScheme := none, serverAddress := some role.text, serverPort := none,
          networkProtocolName := some "http", networkProtocolVersion := some "2",
          urlTemplate := none }
      let expectedRoleNoProtocol : Otel.Observer.HttpContext :=
        { urlScheme := none, serverAddress := some role.text, serverPort := none,
          networkProtocolName := none, networkProtocolVersion := none,
          urlTemplate := none }
      let expectedDefault : Otel.Observer.HttpContext :=
        { urlScheme := some "https", serverAddress := some "secret-host.example",
          serverPort := some 8443, networkProtocolName := some "http",
          networkProtocolVersion := some "2", urlTemplate := none }
      let roleStart : Http.Telemetry.ClientStart :=
        { method := .get, url := url, protocol := some .http2,
          requestId := 1001, destinationRole := some role }
      let roleContextOk := HttpOtel.clientContext roleStart == expectedRole
      let roleNoProtocolStart : Http.Telemetry.ClientStart :=
        { method := .get, url := url, protocol := none,
          requestId := 1002, destinationRole := some role }
      let roleNoProtocolOk :=
        HttpOtel.clientContext roleNoProtocolStart == expectedRoleNoProtocol
      let defaultStart : Http.Telemetry.ClientStart :=
        { method := .get, url := url, protocol := some .http2, requestId := 1003 }
      let defaultContextOk := HttpOtel.clientContext defaultStart == expectedDefault
      -- Probe the role request over a recording observer.
      let probe ← mkProbe
      let adapter ← ClientAdapter.new probe.observer
      adapter.observer.onClientStart roleStart
      adapter.observer.onClientComplete
        { method := .get, url := url, outcome := .response { code := 200 },
          retries := 0, redirects := 0, bytes := {}, requestId := 1001 }
      let needles : List String :=
        ["secret-host.example", "8443", "/private/signed", "token=SECRET", "SECRET", "signed"]
      let mut roleNoMention := true
      for needle in needles do
        let hit ← probeMentions probe needle
        if hit then roleNoMention := false
      let starts ← probe.spanStarts.get
      let attrsRedactedOk :=
        match starts[0]? with
        | some start =>
            findAttr? start.attributes "server.address" == some (.string role.text) &&
            findAttr? start.attributes "url.scheme" == none &&
            findAttr? start.attributes "server.port" == none &&
            findAttr? start.attributes "url.template" == none &&
            findAttr? start.attributes "network.protocol.name" == some (.string "http") &&
            findAttr? start.attributes "network.protocol.version" == some (.string "2")
        | none => false
      -- Affirmative detector control: constructed attributes mentioning each needle.
      let controlAttrs : Otel.Attributes :=
        [("seed.host", .string "secret-host.example"),
         ("seed.port", .string "8443"),
         ("seed.path", .string "/private/signed"),
         ("seed.query", .string "token=SECRET")]
      let mut detectorSees := true
      for needle in needles do
        if !attrsMention controlAttrs needle then detectorSees := false
      -- Default mapping control through the same probe detector.
      let probeDefault ← mkProbe
      let adapterDefault ← ClientAdapter.new probeDefault.observer
      adapterDefault.observer.onClientStart
        { method := .get, url := url, protocol := some .http2, requestId := 1003 }
      adapterDefault.observer.onClientComplete
        { method := .get, url := url, outcome := .response { code := 200 },
          retries := 0, redirects := 0, bytes := {}, requestId := 1003 }
      let defaultMentionsHost ← probeMentions probeDefault "secret-host.example"
      let defaultMentionsPort ← probeMentions probeDefault "8443"
      let okRow := roleContextOk && roleNoProtocolOk && defaultContextOk &&
        roleNoMention && attrsRedactedOk && detectorSees &&
        defaultMentionsHost && defaultMentionsPort
      ok := (← report "CP-S2-role-redaction" okRow
        s!"roleContext={roleContextOk} roleNoProtocol={roleNoProtocolOk} \
           defaultContext={defaultContextOk} noMention={roleNoMention} \
           attrsRedacted={attrsRedactedOk} detectorSees={detectorSees} \
           defaultHost={defaultMentionsHost} defaultPort={defaultMentionsPort}") && ok
  pure ok

/-! ## CP-S2-unsampled-inert -/

private def checkUnsampledInert : IO Bool := do
  let mut ok := true
  -- Disabled observer control: zero work and no injection.
  let tripwire ← mkDisabledTripwire
  let disabledAdapter ← ClientAdapter.new tripwire.observer
  let disabledRequest := fixtureRequest .get "/disabled"
  let disabledHop ← disabledAdapter.observer.prepareHop { hop := 0 } disabledRequest
  let disabledAttempt ← disabledAdapter.observer.prepareAttempt
    { hop := 0, attempt := 1 } disabledRequest
  disabledAdapter.observer.onClientStart
    { method := .get, url := disabledRequest.url, protocol := none, requestId := 2001 }
  disabledAdapter.observer.onClientComplete
    { method := .get, url := disabledRequest.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {}, requestId := 2001 }
  let disabledCalls ← tripwire.calls.get
  let disabledOk :=
    disabledHop.isEmpty && disabledAttempt.isEmpty && disabledCalls == 0
  -- Unsampled parent: recorded work must be absent.
  let unsampled? := Http.Telemetry.TraceContext.ofParts?
    "33333333333333333333333333333333" "3333333333333333" 0 none
  match unsampled? with
  | none =>
      ok := (← report "CP-S2-unsampled-inert" false
        "TraceContext.ofParts? refused the unsampled fixture parent") && ok
  | some unsampled => do
      let expectedSpanParent? := mappedParent? unsampled
      match expectedSpanParent? with
      | none =>
          ok := (← report "CP-S2-unsampled-inert" false
            "the pinned W3C parser refused the unsampled parent") && ok
      | some expectedSpanParent => do
          let probe ← mkProbe
          let gateIsUnsampled :=
            unsampled.traceFlags == 0 &&
            Otel.Observer.gate probe.observer (some expectedSpanParent) == .unsampled
          let adapter ← ClientAdapter.new probe.observer
          let unsampledRequest := fixtureRequest .get "/unsampled"
          adapter.observer.onClientStart
            { method := .get, url := unsampledRequest.url, protocol := none,
              requestId := 2002, parent := some unsampled }
          let unsampledHop ← adapter.observer.prepareHop
            { hop := 0, requestId := 2002 } unsampledRequest
          let unsampledAttempt ← adapter.observer.prepareAttempt
            { hop := 0, attempt := 1, requestId := 2002 } unsampledRequest
          adapter.observer.onClientComplete
            { method := .get, url := unsampledRequest.url,
              outcome := .response { code := 200 },
              retries := 0, redirects := 0, bytes := {}, requestId := 2002 }
          let unsampledOk :=
            gateIsUnsampled &&
            (← probe.spanStarts.get).isEmpty &&
            (← probe.metricRecords.get).isEmpty &&
            (← probe.logRecords.get).isEmpty &&
            (← probe.spanEnds.get).isEmpty &&
            (← probe.monoReads.get) == 0 &&
            unsampledHop.isEmpty && unsampledAttempt.isEmpty
          -- Sampled-parent affirmative control through the same callbacks.
          let sampled? := Http.Telemetry.TraceContext.ofParts?
            "44444444444444444444444444444444" "4444444444444444" 1 none
          let sampledOk ←
            match sampled? with
            | none => pure false
            | some sampled => do
                let probeS ← mkProbe
                let adapterS ← ClientAdapter.new probeS.observer
                let sampledRequest := fixtureRequest .get "/sampled"
                adapterS.observer.onClientStart
                  { method := .get, url := sampledRequest.url, protocol := none,
                    requestId := 2003, parent := some sampled }
                let startsS ← probeS.spanStarts.get
                match startsS[0]? with
                | none => pure false
                | some startS => do
                    let injected ← adapterS.observer.prepareHop
                      { hop := 0, requestId := 2003 } sampledRequest
                    adapterS.observer.onClientComplete
                      { method := .get, url := sampledRequest.url,
                        outcome := .response { code := 200 },
                        retries := 0, redirects := 0, bytes := {},
                        requestId := 2003 }
                    let activeCount :=
                      (← probeS.metricRecords.get).filter fun record =>
                        record.name == "http.client.active_requests"
                    pure (startsS.size == 1 &&
                      injected == HttpOtel.injectHeaders startS.context &&
                      !injected.isEmpty &&
                      activeCount.size >= 1 &&
                      (← probeS.spanEnds.get) == #[0])
          -- Non-recording observer control: no entry, metric, end, attribute or log work.
          let probeNR ← mkProbe
          probeNR.nonRecording.set true
          let adapterNR ← ClientAdapter.new probeNR.observer
          let nrRequest := fixtureRequest .get "/nonrecording"
          adapterNR.observer.onClientStart
            { method := .get, url := nrRequest.url, protocol := none, requestId := 2004 }
          let nrHop ← adapterNR.observer.prepareHop
            { hop := 0, requestId := 2004 } nrRequest
          let nrAttempt ← adapterNR.observer.prepareAttempt
            { hop := 0, attempt := 1, requestId := 2004 } nrRequest
          adapterNR.observer.onClientComplete
            { method := .get, url := nrRequest.url, outcome := .response { code := 200 },
              retries := 0, redirects := 0, bytes := {}, requestId := 2004 }
          let nonRecordingOk :=
            nrHop.isEmpty && nrAttempt.isEmpty &&
            (← probeNR.metricRecords.get).isEmpty &&
            (← probeNR.spanEnds.get).isEmpty &&
            (← probeNR.spanAttributes.get).isEmpty &&
            (← probeNR.spanStatuses.get).isEmpty &&
            (← probeNR.logRecords.get).isEmpty &&
            (← probeNR.monoReads.get) == 0
          let okRow := disabledOk && unsampledOk && sampledOk && nonRecordingOk
          ok := (← report "CP-S2-unsampled-inert" okRow
            s!"disabled={disabledOk} unsampled={unsampledOk} sampled={sampledOk} \
               nonRecording={nonRecordingOk}") && ok
  pure ok

end ClientParentingContract

unsafe def main : IO Unit := do
  let a ← ClientParentingContract.checkParentMap
  let b ← ClientParentingContract.checkTokenInjectionComplete
  let c ← ClientParentingContract.checkRoleRedaction
  let d ← ClientParentingContract.checkUnsampledInert
  if a && b && c && d then
    IO.println "http-otel client parenting contract: all assertions passed"
  else
    throw (IO.userError "http-otel client parenting contract: at least one assertion failed")

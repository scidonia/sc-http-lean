/-
  Behavior contract for the `http-otel` HTTP/2 server start-based adapter.

  Actor: a check-owned application driving the public `HttpOtel.ServerH2` start adapter
  (`ServerH2StartAdapter`, `ServerH2Start`, `ServerH2Complete`) and completion-only legacy
  adapter (`ServerH2Adapter`, `serverH2Observer`) directly, with an in-memory `Otel.Observer`
  probe modeled on the focused contract's recording telemetry helpers.
  Boundary: public `HttpOtel.ServerH2` values plus a check-owned `Otel.Observer` over an
  in-memory observer probe; no private state, socket, external service, real clock, filesystem
  or LLM is reached. Span durations and slow-log thresholds use the injectable probe clock.

  Rows:
    SH2S1  Recording start span, first-wins case-insensitive W3C parent extraction, active +1
           and local context.
    SH2S2  Completion active -1, body histograms, duration/status/error and span-derived logs.
    SH2S3  Parse-refusal start/end pairing, localContext none and duplicate completion no-op.
    SH2S4  Disabled, unsampled and non-recording starts perform zero work.
    SH2S5  Concurrent out-of-order streamId pairing and first-wins completion.
    SH2S6  Route-template validation with no raw-path fallback.
    SH2S7  localContext semantics across recording, parse-refusal, non-recording, unknown,
           completed and disabled cases.
    SH2S8  Completion-only legacy H2 path unchanged, including observer seam isolation.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-otel && lake build http-otel-server-h2-start-contract && timeout --kill-after=1s 60s lake exe http-otel-server-h2-start-contract'
-/
import HttpOtel
import Http.Telemetry
import Http.Value
import Otel.Observer

set_option maxRecDepth 10000

open Http
open HttpOtel

namespace ServerH2StartContract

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

private def optionIsNone {α : Type} : Option α → Bool
  | none => true
  | some _ => false

/-! ## Recording observer probe -/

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

private instance : Inhabited SpanStartRecord :=
  ⟨{ index := 0, name := "", parent? := none, kind := .server,
     attributes := [], links := [], context := Otel.SpanContext.invalid }⟩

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
    { scope := { name := "http-otel-server-h2-start-contract" }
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
    { scope := { name := "http-otel-server-h2-start-contract" }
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

private def metricAtIs (records : Array MetricRecord) (index : Nat)
    (kind name : String) (number? : Option Otel.MetricNumber) (float? : Option Float)
    (attrs : Otel.Attributes) : Bool :=
  match records[index]? with
  | some record => metricIs record kind name number? float? attrs
  | none => false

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

/-! ## Shared contract fixtures -/

private def h2Options : ServerOptions :=
  { scheme := "https", serverAddress? := some "h2.local",
    serverPort? := some 8443, protocolName := "http", protocolVersion := "2" }

private def serverContextAttrs (route? : Option String) : Otel.Attributes :=
  let base : Otel.Attributes :=
    [strAttr "url.scheme" "https",
     strAttr "server.address" "h2.local",
     intAttr "server.port" 8443,
     strAttr "network.protocol.name" "http",
     strAttr "network.protocol.version" "2"]
  match route? with
  | some route => base ++ [strAttr "url.template" route]
  | none => base

private def startSpanAttrs (method : String) (route? : Option String) : Otel.Attributes :=
  let routeAttrs :=
    match route? with
    | some route => [strAttr "http.route" route]
    | none => []
  [strAttr "http.request.method" method] ++ routeAttrs ++ serverContextAttrs route?

private def activeAttrs (method : String) (route? : Option String) : Otel.Attributes :=
  let routeAttrs :=
    match route? with
    | some route => [strAttr "http.route" route]
    | none => []
  [strAttr "http.request.method" method] ++ routeAttrs ++ serverContextAttrs route?

private def completeMetricAttrs (method : String) (route? : Option String)
    (status? : Option Nat) (errorType? : Option String := none) : Otel.Attributes :=
  let routeAttrs :=
    match route? with
    | some route => [strAttr "http.route" route]
    | none => []
  let statusAttrs :=
    match status? with
    | some code => [intAttr "http.response.status_code" code]
    | none => []
  let errorAttrs :=
    match errorType? with
    | some errorType => [strAttr "error.type" errorType]
    | none => []
  [strAttr "http.request.method" method] ++ routeAttrs ++ statusAttrs ++
    serverContextAttrs route? ++ errorAttrs

private def localMatchesSpan (loc : LeanIn.Task.Local) (ctx : Otel.SpanContext) : Bool :=
  let expectedTc := Otel.LeanIn.toTraceContext ctx
  loc.traceContext == expectedTc &&
    loc.traceContext.traceIdHi == ctx.traceId.hi &&
    loc.traceContext.traceIdLo == ctx.traceId.lo &&
    loc.traceContext.spanId == ctx.spanId.value &&
    loc.traceContext.flags == ctx.flags &&
    loc.traceContext.traceState == ctx.traceState &&
    loc.trace == (Otel.SpanContext.formatTraceparent? ctx).getD "" &&
    Otel.LeanIn.spanContextOfLocal loc == ctx

/-! ## SH2S1: recording start span, W3C parent, active +1, local context -/

private def checkSH2S1 : IO Bool := do
  let mut ok := true
  let probe ← mkTelemetryProbe
  let obs ← observerOn probe 10_000
  let adapter ← ServerH2StartAdapter.new obs h2Options
  let parentTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let otherTraceparent := "00-11111111111111111111111111111111-2222222222222222-01"
  let parentTracestate := "rojo=00f067aa0ba902b7"
  let parentCtx? := Otel.SpanContext.parse? parentTraceparent parentTracestate
  let start : ServerH2Start :=
    { streamId := 7, method? := some .post,
      routeTemplate? := some { text := "/items/{id}" },
      headers := #[
        ("X-NonTrace", "value"),
        ("TraceParent", parentTraceparent),
        ("X-Between", "other"),
        ("TRACESTATE", parentTracestate),
        ("TRACEPARENT", otherTraceparent),
        ("tracestate", "other=state")] }
  adapter.onStart start
  let span? ← probeSpanStart? probe 0
  let parentOk :=
    match parentCtx?, span? with
    | some parent, some record =>
        record.parent? == some parent &&
          record.context.traceId == parent.traceId &&
          record.context.spanId != parent.spanId
    | _, _ => false
  ok := (← report "SH2S1-parent-extraction-first-wins-and-child" parentOk) && ok
  let expectedStartAttrs := startSpanAttrs "POST" (some "/items/{id}")
  let startOk :=
    match span? with
    | some record =>
        record.name == "POST /items/{id}" && record.kind == .server &&
          record.attributes == expectedStartAttrs
    | none => false
  ok := (← report "SH2S1-recording-server-span-start" startOk
    s!"got {reprStr (span?.map fun r => (r.name, r.kind, r.attributes))}") && ok
  let records ← probe.metricRecords.get
  let activeOk :=
    records.size == 1 &&
    metricAtIs records 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none (activeAttrs "POST" (some "/items/{id}"))
  ok := (← report "SH2S1-active-requests-plus-one" activeOk
    s!"got {reprStr (records.map fun r => (r.name, r.value, r.attributes))}") && ok
  ok := (← report "SH2S1-single-observer-clock-read"
    ((← probe.monoReads.get) == 1) s!"mono reads {(← probe.monoReads.get)}") && ok
  let local? ← adapter.localContext start
  let localOk :=
    match span?, local? with
    | some record, some loc => localMatchesSpan loc record.context
    | _, _ => false
  ok := (← report "SH2S1-local-context-matches-started-span" localOk) && ok
  ok := (← report "SH2S1-no-adapter-clock-read"
    ((← probe.monoReads.get) == 1) s!"mono reads {(← probe.monoReads.get)}") && ok
  pure ok

/-! ## SH2S2: completion metrics, duration/status/error and span-derived logs -/

private def checkSH2S2 : IO Bool := do
  let mut ok := true

  -- Normal completion with default 0.5s probe step and no slow threshold hit.
  let probeA ← mkTelemetryProbe
  let obsA ← observerOn probeA 10_000
  let adapterA ← ServerH2StartAdapter.new obsA h2Options
  let startA : ServerH2Start :=
    { streamId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapterA.onStart startA
  let completeA : ServerH2Complete :=
    { start := startA,
      lifecycle :=
        { method := some .post,
          routeTemplate := some { text := "/users/123?token=secret" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 4, responseBytes := 5 } } }
  adapterA.onComplete completeA
  let startAttrsA := startSpanAttrs "GET" (some "/users/{id}")
  let completeAttrsA := completeMetricAttrs "GET" (some "/users/{id}") (some 200)
  let recordsA ← probeA.metricRecords.get
  let metricsAOk :=
    recordsA.size == 5 &&
    metricAtIs recordsA 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none (activeAttrs "GET" (some "/users/{id}")) &&
    metricAtIs recordsA 1 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none (activeAttrs "GET" (some "/users/{id}")) &&
    metricAtIs recordsA 2 "histogram" "http.server.request.body.size"
      none (some 4.0) completeAttrsA &&
    metricAtIs recordsA 3 "histogram" "http.server.response.body.size"
      none (some 5.0) completeAttrsA &&
    metricAtIs recordsA 4 "histogram" "http.server.request.duration"
      none (some 0.5) completeAttrsA
  let startRecordA? ← probeSpanStart? probeA 0
  let startAOk :=
    match startRecordA? with
    | some record =>
        record.name == "GET /users/{id}" && record.attributes == startAttrsA
    | none => false
  let endAttrsA ← probeSpanAttrs probeA 0
  let statusA? ← probeSpanStatus? probeA 0
  let afterCompleteLocalA? ← adapterA.localContext startA
  let normalOk :=
    metricsAOk && startAOk &&
      endAttrsA.isEmpty &&
      statusA? == some ({ code := .ok } : Otel.Status) &&
      (← probeA.spanStarts.get).size == 1 &&
      (← probeA.spanEnds.get) == #[0] &&
      (← probeA.logRecords.get).isEmpty &&
      (← probeA.monoReads.get) == 2 &&
      optionIsNone afterCompleteLocalA? &&
      !(← probeMentions probeA "secret") &&
      !(← probeMentions probeA "/users/123")
  ok := (← report "SH2S2-normal-completion-duration-status-bodies"
    normalOk
    s!"metrics {reprStr (recordsA.map fun r => (r.name, r.value, r.attributes))}, endAttrs {reprStr endAttrsA}") && ok

  -- Slow failed timeout with span-derived error and slow logs.
  let probeB ← mkTelemetryProbe (monoStep := 1_500_000_000)
  let obsB ← observerOn probeB 1000
  let adapterB ← ServerH2StartAdapter.new obsB h2Options
  let startB : ServerH2Start :=
    { streamId := 2, method? := some .get,
      routeTemplate? := some { text := "/items/{id}" } }
  adapterB.onStart startB
  let spanB? ← probeSpanStart? probeB 0
  adapterB.onComplete
    { start := startB,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/items/{id}" },
          outcome := .failure .timeout,
          bytes := { requestBytes := 2, responseBytes := 3 } } }
  let failMetricAttrs := completeMetricAttrs "GET" (some "/items/{id}") none
    (some "timeout")
  let recordsB ← probeB.metricRecords.get
  let metricsBOk :=
    recordsB.size == 5 &&
    metricAtIs recordsB 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none (activeAttrs "GET" (some "/items/{id}")) &&
    metricAtIs recordsB 1 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none (activeAttrs "GET" (some "/items/{id}")) &&
    metricAtIs recordsB 2 "histogram" "http.server.request.body.size"
      none (some 2.0) failMetricAttrs &&
    metricAtIs recordsB 3 "histogram" "http.server.response.body.size"
      none (some 3.0) failMetricAttrs &&
    metricAtIs recordsB 4 "histogram" "http.server.request.duration"
      none (some 1.5) failMetricAttrs
  let endAttrsB ← probeSpanAttrs probeB 0
  let statusB? ← probeSpanStatus? probeB 0
  let logsB ← probeB.logRecords.get
  let startCtxB? := spanB?.map fun record => record.context
  let errorLogAttrs :=
    failMetricAttrs ++
      [doubleAttr "duration_ms" 1500.0,
       strAttr "error.message" "request timeout"]
  let slowLogAttrs :=
    failMetricAttrs ++ [doubleAttr "duration_ms" 1500.0]
  let logsBOk :=
    logsB.size == 2 &&
    (match startCtxB? with
     | some ctx =>
         logsB[0]!.severityNumber == Otel.Severity.error.number &&
         logsB[0]!.body == .string "request failed" &&
         logsB[0]!.attributes == errorLogAttrs &&
         logsB[0]!.spanContext == some ctx &&
         logsB[1]!.severityNumber == Otel.Severity.warn.number &&
         logsB[1]!.body == .string "request slow" &&
         logsB[1]!.attributes == slowLogAttrs &&
         logsB[1]!.spanContext == some ctx
     | none => false)
  let failOk :=
    metricsBOk && logsBOk &&
      endAttrsB == [strAttr "error.type" "timeout"] &&
      statusB? == some ({ code := .error, message := "request timeout" } : Otel.Status) &&
      (← probeB.spanStarts.get).size == 1 &&
      (← probeB.spanEnds.get) == #[0] &&
      (← probeB.monoReads.get) == 2 &&
      !(← probeMentions probeB "secret") &&
      !(← probeMentions probeB "/items/123")
  ok := (← report "SH2S2-failure-timeout-duration-error-slow-logs"
    failOk
    s!"metrics {reprStr (recordsB.map fun r => (r.name, r.value, r.attributes))}, logs {reprStr (logsB.map fun l => (l.body, l.attributes, l.spanContext))}") && ok
  pure ok

/-! ## SH2S3: parse-refusal start/end pairing and localContext none -/

private def checkSH2S3 : IO Bool := do
  let mut ok := true
  let probe ← mkTelemetryProbe
  let obs ← observerOn probe 10_000
  let adapter ← ServerH2StartAdapter.new obs h2Options
  let parentTraceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let start : ServerH2Start :=
    { streamId := 3, parseRefusal := true, method? := some .post,
      routeTemplate? := some { text := "/secret?token=abc" },
      headers := #[("traceparent", parentTraceparent), ("X-Raw", "header-secret")] }
  adapter.onStart start
  let startSpan? ← probeSpanStart? probe 0
  let expectedStartAttrs := startSpanAttrs "_OTHER" none
  let startOk :=
    match startSpan? with
    | some record =>
        record.name == "HTTP _OTHER" && record.parent? == none &&
          record.attributes == expectedStartAttrs &&
          findAttr? record.attributes "http.route" == none &&
          findAttr? record.attributes "url.template" == none
    | none => false
  ok := (← report "SH2S3-parse-refusal-start-no-parent-no-route" startOk
    s!"got {reprStr (startSpan?.map fun r => (r.name, r.parent?, r.attributes))}") && ok
  let recordsAfterStart ← probe.metricRecords.get
  let startMetricOk :=
    recordsAfterStart.size == 1 &&
    metricAtIs recordsAfterStart 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none expectedStartAttrs
  ok := (← report "SH2S3-parse-refusal-active-plus-one" startMetricOk) && ok
  let local? ← adapter.localContext start
  ok := (← report "SH2S3-parse-refusal-local-context-none"
    (optionIsNone local?)) && ok
  let complete : ServerH2Complete :=
    { start := start,
      lifecycle :=
        { method := none, routeTemplate := none, outcome := .failure .parse,
          bytes := { requestBytes := 9, responseBytes := 8 }, durationMs := some 1234 } }
  adapter.onComplete complete
  let completeAttrs := completeMetricAttrs "_OTHER" none (some 400)
    (some "http.parse_error")
  let logAttrs :=
    completeAttrs ++
      [doubleAttr "duration_ms" 500.0,
       strAttr "error.message" "request parse refused"]
  let records ← probe.metricRecords.get
  let metricsOk :=
    records.size == 5 &&
    metricAtIs records 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none expectedStartAttrs &&
    metricAtIs records 1 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none expectedStartAttrs &&
    metricAtIs records 2 "histogram" "http.server.request.body.size"
      none (some 9.0) completeAttrs &&
    metricAtIs records 3 "histogram" "http.server.response.body.size"
      none (some 8.0) completeAttrs &&
    metricAtIs records 4 "histogram" "http.server.request.duration"
      none (some 0.5) completeAttrs &&
    records.all fun record =>
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none
  let endAttrs ← probeSpanAttrs probe 0
  let status? ← probeSpanStatus? probe 0
  let logs ← probe.logRecords.get
  let startCtx? := startSpan?.map fun record => record.context
  let logsOk :=
    match startCtx? with
    | some ctx =>
        logs.size == 1 &&
        logs[0]!.severityNumber == Otel.Severity.error.number &&
        logs[0]!.body == .string "request failed" &&
        logs[0]!.attributes == logAttrs &&
        logs[0]!.spanContext == some ctx
    | none => false
  let completeOk :=
    metricsOk && logsOk &&
      endAttrs == [strAttr "error.type" "http.parse_error"] &&
      status? == some ({ code := .error, message := "request parse refused" } : Otel.Status) &&
      (← probe.spanStarts.get).size == 1 &&
      (← probe.spanEnds.get) == #[0] &&
      (← probe.monoReads.get) == 2 &&
      !(← probeMentions probe "secret") &&
      !(← probeMentions probe "header-secret") &&
      !(← probeMentions probe "/secret")
  ok := (← report "SH2S3-parse-refusal-end-and-pairing" completeOk
    s!"metrics {reprStr (records.map fun r => (r.name, r.value, r.attributes))}, logs {reprStr (logs.map fun l => (l.body, l.attributes))}") && ok
  adapter.onComplete complete
  ok := (← report "SH2S3-duplicate-completion-no-op"
    ((← probe.metricRecords.get).size == 5 &&
     (← probe.spanEnds.get) == #[0] &&
     (← probe.logRecords.get).size == 1 &&
     (← probe.monoReads.get) == 2 &&
     (← probe.spanStarts.get).size == 1)) && ok
  pure ok

/-! ## SH2S4: disabled, unsampled and non-recording zero work -/

private def checkSH2S4 : IO Bool := do
  let mut ok := true
  let tripwire ← mkTripwire
  let tripAdapter ← ServerH2StartAdapter.new tripwire.observer h2Options
  let tripStart : ServerH2Start :=
    { streamId := 1, method? := some .get,
      routeTemplate? := some { text := "/raw/123?secret" } }
  tripAdapter.onStart tripStart
  let tripLocal? ← tripAdapter.localContext tripStart
  tripAdapter.onComplete
    { start := tripStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/raw/123?secret" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 1, responseBytes := 2 } } }
  ok := (← report "SH2S4-disabled-zero-work"
    (optionIsNone tripLocal? && (← tripwireCalls tripwire) == 0)) && ok

  let probeUS ← mkTelemetryProbe
  let obsUS ← observerOn probeUS 10_000
  let adapterUS ← ServerH2StartAdapter.new obsUS h2Options
  let unsampledTraceparent :=
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
  let usStart : ServerH2Start :=
    { streamId := 2, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" },
      headers := #[("TraceParent", unsampledTraceparent)] }
  adapterUS.onStart usStart
  let usLocal? ← adapterUS.localContext usStart
  let usComplete : ServerH2Complete :=
    { start := usStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 3, responseBytes := 4 } } }
  adapterUS.onComplete usComplete
  adapterUS.onComplete usComplete
  ok := (← report "SH2S4-unsampled-zero-work"
    (optionIsNone usLocal? &&
     (← probeUS.spanStarts.get).isEmpty &&
     (← probeUS.metricRecords.get).isEmpty &&
     (← probeUS.logRecords.get).isEmpty &&
     (← probeUS.spanEnds.get).isEmpty &&
     (← probeUS.spanAttributes.get).isEmpty &&
     (← probeUS.spanStatuses.get).isEmpty &&
     (← probeUS.monoReads.get) == 0)) && ok

  let probeNR ← mkTelemetryProbe
  probeNR.nonRecording.set true
  let obsNR ← observerOn probeNR 10_000
  let adapterNR ← ServerH2StartAdapter.new obsNR h2Options
  let nrStart : ServerH2Start :=
    { streamId := 3, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapterNR.onStart nrStart
  let nrLocal? ← adapterNR.localContext nrStart
  let nrComplete : ServerH2Complete :=
    { start := nrStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 3, responseBytes := 4 } } }
  adapterNR.onComplete nrComplete
  adapterNR.onComplete nrComplete
  ok := (← report "SH2S4-nonrecording-zero-work"
    (optionIsNone nrLocal? &&
     (← probeNR.spanStarts.get).size == 1 &&
     (← probeNR.metricRecords.get).isEmpty &&
     (← probeNR.logRecords.get).isEmpty &&
     (← probeNR.spanEnds.get).isEmpty &&
     (← probeNR.spanAttributes.get).isEmpty &&
     (← probeNR.spanStatuses.get).isEmpty &&
     (← probeNR.monoReads.get) == 0)) && ok

  let probeCtl ← mkTelemetryProbe
  let obsCtl ← observerOn probeCtl 10_000
  let adapterCtl ← ServerH2StartAdapter.new obsCtl h2Options
  let ctlStart : ServerH2Start :=
    { streamId := 4, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapterCtl.onStart ctlStart
  adapterCtl.onComplete
    { start := ctlStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 3, responseBytes := 4 } } }
  ok := (← report "SH2S4-recording-control-same-run"
    ((← probeCtl.spanStarts.get).size == 1 &&
     (← probeCtl.metricRecords.get).size == 5 &&
     (← probeCtl.spanEnds.get) == #[0] &&
     (← probeCtl.monoReads.get) == 2)) && ok
  pure ok

/-! ## SH2S5: concurrent out-of-order streamId pairing -/

private def checkSH2S5 : IO Bool := do
  let mut ok := true
  let probe ← mkTelemetryProbe
  let obs ← observerOn probe 10_000
  let adapter ← ServerH2StartAdapter.new obs h2Options
  let traceA := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let traceB := "00-11111111111111111111111111111111-2222222222222222-01"
  let start3 : ServerH2Start :=
    { streamId := 3, method? := some .post,
      routeTemplate? := some { text := "/orders/{id}" },
      headers := #[("traceparent", traceA)] }
  let start1 : ServerH2Start :=
    { streamId := 1, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" },
      headers := #[("traceparent", traceB)] }
  adapter.onStart start3
  adapter.onStart start1
  let spansAfterStart ← probe.spanStarts.get
  let startParentsOk :=
    spansAfterStart.size == 2 &&
    spansAfterStart[0]!.parent? == Otel.SpanContext.parse? traceA "" &&
    spansAfterStart[1]!.parent? == Otel.SpanContext.parse? traceB "" &&
    spansAfterStart[0]!.name == "POST /orders/{id}" &&
    spansAfterStart[1]!.name == "GET /users/{id}"
  ok := (← report "SH2S5-concurrent-starts-store-both"
    (startParentsOk &&
     (← probe.metricRecords.get).size == 2 &&
     (← probe.monoReads.get) == 2)
    s!"spans {reprStr (spansAfterStart.map fun s => (s.name, s.parent?))}") && ok
  let complete1 : ServerH2Complete :=
    { start := start1,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 1, responseBytes := 2 } } }
  let complete3 : ServerH2Complete :=
    { start := start3,
      lifecycle :=
        { method := some .post, routeTemplate := some { text := "/orders/{id}" },
          outcome := .response { code := 201 },
          bytes := { requestBytes := 3, responseBytes := 4 } } }
  adapter.onComplete complete1
  adapter.onComplete complete3
  let records ← probe.metricRecords.get
  let attrs3Active := activeAttrs "POST" (some "/orders/{id}")
  let attrs1Active := activeAttrs "GET" (some "/users/{id}")
  let attrs1Complete := completeMetricAttrs "GET" (some "/users/{id}") (some 200)
  let attrs3Complete := completeMetricAttrs "POST" (some "/orders/{id}") (some 201)
  let outOfOrderOk :=
    records.size == 10 &&
    metricAtIs records 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none attrs3Active &&
    metricAtIs records 1 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none attrs1Active &&
    metricAtIs records 2 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none attrs1Active &&
    metricAtIs records 3 "histogram" "http.server.request.body.size"
      none (some 1.0) attrs1Complete &&
    metricAtIs records 4 "histogram" "http.server.response.body.size"
      none (some 2.0) attrs1Complete &&
    metricAtIs records 5 "histogram" "http.server.request.duration"
      none (some 0.5) attrs1Complete &&
    metricAtIs records 6 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none attrs3Active &&
    metricAtIs records 7 "histogram" "http.server.request.body.size"
      none (some 3.0) attrs3Complete &&
    metricAtIs records 8 "histogram" "http.server.response.body.size"
      none (some 4.0) attrs3Complete &&
    metricAtIs records 9 "histogram" "http.server.request.duration"
      none (some 1.5) attrs3Complete
  let endsOk :=
    (← probe.spanEnds.get) == #[1, 0] &&
    (← probe.spanStarts.get).size == 2 &&
    (← probe.logRecords.get).isEmpty &&
    (← probe.monoReads.get) == 4
  ok := (← report "SH2S5-out-of-order-pairing-and-active-balance"
    (outOfOrderOk && endsOk)
    s!"metrics {reprStr (records.map fun r => (r.name, r.value, r.attributes))}, ends {(← probe.spanEnds.get)}") && ok
  let metricCountBefore := (← probe.metricRecords.get).size
  let endsBefore := ← probe.spanEnds.get
  let logsBefore := ← probe.logRecords.get
  let monoBefore := ← probe.monoReads.get
  adapter.onComplete complete1
  adapter.onComplete
    { start := { start1 with streamId := 9 },
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  ok := (← report "SH2S5-duplicate-and-unknown-completion-no-op"
    ((← probe.metricRecords.get).size == metricCountBefore &&
     (← probe.spanEnds.get) == endsBefore &&
     (← probe.logRecords.get) == logsBefore &&
     (← probe.monoReads.get) == monoBefore)) && ok
  pure ok

/-! ## SH2S6: route-template validation and no raw-path fallback -/

private def checkSH2S6 : IO Bool := do
  let mut ok := true
  let probe ← mkTelemetryProbe
  let obs ← observerOn probe 10_000
  let adapter ← ServerH2StartAdapter.new obs h2Options
  let start1 : ServerH2Start :=
    { streamId := 1, method? := some .get,
      routeTemplate? := some { text := "/items/{id}" } }
  let start2 : ServerH2Start :=
    { streamId := 2, method? := some .post,
      routeTemplate? := some { text := "/items/123?token=secret" } }
  let start3 : ServerH2Start :=
    { streamId := 3, method? := some .put, routeTemplate? := none }
  adapter.onStart start1
  adapter.onStart start2
  adapter.onStart start3
  let spans ← probe.spanStarts.get
  let span1Ok :=
    match spans[0]? with
    | some span =>
        span.name == "GET /items/{id}" &&
          span.attributes == startSpanAttrs "GET" (some "/items/{id}")
    | none => false
  let span2Ok :=
    match spans[1]? with
    | some span =>
        span.name == "HTTP POST" &&
          span.attributes == startSpanAttrs "POST" none &&
          findAttr? span.attributes "http.route" == none &&
          findAttr? span.attributes "url.template" == none
    | none => false
  let span3Ok :=
    match spans[2]? with
    | some span =>
        span.name == "HTTP PUT" &&
          span.attributes == startSpanAttrs "PUT" none &&
          findAttr? span.attributes "http.route" == none &&
          findAttr? span.attributes "url.template" == none
    | none => false
  ok := (← report "SH2S6-start-route-validation"
    (spans.size == 3 && span1Ok && span2Ok && span3Ok)
    s!"spans {reprStr (spans.map fun s => (s.name, s.attributes))}") && ok
  adapter.onComplete
    { start := start1,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/items/{id}" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 1, responseBytes := 2 } } }
  adapter.onComplete
    { start := start2,
      lifecycle :=
        { method := some .post, routeTemplate := some { text := "/items/123?token=secret" },
          outcome := .response { code := 200 },
          bytes := { requestBytes := 3, responseBytes := 4 } } }
  adapter.onComplete
    { start := start3,
      lifecycle :=
        { method := some .put, routeTemplate := none,
          outcome := .response { code := 200 }, bytes := {} } }
  let records ← probe.metricRecords.get
  let validStartAttrs := activeAttrs "GET" (some "/items/{id}")
  let validCompleteAttrs := completeMetricAttrs "GET" (some "/items/{id}") (some 200)
  let invalidActiveAttrs := activeAttrs "POST" none
  let invalidCompleteAttrs := completeMetricAttrs "POST" none (some 200)
  let absentActiveAttrs := activeAttrs "PUT" none
  let absentCompleteAttrs := completeMetricAttrs "PUT" none (some 200)
  let metricsOk :=
    records.size == 15 &&
    metricAtIs records 0 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none validStartAttrs &&
    metricAtIs records 1 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none invalidActiveAttrs &&
    metricAtIs records 2 "upDownCounter" "http.server.active_requests"
      (some (.int 1)) none absentActiveAttrs &&
    metricAtIs records 3 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none validStartAttrs &&
    metricAtIs records 4 "histogram" "http.server.request.body.size"
      none (some 1.0) validCompleteAttrs &&
    metricAtIs records 5 "histogram" "http.server.response.body.size"
      none (some 2.0) validCompleteAttrs &&
    metricAtIs records 6 "histogram" "http.server.request.duration"
      none (some 1.5) validCompleteAttrs &&
    metricAtIs records 7 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none invalidActiveAttrs &&
    metricAtIs records 8 "histogram" "http.server.request.body.size"
      none (some 3.0) invalidCompleteAttrs &&
    metricAtIs records 9 "histogram" "http.server.response.body.size"
      none (some 4.0) invalidCompleteAttrs &&
    metricAtIs records 10 "histogram" "http.server.request.duration"
      none (some 1.5) invalidCompleteAttrs &&
    metricAtIs records 11 "upDownCounter" "http.server.active_requests"
      (some (.int (-1))) none absentActiveAttrs &&
    metricAtIs records 12 "histogram" "http.server.request.body.size"
      none (some 0.0) absentCompleteAttrs &&
    metricAtIs records 13 "histogram" "http.server.response.body.size"
      none (some 0.0) absentCompleteAttrs &&
    metricAtIs records 14 "histogram" "http.server.request.duration"
      none (some 1.5) absentCompleteAttrs
  let noRawOk :=
    !(← probeMentions probe "secret") &&
    !(← probeMentions probe "/items/123") &&
    !(← probeMentions probe "token")
  let endsOk :=
    (← probe.spanEnds.get) == #[0, 1, 2] &&
    (← probe.spanStarts.get).size == 3 &&
    (← probe.logRecords.get).isEmpty &&
    (← probe.monoReads.get) == 6
  ok := (← report "SH2S6-metrics-omit-invalid-route-and-no-raw-path"
    (metricsOk && noRawOk && endsOk)
    s!"metrics {reprStr (records.map fun r => (r.name, r.value, r.attributes))}") && ok
  pure ok

/-! ## SH2S7: localContext semantics -/

private def checkSH2S7 : IO Bool := do
  let mut ok := true
  let probe ← mkTelemetryProbe
  let obs ← observerOn probe 10_000
  let adapter ← ServerH2StartAdapter.new obs h2Options
  let recStart : ServerH2Start :=
    { streamId := 11, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapter.onStart recStart
  let recSpan? ← probeSpanStart? probe 0
  let recLocal? ← adapter.localContext recStart
  let recOk :=
    match recSpan?, recLocal? with
    | some span, some loc => localMatchesSpan loc span.context
    | _, _ => false
  ok := (← report "SH2S7-recording-local-context-matches-span" recOk) && ok
  let parseStart : ServerH2Start :=
    { streamId := 12, parseRefusal := true, method? := some .post,
      routeTemplate? := some { text := "/users/123?secret" } }
  adapter.onStart parseStart
  let parseLocal? ← adapter.localContext parseStart
  let unsampledStart : ServerH2Start :=
    { streamId := 13, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" },
      headers := #[("traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")] }
  adapter.onStart unsampledStart
  let unsampledLocal? ← adapter.localContext unsampledStart
  let unknownLocal? ← adapter.localContext { recStart with streamId := 99 }
  ok := (← report "SH2S7-parse-unsampled-unknown-none"
    (optionIsNone parseLocal? && optionIsNone unsampledLocal? &&
     optionIsNone unknownLocal?)) && ok
  let probeNR ← mkTelemetryProbe
  probeNR.nonRecording.set true
  let obsNR ← observerOn probeNR 10_000
  let adapterNR ← ServerH2StartAdapter.new obsNR h2Options
  let nrStart : ServerH2Start :=
    { streamId := 14, method? := some .get,
      routeTemplate? := some { text := "/users/{id}" } }
  adapterNR.onStart nrStart
  let nrLocal? ← adapterNR.localContext nrStart
  ok := (← report "SH2S7-nonrecording-none"
    (optionIsNone nrLocal? && (← probeNR.spanStarts.get).size == 1 &&
     (← probeNR.metricRecords.get).isEmpty)) && ok
  let tripwire ← mkTripwire
  let adapterOff ← ServerH2StartAdapter.new tripwire.observer h2Options
  let offLocal? ← adapterOff.localContext recStart
  ok := (← report "SH2S7-disabled-none-zero-work"
    (optionIsNone offLocal? && (← tripwireCalls tripwire) == 0)) && ok
  adapter.onComplete
    { start := recStart,
      lifecycle :=
        { method := some .get, routeTemplate := some { text := "/users/{id}" },
          outcome := .response { code := 200 }, bytes := {} } }
  let completedLocal? ← adapter.localContext recStart
  ok := (← report "SH2S7-completed-stream-none"
    (optionIsNone completedLocal?)) && ok
  pure ok

/-! ## SH2S8: completion-only legacy path unchanged -/

private def checkSH2S8 : IO Bool := do
  let mut ok := true
  let normalLifecycle : Http.Telemetry.ServerLifecycle :=
    { method := some .post, routeTemplate := some { text := "/items/{id}" },
      outcome := .response { code := 201 },
      bytes := { requestBytes := 12, responseBytes := 34 }, durationMs := some 1234 }
  let normalAttrs := completeMetricAttrs "POST" (some "/items/{id}") (some 201)
  let expectedDuration : Float := (1234.0 : Float) / 1000.0

  -- Normal legacy completion.
  let probeL1 ← mkTelemetryProbe
  let obsL1 ← observerOn probeL1 1000
  let adapterL1 := ServerH2Adapter.new obsL1 h2Options
  adapterL1.onComplete normalLifecycle
  let recordsL1 ← probeL1.metricRecords.get
  let normalOk :=
    recordsL1.size == 3 &&
    metricAtIs recordsL1 0 "histogram" "http.server.request.duration"
      none (some expectedDuration) normalAttrs &&
    metricAtIs recordsL1 1 "histogram" "http.server.request.body.size"
      none (some 12.0) normalAttrs &&
    metricAtIs recordsL1 2 "histogram" "http.server.response.body.size"
      none (some 34.0) normalAttrs &&
    (← probeL1.spanStarts.get).isEmpty &&
    (← probeL1.spanEnds.get).isEmpty &&
    (← probeL1.spanAttributes.get).isEmpty &&
    (← probeL1.spanStatuses.get).isEmpty &&
    (← probeL1.logRecords.get).isEmpty &&
    (← probeL1.monoReads.get) == 0 &&
    recordsL1.all fun record => record.name != "http.server.active_requests"
  ok := (← report "SH2S8-legacy-normal-metrics-only" normalOk
    s!"got {reprStr (recordsL1.map fun r => (r.name, r.value, r.attributes))}") && ok

  -- Zero bodies, invalid template and status 503.
  let probeL2 ← mkTelemetryProbe
  let obsL2 ← observerOn probeL2 1000
  let adapterL2 := ServerH2Adapter.new obsL2 h2Options
  adapterL2.onComplete
    { method := some .get, routeTemplate := some { text := "/items/123?token=secret" },
      outcome := .response { code := 503 },
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 0 }
  let attrsL2 := completeMetricAttrs "GET" none (some 503) (some "503")
  let recordsL2 ← probeL2.metricRecords.get
  let invalidOk :=
    recordsL2.size == 3 &&
    metricAtIs recordsL2 0 "histogram" "http.server.request.duration"
      none (some 0.0) attrsL2 &&
    metricAtIs recordsL2 1 "histogram" "http.server.request.body.size"
      none (some 0.0) attrsL2 &&
    metricAtIs recordsL2 2 "histogram" "http.server.response.body.size"
      none (some 0.0) attrsL2 &&
    (recordsL2.all fun record =>
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none &&
      record.name != "http.server.active_requests") &&
    !(← probeMentions probeL2 "secret") &&
    (← probeL2.spanStarts.get).isEmpty &&
    (← probeL2.spanEnds.get).isEmpty &&
    (← probeL2.logRecords.get).isEmpty &&
    (← probeL2.monoReads.get) == 0
  ok := (← report "SH2S8-legacy-zero-body-invalid-route-503" invalidOk
    s!"got {reprStr (recordsL2.map fun r => (r.name, r.value, r.attributes))}") && ok

  -- Parse-refusal legacy lifecycle.
  let probeL3 ← mkTelemetryProbe
  let obsL3 ← observerOn probeL3 1000
  let adapterL3 := ServerH2Adapter.new obsL3 h2Options
  adapterL3.onComplete
    { method := none, routeTemplate := none, outcome := .failure .parse,
      bytes := { requestBytes := 9, responseBytes := 8 }, durationMs := some 1234 }
  let attrsL3 := completeMetricAttrs "_OTHER" none (some 400) (some "http.parse_error")
  let recordsL3 ← probeL3.metricRecords.get
  let parseOk :=
    recordsL3.size == 3 &&
    metricAtIs recordsL3 0 "histogram" "http.server.request.duration"
      none (some expectedDuration) attrsL3 &&
    metricAtIs recordsL3 1 "histogram" "http.server.request.body.size"
      none (some 0.0) attrsL3 &&
    metricAtIs recordsL3 2 "histogram" "http.server.response.body.size"
      none (some 0.0) attrsL3 &&
    (recordsL3.all fun record =>
      findAttr? record.attributes "http.route" == none &&
      findAttr? record.attributes "url.template" == none &&
      findAttr? record.attributes "http.request.method" == some (.string "_OTHER") &&
      findAttr? record.attributes "http.response.status_code" == some (.int 400) &&
      findAttr? record.attributes "error.type" == some (.string "http.parse_error")) &&
    (← probeL3.spanStarts.get).isEmpty &&
    (← probeL3.spanEnds.get).isEmpty &&
    (← probeL3.logRecords.get).isEmpty &&
    (← probeL3.monoReads.get) == 0
  ok := (← report "SH2S8-legacy-parse-refusal" parseOk
    s!"got {reprStr (recordsL3.map fun r => (r.name, r.value, r.attributes))}") && ok

  -- Failure above slow threshold still emits no logs/spans/active gauge.
  let probeL4 ← mkTelemetryProbe
  let obsL4 ← observerOn probeL4 1000
  let adapterL4 := ServerH2Adapter.new obsL4 h2Options
  adapterL4.onComplete
    { method := some .get, routeTemplate := some { text := "/items/{id}" },
      outcome := .failure .timeout,
      bytes := { requestBytes := 0, responseBytes := 0 }, durationMs := some 5000 }
  let attrsL4 := completeMetricAttrs "GET" (some "/items/{id}") none (some "timeout")
  let recordsL4 ← probeL4.metricRecords.get
  let failureOk :=
    recordsL4.size == 3 &&
    metricAtIs recordsL4 0 "histogram" "http.server.request.duration"
      none (some 5.0) attrsL4 &&
    metricAtIs recordsL4 1 "histogram" "http.server.request.body.size"
      none (some 0.0) attrsL4 &&
    metricAtIs recordsL4 2 "histogram" "http.server.response.body.size"
      none (some 0.0) attrsL4 &&
    (recordsL4.all fun record => record.name != "http.server.active_requests") &&
    findAttr? recordsL4[0]!.attributes "http.response.status_code" == none &&
    findAttr? recordsL4[0]!.attributes "error.type" == some (.string "timeout") &&
    (← probeL4.spanStarts.get).isEmpty &&
    (← probeL4.spanEnds.get).isEmpty &&
    (← probeL4.logRecords.get).isEmpty &&
    (← probeL4.monoReads.get) == 0
  ok := (← report "SH2S8-legacy-failure-no-span-active-logs" failureOk
    s!"got {reprStr (recordsL4.map fun r => (r.name, r.value, r.attributes))}") && ok

  -- Disabled legacy observer performs no work.
  let tripwire ← mkTripwire
  let tripAdapter := ServerH2Adapter.new tripwire.observer h2Options
  tripAdapter.onComplete normalLifecycle
  let probeD ← mkTelemetryProbe
  let obsD ← Otel.Observer.withTelemetry probeD.telemetry
    { enabled := false, clock := probeD.clock }
  let adapterD := ServerH2Adapter.new obsD h2Options
  adapterD.onComplete normalLifecycle
  ok := (← report "SH2S8-legacy-disabled-no-op"
    ((← tripwireCalls tripwire) == 0 &&
     (← probeD.meterCalls.get).isEmpty &&
     (← probeD.metricRecords.get).isEmpty &&
     (← probeD.logRecords.get).isEmpty &&
     (← probeD.spanStarts.get).isEmpty)) && ok

  -- Running the start adapter in the same process leaves legacy behavior unchanged.
  let startProbe ← mkTelemetryProbe
  let startObs ← observerOn startProbe 10_000
  let startAdapter ← ServerH2StartAdapter.new startObs h2Options
  let start : ServerH2Start :=
    { streamId := 5, method? := some .post,
      routeTemplate? := some { text := "/items/{id}" } }
  startAdapter.onStart start
  startAdapter.onComplete { start := start, lifecycle := normalLifecycle }
  let probeL5 ← mkTelemetryProbe
  let obsL5 ← observerOn probeL5 1000
  let adapterL5 := ServerH2Adapter.new obsL5 h2Options
  adapterL5.onComplete normalLifecycle
  let recordsL5 ← probeL5.metricRecords.get
  ok := (← report "SH2S8-legacy-unchanged-after-start-adapter"
    ((← startProbe.metricRecords.get).size == 5 &&
     (← startProbe.spanStarts.get).size == 1 &&
     recordsL5.size == 3 &&
     metricAtIs recordsL5 0 "histogram" "http.server.request.duration"
       none (some expectedDuration) normalAttrs &&
     metricAtIs recordsL5 1 "histogram" "http.server.request.body.size"
       none (some 12.0) normalAttrs &&
     metricAtIs recordsL5 2 "histogram" "http.server.response.body.size"
       none (some 34.0) normalAttrs &&
     (← probeL5.spanStarts.get).isEmpty &&
     (← probeL5.logRecords.get).isEmpty &&
     (← probeL5.monoReads.get) == 0)) && ok

  -- serverH2Observer forwards only onServerComplete.
  let seamProbe ← mkTelemetryProbe
  let seamObs ← observerOn seamProbe 10_000
  let seam := HttpOtel.serverH2Observer seamObs h2Options
  let seamRequest : Http.Request :=
    { method := .get,
      url := { scheme := "http", host := "example.invalid", port := some 80,
               path := "/seam" },
      headers := #[] }
  let seamHop ← seam.prepareHop { hop := 0 } seamRequest
  let seamAttempt ← seam.prepareAttempt { hop := 0, attempt := 1 } seamRequest
  seam.onClientStart { method := .get, url := seamRequest.url, protocol := none }
  seam.onAttempt
    { hop := 0, attempt := 1, outcome := .response { code := 200 }, bytes := {} }
  seam.onPayload
    { hop := 0, attempt := 1, direction := .request, bytes := 1 }
  seam.onRetry
    { hop := 0, attempt := 1, delayMs := 1, outcome := .failure .timeout }
  seam.onRedirect
    { hop := 0, status := { code := 302 }, kind := .followed }
  seam.onClientComplete
    { method := .get, url := seamRequest.url, outcome := .response { code := 200 },
      retries := 0, redirects := 0, bytes := {} }
  let seamBeforeOk :=
    seamHop.isEmpty && seamAttempt.isEmpty &&
    (← seamProbe.metricRecords.get).isEmpty &&
    (← seamProbe.spanStarts.get).isEmpty &&
    (← seamProbe.spanEnds.get).isEmpty &&
    (← seamProbe.logRecords.get).isEmpty
  seam.onServerComplete normalLifecycle
  let seamRecords ← seamProbe.metricRecords.get
  let seamAfterOk :=
    seamRecords.size == 3 &&
    metricAtIs seamRecords 0 "histogram" "http.server.request.duration"
      none (some expectedDuration) normalAttrs &&
    metricAtIs seamRecords 1 "histogram" "http.server.request.body.size"
      none (some 12.0) normalAttrs &&
    metricAtIs seamRecords 2 "histogram" "http.server.response.body.size"
      none (some 34.0) normalAttrs &&
    (← seamProbe.spanStarts.get).isEmpty &&
    (← seamProbe.logRecords.get).isEmpty &&
    (← seamProbe.monoReads.get) == 0
  ok := (← report "SH2S8-seam-observer-only-on-server-complete"
    (seamBeforeOk && seamAfterOk)
    s!"before {seamBeforeOk}, after {seamAfterOk}") && ok
  pure ok

end ServerH2StartContract

unsafe def main : IO Unit := do
  let sh2s1 ← ServerH2StartContract.checkSH2S1
  let sh2s2 ← ServerH2StartContract.checkSH2S2
  let sh2s3 ← ServerH2StartContract.checkSH2S3
  let sh2s4 ← ServerH2StartContract.checkSH2S4
  let sh2s5 ← ServerH2StartContract.checkSH2S5
  let sh2s6 ← ServerH2StartContract.checkSH2S6
  let sh2s7 ← ServerH2StartContract.checkSH2S7
  let sh2s8 ← ServerH2StartContract.checkSH2S8
  if sh2s1 && sh2s2 && sh2s3 && sh2s4 && sh2s5 && sh2s6 && sh2s7 && sh2s8 then
    IO.println "http-otel server h2 start contract: all assertions passed"
  else
    throw (IO.userError "http-otel server h2 start contract: at least one assertion failed")

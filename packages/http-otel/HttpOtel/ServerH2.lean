/-
HTTP/2 server observer adapters over the observer API's HTTP metrics.

`ServerH2Adapter` is the completion-only adapter over the legacy server seam. The legacy seam
exposes only a terminal `ServerLifecycle` with no start hook, no incoming headers and no stream
identifier. This adapter therefore records only what a completion can truthfully provide: the
request duration in seconds from `lifecycle.durationMs`, both body-size histograms in bytes, and
the bounded method, route, status and error attributes. It starts no span, records no
active-request gauge and emits no failure or slow logs, because those require a start handle with
an attributable span. In particular, it never pairs concurrent completions by order or route to
fabricate spans.

A parse-refused lifecycle (no method, no route template and a `.parse` failure) maps to method
`_OTHER`, status 400, `http.parse_error`, no route template and zero request/response bytes.

`ServerH2StartAdapter` is the additive start-based adapter: an application wires `onStart`,
`localContext` and `onComplete` into its HTTP/2 server telemetry hooks keyed by `streamId`. It
mirrors `HttpOtel.Server`: all work happens only for an enabled observer and a recording start
span, W3C parent extraction reads the supplied decoded headers case-insensitively with the first
occurrence winning, a parse-refusal start ends through the observer API's parse-refusal helpers
with no parent and no local context, and completion removes the stream entry first-wins, records
the active-request decrement, both body-size histograms and ends the span. The adapter reads no
clock.
-/
import Http.Telemetry
import Http.Value
import Otel.Observer
import Std.Sync
import HttpOtel.Propagation
import HttpOtel.Route
import HttpOtel.Mapping

namespace HttpOtel

/-- Completion-only HTTP server adapter carrying the observer handle and server context options. -/
structure ServerH2Adapter where
  /-- The observer handle whose enabled state and metric recording are used. -/
  otelObserver : Otel.Observer
  /-- Server context options applied to each recorded metric. -/
  options : ServerOptions

namespace ServerH2Adapter

/-- Create a completion-only H2 adapter; the default inert observer performs no work. -/
def new (observer : Otel.Observer := Otel.Observer.inert)
    (options : ServerOptions := {}) : ServerH2Adapter :=
  { otelObserver := observer, options := options }

/-- Record completion metrics for one server lifecycle. Disabled observers return before route
validation, mapping or metric work. No span, active-request gauge or log is emitted. -/
def onComplete (adapter : ServerH2Adapter)
    (lifecycle : Http.Telemetry.ServerLifecycle) : IO Unit := do
  if !adapter.otelObserver.enabled then
    pure ()
  else do
    let parseRefusal :=
      lifecycle.method.isNone && lifecycle.routeTemplate.isNone &&
        lifecycle.outcome == .failure .parse
    let route? :=
      if parseRefusal then none else validateRoute? lifecycle.routeTemplate
    let methodText :=
      match lifecycle.method with
      | some method => method.toString
      | none => "_OTHER"
    let http := serverContext adapter.options route?
    let durationSeconds := secondsFromMs (lifecycle.durationMs.getD 0)
    if parseRefusal then do
      let parseErrorType := some "http.parse_error"
      Otel.Observer.recordMetric adapter.otelObserver
        (.requestDuration .server "_OTHER" none (some 400) durationSeconds http parseErrorType)
      Otel.Observer.recordMetric adapter.otelObserver
        (.bodySize .server .request "_OTHER" none (some 400) 0 http parseErrorType)
      Otel.Observer.recordMetric adapter.otelObserver
        (.bodySize .server .response "_OTHER" none (some 400) 0 http parseErrorType)
    else do
      let status? := outcomeStatus? lifecycle.outcome
      let outcomeErrorType? := HttpOtel.errorType? lifecycle.outcome
      Otel.Observer.recordMetric adapter.otelObserver
        (.requestDuration .server methodText route? status? durationSeconds http
          outcomeErrorType?)
      Otel.Observer.recordMetric adapter.otelObserver
        (.bodySize .server .request methodText route? status?
          lifecycle.bytes.requestBytes http outcomeErrorType?)
      Otel.Observer.recordMetric adapter.otelObserver
        (.bodySize .server .response methodText route? status?
          lifecycle.bytes.responseBytes http outcomeErrorType?)

/-- The seam observer whose only callback is this adapter's completion recorder. -/
def observer (adapter : ServerH2Adapter) : Http.Telemetry.Observer :=
  { Http.Telemetry.Observer.inert with onServerComplete := adapter.onComplete }

end ServerH2Adapter

/-- Convenience seam observer for a fresh completion-only H2 adapter. -/
def serverH2Observer (observer : Otel.Observer := Otel.Observer.inert)
    (options : ServerOptions := {}) : Http.Telemetry.Observer :=
  (ServerH2Adapter.new observer options).observer

/-- Inputs for starting one HTTP/2 server stream. `streamId` identifies the stream between start
and completion; `method?` is absent when parsing refused before a method was known, and
`routeTemplate?` is the application's unvalidated template text. -/
structure ServerH2Start where
  /-- Correlating HTTP/2 stream identifier chosen by the application for this stream. -/
  streamId : UInt32
  /-- Whether the request head could not be parsed. -/
  parseRefusal : Bool := false
  /-- The request method, when known. -/
  method? : Option Http.Method := none
  /-- The application-supplied route template, when matched. -/
  routeTemplate? : Option Http.Telemetry.RouteTemplate := none
  /-- Incoming decoded regular header pairs used for W3C parent extraction. -/
  headers : Array (String × String) := #[]
deriving Repr, BEq

/-- Inputs for completing one HTTP/2 server stream: the start record and its terminal lifecycle. -/
structure ServerH2Complete where
  /-- The matching start record. -/
  start : ServerH2Start
  /-- The terminal stream lifecycle. -/
  lifecycle : Http.Telemetry.ServerLifecycle
deriving Repr, BEq

private structure ServerH2Entry where
  streamId : UInt32
  parseRefusal : Bool
  methodText : String
  route? : Option Otel.Observer.RouteTemplate
  span : Otel.Observer.ObserverSpan
  http : Otel.Observer.HttpContext

private structure ServerH2State where
  observer : Otel.Observer
  options : ServerOptions
  entries : Std.Mutex (List ServerH2Entry)

/-- Stateful HTTP/2 server start adapter sharing one active-stream table, the observer handle and
the server context options. -/
structure ServerH2StartAdapter where
  private mk ::
  private state : ServerH2State

namespace ServerH2StartAdapter

/-- Create a start-based H2 adapter around an observer handle and server options; the default
inert observer performs no work. -/
def new (observer : Otel.Observer := Otel.Observer.inert)
    (options : ServerOptions := {}) : IO ServerH2StartAdapter := do
  let entries ← Std.Mutex.new ([] : List ServerH2Entry)
  let state : ServerH2State :=
    { observer := observer, options := options, entries := entries }
  pure (ServerH2StartAdapter.mk state)

private def methodTextOf (start : ServerH2Start) : String :=
  if start.parseRefusal then
    "_OTHER"
  else
    match start.method? with
    | some method => method.toString
    | none => "_OTHER"

/-- Start telemetry for one HTTP/2 server stream. Disabled or non-recording starts perform no
table, metric, clock or local work. -/
def onStart (adapter : ServerH2StartAdapter) (start : ServerH2Start) : IO Unit := do
  if !adapter.state.observer.enabled then
    pure ()
  else do
    let parent? :=
      if start.parseRefusal then none else extractSpanContext start.headers
    if Otel.Observer.gate adapter.state.observer parent? != .recording then
      pure ()
    else do
      let validatedRoute? :=
        if start.parseRefusal then none else validateRoute? start.routeTemplate?
      let http := serverContext adapter.state.options validatedRoute?
      let span ←
        if start.parseRefusal then
          Otel.Observer.startServerSpan adapter.state.observer
            (Otel.Observer.parseRefusalStart parent? http)
        else
          Otel.Observer.startServerSpan adapter.state.observer
            { method := methodTextOf start, route? := validatedRoute?, parent? := parent?,
              http := http }
      if !span.isRecording then
        pure ()
      else do
        let methodText := methodTextOf start
        let entry : ServerH2Entry :=
          { streamId := start.streamId
            parseRefusal := start.parseRefusal
            methodText := methodText
            route? := validatedRoute?
            span := span
            http := http }
        adapter.state.entries.atomically do
          modify fun entries => entries ++ [entry]
        Otel.Observer.recordMetric adapter.state.observer
          (.activeRequests .server 1 (some methodText) validatedRoute? http)

/-- The task-local value carrying the recording server span's W3C trace context, or `none` for a
disabled observer, an unknown stream, a parse refusal or a non-recording span. -/
def localContext (adapter : ServerH2StartAdapter) (start : ServerH2Start) :
    IO (Option LeanIn.Task.Local) := do
  if !adapter.state.observer.enabled then
    pure none
  else do
    let found ← adapter.state.entries.atomically do
      let entries ← get
      pure (entries.find? fun entry => entry.streamId == start.streamId)
    match found with
    | some entry =>
        if !entry.parseRefusal && entry.span.context.isValid then
          pure (some (Otel.LeanIn.localWithSpanContext entry.span.context {}))
        else
          pure none
    | none => pure none

private def takeEntry (list : List ServerH2Entry) (streamId : UInt32) :
    Option ServerH2Entry × List ServerH2Entry :=
  match list with
  | [] => (none, [])
  | entry :: rest =>
      if entry.streamId == streamId then
        (some entry, rest)
      else
        let (found, kept) := takeEntry rest streamId
        (found, entry :: kept)

/-- Complete telemetry for one HTTP/2 server stream. Disabled completions and unknown or
non-recording starts perform no metric, clock or log work; a stream completes at most once. -/
def onComplete (adapter : ServerH2StartAdapter) (complete : ServerH2Complete) : IO Unit := do
  if !adapter.state.observer.enabled then
    pure ()
  else do
    let removed ← adapter.state.entries.atomically do
      let entries ← get
      let (found, kept) := takeEntry entries complete.start.streamId
      set kept
      pure found
    match removed with
    | none => pure ()
    | some entry => do
        let http := entry.http
        if entry.parseRefusal then do
          let parseErrorType := some "http.parse_error"
          Otel.Observer.recordMetric adapter.state.observer
            (.activeRequests .server (-1) (some "_OTHER") none http)
          Otel.Observer.recordMetric adapter.state.observer
            (.bodySize .server .request "_OTHER" none (some 400)
              complete.lifecycle.bytes.requestBytes http parseErrorType)
          Otel.Observer.recordMetric adapter.state.observer
            (.bodySize .server .response "_OTHER" none (some 400)
              complete.lifecycle.bytes.responseBytes http parseErrorType)
          Otel.Observer.endSpan entry.span
            (Otel.Observer.parseRefusalEnd "request parse refused")
        else do
          let status? := outcomeStatus? complete.lifecycle.outcome
          let outcomeErrorType? := HttpOtel.errorType? complete.lifecycle.outcome
          let errorMessage? := outcomeMessage? complete.lifecycle.outcome
          Otel.Observer.recordMetric adapter.state.observer
            (.activeRequests .server (-1) (some entry.methodText) entry.route? http)
          Otel.Observer.recordMetric adapter.state.observer
            (.bodySize .server .request entry.methodText entry.route? status?
              complete.lifecycle.bytes.requestBytes http outcomeErrorType?)
          Otel.Observer.recordMetric adapter.state.observer
            (.bodySize .server .response entry.methodText entry.route? status?
              complete.lifecycle.bytes.responseBytes http outcomeErrorType?)
          Otel.Observer.endSpan entry.span
            { statusCode := status?
              error? := errorMessage?
              errorType? := outcomeErrorType?
              http := {} }

end ServerH2StartAdapter

end HttpOtel

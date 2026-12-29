/-
Completion-only H2 server observer adapter over the observer API's HTTP metrics.

The server seam for HTTP/2 exposes only a terminal `ServerLifecycle` with no start hook, no
incoming headers and no stream identifier. This adapter therefore records only what a completion
can truthfully provide: the request duration in seconds from `lifecycle.durationMs`, both
body-size histograms in bytes, and the bounded method, route, status and error attributes. It
starts no span, records no active-request gauge and emits no failure or slow logs, because those
require a start handle with an attributable span. In particular, it never pairs concurrent
completions by order or route to fabricate spans.

A parse-refused lifecycle (no method, no route template and a `.parse` failure) maps to method
`_OTHER`, status 400, `http.parse_error`, no route template and zero request/response bytes.
-/
import Http.Telemetry
import Otel.Observer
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

end HttpOtel

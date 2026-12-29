/-
Generic H1 server adapter over the observer API.

The adapter takes plain start and completion records and an options value. An application wires
`onStart`, `onComplete` and `localContext` into its server telemetry hooks keyed by `requestId`,
so this package stays independent of any server framework. All adapter work happens only for an
enabled observer and a recording start span: an unsampled or non-recording start stores no entry,
records no metric and installs no local context. Completion records the active-request decrement,
the request and response body-size histograms (both directions, including zero-byte bodies) and
then ends the span, which emits duration in seconds and the observer's failure and slow logs. The
adapter reads no clock and has no non-recording duration fallback.

A parse-refused request starts and ends through the observer API's parse-refusal helpers: method
`_OTHER`, status 400, `http.parse_error`, no route template and no raw path or query. The
application supplies only an opaque request identifier and the supplied header pairs; no raw
request target ever enters an attribute or log.
-/
import Http.Telemetry
import Http.Value
import Otel.Observer
import Std.Sync
import HttpOtel.Propagation
import HttpOtel.Mapping
import HttpOtel.Route

namespace HttpOtel

/-- Inputs for starting one server request. `requestId` identifies the request between start and
completion; `method?` is absent when parsing refused before a method was known, and
`routeTemplate?` is the application's unvalidated template text. -/
structure ServerStart where
  /-- Correlating identifier chosen by the application for this request. -/
  requestId : Nat
  /-- Whether the request target could not be parsed. -/
  parseRefusal : Bool := false
  /-- The request method, when known. -/
  method? : Option Http.Method := none
  /-- The application-supplied route template, when matched. -/
  routeTemplate? : Option Http.Telemetry.RouteTemplate := none
  /-- Incoming request header pairs used for W3C parent extraction. -/
  headers : Array (String × String) := #[]
deriving Repr, BEq

/-- Inputs for completing one server request: the start record and its terminal lifecycle. -/
structure ServerComplete where
  /-- The matching start record. -/
  start : ServerStart
  /-- The terminal request lifecycle. -/
  lifecycle : Http.Telemetry.ServerLifecycle
deriving Repr, BEq

private structure ServerEntry where
  requestId : Nat
  parseRefusal : Bool
  methodText : String
  route? : Option Otel.Observer.RouteTemplate
  span : Otel.Observer.ObserverSpan
  http : Otel.Observer.HttpContext

private structure ServerState where
  observer : Otel.Observer
  options : ServerOptions
  entries : Std.Mutex (List ServerEntry)

/-- Stateful server observer adapter sharing one active-request table, the observer handle and
the server context options. -/
structure ServerAdapter where
  private mk ::
  private state : ServerState

namespace ServerAdapter

/-- Create a server adapter around an observer handle and server options; the default inert
observer performs no work. -/
def new (observer : Otel.Observer := Otel.Observer.inert)
    (options : ServerOptions := {}) : IO ServerAdapter := do
  let entries ← Std.Mutex.new ([] : List ServerEntry)
  let state : ServerState := { observer := observer, options := options, entries := entries }
  pure (ServerAdapter.mk state)

private def methodTextOf (start : ServerStart) : String :=
  if start.parseRefusal then
    "_OTHER"
  else
    match start.method? with
    | some method => method.toString
    | none => "_OTHER"

/-- Start telemetry for one server request. Disabled or non-recording starts perform no table,
metric, clock or local work. -/
def onStart (adapter : ServerAdapter) (start : ServerStart) : IO Unit := do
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
        let entry : ServerEntry :=
          { requestId := start.requestId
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
disabled observer, an unknown request, a parse refusal or a non-recording span. -/
def localContext (adapter : ServerAdapter) (start : ServerStart) :
    IO (Option LeanIn.Task.Local) := do
  if !adapter.state.observer.enabled then
    pure none
  else do
    let found ← adapter.state.entries.atomically do
      let entries ← get
      pure (entries.find? fun entry => entry.requestId == start.requestId)
    match found with
    | some entry =>
        if !entry.parseRefusal && entry.span.context.isValid then
          pure (some (Otel.LeanIn.localWithSpanContext entry.span.context {}))
        else
          pure none
    | none => pure none

private def takeEntry (list : List ServerEntry) (requestId : Nat) :
    Option ServerEntry × List ServerEntry :=
  match list with
  | [] => (none, [])
  | entry :: rest =>
      if entry.requestId == requestId then
        (some entry, rest)
      else
        let (found, kept) := takeEntry rest requestId
        (found, entry :: kept)

/-- Complete telemetry for one server request. Disabled completions and unknown or non-recording
starts perform no metric, clock or log work. -/
def onComplete (adapter : ServerAdapter) (complete : ServerComplete) : IO Unit := do
  if !adapter.state.observer.enabled then
    pure ()
  else do
    let removed ← adapter.state.entries.atomically do
      let entries ← get
      let (found, kept) := takeEntry entries complete.start.requestId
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

end ServerAdapter

end HttpOtel

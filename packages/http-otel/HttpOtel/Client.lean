/-
Stateful client telemetry adapter over the observer API.

The adapter implements the seam's `Http.Telemetry.Observer` for outbound client calls. One logical
request starts one client span at `onClientStart`; all adapter work beyond the enabled and
recording checks — table entries, active-request and body-size metrics, header injection and span
completion — happens only for an enabled observer whose started span is recording. Duration in
seconds comes only from `ObserverSpan.endSpan`, which emits the duration metric and failure/slow
logs; the adapter reads no clock and has no non-recording fallback. Payload byte totals come from
`ClientLifecycle.bytes` and retry counts from `ClientLifecycle.retries`; the payload, attempt,
retry and redirect callbacks are no-ops.

Active entries carry the request's lifecycle token (`requestId`). When the token is nonzero,
header preparation and completion correlate strictly by token, never falling back to thread,
method or URL; the started client span's W3C context is injected for hop and attempt preparation.
A token-zero request (the inert default from callers that allocate no token) keeps the legacy
correlation: entries are keyed by the executing thread id (`IO.getTID`) together with the request
method and destination URL, and header preparation first correlates a valid request `traceparent`
with an active span's trace and span ids. Completion for a token-zero request attributes the
stored entry deterministically (thread and method/URL first, then thread, then method/URL).

A supplied `ClientStart.parent` trace context is mapped into the observer's parent span context
so the started client span is its child; an absent parent starts a root span. A supplied
`DestinationRole` maps to the bounded redacted client context instead of the real scheme, host and
port. Unsampled or disabled starts record no entry and perform no table, metric or injection work.
-/
import Http.Telemetry
import Http.Value
import Http.Protocol
import Otel.Observer
import Std.Sync
import HttpOtel.Propagation
import HttpOtel.Mapping

namespace HttpOtel

private structure ClientEntry where
  requestId : Nat
  tid : UInt64
  methodText : String
  url : Http.Url
  span : Otel.Observer.ObserverSpan
  http : Otel.Observer.HttpContext

private structure ClientState where
  observer : Otel.Observer
  entries : Std.Mutex (List ClientEntry)

/-- Stateful client observer adapter sharing one active-request table and the observer handle. -/
structure ClientAdapter where
  private mk ::
  private state : ClientState

namespace ClientAdapter

/-- Create a client adapter around an observer handle; the default inert observer performs no
work. -/
def new (observer : Otel.Observer := Otel.Observer.inert) : IO ClientAdapter := do
  let entries ← Std.Mutex.new ([] : List ClientEntry)
  let state : ClientState := { observer := observer, entries := entries }
  pure (ClientAdapter.mk state)

private def entryMatchesContext (entry : ClientEntry) (ctx : Otel.SpanContext) : Bool :=
  entry.span.context.traceId == ctx.traceId && entry.span.context.spanId == ctx.spanId

private def activeContext (adapter : ClientAdapter) (request : Http.Request) :
    IO (Option Otel.SpanContext) := do
  let headerContext? := extractFromRequest request
  let tid ← IO.getTID
  let methodText := request.method.toString
  adapter.state.entries.atomically do
    let entries ← get
    match headerContext? with
    | some ctx =>
        match entries.find? fun entry => entryMatchesContext entry ctx with
        | some entry => pure (some entry.span.context)
        | none =>
            match entries.find? fun entry =>
                entry.tid == tid && entry.methodText == methodText && entry.url == request.url with
            | some entry => pure (some entry.span.context)
            | none => pure none
    | none =>
        match entries.find? fun entry =>
            entry.tid == tid && entry.methodText == methodText && entry.url == request.url with
        | some entry => pure (some entry.span.context)
        | none => pure none

private def preparedHeaders (adapter : ClientAdapter) (requestId : Nat)
    (request : Http.Request) : IO (Array Http.Header) := do
  if !adapter.state.observer.enabled then
    pure #[]
  else if requestId != 0 then
    let found ← adapter.state.entries.atomically do
      pure ((← get).find? fun entry => entry.requestId == requestId)
    match found with
    | some entry => pure (injectHeaders entry.span.context)
    | none => pure #[]
  else
    match ← activeContext adapter request with
    | some ctx => pure (injectHeaders ctx)
    | none => pure #[]

private def takeEntry (list : List ClientEntry) (predicate : ClientEntry → Bool) :
    Option ClientEntry × List ClientEntry :=
  match list with
  | [] => (none, [])
  | entry :: rest =>
      if predicate entry then
        (some entry, rest)
      else
        let (found, kept) := takeEntry rest predicate
        (found, entry :: kept)

/-- The seam observer backed by this client adapter. Every callback is inert when the adapter's
observer is disabled; recording work is performed only for a recording client span. -/
def observer (adapter : ClientAdapter) : Http.Telemetry.Observer where
  prepareHop := fun ctx request => preparedHeaders adapter ctx.requestId request
  prepareAttempt := fun ctx request => preparedHeaders adapter ctx.requestId request
  onClientStart := fun start => do
    if !adapter.state.observer.enabled then
      pure ()
    else do
      let http := clientContext start
      let methodText := start.method.toString
      let parent? := start.parent.bind spanContextOfTraceContext
      let span ← Otel.Observer.startClientSpan adapter.state.observer
        { method := methodText, parent? := parent?, http := http }
      if !span.isRecording then
        pure ()
      else do
        let tid ← IO.getTID
        let entry : ClientEntry :=
          { requestId := start.requestId, tid := tid, methodText := methodText,
            url := start.url, span := span, http := http }
        adapter.state.entries.atomically do
          modify fun entries => entries ++ [entry]
        Otel.Observer.recordMetric adapter.state.observer
          (.activeRequests .client 1 (some methodText) none http)
  onAttempt := fun _ => do
    if !adapter.state.observer.enabled then
      pure ()
    else
      pure ()
  onPayload := fun _ => do
    if !adapter.state.observer.enabled then
      pure ()
    else
      pure ()
  onRetry := fun _ => do
    if !adapter.state.observer.enabled then
      pure ()
    else
      pure ()
  onRedirect := fun _ => do
    if !adapter.state.observer.enabled then
      pure ()
    else
      pure ()
  onClientComplete := fun lifecycle => do
    if !adapter.state.observer.enabled then
      pure ()
    else do
      let methodText := lifecycle.method.toString
      let removed ←
        if lifecycle.requestId != 0 then
          adapter.state.entries.atomically do
            let entries ← get
            let (found, kept) :=
              takeEntry entries fun entry => entry.requestId == lifecycle.requestId
            set kept
            pure found
        else do
          let tid ← IO.getTID
          adapter.state.entries.atomically do
            let entries ← get
            let (found, kept) :=
              match takeEntry entries fun entry =>
                  entry.tid == tid && entry.methodText == methodText &&
                    entry.url == lifecycle.url with
              | (some entry, kept) => (some entry, kept)
              | (none, _) =>
                  match takeEntry entries fun entry => entry.tid == tid with
                  | (some entry, kept) => (some entry, kept)
                  | (none, _) =>
                      takeEntry entries fun entry =>
                        entry.methodText == methodText && entry.url == lifecycle.url
            set kept
            pure found
      match removed with
      | none => pure ()
      | some entry => do
          let http := entry.http
          let status? := outcomeStatus? lifecycle.outcome
          let outcomeErrorType? := HttpOtel.errorType? lifecycle.outcome
          let errorMessage? := outcomeMessage? lifecycle.outcome
          Otel.Observer.recordMetric adapter.state.observer
            (.activeRequests .client (-1) (some entry.methodText) none http)
          Otel.Observer.recordMetric adapter.state.observer
            (.bodySize .client .request entry.methodText none status?
              lifecycle.bytes.requestBytes http outcomeErrorType?)
          Otel.Observer.recordMetric adapter.state.observer
            (.bodySize .client .response entry.methodText none status?
              lifecycle.bytes.responseBytes http outcomeErrorType?)
          Otel.Observer.endSpan entry.span
            { statusCode := status?
              error? := errorMessage?
              errorType? := outcomeErrorType?
              resendCount? := some lifecycle.retries
              http := {} }

end ClientAdapter

/-- Convenience client observer over a fresh adapter around the supplied observer handle. -/
def clientObserver (observer : Otel.Observer := Otel.Observer.inert) :
    IO Http.Telemetry.Observer := do
  let adapter ← ClientAdapter.new observer
  pure adapter.observer

end HttpOtel

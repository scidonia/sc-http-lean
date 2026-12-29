/-
Typed mapping from the HTTP telemetry seam to the observer API's bounded attributes.

The observer accepts only bounded HTTP semantic-convention fields: client and server
`Observer.HttpContext` values, a decimal status code or bounded failure kind as `errorType?`, and
a fixed failure message. Raw paths, URLs, headers and adapter detail text never enter these
values. Durations convert from milliseconds to seconds for completion-only metric recording.

A client request that supplies a bounded `DestinationRole` exports only that role text as the
server address, with no scheme, port, path, query or signed URL material; a request without a
role exports its real destination scheme, host and effective port as before.
-/
import Http.Telemetry
import Http.Protocol
import Http.Value
import Otel.Observer

namespace HttpOtel

/-- Server-side HTTP context options: scheme, optional address and port, and protocol name and
version. -/
structure ServerOptions where
  /-- `url.scheme`, when known. -/
  scheme : String := "http"
  /-- `server.address`, when known. -/
  serverAddress? : Option String := none
  /-- `server.port`, when known. -/
  serverPort? : Option Nat := none
  /-- `network.protocol.name`. -/
  protocolName : String := "http"
  /-- `network.protocol.version`. -/
  protocolVersion : String := "1.1"
deriving Repr, BEq

/-- The effective port of a client URL: its explicit port when present, otherwise 443 for
`https` and 80 for every other scheme. -/
def effectivePort (url : Http.Url) : Nat :=
  match url.port with
  | some port => port
  | none => if url.scheme.toLower == "https" then 443 else 80

/-- The protocol name and version pair for a selected client protocol; `none` omits both
fields. -/
def protocolFields (protocol : Option Http.Protocol.Selected) :
    Option String × Option String :=
  match protocol with
  | none => (none, none)
  | some .http1 => (some "http", some "1.1")
  | some .http2 => (some "http", some "2")
  | some .http3 => (some "http", some "3")

/-- Build the client `HttpContext` from a client request start. Without a destination role it maps
the URL scheme, host, effective port and selected protocol, with no route template. With a
destination role it emits only the bounded role text as `serverAddress`, omitting the scheme,
port and route template, and reads no host, port, path, query or signed URL value from the URL. -/
def clientContext (start : Http.Telemetry.ClientStart) : Otel.Observer.HttpContext :=
  let (protocolName, protocolVersion) := protocolFields start.protocol
  match start.destinationRole with
  | some role =>
      { urlScheme := none
        serverAddress := some role.text
        serverPort := none
        networkProtocolName := protocolName
        networkProtocolVersion := protocolVersion
        urlTemplate := none }
  | none =>
      { urlScheme := some start.url.scheme
        serverAddress := some start.url.host
        serverPort := some (effectivePort start.url)
        networkProtocolName := protocolName
        networkProtocolVersion := protocolVersion
        urlTemplate := none }

/-- Map a seam `TraceContext` to the observer API's span context, preserving trace id, span id,
trace flags and optional tracestate. Pure; an invalid context maps to `none`. -/
def spanContextOfTraceContext (ctx : Http.Telemetry.TraceContext) :
    Option Otel.SpanContext :=
  Otel.SpanContext.parse? (Http.Telemetry.TraceContext.format ctx)
    (ctx.traceState.getD "")

/-- Build the server `HttpContext` from server options and an already validated route template. -/
def serverContext (options : ServerOptions)
    (urlTemplate? : Option Otel.Observer.RouteTemplate := none) :
    Otel.Observer.HttpContext :=
  { urlScheme := some options.scheme
    serverAddress := options.serverAddress?
    serverPort := options.serverPort?
    networkProtocolName :=
      if options.protocolName.isEmpty then none else some options.protocolName
    networkProtocolVersion :=
      if options.protocolVersion.isEmpty then none else some options.protocolVersion
    urlTemplate := urlTemplate? }

/-- The bounded `error.type` value for a failure kind. No raw path, URL, header or adapter
detail text is carried. -/
def failureErrorType (kind : Http.Telemetry.FailureKind) : String :=
  match kind with
  | .transport => "transport"
  | .timeout => "timeout"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .signer => "signer"
  | .unsupportedLocation => "unsupported_location"
  | .invalidRetryBudget => "invalid_retry_budget"
  | .bodyTooLarge => "body_too_large"
  | .unsupported => "unsupported"
  | .parse => "http.parse_error"
  | .reset => "reset"
  | .protocol => "protocol"
  | .handler => "handler"
  | .refused => "refused"
  | .adapterFailure _ => "adapter_failure"
  | .other => "other"

/-- Status code for a completed response; a failure has no status code. -/
def outcomeStatus? (outcome : Http.Telemetry.Outcome) : Option Nat :=
  match outcome with
  | .response status => some status.code
  | .failure _ => none

/-- Bounded `errorType?` value: a completed response at or above 400 carries its decimal status
text, a failure carries its bounded failure-kind value, and a response below 400 carries none. -/
def errorType? (outcome : Http.Telemetry.Outcome) : Option String :=
  match outcome with
  | .response status =>
      if status.code >= 400 then some (toString status.code) else none
  | .failure kind => some (failureErrorType kind)

/-- The bounded, nonempty `error?` message for a failure kind. -/
def failureMessage (kind : Http.Telemetry.FailureKind) : String :=
  match kind with
  | .transport => "transport failure"
  | .timeout => "request timeout"
  | .deadline => "request deadline exceeded"
  | .cancelled => "request cancelled"
  | .signer => "request signing failed"
  | .unsupportedLocation => "unsupported redirect location"
  | .invalidRetryBudget => "invalid retry budget"
  | .bodyTooLarge => "body too large"
  | .unsupported => "unsupported operation"
  | .parse => "request parse refused"
  | .reset => "connection reset"
  | .protocol => "protocol error"
  | .handler => "handler failure"
  | .refused => "connection refused"
  | .adapterFailure _ => "adapter failure"
  | .other => "request failed"

/-- The bounded `error?` message for a failed outcome; a completed response carries none. -/
def outcomeMessage? (outcome : Http.Telemetry.Outcome) : Option String :=
  match outcome with
  | .response _ => none
  | .failure kind => some (failureMessage kind)

/-- Convert a duration in milliseconds to seconds. -/
def secondsFromMs (milliseconds : Nat) : Float :=
  milliseconds.toFloat / 1000.0

end HttpOtel

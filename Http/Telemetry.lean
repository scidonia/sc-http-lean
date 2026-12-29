import Http.Value
import Http.Protocol

/-!
Pure, observer-agnostic telemetry seam shared by the HTTP client and server.

The data types in this module are pure Lean values. The module imports only `Http.Value` and
`Http.Protocol`; it depends on no `LeanIn`, `Std.Async` or `Otel` modules, and defines no clock,
socket or randomness. Client records optionally carry a stable lifecycle token (`requestId`,
`0` meaning unallocated), a resolved parent W3C trace context (`parent`) and a bounded logical
destination role (`destinationRole`); all three default to inert values so existing callers and
observers remain source-compatible.
-/

namespace Http.Telemetry

/-- An application-supplied route template (for example "/users/{id}"), never a raw request path.
Validation and template matching belong to the application and its adapter. -/
structure RouteTemplate where
  /-- The template text chosen by the application. -/
  text : String
deriving Repr, BEq, DecidableEq

/-- Payload-byte counts for one request/response direction. Counts are octets observed by the
caller; no content coding is decoded. -/
structure PayloadBytes where
  requestBytes : Nat := 0
  responseBytes : Nat := 0
deriving Repr, BEq, DecidableEq

/-- How a request lifecycle ended, independent of any observer's error type. -/
inductive FailureKind where
  | transport
  | timeout
  | deadline
  | cancelled
  | signer
  | unsupportedLocation
  | invalidRetryBudget
  | bodyTooLarge
  | unsupported
  | parse
  | reset
  | protocol
  | handler
  | refused
  | adapterFailure (detail : String)
  | other
deriving Repr, BEq, DecidableEq

/-- Terminal outcome of a request or attempt: `.response status` is a completed exchange,
`.failure .cancelled` is cancellation, `.failure .deadline` is a deadline, and every other
`.failure kind` is a typed failure. -/
inductive Outcome where
  | response (status : Status)
  | failure (kind : FailureKind)
deriving Repr, BEq, DecidableEq

/-- A canonical W3C Trace Context value: `traceId` is 32 lowercase hex digits and not all zero,
`spanId` is 16 lowercase hex digits and not all zero, `traceFlags` is an 8-bit value (default
sampled `1`), and `traceState` is an optional canonical tracestate string. The constructor is
private; values come from `parse?` or `ofParts?`. -/
structure TraceContext where
  private mk ::
  traceId : String
  spanId : String
  traceFlags : Nat := 1
  traceState : Option String := none
deriving Repr, BEq, DecidableEq

namespace TraceContext

private def isLowerHexChar (c : Char) : Bool :=
  let n := c.toNat
  (48 <= n && n <= 57) || (97 <= n && n <= 102)

private def hexVal? (c : Char) : Option Nat :=
  let n := c.toNat
  if 48 <= n && n <= 57 then some (n - 48)
  else if 97 <= n && n <= 102 then some (n - 87)
  else none

private def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

private def isWhitespaceChar (c : Char) : Bool :=
  let n := c.toNat
  n == 9 || n == 10 || n == 11 || n == 12 || n == 13 || n == 32

private def isPrintableAscii (c : Char) : Bool :=
  let n := c.toNat
  32 <= n && n <= 126

private def isKeyChar (c : Char) : Bool :=
  let n := c.toNat
  (97 <= n && n <= 122) || (48 <= n && n <= 57) ||
    n == 42 || n == 45 || n == 47 || n == 95

private def validKey (key : String) : Bool :=
  match key.splitOn "@" with
  | [only] =>
    let n := only.length
    n >= 1 && n <= 256 && only.toList.all isKeyChar
  | [tenant, system] =>
    let n := tenant.length + system.length + 1
    tenant.length >= 1 && system.length >= 1 && n <= 256 &&
      tenant.toList.all isKeyChar && system.toList.all isKeyChar
  | _ => false

private def isValueChar (c : Char) : Bool :=
  isPrintableAscii c && c != ',' && c != '='

private def validValue (value : String) : Bool :=
  let chars := value.toList
  if chars.length > 256 || !chars.all isValueChar then false
  else
    match chars with
    | [] => true
    | first :: _ =>
      if isWhitespaceChar first then false
      else
        match chars.reverse with
        | last :: _ => !isWhitespaceChar last
        | [] => true

private def validMember (member : String) : Bool :=
  match member.splitOn "=" with
  | [key, value] => validKey key && validValue value
  | _ => false

/-- Whether `text` is a valid canonical tracestate accepted by `parse?`/`ofParts?`. -/
def validTraceState (text : String) : Bool :=
  let chars := text.toList
  if chars.isEmpty || chars.length > 512 then false
  else if !chars.all isPrintableAscii then false
  else
    match chars with
    | [] => false
    | first :: _ =>
      if isWhitespaceChar first then false
      else
        match chars.reverse with
        | last :: _ =>
          if isWhitespaceChar last then false
          else
            let members := text.splitOn ","
            members.length <= 32 && members.all validMember
        | [] => false

private def normalizeTraceState (traceState : Option String) :
    Option (Option String) :=
  match traceState with
  | none => some none
  | some text =>
    if text.toList.all isWhitespaceChar then some none
    else if validTraceState text then some (some text)
    else none

/-- Build a canonical value from parts, validating identifier lengths/lowercase hex/nonzero,
`traceFlags ≤ 255`, and the optional tracestate. -/
def ofParts? (traceId spanId : String) (traceFlags : Nat := 1)
    (traceState : Option String := none) : Option TraceContext :=
  if traceId.length != 32 then none
  else if !traceId.toList.all isLowerHexChar then none
  else if traceId.toList.all (fun c => c == '0') then none
  else if spanId.length != 16 then none
  else if !spanId.toList.all isLowerHexChar then none
  else if spanId.toList.all (fun c => c == '0') then none
  else if traceFlags > 255 then none
  else
    match normalizeTraceState traceState with
    | some normalized => some (TraceContext.mk traceId spanId traceFlags normalized)
    | none => none

/-- Format the value as a lowercase version-`00` W3C traceparent
`00-<traceId>-<spanId>-<2-hex traceFlags>`. -/
def format (context : TraceContext) : String :=
  "00-" ++ context.traceId ++ "-" ++ context.spanId ++ "-" ++
    String.ofList [hexDigit (context.traceFlags / 16), hexDigit (context.traceFlags % 16)]

/-- Parse a strict W3C traceparent (version `00`, exact 55 bytes
`00-<32 lowercase hex>-<16 lowercase hex>-<2 lowercase hex>`, nonzero trace and
span identifiers) with an optional tracestate; invalid input returns `none`.
Empty/whitespace-only tracestate normalizes to `none`; invalid tracestate is
refused. -/
def parse? (traceparent : String) (traceState : Option String := none) :
    Option TraceContext :=
  match traceparent.splitOn "-" with
  | [version, traceId, spanId, flags] =>
    if version != "00" then none
    else
      match flags.toList with
      | [hi, lo] =>
        match hexVal? hi, hexVal? lo with
        | some a, some b => ofParts? traceId spanId (a * 16 + b) traceState
        | _, _ => none
      | _ => none
  | _ => none

end TraceContext

/-- A bounded logical destination role/name (for example `storage.read`) that an application may
report instead of exposing a real host, port, path or signed URL. Nonempty ASCII text of at most
`maxLength` bytes over `A-Z a-z 0-9 . _ -`; the constructor is private. -/
structure DestinationRole where
  private mk ::
  text : String
deriving Repr, BEq, DecidableEq

namespace DestinationRole

/-- Maximum role length in bytes. -/
def maxLength : Nat := 64

private def isChar (c : Char) : Bool :=
  let n := c.toNat
  (65 <= n && n <= 90) || (97 <= n && n <= 122) || (48 <= n && n <= 57) ||
    n == 45 || n == 46 || n == 95

/-- Whether `text` is a valid bounded destination role. -/
def valid (text : String) : Bool :=
  let chars := text.toList
  !chars.isEmpty && chars.length <= maxLength && chars.all isChar

/-- Build a bounded role, or `none` when empty, overlong or containing any character outside
`A-Z a-z 0-9 . _ -` (so `:`, `/`, `?`, `&`, `=`, `%`, whitespace, control and non-ASCII characters
are refused). -/
def of? (text : String) : Option DestinationRole :=
  if valid text then some (DestinationRole.mk text) else none

end DestinationRole

/-- Context of one redirect hop: hop 0 is the initial request, hop 1 the first followed redirect.
`requestId` is the client lifecycle token (`0` when unallocated), `parent` the resolved explicit
or ambient trace parent, and `destinationRole` an optional bounded logical destination role; all
three default to inert values. -/
structure HopContext where
  hop : Nat
  requestId : Nat := 0
  parent : Option TraceContext := none
  destinationRole : Option DestinationRole := none
deriving Repr, BEq, DecidableEq

/-- Context of one transport attempt: one-based `attempt` within a zero-based `hop`, plus the
defaulted lifecycle token, parent trace context and destination role. -/
structure AttemptContext where
  hop : Nat
  attempt : Nat
  requestId : Nat := 0
  parent : Option TraceContext := none
  destinationRole : Option DestinationRole := none
deriving Repr, BEq, DecidableEq

/-- One transport attempt observed by the seam. `bytes` are this attempt's request payload bytes
and response payload bytes (zero when that direction is unknown or absent). `requestId`,
`parent` and `destinationRole` carry the defaulted lifecycle token, trace parent and destination
role. -/
structure AttemptObservation where
  hop : Nat
  attempt : Nat
  outcome : Outcome
  bytes : PayloadBytes
  requestId : Nat := 0
  parent : Option TraceContext := none
  destinationRole : Option DestinationRole := none
deriving Repr, BEq, DecidableEq

/-- A replay decision: `attempt` (one-based) was followed by a retry after `delayMs`. -/
structure RetryObservation where
  hop : Nat
  attempt : Nat
  delayMs : Nat
  outcome : Outcome
deriving Repr, BEq, DecidableEq

/-- What the redirect policy or route did with a followable response. -/
inductive RedirectKind where
  | followed
  | notFollowed
  | hopLimit
  | blocked
  | unsupportedLocation
deriving Repr, BEq, DecidableEq

/-- A redirect decision for the response at `hop`. Carries no raw `Location` value. -/
structure RedirectObservation where
  hop : Nat
  status : Status
  kind : RedirectKind
deriving Repr, BEq, DecidableEq

/-- Destination and method of a client request when it starts, before its first hop. `url` is the
request destination: its `scheme`, `host` and `port` identify the authority and its `path`/`query`
the request target. `protocol` is `none` from the core session, which performs no negotiation; a
transport adapter that knows the negotiated protocol may report it through its own seam.
`requestId` is the client lifecycle token (`0` when unallocated), `parent` the resolved explicit
or ambient trace parent, and `destinationRole` an optional bounded logical destination role; all
three default to inert values. -/
structure ClientStart where
  method : Method
  url : Url
  protocol : Option Http.Protocol.Selected := none
  requestId : Nat := 0
  parent : Option TraceContext := none
  destinationRole : Option DestinationRole := none
deriving Repr, BEq

/-- Which direction a payload byte increment belongs to. -/
inductive PayloadDirection where
  | request
  | response
deriving Repr, BEq, DecidableEq

/-- One observed payload-byte increment for a transport attempt. `bytes` is positive. `hop` and
`attempt` identify the attempt that observed the increment. -/
structure PayloadObservation where
  hop : Nat
  attempt : Nat
  direction : PayloadDirection
  bytes : Nat
deriving Repr, BEq, DecidableEq

/-- One logical client request lifecycle. `retries` is the total number of replayed attempts
across hops, `redirects` the number of followed redirect hops, and `bytes` is the sum over
attempts of the observed per-attempt request and response payload bytes (equal to the sum of the
`PayloadObservation` increments). `outcome` uses `.response` for a completed response,
`.failure .cancelled` for cancellation, `.failure .deadline` for a deadline and `.failure kind`
for every other failure. `durationMs` is supplied by an adapter; the core session reads no clock
and leaves it `none`. `requestId` is the client lifecycle token (`0` when unallocated), `parent`
the resolved explicit or ambient trace parent, and `destinationRole` an optional bounded logical
destination role; all three default to inert values. -/
structure ClientLifecycle where
  method : Method
  url : Url
  outcome : Outcome
  retries : Nat
  redirects : Nat
  bytes : PayloadBytes
  durationMs : Option Nat := none
  requestId : Nat := 0
  parent : Option TraceContext := none
  destinationRole : Option DestinationRole := none
deriving Repr, BEq

/-- One logical server request lifecycle. `routeTemplate` is the application-supplied template;
there is no field for the raw request path. `method` is `none` when parsing refused before a
method was known. `durationMs` is supplied by the server adapter. -/
structure ServerLifecycle where
  method : Option Method
  routeTemplate : Option RouteTemplate
  outcome : Outcome
  bytes : PayloadBytes
  durationMs : Option Nat := none
deriving Repr, BEq, DecidableEq

/-- The public, composable observer-agnostic telemetry seam. All callbacks are inert by default;
application code supplies or composes its own `Observer` value, and the core session imposes no
logging policy.

`onClientStart` runs once per logical client request, after the route's validation, budget,
capability and base-preparation checks and before the first `prepareHop`; it carries the method,
destination URL, optional selected protocol (`none` from the core session), the defaulted
lifecycle token `requestId`, trace `parent` and `destinationRole`. No other callback runs before
`onClientStart`, and every `onClientComplete` follows an `onClientStart`.

The client records (`HopContext`, `AttemptContext`, `AttemptObservation`, `ClientStart`,
`ClientLifecycle`) carry `requestId`, `parent` and `destinationRole` additively with inert
defaults (`0`, `none`, `none`), so sessions and observers that omit them keep their existing
behavior. The data types are pure Lean values: this module imports only `Http.Value` and
`Http.Protocol`, with no `LeanIn`, `Std.Async` or `Otel` dependency and no clock, socket or
randomness.

`prepareHop` runs once at the start of each hop (initial request and every followed redirect) on
the hop's base request and returns headers to inject before per-attempt signing.
`prepareAttempt` runs once before every transport send, after the profile/signer attempt
preparation, and returns headers to inject for that attempt only (for example a per-attempt trace
header). Returned headers are merged over the request with same-name injection overriding
existing fields, deterministically; an empty array leaves the request unchanged. An exception
raised by a hook propagates unchanged from the session entry point.

`onPayload` reports each observed nonzero payload-byte increment with its hop, attempt and
direction: a whole-body request increment when an attempt is about to send, request increments as
a source-backed body is pulled, a whole-response increment when an attempt returns a response,
and response increments as incremental stream payload is delivered. `onAttempt` reports the
attempt's terminal outcome and its accumulated request/response byte counts after the attempt's
payload increments and after the existing trace event. `onRetry` precedes the sleep for a replay;
`onRedirect` follows the existing redirect trace event; `onClientComplete` reports the terminal
lifecycle last.

Observation callbacks are called in the order the steps occur, immediately after the existing
`Config.trace` event for the same step where one exists (payload increments for a whole response
are reported after that trace event and before `onAttempt`). -/
structure Observer where
  prepareHop : HopContext → Request → IO (Array Header) := fun _ _ => pure #[]
  prepareAttempt : AttemptContext → Request → IO (Array Header) := fun _ _ => pure #[]
  onClientStart : ClientStart → IO Unit := fun _ => pure ()
  onAttempt : AttemptObservation → IO Unit := fun _ => pure ()
  onPayload : PayloadObservation → IO Unit := fun _ => pure ()
  onRetry : RetryObservation → IO Unit := fun _ => pure ()
  onRedirect : RedirectObservation → IO Unit := fun _ => pure ()
  onClientComplete : ClientLifecycle → IO Unit := fun _ => pure ()
  onServerComplete : ServerLifecycle → IO Unit := fun _ => pure ()

/-- The inert seam: all defaults. -/
def Observer.inert : Observer := {}

end Http.Telemetry

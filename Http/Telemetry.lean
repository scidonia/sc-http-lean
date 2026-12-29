import Http.Value
import Http.Protocol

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

/-- Context of one redirect hop: hop 0 is the initial request, hop 1 the first followed redirect. -/
structure HopContext where
  hop : Nat
deriving Repr, BEq, DecidableEq

/-- Context of one transport attempt: one-based `attempt` within a zero-based `hop`. -/
structure AttemptContext where
  hop : Nat
  attempt : Nat
deriving Repr, BEq, DecidableEq

/-- One transport attempt observed by the seam. `bytes` are this attempt's request payload bytes
and response payload bytes (zero when that direction is unknown or absent). -/
structure AttemptObservation where
  hop : Nat
  attempt : Nat
  outcome : Outcome
  bytes : PayloadBytes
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
transport adapter that knows the negotiated protocol may report it through its own seam. -/
structure ClientStart where
  method : Method
  url : Url
  protocol : Option Http.Protocol.Selected := none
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
and leaves it `none`. -/
structure ClientLifecycle where
  method : Method
  url : Url
  outcome : Outcome
  retries : Nat
  redirects : Nat
  bytes : PayloadBytes
  durationMs : Option Nat := none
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
destination URL and optional selected protocol (`none` from the core session). No other callback
runs before `onClientStart`, and every `onClientComplete` follows an `onClientStart`.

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

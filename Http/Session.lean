/-
  The session driver.

  A session sends a caller's request through an injected `Transport`, follows the redirects its
  `Http.Policy.Redirect` limits allow, and returns the response the peer sent or a typed failure.
  Resolving a `Location` reference belongs here, because only the session knows the URL of the
  request that produced the response; the pure redirect decision then takes the resolved
  destination.

  For a response whose status `Http.Policy.Redirect.isFollowable` accepts, a `Location` is
  resolved as an RFC 3986 reference against the request's URL: its fragment is removed first, an
  absolute reference parses as itself, a `//authority` reference keeps only the base scheme, and
  the path-relative, query-only, fragment-only and empty forms are merged onto the base URL, with
  dot-segments removed from a merged path. A reference `Http.Value.Url.parse?` refuses is not
  followed and not guessed at: the caller receives the typed `Failure.unsupportedLocation`
  carrying the raw `Location` value, and no such redirect is followed to a guessed destination.
  The URL model accepts absolute or network references with a literal `://` in the path or query,
  bracketed IPv6 literals, and decimal ports with leading zeros, which render canonically. Parsed
  IPv6 host text is stored without brackets for transport use and bracketed in URL and `Host`
  authorities. An empty host remains unsupported; relative path forms are merged onto the base and
constructed directly, so
  `./a://b` resolves to `/dir/a://b` against a base whose directory is `/dir`. A status outside
  that set is returned as the response it is, without reading or resolving its `Location`, so even
  an unrepresentable value there never becomes a failure.

  The transport owns every effect: this module opens no socket, reads no clock, and imports no
  runtime adapter, so an adapter's own failure classes reach the caller unchanged. Each followed
  hop is decided by `Http.Policy.Redirect`, which removes the caller's `Host` field and, when the
  hop crosses origins, the `Authorization`, `Cookie`, and `Proxy-Authorization` fields.

  A `Session` is a value: the caller supplies the seam, the retry configuration, and the redirect
  bounds rather than the driver constructing them. Rendering the request and decoding the response
  belong to the transport, so this module neither re-encodes a message nor invents a response
  when an exchange fails.

  A failed exchange is replayed only when the caller's `Config` allows it. `Config.classify` maps
  each typed transport failure to a `RetryClass`, because only the caller knows what its adapter's
  error means; a response failure instead supplies its status code, which the caller lists in the
  policy's `retryableCodes`. The policy is `Http.Policy.Retry.Policy Nat`, and
  `Http.Policy.Retry.isIdempotent` refuses every replay of a non-idempotent method. Each transport
  request, including each redirect hop, starts with a fresh attempt budget. A zero `maxAttempts`
  is invalid because it forbids even the first attempt: the session returns
  `Failure.invalidRetryBudget` before any transport send.

  On a response the retry decision runs first: a caller-configured retryable status is replayed
  before the redirect policy sees it, and only a `.stop` hands the response to redirect handling.
  Waiting and jitter are effects the caller injects as `Config.sleep` and `Config.jitter`, so this
  module reads no clock and draws no random value on its own. A replay sleeps the delay the
  policy returned, jitter included, and the sampler is not run when the jitter cap is zero or when
  no replay is allowed. When no replay is left, the last transport error or response is returned
  unchanged, so the adapter's typed error reaches the caller as itself.

  A caller observes an exchange through `Config.trace`, one ordered stream of `TraceEvent`s. Each
  `TraceEvent.attempt` follows a transport send with the request, its one-based number, and the
  typed outcome, before the outcome is classified, delayed or replayed; the numbering restarts at
  one for each redirect hop. Only a response whose status `Http.Policy.Redirect.isFollowable`
  accepts has its `Location` read, so only such a response can report `TraceEvent.redirect`;
  every other status is returned without a redirect event, even when its `Location` is
  unrepresentable. For a followable status with a present `Location`, the event follows the
  resolution and the redirect decision and precedes the next hop's send or the terminal return.
  It carries the raw peer-sent value and a `RedirectTraceResult`: a representable value reports
  the `Url` the session resolved and the decision it took there, except that the source route
  reports `blocked` for a resolved destination it will not follow after the body started, while
  an unrepresentable value reports `unsupported` with no destination. A followable response at
  the cap still reports the policy's `.resolved destination (.notFollowed (.hopLimit limit))`
  without sending another request, and a response with no `Location` reports no redirect event.
  An exception a hook raises propagates from `Session.run` unchanged, so a hook is expected not
  to fail.

  A caller that needs structured observations supplies `Config.telemetry`, an
  `Http.Telemetry.Observer`. Its `onClientStart` runs once per logical client request after the
  route's validation, budget, capability and base-preparation checks and before the first
  `prepareHop`, carrying the caller's method, destination URL and `protocol := none`; no other
  callback runs before it. Its `prepareHop` hook runs once per hop on the hop's base request
  before per-attempt signing, and `prepareAttempt` runs once per transport attempt after signing;
  each returns fields merged over the request with same-name injection overriding existing
  fields, and an empty array leaves the request unchanged. Payload-byte increments are reported
  by `onPayload` with their hop, attempt and direction: a whole-body request increment when an
  attempt is about to send, one request increment per nonempty piece pulled from a source-backed
  body, a whole-response increment after the transport returns a response, and response
  increments for incremental stream payload delivered by `next?` (with any unread retained-body
  remainder reported at `await`). Zero-byte increments are not reported. An attempt observation
  reports the attempt's outcome and its accumulated request and response bytes, the retry,
  redirect and terminal client-lifecycle observations follow the corresponding `Config.trace`
  events, `onRetry` precedes a replay's sleep, and `onRedirect` follows the redirect trace event.
  The terminal lifecycle sums the reported increments across attempts with the retry and
  followed-redirect counts, and its outcome distinguishes a completed response from cancel,
  deadline and typed failures (including a stream handle's cancel or deadline signal set at its
  terminal `await`). A hook exception propagates from the route entry point unchanged, exactly as
  a `Config.trace` exception does. The default observer is inert: it injects no field, performs
  no work and reports nothing, so every existing session behavior is unchanged.

  ## Whole-response body bound

  `Session.run` and `runIO` are the legacy whole-response entry points and remain unbounded: a
  transport's `send` assembles and returns the body however many bytes the peer delivers.
  `Session.runWithBodyLimit` and `runIOWithBodyLimit` are the bounded route. They take an explicit
  finite per-call limit, defaulting to `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets),
  and carry that same limit through every bounded retry and every followed redirect hop, so the
  final typed `WireError.bodyTooLarge limit` names the selected bound. The bounded route uses the
  transport's optional `sendBounded?`; a transport without it returns
  `BoundedFailure.cannotEnforceBodyBound` and is never driven through `send`. Body bytes are
  counted as the carrier assembles them, including content-encoded bytes, without decoding.

  The driver is `IO`-typed. A caller whose own runtime is another monad drives the same
  `Session.run` through `Session.runIO`, which applies the caller's call-scoped lift from `IO` to
  that one action; `Session` and `Pool` store no runner, and `Config`, `Transport`, and every pool
  seam keep their `IO` signatures. The lift decides how the action occupies the caller's runtime,
  so this module adds no scheduling of its own, and an exception raised inside the run, such as a
  hook's, is raised inside the action the lift receives rather than converted to a typed
  `Failure`. A runtime adapter may still capture an executor inside its own `IO` transport or
  carrier; the bridge does not remove that, as `Session.runIO` documents.
-/
import Http.Session.Transport
import Http.Telemetry
import Http.Client.Profile
import Http.Client.Signer
import Http.Policy.Redirect
import Http.Policy.Retry
import Http.Wire.Types
import Std.Sync.Mutex

namespace Http.Session

/-- Why a session could not complete the caller's request. -/
inductive Failure (Error : Type) where
  /-- The transport could not carry the exchange. The adapter's typed error is preserved. -/
  | transport (error : Error)
  /-- A followable redirect response's `Location` value is not representable by the shared `Url`
  model. The raw header value is preserved so the caller can report it. -/
  | unsupportedLocation (value : String)
  /-- The session's retry policy permits no first attempt (`maxAttempts = 0`), so the exchange
  was not sent. A session never sends under a budget that forbids its first attempt. -/
  | invalidRetryBudget
  /-- Signing or profile preparation refused before any request byte was written. -/
  | signer (error : Http.Client.SignerFailure)
deriving Repr, BEq, DecidableEq

/-- Why the source-bodied route produced no complete response. It distinguishes an exchange that
never wrote a request-body byte, which the retry policy may replay, from one that did, which is
reported as `bodyStarted` and is never replayed. -/
inductive SourceSendFailure (Error : Type) where
  /-- The transport could not carry the exchange and no request-body byte was written. The retry
  policy decides whether to replay; the adapter's typed error is preserved. -/
  | transport (error : Error)
  /-- The transport failed after at least one request-body byte reached the wire. The adapter's
  error is preserved and the exchange is not replayed, because a started body may already have
  been consumed. -/
  | bodyStarted (error : Error)
  /-- A followable redirect response's `Location` value is not representable by the shared `Url`
  model. The raw header value is preserved so the caller can report it. -/
  | unsupportedLocation (value : String)
  /-- The retry policy permits no first attempt (`maxAttempts = 0`), so the exchange was not
  sent. -/
  | invalidRetryBudget
  /-- The request carried nonempty whole-body bytes and no source, which this route does not
  send. Nothing was sent or opened. -/
  | bufferedBody
  /-- The request carried both nonempty whole-body bytes and a body source. The two body forms
  are exclusive, so neither was sent. -/
  | bodyConflict
  /-- The request carried a body source but the transport has no `sendSource?` capability. The
  route refused instead of falling back to the legacy whole-response `send`, and the source was
  not opened. -/
  | cannotSendSource
  /-- Signing or profile preparation refused before any source open or request byte. -/
  | signer (error : Http.Client.SignerFailure)
deriving Repr, BEq, DecidableEq

/-- What a caller's transport failure means for replaying the request. -/
inductive RetryClass where
  /-- The exchange may be replayed: a refused connection, a resolver failure, a failed send, a
  truncated body, or a protocol failure that left the request safe to repeat. A non-idempotent
  method is still not replayed under this class, because the request may have been processed. -/
  | retryable
  /-- The exchange must not be replayed: a deadline or cancellation the caller asked for, or a
  TLS refusal that another attempt will not change. -/
  | permanent
  /-- The peer proved it did not process the request, so the exchange is safe to replay even when
  the method is not idempotent. The stream route derives this class from the handle, which binds
  the evidence to that handle's own stream identifier. -/
  | unprocessed
deriving Repr, BEq, DecidableEq

namespace RetryClass

/-- Whether a failure of this class permits a replay. `unprocessed` does; the request's method
still decides whether `retryable` may be replayed. -/
def isRetryable : RetryClass → Bool
  | .retryable => true
  | .permanent => false
  | .unprocessed => true

end RetryClass

/-- What a session did with the `Location` of a followable redirect response. A representable
value names the `Url` the session resolved; the decision is the redirect policy's outcome for it,
except for `blocked`, which the source route reports when it refuses to replay a started body. -/
inductive RedirectTraceResult where
  /-- The `Location` resolved to `destination`, where the policy decided `decision`. -/
  | resolved (destination : Url) (decision : Http.Policy.Redirect.Decision)
  /-- The `Location` is not representable by the shared `Url` model, so no destination exists. -/
  | unsupported
  /-- The `Location` resolved to `destination`, but the source route refuses to replay a request
  body that had already written at least one byte. The redirect response is returned as it is,
  with no further request. -/
  | blocked (destination : Url)

/-- One step of an exchange, reported to `Config.trace` in the order the steps occur. A redirect
event exists only for a followable response's `Location`; its resolved destination is what the
session decided against, while its reported `Location` stays the raw value the peer sent. -/
inductive TraceEvent (Error : Type) where
  /-- A transport send returned `outcome` for `request`. `number` starts at one for each
  transport request and restarts for each redirect hop. -/
  | attempt (request : Request) (number : Nat) (outcome : Except Error Response)
  /-- `response` to `request` carried a followable status and the raw `location`, and `result` is
  what the session did with it. -/
  | redirect (request : Request) (response : Response) (location : String)
      (result : RedirectTraceResult)

/-- One step of a multiplexed stream's exchange, reported to `Config.streamTrace`. It is a
separate type from `TraceEvent` so every existing `TraceEvent` consumer keeps its constructor set
and match arity; an event exists only once the transport allocated a concrete stream identifier,
so a request still waiting for admission reports no stream event. -/
inductive StreamTraceEvent (Error : Type) where
  /-- The stream with `streamId` produced `outcome`. `request` is the request that stream carried;
  a replay after an unprocessed failure reports the replay's own identifier. -/
  | attempt (request : Request) (streamId : UInt32)
      (outcome : Except (StreamFailure Error) Response)

/-- What one session is told about retrying. The classifier is required because an unconstrained
`Error` type carries no meaning of its own; the other seams default to a policy whose attempt
budget covers the first call and two replays, no waiting, no jitter, and no trace reporting.

The default policy retries no response code, because `retryableCodes` starts empty; a caller that
treats a status as transient lists it. A transport failure is classified by `classify` instead. -/
structure Config (Error : Type) where
  /-- Classify a typed transport failure. Required: only the caller knows what its adapter's
  error classes mean. -/
  classify : Error → RetryClass
  /-- The retry policy, including the response codes the caller treats as transient. A zero
  `maxAttempts` is invalid: the session reports `Failure.invalidRetryBudget` before its first
  send. -/
  policy : Http.Policy.Retry.Policy Nat := {}
  /-- Wait before a replay, for the delay the policy returned. Injected so the session reads no
  clock. -/
  sleep : Nat → IO Unit := fun _ => pure ()
  /-- Draw jitter for a replay. Called only when a replay is allowed and the policy's jitter cap
  is nonzero, so a deterministic caller can supply a fixed value. -/
  jitter : IO Nat := pure 0
  /-- Report each transport attempt and every followable redirect as it happens. Called
  immediately after a transport send returns and after a followable response's `Location` is
  resolved and decided, in the order the steps occur; an exception the hook raises propagates
  from `Session.run` unchanged. -/
  trace : TraceEvent Error → IO Unit := fun _ => pure ()
  /-- Report each multiplexed stream attempt once its transport allocated a stream identifier.
  Called by the stream route only; the whole-response, bounded, and source routes never invoke
  it, and a request still queued for admission reports nothing. The default discards events, so
  every existing `Config` literal keeps its behaviour. -/
  streamTrace : StreamTraceEvent Error → IO Unit := fun _ => pure ()
  /-- Observe the caller's current owner lane for owner-bound stream operations. Read afresh at
  every operation; `none` makes a `.bound` operation refuse with `.unboundContext`. The default
  observes nothing, so every existing `Config` literal keeps its behaviour. -/
  ownerLane? : Option OwnerLane := none
  /-- Optional profile defaults/auth/overrides, and optional pure signer, applied per attempt and
  hop; `none` preserves the legacy request headers and behavior. -/
  profile : Option Http.Client.Profile := none
  /-- Destination-, body-, context- and replay-aware request signer run per attempt and hop after
  redirect resolution and cross-origin credential stripping; `none` preserves legacy behavior. -/
  signer : Option Http.Client.RequestSigner := none
  /-- Injected timestamp source for `SignerContext.timestampMs`; read once per signing call and
  never called when no signer is configured. The session reads no clock itself. -/
  now : IO Nat := pure 0
  /-- Observer-agnostic telemetry seam. The default is inert: no headers are injected, no
  callback is invoked with an effect, and every existing session behavior is unchanged. -/
  telemetry : Http.Telemetry.Observer := {}

/-- A session over one transport seam. -/
structure Session (Error : Type) where
  /-- The retry configuration this session applies to every request and redirect hop. -/
  config : Config Error
  /-- The single-exchange transport this session drives. -/
  transport : Transport Error
  /-- The redirect bounds the session applies; every followed hop counts. -/
  redirectLimits : Http.Policy.Redirect.Limits := {}

/-- Additive per-call client telemetry options. `requestId?` supplies a caller-chosen lifecycle
token when nonzero; `none` or `some 0` allocates a fresh token. `parent` is the resolved trace
parent and `destinationRole` an optional bounded logical destination role. All fields default to
inert values. -/
structure CallOptions where
  requestId? : Option Nat := none
  parent : Option Http.Telemetry.TraceContext := none
  destinationRole : Option Http.Telemetry.DestinationRole := none
deriving Repr, BEq

/-- The resolved telemetry values a route carries from its start to its terminal lifecycle. -/
private structure CallTelemetry where
  requestId : Nat
  parent : Option Http.Telemetry.TraceContext
  destinationRole : Option Http.Telemetry.DestinationRole

private initialize requestIdCounter : Std.Mutex Nat ← Std.Mutex.new 1

/-- Allocate a process-wide, monotone, nonzero client lifecycle token. -/
def nextRequestId : IO Nat :=
  requestIdCounter.atomically do
    let current ← get
    set (current + 1)
    pure current

/-- Resolve one call's lifecycle token and seam fields. A caller-supplied nonzero token is
honored; `some 0` and `none` allocate a fresh token. -/
private def resolveCallTelemetry (options : CallOptions) : IO CallTelemetry := do
  let requestId ←
    match options.requestId? with
    | some id => if id == 0 then nextRequestId else pure id
    | none => nextRequestId
  pure { requestId := requestId, parent := options.parent,
         destinationRole := options.destinationRole }

/-- A unified stream handle returned by `Session.openStreamWith` and `Session.openDuplex`. Its
operations are typed with the policy's `StreamPolicyFailure`, carry the session's retry, redirect,
trace and body-bound policy, and check the handle's owner guard before touching the underlying
adapter handle. -/
structure PolicyStream (Error : Type) where
  /-- The stream identifier once the adapter allocated one, or `none` while the request waits for
  admission or the adapter exposes no identifier. -/
  streamId? : IO (Except (StreamPolicyFailure Error) (Option UInt32))
  /-- Read the next incremental stream event. For an await-only stream this is always `.ok none`
  and never consults the adapter's `next?`. -/
  next? : IO (Except (StreamPolicyFailure Error) (Option StreamEvent))
  /-- Wait for this stream's terminal response or failure, applying retry, redirect and body
  bound policy. -/
  await : IO (Except (StreamPolicyFailure Error) Response)
  /-- Complete the client side of the stream. For `.awaitOnly` and `.duplex` this is `.ok ()`
  without consulting the adapter; for `.subscription` it delegates the adapter's `complete?`. -/
  complete : IO (Except (StreamPolicyFailure Error) Unit)
  /-- Cancel this stream handle. -/
  cancel : IO (Except (StreamPolicyFailure Error) Unit)
  /-- Deliver the caller's deadline signal to this stream handle. -/
  deadline : IO (Except (StreamPolicyFailure Error) Unit)

/-- A subscription handle returned by `Session.openSubscription`. It delegates `await`,
`complete`, `cancel` and `deadline` to the underlying unified stream under the same owner guard;
messages are delivered in wire order by one dedicated worker per subscription, and `await` and
`complete` report a delivery failure recorded by that worker as a typed `StreamPolicyFailure`. -/
structure SubscriptionHandle (Error : Type) where
  /-- Wait for the subscription's terminal response or failure. -/
  await : IO (Except (StreamPolicyFailure Error) Response)
  /-- Complete the client side of the subscription. -/
  complete : IO (Except (StreamPolicyFailure Error) Unit)
  /-- Cancel the subscription. -/
  cancel : IO (Except (StreamPolicyFailure Error) Unit)
  /-- Deliver the caller's deadline signal to the subscription. -/
  deadline : IO (Except (StreamPolicyFailure Error) Unit)

/-- Whether `c` is an ASCII letter. -/
private def isAsciiLetter (c : Char) : Bool :=
  let n := c.toNat
  (65 ≤ n && n ≤ 90) || (97 ≤ n && n ≤ 122)

/-- Whether `c` is an ASCII decimal digit. -/
private def isAsciiDigit (c : Char) : Bool :=
  let n := c.toNat
  48 ≤ n && n ≤ 57

/-- A character RFC 3986 §3.1 allows after the first scheme character. -/
private def isSchemeChar (c : Char) : Bool :=
  isAsciiLetter c || isAsciiDigit c || c == '+' || c == '-' || c == '.'

/-- Whether `text` is an RFC 3986 scheme: an ASCII letter followed by letters, digits, `+`, `-`
or `.`. -/
private def isScheme (text : String) : Bool :=
  match text.toList with
  | [] => false
  | c :: rest => isAsciiLetter c && rest.all isSchemeChar

/-- The scheme a reference begins with, if it begins with one. A reference that carries no `:`
is not absolute, and the text before the first `:` is what the scheme grammar judges, so `./a`
does not become a scheme. -/
private def schemePrefix? (reference : String) : Option String :=
  match reference.splitOn ":" with
  | scheme :: _ :: _ => if isScheme scheme then some scheme else none
  | _ => none

/-- The reference without its fragment: the first `#` and everything after it are dropped. Only
the literal delimiter is removed, so `%23` stays in the path or query as the encoded octet it
is. -/
private def dropFragment (reference : String) : String :=
  (reference.splitOn "#").headD ""

/-- Split a reference into its path and its query. The query is `some` exactly when the
reference carries a `?`; a `?` with nothing after it is the present-but-empty query, kept as
`some ""` so it re-renders as that `?` instead of disappearing. -/
private def splitPathQuery (reference : String) : String × Option String :=
  match reference.splitOn "?" with
  | path :: rest =>
    match rest with
    | [] => (path, none)
    | _ => (path, some (String.intercalate "?" rest))
  | [] => (reference, none)

/-- The directory a relative reference merges onto: the base path without its last segment, plus
the `/` that separates the two. -/
private def baseDirectory (path : String) : String :=
  String.intercalate "/" ((path.splitOn "/").dropLast) ++ "/"

/-- Remove the last segment from the dot-segment output buffer, with its preceding `/`. -/
private def withoutLastSegment (output : String) : String :=
  String.intercalate "/" ((output.splitOn "/").dropLast)

/-- Move the first path segment of `input` — including its leading `/`, if any — out of it. -/
private def takeSegment (input : String) : String × String :=
  let leading := input.startsWith "/"
  let rest := if leading then (input.drop 1).toString else input
  let lead := if leading then "/" else ""
  match rest.splitOn "/" with
  | [] => (lead, "")
  | segment :: more =>
    (lead ++ segment,
      match more with
      | [] => ""
      | _ => "/" ++ String.intercalate "/" more)

/-- RFC 3986 §5.2.4 dot-segment removal. Only the three literal segments `.`, `..` and the empty
segment produced by a repeated `/` are interpreted; a percent escape such as `%2E` is not decoded
and repeated slashes are not collapsed. The fuel is the input length, which every step reduces,
so the recursion is bounded without a well-founded measure. -/
private def removeDotSegments (path : String) : String :=
  let rec go (input output : String) (fuel : Nat) : String :=
    match fuel with
    | 0 => output ++ input
    | fuel + 1 =>
      if input.isEmpty then output
      else if input.startsWith "../" then go (input.drop 3).toString output fuel
      else if input.startsWith "./" then go (input.drop 2).toString output fuel
      else if input.startsWith "/./" then go ("/" ++ (input.drop 3).toString) output fuel
      else if input == "/." then go "/" output fuel
      else if input.startsWith "/../" then
        go ("/" ++ (input.drop 4).toString) (withoutLastSegment output) fuel
      else if input == "/.." then go "/" (withoutLastSegment output) fuel
      else if input == "." || input == ".." then go "" output fuel
      else
        let (segment, rest) := takeSegment input
        go rest (output ++ segment) fuel
  go path "" (path.length + 2)

/-- Resolve the `Location` of a followable redirect response against `base`, the URL of the
request that produced the response, following RFC 3986 §5.2 for the reference forms a `Url` can
carry. Session calls this only for a status `Http.Policy.Redirect.isFollowable` accepts.

The fragment is removed before anything else, so `#part` never reaches the destination. A
reference beginning with a valid RFC 3986 scheme is absolute and parses as itself; the scheme
grammar, not the presence of `://`, is the guard, so `./a://b` stays a path-relative reference.
A `//authority` reference is exactly `base.scheme` plus the reference, so it inherits only the
base scheme and never the base port. The remaining references are resolved by path form: an
empty path keeps the base path and, when the reference carries no query, the base query; a
query-only reference keeps the base path and replaces the query, including an explicitly empty
one. A nonempty root-relative path beginning `/` is used directly; another nonempty path-relative
value is merged onto the base directory. Dot-segments are removed from either nonempty path,
without percent-decoding. A
reference the `Url` parser refuses resolves to `none`, and the session reports
`Failure.unsupportedLocation` with the raw value rather than inventing a destination. -/
def resolveLocation? (base : Url) (location : String) : Option Url :=
  let reference := dropFragment location
  match schemePrefix? reference with
  | some _ =>
    match Url.parse? reference with
    | some parsed => some { parsed with path := removeDotSegments parsed.path }
    | none => none
  | none =>
    if reference.startsWith "//" then
      match Url.parse? (base.scheme ++ ":" ++ reference) with
      | some parsed => some { parsed with path := removeDotSegments parsed.path }
      | none => none
    else
      let (rawPath, rawQuery) := splitPathQuery reference
      if rawPath.isEmpty then
        match rawQuery with
        | some query => some { base with query := Query.raw query }
        | none => some base
      else
        let merged :=
          if rawPath.startsWith "/" then rawPath
          else baseDirectory base.path ++ rawPath
        let query :=
          match rawQuery with
          | some text => Query.raw text
          | none => Query.empty
        some { base with path := removeDotSegments merged, query }

/-- Resolve a redirect `Location` reference. Kept private for the session routes; `resolveLocation?`
is the shared entry point adapters reuse. -/
private def resolveLocation (base : Url) (location : String) : Option Url :=
  resolveLocation? base location

/-- Attach the typed transport failure a session reports to an exchange outcome. -/
private def asFailure (outcome : Except Error Response) :
    Except (Failure Error) Response :=
  match outcome with
  | .error error => .error (.transport error)
  | .ok response => .ok response

/-- Whether the configured signer policy permits replay. With no signer configured the existing
replay rules are unchanged (`true`); a `RequestSigner` permits replay only with `allowRetry`; a
profile-only signer has no permission field and permits no replay. -/
private def signerAllowsReplay (session : Session Error) : Bool :=
  match session.config.signer with
  | some signer => signer.allowRetry
  | none =>
      match session.config.profile with
      | some profile => profile.signer.isNone
      | none => true

/-- Fold a body source through a pure `StreamingDigest`: open one fresh cursor, update the
accumulator left-to-right for each `.piece`, finish at `.end`, and map a source error or a thrown
open/read to `.sourceReadFailed`. Zero pieces yields `finish initial`. -/
private partial def foldStreamingDigestLoop (reader : BodyReader)
    (digest : Http.Client.StreamingDigest) (acc : ByteArray) :
    IO (Except Http.Client.SignerFailure Http.Client.BodyDigest) := do
  match ← reader.next with
  | .piece bytes => foldStreamingDigestLoop reader digest (digest.update acc bytes)
  | .end =>
      pure (.ok ({ algorithm := digest.algorithm
                   value := digest.finish acc
                   origin := .streaming } : Http.Client.BodyDigest))
  | .error detail => pure (.error (.sourceReadFailed detail))

private def foldStreamingDigest (source : BodySource)
    (digest : Http.Client.StreamingDigest) :
    IO (Except Http.Client.SignerFailure Http.Client.BodyDigest) := do
  try
    let reader ← source.openReader
    foldStreamingDigestLoop reader digest digest.initial
  catch error => pure (.error (.sourceReadFailed (toString error)))

/-- Prepare a signed request for one attempt and hop from the unsigned hop base request. No signer
configured returns the base unchanged without sampling `Config.now` or calling any hook. When a
signer will run, sample the timestamp once, apply the profile's pure signer first, then the
`RequestSigner`: destination check, `.wholeBytes` refusal, precomputed digest, streaming-fold
digest (fresh cursor, source error mapped to `.sourceReadFailed`), and `applyBody`. -/
private def signAttempt (session : Session Error) (hop attempt : Nat) (base : Request) :
    IO (Except Http.Client.SignerFailure Request) := do
  let profile? := session.config.profile
  let profileSigner? :=
    match profile? with
    | some profile => profile.signer
    | none => none
  let requestSigner? := session.config.signer
  if profileSigner?.isNone && requestSigner?.isNone then
    pure (.ok base)
  else do
    let timestampMs ← session.config.now
    let context : Http.Client.SignerContext :=
      { attempt := attempt, hop := hop, timestampMs := timestampMs }
    let afterProfile : Except Http.Client.SignerFailure Request ←
      match profileSigner? with
      | none => pure (.ok base)
      | some signer =>
          match Http.Client.Signer.apply signer base with
          | .error (.unresolvedDestination url) =>
              pure (.error (Http.Client.SignerFailure.unresolvedDestination url))
          | .error (.wrongOrigin expected actual) =>
              pure (.error (Http.Client.SignerFailure.wrongDestination expected actual))
          | .error (.refused detail) =>
              pure (.error (Http.Client.SignerFailure.refused detail))
          | .ok signed => pure (.ok signed)
    match afterProfile with
    | .error failure => pure (.error failure)
    | .ok current =>
        match requestSigner? with
        | none => pure (.ok current)
        | some signer => do
            match signer.checkDestination current with
            | .error failure => pure (.error failure)
            | .ok () =>
                match current.bodySource with
                | some source =>
                    if signer.bodyRequirement == .wholeBytes then
                      pure (.error .unbufferableBody)
                    else
                      match signer.precomputedDigest? current with
                      | some digest =>
                          let body := Http.Client.SignerBody.streaming
                            (some { digest with origin := .precomputed })
                          pure (signer.applyBody context current body)
                      | none =>
                          match signer.streamingDigest? with
                          | some streamingDigest =>
                              match ← foldStreamingDigest source streamingDigest with
                              | .error failure => pure (.error failure)
                              | .ok digest =>
                                  let body := Http.Client.SignerBody.streaming (some digest)
                                  pure (signer.applyBody context current body)
                          | none =>
                              pure (signer.applyBody context current
                                (Http.Client.SignerBody.streaming none))
                | none =>
                    let body := Http.Client.RequestSigner.bodyView current
                    pure (signer.applyBody context current body)

/-- The delay a replay should wait, or `none` when the policy stops or the signer forbids replay.
The zero-jitter decision runs first so the caller's `Config.jitter` sampler is invoked only when
a replay is actually allowed; the sampled jitter then participates in the delay the policy
returns. Shared by the whole-response, bounded, source and unified stream routes. -/
private def replayDelay? (session : Session Error) (idempotent : Bool)
    (failed : Http.Policy.Retry.Attempt Nat) : IO (Option Nat) := do
  if !signerAllowsReplay session then
    pure none
  else do
    let policy := session.config.policy
    match Http.Policy.Retry.Policy.decide policy idempotent failed 0 with
    | .stop => pure none
    | .retry _ => do
        let jitter ←
          if policy.jitterCapMs == 0 then pure 0 else session.config.jitter
        match Http.Policy.Retry.Policy.decide policy idempotent failed jitter with
        | .stop => pure none
        | .retry delayMs => pure (some delayMs)

/-- The redirect resolution outcome of one followable response: not applicable (non-followable
status or no `Location`), unrepresentable `Location`, or a resolved destination with the shared
policy's decision. Shared by every route so resolution and decision are never re-implemented. -/
private inductive RedirectStep where
  | notFollowable
  | noLocation
  | unsupported (reference : String)
  | decided (reference : String) (destination : Url)
      (decision : Http.Policy.Redirect.Decision)

/-- Resolve and decide one response's redirect against `sent` and the session's redirect limits at
`hops` already-followed redirects. A non-followable status is reported without reading `Location`. -/
private def resolveRedirectStep (session : Session Error) (base : Request)
    (response : Response) (hops : Nat) : RedirectStep :=
  if !Http.Policy.Redirect.isFollowable response.status then
    .notFollowable
  else
    match response.header? "Location" with
    | none => .noLocation
    | some reference =>
      match resolveLocation? base.url reference with
      | none => .unsupported reference
      | some destination =>
        let decision :=
          Http.Policy.Redirect.decide session.redirectLimits hops base response.status
            destination
        .decided reference destination decision

/-- Whether `size` octets exceed the selected per-call body bound. `none` imposes no bound. -/
private def checkBodyBound? (limit : Option Nat) (size : Nat) : Option StreamRefusal :=
  match limit with
  | none => none
  | some limit => if size > limit then some (.bodyTooLarge limit) else none

/-- Merge headers returned by a preparation hook into `request`. An empty array leaves the request
unchanged; otherwise the shared header policy merges the injected fields over the request's
fields, with same-name injection taking precedence. -/
private def mergePreparedHeaders (request : Request)
    (injected : Array Header) : Request :=
  if injected.isEmpty then request
  else
    { request with
      headers := Http.Client.HeaderPolicy.merge request.headers injected }

/-- Cumulative counters a route carries from its first attempt to its terminal lifecycle
observation. -/
private structure TelemetryTotals where
  retries : Nat := 0
  redirects : Nat := 0
  requestBytes : Nat := 0
  responseBytes : Nat := 0

/-- Map one raw transport attempt outcome onto the seam's outcome vocabulary. -/
private def outcomeOfAttempt {Error : Type} :
    Except Error Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error _ => .failure .transport

/-- Map a session failure onto the seam's outcome vocabulary. -/
private def outcomeOfFailure {Error : Type} :
    Failure Error → Http.Telemetry.Outcome
  | .transport _ => .failure .transport
  | .unsupportedLocation _ => .failure .unsupportedLocation
  | .invalidRetryBudget => .failure .invalidRetryBudget
  | .signer _ => .failure .signer

/-- Map a whole-response result onto the seam's outcome vocabulary. -/
private def outcomeOfResult {Error : Type} :
    Except (Failure Error) Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error failure => outcomeOfFailure failure

/-- Map a source-route failure onto the seam's outcome vocabulary. -/
private def outcomeOfSourceSendFailure {Error : Type} :
    SourceSendFailure Error → Http.Telemetry.Outcome
  | .transport _ => .failure .transport
  | .bodyStarted _ => .failure .transport
  | .unsupportedLocation _ => .failure .unsupportedLocation
  | .invalidRetryBudget => .failure .invalidRetryBudget
  | .bufferedBody => .failure .unsupported
  | .bodyConflict => .failure .unsupported
  | .cannotSendSource => .failure .unsupported
  | .signer _ => .failure .signer

/-- Map a source-route result onto the seam's outcome vocabulary. -/
private def outcomeOfSourceResult {Error : Type} :
    Except (SourceSendFailure Error) Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error failure => outcomeOfSourceSendFailure failure

/-- Map a bounded failure onto the seam's outcome vocabulary. `cannotEnforceBodyBound` is a
refusal rather than an adapter failure. -/
private def outcomeOfBoundedFailure {Error : Type} :
    BoundedFailure (Failure Error) → Http.Telemetry.Outcome
  | .error failure => outcomeOfFailure failure
  | .cannotEnforceBodyBound => .failure .refused

/-- Map a bounded result onto the seam's outcome vocabulary. -/
private def outcomeOfBoundedResult {Error : Type} :
    Except (BoundedFailure (Failure Error)) Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error failure => outcomeOfBoundedFailure failure

/-- Map a stream failure onto the seam's outcome vocabulary. -/
private def outcomeOfStreamFailure {Error : Type} :
    StreamFailure Error → Http.Telemetry.Outcome
  | .transport _ => .failure .transport
  | .unsupported => .failure .unsupported
  | .invalidRetryBudget => .failure .invalidRetryBudget
  | .cancelled => .failure .cancelled
  | .deadline => .failure .deadline
  | .adapterFailure detail => .failure (.adapterFailure detail)

/-- Map a unified stream policy failure onto the seam's outcome vocabulary. -/
private def outcomeOfPolicyFailure {Error : Type} :
    StreamPolicyFailure Error → Http.Telemetry.Outcome
  | .stream failure => outcomeOfStreamFailure failure
  | .deliveryFailed detail => .failure (.adapterFailure detail)
  | .refusal refusal =>
      match refusal with
      | .wrongWorker => .failure .refused
      | .unboundContext => .failure .refused
      | .bodyTooLarge _ => .failure .bodyTooLarge
      | .unsupportedLocation _ => .failure .unsupportedLocation
      | .unsupportedKind _ => .failure .unsupported

/-- Map a unified stream result onto the seam's outcome vocabulary. -/
private def outcomeOfPolicyResult {Error : Type} :
    Except (StreamPolicyFailure Error) Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error failure => outcomeOfPolicyFailure failure

/-- Whether a redirect decision followed a hop or declined it, and why. -/
private def redirectKindOfDecision :
    Http.Policy.Redirect.Decision → Http.Telemetry.RedirectKind
  | .follow _ => .followed
  | .notFollowed reason =>
      match reason with
      | .hopLimit _ => .hopLimit
      | .notRedirect _ => .notFollowed
      | .unsupportedRedirectStatus _ => .notFollowed

/-- Run `prepareHop` for `hop` on the hop's base request and merge any returned fields. -/
private def prepareHopRequest (session : Session Error) (call : CallTelemetry) (hop : Nat)
    (request : Request) : IO Request := do
  let injected ←
    session.config.telemetry.prepareHop
      { hop := hop, requestId := call.requestId, parent := call.parent,
        destinationRole := call.destinationRole } request
  pure (mergePreparedHeaders request injected)

/-- Run `prepareAttempt` for one attempt on the signed request and merge any returned fields. -/
private def prepareAttemptRequest (session : Session Error) (call : CallTelemetry)
    (hop attempt : Nat) (request : Request) : IO Request := do
  let injected ←
    session.config.telemetry.prepareAttempt
      { hop := hop, attempt := attempt, requestId := call.requestId, parent := call.parent,
        destinationRole := call.destinationRole } request
  pure (mergePreparedHeaders request injected)

/-- Record one positive payload-byte increment in the route totals and per-attempt bytes and
report it to the observer. Zero-byte increments are ignored. -/
private def emitPayload (session : Session Error)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (direction : Http.Telemetry.PayloadDirection)
    (bytes : Nat) : IO Unit := do
  if bytes == 0 then
    pure ()
  else do
    totals.modify fun current =>
      match direction with
      | .request => { current with requestBytes := current.requestBytes + bytes }
      | .response => { current with responseBytes := current.responseBytes + bytes }
    attemptBytes.modify fun current =>
      match direction with
      | .request => { current with requestBytes := current.requestBytes + bytes }
      | .response => { current with responseBytes := current.responseBytes + bytes }
    session.config.telemetry.onPayload
      { hop := hop, attempt := attempt, direction := direction, bytes := bytes }

/-- Report a whole-body request's payload byte count for one attempt when the request carries no
body source and the body is nonempty. A source-backed request reports its pulled pieces instead. -/
private def emitWholeBodyRequestBytes (session : Session Error)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (request : Request) : IO Unit :=
  match request.bodySource with
  | none => emitPayload session totals attemptBytes hop attempt .request request.body.size
  | some _ => pure ()

/-- Report a whole response's payload byte count for one attempt when the attempt returned a
response with a nonempty body. A failure emits no response increment. -/
private def emitWholeResponseBytes (session : Session Error)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (response? : Option Response) : IO Unit :=
  match response? with
  | some response =>
      emitPayload session totals attemptBytes hop attempt .response response.body.size
  | none => pure ()

/-- Wrap a request body source so each nonempty piece pulled records a request-byte increment for
the current attempt. The wrapper preserves the source's declared length, piece order, errors and
eager-byte attestation and opens a fresh observed cursor on every `openReader`. -/
private def countingBodySource (session : Session Error)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (source : BodySource) : BodySource :=
  { source with
    openReader := do
      let reader ← source.openReader
      pure { next := do
        let observation ← reader.next
        match observation with
        | .piece bytes =>
            if !bytes.isEmpty then
              emitPayload session totals attemptBytes hop attempt .request bytes.size
            pure (.piece bytes)
        | .end => pure .end
        | .error detail => pure (.error detail) } }

/-- The request with its body source wrapped for per-piece request-byte observation, when it has
one. -/
private def countRequestBody (session : Session Error)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (request : Request) : Request :=
  match request.bodySource with
  | some source =>
      { request with
        bodySource := some
          (countingBodySource session totals attemptBytes hop attempt source) }
  | none => request

/-- Record one attempt observation using the attempt's accumulated payload bytes. -/
private def emitAttempt (session : Session Error) (call : CallTelemetry)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (outcome : Http.Telemetry.Outcome) : IO Unit := do
  let bytes ← attemptBytes.get
  session.config.telemetry.onAttempt
    { hop := hop, attempt := attempt, outcome := outcome, bytes := bytes,
      requestId := call.requestId, parent := call.parent,
      destinationRole := call.destinationRole }

/-- Record one retry decision and accumulate it in the lifecycle total. -/
private def emitRetry (session : Session Error)
    (totals : IO.Ref TelemetryTotals) (hop attempt delayMs : Nat)
    (outcome : Http.Telemetry.Outcome) : IO Unit := do
  totals.modify fun current => { current with retries := current.retries + 1 }
  session.config.telemetry.onRetry
    { hop := hop, attempt := attempt, delayMs := delayMs, outcome := outcome }

/-- Record one redirect decision for the response at `hop`. -/
private def emitRedirect (session : Session Error) (hop : Nat) (status : Status)
    (kind : Http.Telemetry.RedirectKind) : IO Unit :=
  session.config.telemetry.onRedirect { hop := hop, status := status, kind := kind }

/-- Report one terminal client lifecycle for the caller's request over the accumulated totals. -/
private def emitClientComplete (session : Session Error) (call : CallTelemetry)
    (request : Request) (outcome : Http.Telemetry.Outcome) (totals : TelemetryTotals) :
    IO Unit :=
  session.config.telemetry.onClientComplete
    { method := request.method
      url := request.url
      outcome := outcome
      retries := totals.retries
      redirects := totals.redirects
      bytes := { requestBytes := totals.requestBytes
                 responseBytes := totals.responseBytes }
      requestId := call.requestId
      parent := call.parent
      destinationRole := call.destinationRole }

/-- Send `request` and replay it while the retry policy allows. `attempt` is the one-based number
of the attempt whose `outcome` this step judges; `fuel` bounds the replays structurally, starting
at the policy's attempt budget. Each transport request begins at attempt 1, so a redirect hop
receives its own budget rather than spending a previous hop's.

Every transport return is reported to `Config.trace` with its attempt number before the outcome
is judged, so the hook sees the outcome ahead of any classification, delay or replay.

A response is judged by its status code, a transport failure by the caller's classifier. The
policy's decision with zero jitter is consulted first, so the caller's sampler runs only when a
replay is actually allowed; the sampled jitter then participates in the delay the policy returns.
Only the last outcome is returned, so a typed transport error reaches the caller unchanged.

A policy whose `maxAttempts` is zero forbids even the first attempt, so this boundary reports
`Failure.invalidRetryBudget` before sending, tracing, classifying, or replaying anything. -/
private def sendWithRetry (session : Session Error) (call : CallTelemetry)
    (totals : IO.Ref TelemetryTotals) (hop : Nat) (base : Request) :
    IO (Except (Failure Error) (Response × Request)) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error (.invalidRetryBudget))
  else do
    let policy := session.config.policy
    let idempotent := Http.Policy.Retry.isIdempotent base.method
    match ← signAttempt session hop 1 base with
    | .error signerFailure => pure (.error (.signer signerFailure))
    | .ok signedBase => do
        let signedFirst ← prepareAttemptRequest session call hop 1 signedBase
        let rec go (attempt fuel : Nat) (signed : Request)
            (outcome : Except Error Response) :
            IO (Except (Failure Error) (Response × Request)) :=
          match fuel with
          | 0 =>
              match outcome with
              | .error error => pure (.error (.transport error))
              | .ok response => pure (.ok (response, signed))
          | fuel + 1 => do
              let failed : Http.Policy.Retry.Attempt Nat :=
                match outcome with
                | .error error =>
                  { attempt := attempt, code := none
                    transportFailure := (session.config.classify error).isRetryable }
                | .ok response =>
                  { attempt := attempt, code := some response.status.code
                    transportFailure := false }
              match ← replayDelay? session idempotent failed with
              | none =>
                  match outcome with
                  | .error error => pure (.error (.transport error))
                  | .ok response => pure (.ok (response, signed))
              | some delayMs => do
                  emitRetry session totals hop attempt delayMs (outcomeOfAttempt outcome)
                  session.config.sleep delayMs
                  match ← signAttempt session hop (attempt + 1) base with
                  | .error signerFailure => pure (.error (.signer signerFailure))
                  | .ok nextSignedBase => do
                      let nextSigned ← prepareAttemptRequest session call hop (attempt + 1)
                        nextSignedBase
                      let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
                      emitWholeBodyRequestBytes session totals attemptBytes hop (attempt + 1)
                        nextSigned
                      let next ← session.transport.send nextSigned
                      session.config.trace (.attempt nextSigned (attempt + 1) next)
                      emitWholeResponseBytes session totals attemptBytes hop (attempt + 1)
                        (match next with
                         | .ok response => some response
                         | .error _ => none)
                      emitAttempt session call attemptBytes hop (attempt + 1)
                        (outcomeOfAttempt next)
                      go (attempt + 1) fuel nextSigned next
        let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
        emitWholeBodyRequestBytes session totals attemptBytes hop 1 signedFirst
        let first ← session.transport.send signedFirst
        session.config.trace (.attempt signedFirst 1 first)
        emitWholeResponseBytes session totals attemptBytes hop 1
          (match first with
           | .ok response => some response
           | .error _ => none)
        emitAttempt session call attemptBytes hop 1 (outcomeOfAttempt first)
        go 1 policy.maxAttempts signedFirst first

/-- Drive the exchange after the first response. `remaining` starts at the configured redirect
cap and loses one per followed hop, so the recursion is structural; when it reaches zero the cap
has been followed out, and the response in hand is returned to the caller. A non-followable
status is returned without reading its `Location`, so it reports no redirect event and sends no
request, even when the value is unrepresentable. For a followable status with a present
`Location`, the value is resolved and passed once to `Http.Policy.Redirect.decide`, whose actual
decision is reported before the next hop is sent or the terminal response is returned. Only a
`.follow` sends, and only while the budget remains, so the policy's `.hopLimit` decision at the
cap ends the exchange without a further request; an unrepresentable value is reported as
`unsupported` before the typed failure. Retrying belongs to `sendWithRetry`, so every hop, the
first included, is sent with a fresh attempt budget. -/
private def follow (session : Session Error) (call : CallTelemetry)
    (totals : IO.Ref TelemetryTotals) (signed base : Request)
    (hops remaining : Nat) (response : Response) :
    IO (Except (Failure Error) Response) := do
  match resolveRedirectStep session base response hops with
  | .notFollowable => pure (.ok response)
  | .noLocation => pure (.ok response)
  | .unsupported reference => do
      session.config.trace (.redirect signed response reference .unsupported)
      emitRedirect session hops response.status .unsupportedLocation
      pure (.error (.unsupportedLocation reference))
  | .decided reference destination decision => do
      session.config.trace
        (.redirect signed response reference (.resolved destination decision))
      emitRedirect session hops response.status (redirectKindOfDecision decision)
      match decision with
      | .notFollowed _ => pure (.ok response)
      | .follow next =>
        match remaining with
        | 0 => pure (.ok response)
        | remaining + 1 => do
            let hopBase ← prepareHopRequest session call next.followed next.request
            totals.modify fun current =>
              { current with redirects := current.redirects + 1 }
            match ← sendWithRetry session call totals next.followed hopBase with
            | .error failure => pure (.error failure)
            | .ok (nextResponse, nextSigned) =>
                follow session call totals nextSigned hopBase next.followed remaining
                  nextResponse

/-- Send the source route's requests and replay them while the retry policy allows. `send`
reports, per attempt, whether the transport wrote any body byte. Before a byte is written the
route may replay: the next attempt is a fresh transport call and the trace reports it just as
the legacy route does. Once a byte is reported written, the result is final: a response is
returned without consulting the retry policy, and a transport failure is wrapped as
`.bodyStarted` so it cannot be replayed. A zero attempt budget reports `.invalidRetryBudget`
before any send. -/
private def sendSourceWithRetry (session : Session Error) (call : CallTelemetry)
    (totals : IO.Ref TelemetryTotals)
    (send : Request → IO (Except (SourceSendFailure Error) (SourceSendResult Error)))
    (hop : Nat) (base : Request) :
    IO (Except (SourceSendFailure Error) (Response × BodyProgress × Request)) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error .invalidRetryBudget)
  else do
    let policy := session.config.policy
    let idempotent := Http.Policy.Retry.isIdempotent base.method
    let notStarted (outcome : Except Error Response) (signed : Request) :
        Except (SourceSendFailure Error) (Response × BodyProgress × Request) :=
      match outcome with
      | .error error => .error (.transport error)
      | .ok response => .ok (response, .notStarted, signed)
    match ← signAttempt session hop 1 base with
    | .error signerFailure => pure (.error (.signer signerFailure))
    | .ok signedBase => do
        let signedFirst ← prepareAttemptRequest session call hop 1 signedBase
        let rec go (attempt fuel : Nat) (signed : Request) (result : SourceSendResult Error) :
            IO (Except (SourceSendFailure Error) (Response × BodyProgress × Request)) :=
          match result.progress with
          | .started =>
              match result.outcome with
              | .error error => pure (.error (.bodyStarted error))
              | .ok response => pure (.ok (response, .started, signed))
          | .notStarted =>
              match fuel with
              | 0 => pure (notStarted result.outcome signed)
              | fuel + 1 => do
                  let failed : Http.Policy.Retry.Attempt Nat :=
                    match result.outcome with
                    | .error error =>
                        { attempt := attempt, code := none
                          transportFailure := (session.config.classify error).isRetryable }
                    | .ok response =>
                        { attempt := attempt, code := some response.status.code
                          transportFailure := false }
                  match ← replayDelay? session idempotent failed with
                  | none => pure (notStarted result.outcome signed)
                  | some delayMs => do
                      emitRetry session totals hop attempt delayMs
                        (outcomeOfAttempt result.outcome)
                      session.config.sleep delayMs
                      match ← signAttempt session hop (attempt + 1) base with
                      | .error signerFailure => pure (.error (.signer signerFailure))
                      | .ok nextSignedBase => do
                          let nextSigned ← prepareAttemptRequest session call hop (attempt + 1)
                            nextSignedBase
                          let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
                          let sendRequest := countRequestBody session totals attemptBytes hop
                            (attempt + 1) nextSigned
                          emitWholeBodyRequestBytes session totals attemptBytes hop (attempt + 1)
                            nextSigned
                          match ← send sendRequest with
                          | .error failure => pure (.error failure)
                          | .ok next => do
                              session.config.trace
                                (.attempt nextSigned (attempt + 1) next.outcome)
                              emitWholeResponseBytes session totals attemptBytes hop
                                (attempt + 1)
                                (match next.outcome with
                                 | .ok response => some response
                                 | .error _ => none)
                              emitAttempt session call attemptBytes hop (attempt + 1)
                                (outcomeOfAttempt next.outcome)
                              go (attempt + 1) fuel nextSigned next
        let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
        let sendRequest := countRequestBody session totals attemptBytes hop 1 signedFirst
        emitWholeBodyRequestBytes session totals attemptBytes hop 1 signedFirst
        match ← send sendRequest with
        | .error failure => pure (.error failure)
        | .ok first => do
            session.config.trace (.attempt signedFirst 1 first.outcome)
            emitWholeResponseBytes session totals attemptBytes hop 1
              (match first.outcome with
               | .ok response => some response
               | .error _ => none)
            emitAttempt session call attemptBytes hop 1 (outcomeOfAttempt first.outcome)
            go 1 policy.maxAttempts signedFirst first

/-- Drive the exchange after the first source-backed response. Redirect resolution, tracing,
the hop cap, and the typed `unsupportedLocation` failure mirror `follow`. One rule is added: if
the hop that produced the response had already written body bytes and the policy's next request
would carry the body source again, the redirect is not followed. Its event reports the explicit
`.blocked` result and the redirect response is returned. A policy redirect that drops the body
carries no source, so it is followed normally; the dropped source is never reopened. -/
private def followSource (session : Session Error) (call : CallTelemetry)
    (totals : IO.Ref TelemetryTotals)
    (send : Request → IO (Except (SourceSendFailure Error) (SourceSendResult Error)))
    (signed base : Request) (hops remaining : Nat) (progress : BodyProgress)
    (response : Response) : IO (Except (SourceSendFailure Error) Response) := do
  match resolveRedirectStep session base response hops with
  | .notFollowable => pure (.ok response)
  | .noLocation => pure (.ok response)
  | .unsupported reference => do
      session.config.trace (.redirect signed response reference .unsupported)
      emitRedirect session hops response.status .unsupportedLocation
      pure (.error (.unsupportedLocation reference))
  | .decided reference destination decision => do
      let retainsSource :=
        match decision with
        | .follow next =>
            match progress with
            | .started => next.request.bodySource.isSome
            | .notStarted => false
        | .notFollowed _ => false
      if retainsSource then do
        session.config.trace
          (.redirect signed response reference (.blocked destination))
        emitRedirect session hops response.status .blocked
        pure (.ok response)
      else do
        session.config.trace
          (.redirect signed response reference (.resolved destination decision))
        emitRedirect session hops response.status (redirectKindOfDecision decision)
        match decision with
        | .notFollowed _ => pure (.ok response)
        | .follow next =>
          match remaining with
          | 0 => pure (.ok response)
          | remaining + 1 => do
              let hopBase ← prepareHopRequest session call next.followed next.request
              totals.modify fun current =>
                { current with redirects := current.redirects + 1 }
              match ← sendSourceWithRetry session call totals send next.followed hopBase with
              | .error failure => pure (.error failure)
              | .ok (nextResponse, nextProgress, nextSigned) =>
                  followSource session call totals send nextSigned hopBase next.followed
                    remaining
                    nextProgress nextResponse

/-- Attach the typed session failure a bounded transport failure reports to a bounded outcome,
carrying the signed request of the attempt that produced a response. -/
private def boundedAsFailure (outcome : Except (BoundedFailure Error) Response)
    (signed : Request) :
    Except (BoundedFailure (Failure Error)) (Response × Request) :=
  match outcome with
  | .error (.error error) => .error (.error (.transport error))
  | .error .cannotEnforceBodyBound => .error .cannotEnforceBodyBound
  | .ok response => .ok (response, signed)

/-- Send a bounded request and replay it while the retry policy allows, using `send` with the same
`limit` for every attempt. This mirrors `sendWithRetry`, including the trace order and the
zero-budget refusal, and adds one stopping rule: a `cannotEnforceBodyBound` refusal is returned
immediately and is never replayed or converted to an adapter failure, because no bounded attempt
can succeed when the carrier cannot enforce the bound. Only the last outcome is returned, so an
adapter's typed body-too-large failure reaches the caller as itself. -/
private def sendBoundedWithRetry (session : Session Error) (call : CallTelemetry)
    (totals : IO.Ref TelemetryTotals)
    (send : Nat → Request → IO (Except (BoundedFailure Error) Response))
    (limit hop : Nat) (base : Request) :
    IO (Except (BoundedFailure (Failure Error)) (Response × Request)) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error (.error (.invalidRetryBudget)))
  else do
    let policy := session.config.policy
    let idempotent := Http.Policy.Retry.isIdempotent base.method
    match ← signAttempt session hop 1 base with
    | .error signerFailure => pure (.error (.error (.signer signerFailure)))
    | .ok signedBase => do
        let signedFirst ← prepareAttemptRequest session call hop 1 signedBase
        let traceAttempt (attempt : Nat) (signed : Request)
            (outcome : Except (BoundedFailure Error) Response)
            (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes) : IO Unit := do
          match outcome with
          | .error (.error error) => do
              emitWholeBodyRequestBytes session totals attemptBytes hop attempt signed
              session.config.trace (.attempt signed attempt (.error error))
              emitAttempt session call attemptBytes hop attempt (.failure .transport)
          | .error .cannotEnforceBodyBound => pure ()
          | .ok response => do
              emitWholeBodyRequestBytes session totals attemptBytes hop attempt signed
              session.config.trace (.attempt signed attempt (.ok response))
              emitWholeResponseBytes session totals attemptBytes hop attempt (some response)
              emitAttempt session call attemptBytes hop attempt (.response response.status)
        let rec go (attempt fuel : Nat) (signed : Request)
            (outcome : Except (BoundedFailure Error) Response) :
            IO (Except (BoundedFailure (Failure Error)) (Response × Request)) := do
          match outcome with
          | .error .cannotEnforceBodyBound => pure (.error .cannotEnforceBodyBound)
          | .error (.error error) =>
              match fuel with
              | 0 => pure (.error (.error (.transport error)))
              | fuel + 1 => do
                  let failed : Http.Policy.Retry.Attempt Nat :=
                    { attempt := attempt, code := none
                      transportFailure := (session.config.classify error).isRetryable }
                  match ← replayDelay? session idempotent failed with
                  | none => pure (boundedAsFailure outcome signed)
                  | some delayMs => do
                      emitRetry session totals hop attempt delayMs (.failure .transport)
                      session.config.sleep delayMs
                      match ← signAttempt session hop (attempt + 1) base with
                      | .error signerFailure => pure (.error (.error (.signer signerFailure)))
                      | .ok nextSignedBase => do
                          let nextSigned ← prepareAttemptRequest session call hop (attempt + 1)
                            nextSignedBase
                          let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
                          let next ← send limit nextSigned
                          traceAttempt (attempt + 1) nextSigned next attemptBytes
                          go (attempt + 1) fuel nextSigned next
          | .ok response =>
              match fuel with
              | 0 => pure (.ok (response, signed))
              | fuel + 1 => do
                  let failed : Http.Policy.Retry.Attempt Nat :=
                    { attempt := attempt, code := some response.status.code
                      transportFailure := false }
                  match ← replayDelay? session idempotent failed with
                  | none => pure (boundedAsFailure outcome signed)
                  | some delayMs => do
                      emitRetry session totals hop attempt delayMs
                        (.response response.status)
                      session.config.sleep delayMs
                      match ← signAttempt session hop (attempt + 1) base with
                      | .error signerFailure => pure (.error (.error (.signer signerFailure)))
                      | .ok nextSignedBase => do
                          let nextSigned ← prepareAttemptRequest session call hop (attempt + 1)
                            nextSignedBase
                          let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
                          let next ← send limit nextSigned
                          traceAttempt (attempt + 1) nextSigned next attemptBytes
                          go (attempt + 1) fuel nextSigned next
        let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
        let first ← send limit signedFirst
        traceAttempt 1 signedFirst first attemptBytes
        go 1 policy.maxAttempts signedFirst first

/-- Drive a bounded exchange after the first response, forwarding the same `limit` to every
followed hop's bounded retry. Redirect resolution, tracing, the hop cap, and the typed
`unsupportedLocation` failure are exactly `follow`'s; only the bounded failure shape and the
carried limit differ. -/
private def followBounded (session : Session Error) (call : CallTelemetry)
    (totals : IO.Ref TelemetryTotals)
    (send : Nat → Request → IO (Except (BoundedFailure Error) Response))
    (limit : Nat) (signed base : Request) (hops remaining : Nat) (response : Response) :
    IO (Except (BoundedFailure (Failure Error)) Response) := do
  match resolveRedirectStep session base response hops with
  | .notFollowable => pure (.ok response)
  | .noLocation => pure (.ok response)
  | .unsupported reference => do
      session.config.trace (.redirect signed response reference .unsupported)
      emitRedirect session hops response.status .unsupportedLocation
      pure (.error (.error (.unsupportedLocation reference)))
  | .decided reference destination decision => do
      session.config.trace
        (.redirect signed response reference (.resolved destination decision))
      emitRedirect session hops response.status (redirectKindOfDecision decision)
      match decision with
      | .notFollowed _ => pure (.ok response)
      | .follow next =>
        match remaining with
        | 0 => pure (.ok response)
        | remaining + 1 => do
            let hopBase ← prepareHopRequest session call next.followed next.request
            totals.modify fun current =>
              { current with redirects := current.redirects + 1 }
            match ← sendBoundedWithRetry session call totals send limit next.followed hopBase
              with
            | .error failure => pure (.error failure)
            | .ok (nextResponse, nextSigned) =>
                followBounded session call totals send limit nextSigned hopBase next.followed
                  remaining nextResponse

/-- A printable detail for a typed stream refusal, used only when an existing `StreamFailure`
channel must carry a refusal that has no constructor of its own. -/
private def refusalDetail : StreamRefusal → String
  | .wrongWorker => "wrongWorker"
  | .unboundContext => "unboundContext"
  | .bodyTooLarge limit => s!"bodyTooLarge {limit}"
  | .unsupportedLocation value => s!"unsupportedLocation {value}"
  | .unsupportedKind _ => "unsupportedKind"

/-- Project a unified policy failure onto the legacy `StreamFailure` vocabulary. `.stream`
returns its failure unchanged; `.unsupportedKind` maps to `.unsupported` and any other refusal to
`.adapterFailure` with a stable detail. No constructor is added to `StreamFailure`. -/
private def streamFailureOfPolicyFailure {Error : Type} :
    StreamPolicyFailure Error → StreamFailure Error
  | .stream failure => failure
  | .deliveryFailed detail => .adapterFailure detail
  | .refusal refusal =>
      match refusal with
      | .unsupportedKind _ => .unsupported
      | other => .adapterFailure (refusalDetail other)

/-- A printable description of a legacy stream failure, used only when a legacy handle method has
no typed error channel of its own. -/
private def streamFailureDetail {Error : Type} : StreamFailure Error → String
  | .transport _ => "transport"
  | .unsupported => "unsupported"
  | .invalidRetryBudget => "invalidRetryBudget"
  | .cancelled => "cancelled"
  | .deadline => "deadline"
  | .adapterFailure detail => detail

/-- A printable description of a unified policy failure for the legacy handle's error channel. -/
private def policyFailureDetail {Error : Type} : StreamPolicyFailure Error → String
  | .stream failure => streamFailureDetail failure
  | .deliveryFailed detail => detail
  | .refusal refusal => refusalDetail refusal

/-- Map an owner-lane refusal onto the unified stream refusal vocabulary. -/
private def streamRefusalOfOwnerRefusal : OwnerRefusal → StreamRefusal
  | .wrongWorker => .wrongWorker
  | .unboundContext => .unboundContext

/-- Check the session's owner guard afresh. `.shared` reads no observation; `.bound owner`
requires `Config.ownerLane?` to be present and its current token to equal `owner`. -/
private def checkStreamOwnerGuard (session : Session Error) (guard : OwnerGuard) :
    IO (Except StreamRefusal Unit) := do
  match guard with
  | .shared => pure (.ok ())
  | .bound owner =>
      match session.config.ownerLane? with
      | none => pure (.error .unboundContext)
      | some lane => do
          let observed ← lane.current?
          match OwnerGuard.check (.bound owner) observed with
          | .ok () => pure (.ok ())
          | .error refusal => pure (.error (streamRefusalOfOwnerRefusal refusal))

/-- Wrap one request body source so a pull delivering body octets records that the source
started. The wrapper preserves the declared length and order and opens a fresh observed cursor on
every `openReader`; `started` stays true once any cursor delivered a nonempty piece. -/
private def observedBodySource (source : BodySource) (started : IO.Ref Bool) : BodySource :=
  { source with
    openReader := do
      let reader ← source.openReader
      pure { next := do
        let observation ← reader.next
        match observation with
        | .piece bytes =>
            if !bytes.isEmpty then
              started.set true
            pure (.piece bytes)
        | .end => pure .end
        | .error detail => pure (.error detail) } }

/-- The request with its body source wrapped for started observation, when it has one. -/
private def observeRequestBody (request : Request) (started : IO.Ref Bool) : Request :=
  match request.bodySource with
  | some source => { request with bodySource := some (observedBodySource source started) }
  | none => request

/-- The mutable run state one unified stream handle shares with its retry driver: the current
attempt's raw handle, the logical request of its redirect hop, the hop and remaining-redirect
counters, the current hop's body-source observation, the current attempt's number and payload-byte
accumulator, the caller's terminal signal, incremental delivery state, and a sticky terminal
policy refusal such as a body-bound violation. Keeping these behind one mutex means a signal and
a handle replacement cannot cross. -/
private structure StreamPolicyState (Error : Type) where
  raw : RawStream Error
  request : Request
  base : Request
  hops : Nat
  remaining : Nat
  bodyStarted : IO.Ref Bool
  attemptBytes : IO.Ref Http.Telemetry.PayloadBytes
  signal : Option (StreamFailure Error) := none
  attempt : Nat := 1
  signerFailure : Bool := false
  deliveryStarted : Bool := false
  deliveredBytes : Nat := 0
  terminalRefusal : Option StreamRefusal := none

/-- One unified stream's driver context: the session policy, the requested stream kind, the
per-call options, whether the caller is the legacy `Session.openStream` route, the resolved raw
opener, and the mutable run state. -/
private structure PolicyContext (Error : Type) where
  session : Session Error
  call : CallTelemetry
  kind : StreamKind
  options : StreamOptions
  legacy : Bool
  origin : Request
  totals : IO.Ref TelemetryTotals
  openRaw : Request → IO (Except (StreamPolicyFailure Error) (RawStream Error))
  state : Std.Mutex (StreamPolicyState Error)

/-- Adapt a legacy `StreamHandle` into the raw unified interface. Typed failures map to
`.stream`; `next?` and `complete?` stay absent, so await-only streams serve no incremental
events. -/
private def adaptStreamHandle (handle : StreamHandle Error) : RawStream Error :=
  { streamId? := do pure (.ok (← handle.streamId?))
    await := do
      match ← handle.await with
      | .ok response => pure (.ok response)
      | .error failure => pure (.error (.stream failure))
    cancel := do
      handle.cancel
      pure (.ok ())
    deadline := do
      handle.deadline
      pure (.ok ())
    unprocessed? := handle.unprocessed? }

/-- Resolve the transport capability serving `kind`: `openStreamPolicy?` when supplied, else the
legacy `openStream?` adapted for `.awaitOnly` only. -/
private def resolveStreamOpener (session : Session Error) (kind : StreamKind) :
    Option (Request → IO (Except (StreamPolicyFailure Error) (RawStream Error))) :=
  match session.transport.openStreamPolicy? with
  | some openPolicy => some (fun request => openPolicy request kind)
  | none =>
      match kind with
      | .awaitOnly =>
          match session.transport.openStream? with
          | some submit =>
              some (fun request => do
                match ← submit request with
                | .error failure => pure (.error (.stream failure))
                | .ok handle => pure (.ok (adaptStreamHandle handle)))
          | none => none
      | .duplex => none
      | .subscription => none
      | .streaming => none

/-- The typed refusal when the transport has no capability for `kind`. -/
private def capabilityFailure (kind : StreamKind) : StreamPolicyFailure Error :=
  match kind with
  | .awaitOnly => .stream .unsupported
  | .duplex => .refusal (.unsupportedKind kind)
  | .subscription => .refusal (.unsupportedKind kind)
  | .streaming => .refusal (.unsupportedKind kind)

/-- Run one raw adapter operation on `raw`. The legacy route lets an adapter exception propagate
as its callers have always observed; the unified route catches it and reports
`StreamFailure.adapterFailure` with the thrown error's text. Typed results pass through unchanged,
so adapter refusals are never rewritten as adapter failures. -/
private def runRawOn {α : Type} (ctx : PolicyContext Error) (raw : RawStream Error)
    (action : RawStream Error → IO (Except (StreamPolicyFailure Error) α)) :
    IO (Except (StreamPolicyFailure Error) α) :=
  if ctx.legacy then action raw
  else
    try action raw
    catch error => pure (.error (.stream (.adapterFailure (toString error))))

/-- Open one raw stream attempt through the resolved capability. The unified route maps a thrown
opener to `StreamFailure.adapterFailure`; the legacy route lets the opener's exception propagate
as its callers have always observed. -/
private def invokeOpenRaw (legacy : Bool)
    (openRaw : Request → IO (Except (StreamPolicyFailure Error) (RawStream Error)))
    (request : Request) :
    IO (Except (StreamPolicyFailure Error) (RawStream Error)) :=
  if legacy then openRaw request
  else
    try openRaw request
    catch error => pure (.error (.stream (.adapterFailure (toString error))))

/-- The owner guard refusal for one operation, checked afresh without touching the raw handle. -/
private def guardRefusal? (ctx : PolicyContext Error) : IO (Option StreamRefusal) := do
  match ← checkStreamOwnerGuard ctx.session ctx.options.ownerGuard with
  | .ok () => pure none
  | .error refusal => pure (some refusal)

/-- Cancel a raw handle without letting a thrown or typed cancellation failure mask the policy
failure being reported. -/
private def bestEffortCancel {Error : Type} (raw : RawStream Error) : IO Unit := do
  try
    let _ ← raw.cancel
    pure ()
  catch _ => pure ()

/-- Map a signer refusal onto the existing stream failure vocabulary, carrying the stable
`SignerFailure.describe` detail through `StreamFailure.adapterFailure`. -/
private def streamSignerFailure {Error : Type} (error : Http.Client.SignerFailure) :
    StreamPolicyFailure Error :=
  .stream (.adapterFailure (error.describe))

/-- Report one attempt's `streamTrace` event when the attempt's raw handle allocated a stream
identifier. The event carries `outcome` mapped back onto `StreamFailure`; no event is emitted
when no identifier was allocated. Returns any failure from the identifier query. -/
private def emitStreamTrace (ctx : PolicyContext Error) (request : Request)
    (raw : RawStream Error) (outcome : Except (StreamPolicyFailure Error) Response) :
    IO (Option (StreamPolicyFailure Error)) := do
  match ← runRawOn ctx raw (fun raw => raw.streamId?) with
  | .error failure => pure (some failure)
  | .ok none => pure none
  | .ok (some streamId) => do
      let eventOutcome : Except (StreamFailure Error) Response :=
        match outcome with
        | .ok response => .ok response
        | .error failure => .error (streamFailureOfPolicyFailure failure)
      ctx.session.config.streamTrace (.attempt request streamId eventOutcome)
      pure none

/-- Return a terminal response unless its assembled body exceeds the selected bound. -/
private def finishBounded (ctx : PolicyContext Error) (response : Response) :
    IO (Except (StreamPolicyFailure Error) Response) := do
  match checkBodyBound? ctx.options.maxBodyBytes response.body.size with
  | some refusal => pure (.error (.refusal refusal))
  | none => pure (.ok response)

/-- Observe and, where the unified policy allows, replay and follow one stream attempt. This is
the single shared retry/attempt/trace/redirect path for `Session.openStreamWith`,
`Session.openDuplex`, `Session.openSubscription` and the legacy `Session.openStream` (which runs
with redirects, body bounds and owner guard disabled).

The attempt's own `unprocessed?` answer authorizes replaying a non-idempotent method; a
`.retryable` transport failure and a retryable response code still require an idempotent method.
Once delivery started (an incremental event delivered, or a request body source pulled octets),
a failure or response is terminal and is reported unchanged. A caller signal is checked before
the retry delay, after it, and around resubmission, and a replacement handle is installed only
when no signal is waiting. A followable terminal response is resolved and decided once through
`resolveRedirectStep`; following cancels the current handle best-effort and starts the next hop
with a fresh attempt budget, unless delivery or a started request source blocks the hop. -/
private partial def streamAwaitAttempt (ctx : PolicyContext Error) (attempt : Nat) :
    IO (Except (StreamPolicyFailure Error) Response) := do
  let pre ← ctx.state.atomically do
    let st ← get
    pure (st.terminalRefusal, st.raw, st.request, st.base, st.hops, st.remaining,
      st.bodyStarted, st.attemptBytes)
  match pre.1 with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      let (_, raw, request, base, hops, remaining, bodyStarted, attemptBytes) := pre
      let outcome ← runRawOn ctx raw (fun raw => raw.await)
      match ← emitStreamTrace ctx request raw outcome with
      | some failure =>
          emitAttempt ctx.session ctx.call attemptBytes hops attempt
            (outcomeOfPolicyFailure failure)
          pure (.error failure)
      | none => do
          match outcome with
          | .ok response =>
              let reported ← attemptBytes.get
              let remainingBytes := response.body.size - reported.responseBytes
              if remainingBytes > 0 then
                emitPayload ctx.session ctx.totals attemptBytes hops attempt .response
                  remainingBytes
          | .error _ => pure ()
          let attemptOutcome := outcomeOfPolicyResult outcome
          emitAttempt ctx.session ctx.call attemptBytes hops attempt attemptOutcome
          let stNow ← ctx.state.atomically do pure (← get)
          let sourceStarted ← bodyStarted.get
          let started := stNow.deliveryStarted || sourceStarted
          let policy := ctx.session.config.policy
          let idempotent := Http.Policy.Retry.isIdempotent request.method
          let replay? : Option Nat ←
            if !signerAllowsReplay ctx.session then
              pure none
            else
              match outcome with
              | .ok response =>
                  if started then pure none
                  else do
                    let failed : Http.Policy.Retry.Attempt Nat :=
                      { attempt := attempt, code := some response.status.code }
                    pure (← replayDelay? ctx.session idempotent failed)
              | .error (.stream (.transport error)) =>
                  if started then pure none
                  else do
                    let classification : RetryClass :=
                      if raw.unprocessed? error then .unprocessed
                      else ctx.session.config.classify error
                    match classification with
                    | .permanent => pure none
                    | .retryable => do
                        let failed : Http.Policy.Retry.Attempt Nat :=
                          { attempt := attempt, transportFailure := true }
                        pure (← replayDelay? ctx.session idempotent failed)
                    | .unprocessed =>
                        if attempt >= policy.maxAttempts then
                          pure none
                        else do
                          -- A non-idempotent method is safe here because the peer proved it did
                          -- not process the request, so the policy's idempotency guard is
                          -- deliberately bypassed; the attempt budget, delay and jitter bounds
                          -- still apply.
                          let jitter ←
                            if policy.jitterCapMs == 0 then pure 0
                            else ctx.session.config.jitter
                          let jitter :=
                            if policy.jitterCapMs == 0 then 0
                            else jitter % (policy.jitterCapMs + 1)
                          pure (some (min (policy.delayFor attempt + jitter)
                            policy.maxDelayMs))
              | .error _ => pure none
          match replay? with
          | some delayMs => do
              match ← ctx.state.atomically do pure (← get).signal with
              | some failure => pure (.error (.stream failure))
              | none => do
                  emitRetry ctx.session ctx.totals hops attempt delayMs attemptOutcome
                  ctx.session.config.sleep delayMs
                  match ← ctx.state.atomically do pure (← get).signal with
                  | some failure => pure (.error (.stream failure))
                  | none => do
                      let current ← ctx.state.atomically do pure (← get)
                      match ← signAttempt ctx.session current.hops (attempt + 1)
                          current.base with
                      | .error signerFailure => do
                          ctx.state.atomically do
                            let st ← get
                            set { st with signerFailure := true }
                          pure (.error (streamSignerFailure signerFailure))
                      | .ok nextSignedBase => do
                          let nextSigned ← prepareAttemptRequest ctx.session ctx.call
                            current.hops (attempt + 1) nextSignedBase
                          let nextAttemptBytes ← IO.mkRef
                            ({} : Http.Telemetry.PayloadBytes)
                          let nextRequest := countRequestBody ctx.session ctx.totals
                            nextAttemptBytes current.hops (attempt + 1) nextSigned
                          emitWholeBodyRequestBytes ctx.session ctx.totals nextAttemptBytes
                            current.hops (attempt + 1) nextSigned
                          let submitRequest :=
                            observeRequestBody nextRequest current.bodyStarted
                          match ← invokeOpenRaw ctx.legacy ctx.openRaw submitRequest with
                          | .error failure => do
                              match ← ctx.state.atomically do pure (← get).signal with
                              | some signal => pure (.error (.stream signal))
                              | none => pure (.error failure)
                          | .ok nextRaw => do
                              let installed ← ctx.state.atomically do
                                let st ← get
                                match st.signal with
                                | some failure => pure (some failure)
                                | none =>
                                    set { st with
                                      raw := nextRaw
                                      request := nextSigned
                                      attempt := attempt + 1
                                      attemptBytes := nextAttemptBytes
                                      signerFailure := false }
                                    pure none
                              match installed with
                              | some failure => do
                                  if ctx.legacy then do
                                    let cancelResult ←
                                      try
                                        nextRaw.cancel
                                      catch error =>
                                        throw (IO.userError
                                          s!"the session could not cancel the replayed stream for {reprStr request.url} on attempt {attempt + 1} after a caller signal: {error}")
                                    match cancelResult with
                                    | .ok () => pure (.error (.stream failure))
                                    | .error cancelFailure => pure (.error cancelFailure)
                                  else do
                                    let cancelResult ←
                                      try
                                        nextRaw.cancel
                                      catch error =>
                                        pure (.error (.stream (.adapterFailure (toString error))))
                                    match cancelResult with
                                    | .ok () => pure (.error (.stream failure))
                                    | .error cancelFailure => pure (.error cancelFailure)
                              | none => streamAwaitAttempt ctx (attempt + 1)
          | none =>
              match outcome with
              | .error failure => pure (.error failure)
              | .ok response => do
                  if !ctx.options.followRedirects then
                    finishBounded ctx response
                  else
                    match resolveRedirectStep ctx.session base response hops with
                    | .notFollowable => finishBounded ctx response
                    | .noLocation => finishBounded ctx response
                    | .unsupported reference => do
                        ctx.session.config.trace
                          (.redirect request response reference .unsupported)
                        emitRedirect ctx.session hops response.status .unsupportedLocation
                        pure (.error (.refusal (.unsupportedLocation reference)))
                    | .decided reference destination decision => do
                        let retainsStartedSource :=
                          match decision with
                          | .follow next => next.request.bodySource.isSome && sourceStarted
                          | .notFollowed _ => false
                        let continuesDelivered :=
                          match decision with
                          | .follow _ => stNow.deliveryStarted
                          | .notFollowed _ => false
                        if retainsStartedSource || continuesDelivered then do
                          ctx.session.config.trace
                            (.redirect request response reference (.blocked destination))
                          emitRedirect ctx.session hops response.status .blocked
                          finishBounded ctx response
                        else do
                          ctx.session.config.trace
                            (.redirect request response reference
                              (.resolved destination decision))
                          emitRedirect ctx.session hops response.status
                            (redirectKindOfDecision decision)
                          match decision with
                          | .notFollowed _ => finishBounded ctx response
                          | .follow next =>
                            match remaining with
                            | 0 => finishBounded ctx response
                            | remaining + 1 => do
                                let hopBase ← prepareHopRequest ctx.session ctx.call
                                  next.followed next.request
                                match ← signAttempt ctx.session next.followed 1 hopBase with
                                | .error signerFailure => do
                                    ctx.state.atomically do
                                      let st ← get
                                      set { st with signerFailure := true }
                                    pure (.error (streamSignerFailure signerFailure))
                                | .ok nextSignedBase => do
                                    let nextSigned ← prepareAttemptRequest ctx.session ctx.call
                                      next.followed 1 nextSignedBase
                                    bestEffortCancel raw
                                    ctx.totals.modify fun current =>
                                      { current with redirects := current.redirects + 1 }
                                    let newAttemptBytes ← IO.mkRef
                                      ({} : Http.Telemetry.PayloadBytes)
                                    let nextRequest := countRequestBody ctx.session
                                      ctx.totals newAttemptBytes next.followed 1 nextSigned
                                    emitWholeBodyRequestBytes ctx.session ctx.totals
                                      newAttemptBytes next.followed 1 nextSigned
                                    let newBodyStarted ← IO.mkRef false
                                    match ← invokeOpenRaw ctx.legacy ctx.openRaw
                                        (observeRequestBody nextRequest newBodyStarted) with
                                    | .error failure => pure (.error failure)
                                    | .ok nextRaw => do
                                        ctx.state.atomically do
                                          let st ← get
                                          set { st with
                                            raw := nextRaw
                                            request := nextSigned
                                            base := hopBase
                                            hops := next.followed
                                            remaining := remaining
                                            bodyStarted := newBodyStarted
                                            attemptBytes := newAttemptBytes
                                            attempt := 1
                                            signerFailure := false
                                            deliveryStarted := false
                                            deliveredBytes := 0
                                            terminalRefusal := none }
                                        streamAwaitAttempt ctx 1

/-- The public `streamId?` operation: owner check first, then the adapter's value unchanged. -/
private def policyStreamId? (ctx : PolicyContext Error) :
    IO (Except (StreamPolicyFailure Error) (Option UInt32)) := do
  match ← guardRefusal? ctx with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      let raw ← ctx.state.atomically do pure (← get).raw
      runRawOn ctx raw (fun raw => raw.streamId?)

/-- The public `next?` operation: owner check first; await-only never consults raw `next?`;
duplex and subscription pass raw results through, enforce the running body bound and mark
delivery started once an event is delivered. A raw refusal is never rewritten. -/
private def policyNext? (ctx : PolicyContext Error) :
    IO (Except (StreamPolicyFailure Error) (Option StreamEvent)) := do
  match ← guardRefusal? ctx with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      if ctx.kind == .awaitOnly then
        pure (.ok none)
      else do
        let pre ← ctx.state.atomically do
          let st ← get
          pure (st.terminalRefusal, st.raw)
        match pre.1 with
        | some refusal => pure (.error (.refusal refusal))
        | none => do
            let raw := pre.2
            match raw.next? with
            | none => do
                bestEffortCancel raw
                pure (.error (.refusal (.unsupportedKind ctx.kind)))
            | some action => do
                match ← runRawOn ctx raw (fun _ => action) with
                | .error failure => pure (.error failure)
                | .ok none => pure (.ok none)
                | .ok (some event) => do
                    let bytes :=
                      match event with
                      | .piece (.data data) => data.size
                      | .piece (.trailers _) => 0
                      | .message payload => payload.size
                      | .head _ => 0
                      | .data data => data.size
                      | .trailers _ => 0
                      | .end => 0
                    let updated : Except StreamRefusal
                        (StreamEvent × Nat × Nat × IO.Ref Http.Telemetry.PayloadBytes) ←
                      ctx.state.atomically do
                        let st ← get
                        let total := st.deliveredBytes + bytes
                        match checkBodyBound? ctx.options.maxBodyBytes total with
                        | some refusal =>
                            set { st with terminalRefusal := some refusal }
                            pure (.error refusal)
                        | none =>
                            set { st with
                              deliveredBytes := total
                              deliveryStarted := true }
                            pure (.ok (event, st.hops, st.attempt, st.attemptBytes))
                    match updated with
                    | .error refusal => do
                        bestEffortCancel raw
                        pure (.error (.refusal refusal))
                    | .ok (event, hops, attempt, attemptBytes) => do
                        emitPayload ctx.session ctx.totals attemptBytes hops attempt
                          .response bytes
                        pure (.ok (some event))

/-- The public `complete` operation: owner check first. Await-only and duplex complete with
`.ok ()` without consulting the adapter; subscription delegates the adapter's `complete?` when
present and otherwise completes with `.ok ()`. -/
private def policyComplete (ctx : PolicyContext Error) :
    IO (Except (StreamPolicyFailure Error) Unit) := do
  match ← guardRefusal? ctx with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      match ctx.kind with
      | .awaitOnly => pure (.ok ())
      | .duplex => pure (.ok ())
      | .streaming => pure (.ok ())
      | .subscription =>
          let raw ← ctx.state.atomically do pure (← get).raw
          match raw.complete? with
          | none => pure (.ok ())
          | some action => runRawOn ctx raw (fun _ => action)

/-- Record a caller signal and forward it to the current raw handle. Refusals from the owner
guard happen before either the signal or the raw handle is touched; the legacy route keeps its
throwing signal semantics, while the unified route maps a thrown raw signal to
`StreamFailure.adapterFailure`. -/
private def policySignal (ctx : PolicyContext Error) (signal : StreamFailure Error)
    (forward : RawStream Error → IO (Except (StreamPolicyFailure Error) Unit)) :
    IO (Except (StreamPolicyFailure Error) Unit) := do
  match ← guardRefusal? ctx with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      let raw ← ctx.state.atomically do
        let st ← get
        set { st with signal := some signal }
        pure st.raw
      if ctx.legacy then forward raw
      else
        try forward raw
        catch error => pure (.error (.stream (.adapterFailure (toString error))))

/-- The public `cancel` operation. -/
private def policyCancel (ctx : PolicyContext Error) :
    IO (Except (StreamPolicyFailure Error) Unit) :=
  policySignal ctx (.cancelled : StreamFailure Error) (fun raw => raw.cancel)

/-- The public `deadline` operation. -/
private def policyDeadline (ctx : PolicyContext Error) :
    IO (Except (StreamPolicyFailure Error) Unit) :=
  policySignal ctx (.deadline : StreamFailure Error) (fun raw => raw.deadline)

/-- The public `await` operation: owner check first, then the shared retry/redirect/body-bound
driver. A caller cancel or deadline signal set on the handle at the terminal await return is
reported as that terminal outcome even when the raw operation reported a generic failure. -/
private def policyAwait (ctx : PolicyContext Error) :
    IO (Except (StreamPolicyFailure Error) Response) := do
  match ← guardRefusal? ctx with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      ctx.state.atomically do
        let st ← get
        set { st with signerFailure := false }
      let result ← streamAwaitAttempt ctx 1
      let (signal, signerFailure) ← ctx.state.atomically do
        let st ← get
        pure (st.signal, st.signerFailure)
      let outcome : Http.Telemetry.Outcome :=
        match signal with
        | some (.cancelled) => .failure .cancelled
        | some (.deadline) => .failure .deadline
        | _ =>
            if signerFailure then .failure .signer
            else outcomeOfPolicyResult result
      let totals ← ctx.totals.get
      emitClientComplete ctx.session ctx.call ctx.origin outcome totals
      pure result

/-- Build the public unified handle from a driver context. -/
private def policyStreamOf (ctx : PolicyContext Error) : PolicyStream Error :=
  { streamId? := policyStreamId? ctx
    next? := policyNext? ctx
    await := policyAwait ctx
    complete := policyComplete ctx
    cancel := policyCancel ctx
    deadline := policyDeadline ctx }

/-- Open one unified stream: check the attempt budget first, then the owner guard, then the
transport capability, then submit the first raw attempt and return the policy handle. The
capability refusal for an unsupported kind is `.unsupportedKind`, while a zero attempt budget is
`.stream .invalidRetryBudget` before any guard observation or submit. -/
private def openPolicyCore (session : Session Error) (request : Request)
    (kind : StreamKind) (options : StreamOptions) (legacy : Bool)
    (callOptions : CallOptions) :
    IO (Except (StreamPolicyFailure Error) (PolicyStream Error)) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error (.stream .invalidRetryBudget))
  else do
    let guardResult ←
      if legacy then pure (.ok ())
      else checkStreamOwnerGuard session options.ownerGuard
    match guardResult with
    | .error refusal => pure (.error (.refusal refusal))
    | .ok () => do
        match resolveStreamOpener session kind with
        | none => pure (.error (capabilityFailure kind))
        | some openRaw => do
            match Http.Client.prepareBaseRequest session.config.profile request with
            | .error signerFailure =>
                pure (.error (streamSignerFailure signerFailure))
            | .ok base => do
                let call ← resolveCallTelemetry callOptions
                session.config.telemetry.onClientStart
                  { method := request.method, url := request.url, protocol := none,
                    requestId := call.requestId, parent := call.parent,
                    destinationRole := call.destinationRole }
                let hopBase ← prepareHopRequest session call 0 base
                let totals ← IO.mkRef ({} : TelemetryTotals)
                match ← signAttempt session 0 1 hopBase with
                | .error signerFailure => do
                    emitClientComplete session call request (.failure .signer)
                      (← totals.get)
                    pure (.error (streamSignerFailure signerFailure))
                | .ok signedBase => do
                    let signed ← prepareAttemptRequest session call 0 1 signedBase
                    let attemptBytes ← IO.mkRef ({} : Http.Telemetry.PayloadBytes)
                    let countedRequest := countRequestBody session totals attemptBytes 0 1
                      signed
                    emitWholeBodyRequestBytes session totals attemptBytes 0 1 signed
                    let bodyStarted ← IO.mkRef false
                    match ← invokeOpenRaw legacy openRaw
                        (observeRequestBody countedRequest bodyStarted) with
                    | .error failure => do
                        emitClientComplete session call request
                          (outcomeOfPolicyFailure failure) (← totals.get)
                        pure (.error failure)
                    | .ok firstRaw => do
                        let state ← Std.Mutex.new ({
                          raw := firstRaw
                          request := signed
                          base := hopBase
                          hops := 0
                          remaining := session.redirectLimits.maxRedirects
                          bodyStarted := bodyStarted
                          attemptBytes := attemptBytes
                          signal := (none : Option (StreamFailure Error))
                          attempt := 1
                          signerFailure := false
                          deliveryStarted := false
                          deliveredBytes := 0
                          terminalRefusal := (none : Option StreamRefusal)
                          } : StreamPolicyState Error)
                        let ctx : PolicyContext Error := {
                          session := session
                          call := call
                          kind := kind
                          options := options
                          legacy := legacy
                          origin := request
                          totals := totals
                          openRaw := openRaw
                          state := state }
                        pure (.ok (policyStreamOf ctx))

/-- The shared delivery state of one subscription: the first delivery failure recorded by the
worker, whether the worker finished, and whether the caller stopped it. -/
private structure SubscriptionDeliveryState (Error : Type) where
  failure : Option (StreamPolicyFailure Error) := none
  done : Bool := false
  stopped : Bool := false

/-- Record the first delivery failure, leaving any earlier failure in place. -/
private def recordSubscriptionFailure {Error : Type}
    (state : Std.Mutex (SubscriptionDeliveryState Error))
    (failure : StreamPolicyFailure Error) : IO Unit := do
  state.atomically do
    let current ← get
    if current.failure.isNone then
      set { current with failure := some failure }

/-- Best-effort cancel of the underlying policy stream, ignoring a thrown or typed failure. -/
private def bestEffortCancelPolicy {Error : Type} (stream : PolicyStream Error) : IO Unit := do
  try
    let _ ← stream.cancel
    pure ()
  catch _ => pure ()

/-- Loop on the policy handle's `next?`, calling `onMessage` for each `.message` payload in wire
order, until the stream ends, delivery fails, or the subscription is stopped. A callback throw
records `.deliveryFailed (toString error)` and best-effort cancels the stream. Every `next?`
failure, including a missing-`next?` `.refusal (.unsupportedKind _)` for a raw stream with no
incremental surface, is recorded unchanged; a stream failure cancels the stream best-effort,
while a policy refusal already refused before touching the stream or cancelled it on the policy
path. -/
private partial def subscriptionWorkerLoop {Error : Type} (stream : PolicyStream Error)
    (onMessage : ByteArray → IO Unit)
    (state : Std.Mutex (SubscriptionDeliveryState Error)) : IO Unit := do
  let stopped ← state.atomically do pure (← get).stopped
  if stopped then
    pure ()
  else
    let outcome : Except (StreamPolicyFailure Error) (Option StreamEvent) ←
      try
        stream.next?
      catch error => pure (.error (.deliveryFailed (toString error)))
    match outcome with
    | .ok (some (.message payload)) => do
        let failed : Option IO.Error ←
          try
            onMessage payload
            pure none
          catch error => pure (some error)
        match failed with
        | some error => do
            recordSubscriptionFailure state (.deliveryFailed (toString error))
            bestEffortCancelPolicy stream
        | none => subscriptionWorkerLoop stream onMessage state
    | .ok (some (.piece _)) | .ok (some (.head _)) | .ok (some (.data _))
    | .ok (some (.trailers _)) | .ok (some .end) =>
        subscriptionWorkerLoop stream onMessage state
    | .ok none => pure ()
    | .error failure => do
        recordSubscriptionFailure state failure
        match failure with
        | .refusal _ => pure ()
        | .stream _ | .deliveryFailed _ => bestEffortCancelPolicy stream

/-- Run the subscription delivery worker, marking delivery done on every exit and containing an
unexpected exception as a recorded `.deliveryFailed` rather than letting it escape the task. -/
private def runSubscriptionWorker {Error : Type} (stream : PolicyStream Error)
    (onMessage : ByteArray → IO Unit)
    (state : Std.Mutex (SubscriptionDeliveryState Error))
    (ready : Std.Condvar) : IO Unit := do
  try
    subscriptionWorkerLoop stream onMessage state
  catch error =>
    recordSubscriptionFailure state (.deliveryFailed (toString error))
  finally
    state.atomically do
      let current ← get
      set { current with done := true }
    ready.notifyAll

/-- Wait for the delivery worker to finish and report its recorded failure, if any. -/
private def waitSubscriptionDone {Error : Type}
    (state : Std.Mutex (SubscriptionDeliveryState Error))
    (ready : Std.Condvar) : IO (Option (StreamPolicyFailure Error)) := do
  let final ← state.atomicallyOnce ready
    (pred := do
      let current ← get
      pure current.done)
    (k := do pure (← get))
  pure final.failure

/-- Read the delivery failure recorded so far, without waiting for the worker. -/
private def recordedSubscriptionFailure {Error : Type}
    (state : Std.Mutex (SubscriptionDeliveryState Error)) :
    IO (Option (StreamPolicyFailure Error)) :=
  state.atomically do pure (← get).failure

namespace Session

/-- Send `request` through the session's transport, replaying it while the retry policy allows,
follow the redirects its policy allows, and return the final response or a typed failure:
`Failure.transport` when the transport cannot carry an exchange,
`Failure.unsupportedLocation` when a followable redirect's `Location` value is not representable
by the shared `Url` model, and `Failure.invalidRetryBudget` when the policy's `maxAttempts` is
zero, in which case no transport send occurs. Every transport request, including a redirect hop,
begins with a fresh attempt budget. A response whose status the caller listed as retryable is
replayed before its redirect is considered; once retrying stops, a redirect the policy or the hop
cap declines to follow is different from a failure and is returned to the caller as the response
it is. Each transport attempt is reported to `Config.trace` in the order it occurs, and a present
`Location` is reported when its response's status is followable; an exception the hook raises
propagates from here unchanged. -/
def run (session : Session Error) (request : Request)
    (options : CallOptions := {}) :
    IO (Except (Failure Error) Response) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error .invalidRetryBudget)
  else
    match Http.Client.prepareBaseRequest session.config.profile request with
    | .error signerFailure => pure (.error (.signer signerFailure))
    | .ok base => do
        let call ← resolveCallTelemetry options
        session.config.telemetry.onClientStart
          { method := request.method, url := request.url, protocol := none,
            requestId := call.requestId, parent := call.parent,
            destinationRole := call.destinationRole }
        let hopBase ← prepareHopRequest session call 0 base
        let totals ← IO.mkRef ({} : TelemetryTotals)
        let result ←
          match ← sendWithRetry session call totals 0 hopBase with
          | .error failure => pure (.error failure)
          | .ok (response, signed) =>
              follow session call totals signed hopBase 0 session.redirectLimits.maxRedirects
                response
        let finalTotals ← totals.get
        emitClientComplete session call request (outcomeOfResult result) finalTotals
        pure result

/-- Send `request` through the session's bounded whole-response route under `limit`, replaying and
following redirects exactly as `run` does, and return the final response or a bounded failure.

`limit` is the most assembled response-body octets the returned response may hold, and it
defaults to `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets). The same limit is carried
through every bounded retry and every followed redirect hop, so a typed
`WireError.bodyTooLarge limit` names the bound the caller selected. Body bytes count as the
carrier assembled them, including content-encoded bytes; no content coding is decoded.

The bounded route uses the transport's optional `sendBounded?`. A transport without it returns
`BoundedFailure.cannotEnforceBodyBound` before any send, and the legacy unbounded `send` is never
used instead. Otherwise the transport's typed failure is reported as
`BoundedFailure.error (Failure.transport error)`, and a redirect whose `Location` is not
representable reports `BoundedFailure.error (Failure.unsupportedLocation value)` exactly as `run`
does. A retry budget of zero reports `BoundedFailure.error Failure.invalidRetryBudget` before the
first bounded send. -/
def runWithBodyLimit (session : Session Error) (request : Request)
    (limit : Nat := Http.Wire.defaultMaxBodyBytes)
    (options : CallOptions := {}) :
    IO (Except (BoundedFailure (Failure Error)) Response) := do
  match session.transport.sendBounded? with
  | none => pure (.error .cannotEnforceBodyBound)
  | some send => do
      if session.config.policy.maxAttempts == 0 then
        pure (.error (.error .invalidRetryBudget))
      else
        match Http.Client.prepareBaseRequest session.config.profile request with
        | .error signerFailure => pure (.error (.error (.signer signerFailure)))
        | .ok base => do
            let call ← resolveCallTelemetry options
            session.config.telemetry.onClientStart
              { method := request.method, url := request.url, protocol := none,
                requestId := call.requestId, parent := call.parent,
                destinationRole := call.destinationRole }
            let hopBase ← prepareHopRequest session call 0 base
            let totals ← IO.mkRef ({} : TelemetryTotals)
            let result ←
              match ← sendBoundedWithRetry session call totals send limit 0 hopBase with
              | .error failure => pure (.error failure)
              | .ok (response, signed) =>
                  followBounded session call totals send limit signed hopBase 0
                    session.redirectLimits.maxRedirects response
            let finalTotals ← totals.get
            emitClientComplete session call request (outcomeOfBoundedResult result) finalTotals
            pure result

/-- Send `request` through the session's source-bodied route, returning the final response or a
typed `SourceSendFailure`.

The request may carry at most one body form: a `bodySource` with no whole-body bytes is sent
through the transport's `sendSource?`, while a request with neither a source nor body bytes has
nothing to stream and is carried by the legacy `send`. The route refuses the forms it does not
serve, and sends nothing for them: nonempty `body` bytes without a source
(`.bufferedBody`), both forms at once (`.bodyConflict`), and a source-backed request on a
transport without `sendSource?` (`.cannotSendSource`, with no fallback to `send`). A refused
request opens no source and reaches no transport send.

The transport reports, per attempt, whether any request-body byte reached the wire. Before one
has, a failed attempt or a response the caller's policy treats as transient is replayed exactly
as the whole-response route replays it, and each attempt makes a fresh transport call, so a
source attempt opens a new cursor over the same source. After one has, the exchange is final: a
response is returned without consulting the retry policy, and a transport failure becomes
`SourceSendFailure.bodyStarted` carrying the adapter's error, never replayed. An early final
response likewise ends the exchange: the response is returned and the remaining source stops,
with no later open, pull, or write started.

A followable redirect whose next request would carry the source again is not followed after the
body started; its trace event reports `RedirectTraceResult.blocked` and the redirect response is
returned as it is. A redirect that drops the body carries no source, so the existing redirect
policy decides it and the dropped source is never reopened. Redirect resolution, the hop cap, the
typed `unsupportedLocation` failure, and the `TraceEvent` order are those of `run`; a zero retry
budget reports `.invalidRetryBudget` before any send. -/
def runWithBodySource (session : Session Error) (request : Request)
    (options : CallOptions := {}) :
    IO (Except (SourceSendFailure Error) Response) := do
  -- A source-bearing request needs the concurrent capability; a bodyless request has nothing to
  -- race, so it uses the legacy whole-response send. The capability is checked before `send`, so
  -- a source request without it is refused rather than sent as a whole body.
  let send : Request → IO (Except (SourceSendFailure Error) (SourceSendResult Error)) :=
    fun hop =>
      match hop.bodySource with
      | some _ =>
          match session.transport.sendSource? with
          | some sendSource => do pure (.ok (← sendSource hop))
          | none => pure (.error .cannotSendSource)
      | none => do
          let outcome ← session.transport.send hop
          pure (.ok { progress := .notStarted, outcome })
  let drive (base : Request) : IO (Except (SourceSendFailure Error) Response) := do
    let call ← resolveCallTelemetry options
    session.config.telemetry.onClientStart
      { method := request.method, url := request.url, protocol := none,
        requestId := call.requestId, parent := call.parent,
        destinationRole := call.destinationRole }
    let hopBase ← prepareHopRequest session call 0 base
    let totals ← IO.mkRef ({} : TelemetryTotals)
    let result ←
      match ← sendSourceWithRetry session call totals send 0 hopBase with
      | .error failure => pure (.error failure)
      | .ok (response, progress, signed) =>
          followSource session call totals send signed hopBase 0
            session.redirectLimits.maxRedirects progress response
    let finalTotals ← totals.get
    emitClientComplete session call request (outcomeOfSourceResult result) finalTotals
    pure result
  match request.bodySource with
  | some _ =>
      if !request.body.isEmpty then
        pure (.error .bodyConflict)
      else if session.config.policy.maxAttempts == 0 then
        pure (.error .invalidRetryBudget)
      else
        match session.transport.sendSource? with
        | none => pure (.error .cannotSendSource)
        | some _ =>
            match Http.Client.prepareBaseRequest session.config.profile request with
            | .error signerFailure => pure (.error (.signer signerFailure))
            | .ok base => drive base
  | none =>
      if request.body.isEmpty then
        if session.config.policy.maxAttempts == 0 then
          pure (.error .invalidRetryBudget)
        else
          match Http.Client.prepareBaseRequest session.config.profile request with
          | .error signerFailure => pure (.error (.signer signerFailure))
          | .ok base => drive base
      else
        pure (.error .bufferedBody)

/-- Submit `request` as one stream through the transport's `openStream?` capability (or, when the
transport supplies `openStreamPolicy?`, through that unified capability) and return its handle. A
transport without a stream capability refuses with `StreamFailure.unsupported`; a policy whose
`maxAttempts` is zero refuses with `StreamFailure.invalidRetryBudget` before anything is
submitted.

The returned handle exposes `streamId?`, `await`, `cancel`, and `deadline`. `streamId?` reports
the identifier the transport allocated, or `none` while the transport still holds the request for
admission. `await` applies the session's `Config.policy` attempt budget and reports the terminal
response or a `StreamFailure`. `cancel` and `deadline` carry the caller's signal to the current
underlying handle; the signal also prevents a replay the policy would otherwise allow, including
a replay whose delay is in progress. `Config.sleep` and `Config.jitter` bound a replay's wait,
and `Config.streamTrace` receives one attempt event per handle that allocated an identifier. The
whole-response routes are not used by this method. This route runs the shared unified driver with
redirects, body bounds and owner guard disabled, preserving its legacy handle and failure
vocabulary. -/
def openStream (session : Session Error) (request : Request)
    (options : CallOptions := {}) :
    IO (Except (StreamFailure Error) (StreamHandle Error)) := do
  let streamOptions : StreamOptions :=
    { followRedirects := false, maxBodyBytes := none, ownerGuard := .shared }
  match ← openPolicyCore session request .awaitOnly streamOptions true options with
  | .error failure => pure (.error (streamFailureOfPolicyFailure failure))
  | .ok stream => pure (.ok {
      streamId? := do
        match ← stream.streamId? with
        | .ok streamId => pure streamId
        | .error failure =>
            throw (IO.userError
              s!"the session could not read the stream identifier: {policyFailureDetail failure}")
      await := do
        match ← stream.await with
        | .ok response => pure (.ok response)
        | .error failure => pure (.error (streamFailureOfPolicyFailure failure))
      cancel := do
        match ← stream.cancel with
        | .ok () => pure ()
        | .error failure =>
            throw (IO.userError
              s!"the session could not forward the stream cancellation: {policyFailureDetail failure}")
      deadline := do
        match ← stream.deadline with
        | .ok () => pure ()
        | .error failure =>
            throw (IO.userError
              s!"the session could not forward the stream deadline: {policyFailureDetail failure}") })

/-- Open a unified stream for `request` of kind `kind` under `options`, applying the session's
retry budget, `streamTrace`, redirect policy, body bound and owner guard through the shared
policy path. The attempt budget is checked first, then the owner guard, then capability
resolution; a zero budget refuses `.stream .invalidRetryBudget`, an unsupported kind refuses
`.refusal (.unsupportedKind kind)`, and an await-only transport without capability refuses
`.stream .unsupported`. -/
def openStreamWith (session : Session Error) (request : Request)
    (kind : StreamKind := .awaitOnly) (options : StreamOptions := {})
    (call : CallOptions := {}) :
    IO (Except (StreamPolicyFailure Error) (PolicyStream Error)) :=
  openPolicyCore session request kind options false call

/-- Open a unified duplex stream for `request`. -/
def openDuplex (session : Session Error) (request : Request)
    (options : StreamOptions := {}) (call : CallOptions := {}) :
    IO (Except (StreamPolicyFailure Error) (PolicyStream Error)) :=
  openPolicyCore session request .duplex options false call

/-- Open a unified subscription stream for `request`, delivering each message payload to
`onMessage` on one dedicated per-subscription worker in wire order. A thrown callback or a typed
`next?` failure stops the worker, is recorded as a delivery failure, and is reported by `await`
and `complete`; a thrown callback is contained to the worker. -/
def openSubscription (session : Session Error) (request : Request)
    (onMessage : ByteArray → IO Unit) (options : StreamOptions := {})
    (call : CallOptions := {}) :
    IO (Except (StreamPolicyFailure Error) (SubscriptionHandle Error)) := do
  match ← openPolicyCore session request .subscription options false call with
  | .error failure => pure (.error failure)
  | .ok stream => do
      let delivery ← Std.Mutex.new ({} : SubscriptionDeliveryState Error)
      let ready ← Std.Condvar.new
      let _ ← IO.asTask (runSubscriptionWorker stream onMessage delivery ready)
      pure (.ok {
        await := do
          match ← stream.await with
          | .ok response => do
              match ← waitSubscriptionDone delivery ready with
              | some failure => pure (.error failure)
              | none => pure (.ok response)
          | .error (.refusal .wrongWorker) => pure (.error (.refusal .wrongWorker))
          | .error (.refusal .unboundContext) => pure (.error (.refusal .unboundContext))
          | .error failure => do
              match ← recordedSubscriptionFailure delivery with
              | some recorded => pure (.error recorded)
              | none => pure (.error failure)
        complete := do
          match ← stream.complete with
          | .error (.refusal .wrongWorker) => pure (.error (.refusal .wrongWorker))
          | .error (.refusal .unboundContext) => pure (.error (.refusal .unboundContext))
          | outcome => do
              match ← recordedSubscriptionFailure delivery with
              | some failure => pure (.error failure)
              | none => pure outcome
        cancel := do
          match ← stream.cancel with
          | .ok () => do
              delivery.atomically do
                let current ← get
                set { current with stopped := true }
              pure (.ok ())
          | .error failure => pure (.error failure)
        deadline := do
          match ← stream.deadline with
          | .ok () => do
              delivery.atomically do
                let current ← get
                set { current with stopped := true }
              pure (.ok ())
          | .error failure => pure (.error failure) })

/-- Run `session` on `request` in the caller's effect `m`, applying the caller's `lift` to the one
`IO` action `run session request`.

`run` stays the direct `IO` entry point; this bridge is additive and its three-parameter
signature is unchanged, forwarding `run session request {}`. A caller with explicit per-call
telemetry options uses the separately named `runIOWithCallOptions`, which forwards
`run session request options`. Neither bridge re-implements the driver or threads a second effect
through it: `lift` is applied exactly once per call, to that whole action. The result is
therefore exactly the value `run` produces for that call, including `Failure.invalidRetryBudget`
before any send, and the `TraceEvent` order and the retry and redirect decisions are the ones
`run`, `Http.Policy.Retry`, and `Http.Policy.Redirect` already define.

The runner is call-scoped. It is supplied on this call and is not stored in the `Session` or the
`Pool`: neither structure gains an effect type or a field, so the same value can be driven by an
`IO` caller and through a caller's lift, and every `Config`, `Transport`, `Pool.Config`,
`Pool.Carrier`, and `Pool.toTransport` signature is the `IO` one it was before.

The bridge also does not lift each transport send or hook separately. Every effect of a run — the
transport sends, a replay's `Config.sleep` wait and `Config.jitter` sample, the `Config.trace`
events, and, for a pooled transport, the pool's mutex, clock, and close-failure sink — executes
inside the single action `lift` receives. How that action occupies the caller's runtime is the
runner's decision, and this function adds no scheduling of its own: a runner that executes the
action directly blocks the calling thread for the run's duration, including while it waits on a
pool mutex, while a runner that schedules the action elsewhere keeps that thread free. An
exception raised inside the run, including one a hook raises, is raised inside the action the
lift receives, so the caller sees whatever its runner makes of a raised `IO` action; it is never
converted to a typed `Failure`.

This bridge does not promise that no runtime state is retained beneath a session. An `IO` transport
or `Pool.Carrier` is built by an adapter and may depend on runtime resources its caller supplies:
the out-of-package `TransportLeanin.pooledCarrier` takes a `LeanIn.Runtime.Io.CarrierLoop` and
submits every carrier operation with `Runtime.runOn` on that loop. The loop comes from
`Runtime.withCarrierLoop` on the calling thread; the pool is created and used on that thread inside
the same continuation, and a pool or carrier that outlives the loop has no driver. Only the
adapter's own interface decides these resources; the pool and session structures themselves retain
nothing from `lift`. -/
def runIO {m : Type → Type} (lift : {α : Type} → IO α → m α)
    (session : Session Error) (request : Request) :
    m (Except (Failure Error) Response) :=
  lift (run session request {})

/-- Run `session` on `request` in the caller's effect `m` with explicit per-call client telemetry
options, applying the caller's `lift` to the one `IO` action `run session request options`.

This is the options-aware counterpart of `runIO`; it preserves every behavior of `runIO` while
adding the caller-chosen lifecycle token and trace context from `options`. -/
def runIOWithCallOptions {m : Type → Type} (lift : {α : Type} → IO α → m α)
    (session : Session Error) (request : Request)
    (options : CallOptions := {}) :
    m (Except (Failure Error) Response) :=
  lift (run session request options)

/-- Run the bounded whole-response route on `request` in the caller's effect `m`, applying the
caller's `lift` to the one `IO` action `runWithBodyLimit session request limit {}`.

This is the bounded counterpart of `runIO` and adds no second driver: the result, the trace
order, the retry and redirect decisions, and the per-call limit carried through them are exactly
what `runWithBodyLimit` produces for that call. `limit` defaults to
`Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets). The runner is call-scoped and is not
stored in the session or the pool, exactly as `runIO` documents. A caller with explicit per-call
telemetry options uses the separately named `runIOWithBodyLimitAndCallOptions`, which forwards
`runWithBodyLimit session request limit options`. -/
def runIOWithBodyLimit {m : Type → Type} (lift : {α : Type} → IO α → m α)
    (session : Session Error) (request : Request)
    (limit : Nat := Http.Wire.defaultMaxBodyBytes) :
    m (Except (BoundedFailure (Failure Error)) Response) :=
  lift (runWithBodyLimit session request limit {})

/-- Run the bounded whole-response route on `request` in the caller's effect `m` with explicit
per-call client telemetry options, applying the caller's `lift` to the one `IO` action
`runWithBodyLimit session request limit options`.

This is the options-aware counterpart of `runIOWithBodyLimit`; it preserves every behavior of
`runIOWithBodyLimit` while adding the caller-chosen lifecycle token and trace context from
`options`. -/
def runIOWithBodyLimitAndCallOptions {m : Type → Type} (lift : {α : Type} → IO α → m α)
    (session : Session Error) (request : Request)
    (limit : Nat := Http.Wire.defaultMaxBodyBytes)
    (options : CallOptions := {}) :
    m (Except (BoundedFailure (Failure Error)) Response) :=
  lift (runWithBodyLimit session request limit options)

end Session

end Http.Session

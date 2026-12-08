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

/-- A session over one transport seam. -/
structure Session (Error : Type) where
  /-- The retry configuration this session applies to every request and redirect hop. -/
  config : Config Error
  /-- The single-exchange transport this session drives. -/
  transport : Transport Error
  /-- The redirect bounds the session applies; every followed hop counts. -/
  redirectLimits : Http.Policy.Redirect.Limits := {}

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
private def resolveLocation (base : Url) (location : String) : Option Url :=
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

/-- Attach the typed transport failure a session reports to an exchange outcome. -/
private def asFailure (outcome : Except Error Response) :
    Except (Failure Error) Response :=
  match outcome with
  | .error error => .error (.transport error)
  | .ok response => .ok response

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
private def sendWithRetry (session : Session Error) (request : Request) :
    IO (Except (Failure Error) Response) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error (.invalidRetryBudget))
  else do
    let policy := session.config.policy
    let idempotent := Http.Policy.Retry.isIdempotent request.method
    let rec go (attempt fuel : Nat) (outcome : Except Error Response) :
        IO (Except (Failure Error) Response) :=
      match fuel with
      | 0 => pure (asFailure outcome)
      | fuel + 1 => do
        let failed : Http.Policy.Retry.Attempt Nat :=
          match outcome with
          | .error error =>
            { attempt := attempt, code := none
              transportFailure := (session.config.classify error).isRetryable }
          | .ok response =>
            { attempt := attempt, code := some response.status.code, transportFailure := false }
        match Http.Policy.Retry.Policy.decide policy idempotent failed 0 with
        | .stop => pure (asFailure outcome)
        | .retry _ => do
          let jitter ←
            if policy.jitterCapMs == 0 then pure 0 else session.config.jitter
          match Http.Policy.Retry.Policy.decide policy idempotent failed jitter with
          | .stop => pure (asFailure outcome)
          | .retry delayMs => do
            session.config.sleep delayMs
            let next ← session.transport.send request
            session.config.trace (.attempt request (attempt + 1) next)
            go (attempt + 1) fuel next
    let first ← session.transport.send request
    session.config.trace (.attempt request 1 first)
    go 1 policy.maxAttempts first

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
private def follow (session : Session Error) (sent : Request) (hops remaining : Nat)
    (response : Response) : IO (Except (Failure Error) Response) :=
  if !Http.Policy.Redirect.isFollowable response.status then
    pure (.ok response)
  else
    match response.header? "Location" with
    | none => pure (.ok response)
    | some reference =>
      match resolveLocation sent.url reference with
      | none => do
        session.config.trace (.redirect sent response reference .unsupported)
        pure (.error (.unsupportedLocation reference))
      | some destination => do
        let decision :=
          Http.Policy.Redirect.decide session.redirectLimits hops sent response.status
            destination
        session.config.trace
          (.redirect sent response reference (.resolved destination decision))
        match decision with
        | .notFollowed _ => pure (.ok response)
        | .follow next =>
          match remaining with
          | 0 => pure (.ok response)
          | remaining + 1 => do
              match ← sendWithRetry session next.request with
              | .error failure => pure (.error failure)
              | .ok nextResponse =>
                  follow session next.request next.followed remaining nextResponse

/-- Send the source route's requests and replay them while the retry policy allows. `send`
reports, per attempt, whether the transport wrote any body byte. Before a byte is written the
route may replay: the next attempt is a fresh transport call and the trace reports it just as
the legacy route does. Once a byte is reported written, the result is final: a response is
returned without consulting the retry policy, and a transport failure is wrapped as
`.bodyStarted` so it cannot be replayed. A zero attempt budget reports `.invalidRetryBudget`
before any send. -/
private def sendSourceWithRetry (session : Session Error)
    (send : Request → IO (Except (SourceSendFailure Error) (SourceSendResult Error)))
    (request : Request) :
    IO (Except (SourceSendFailure Error) (Response × BodyProgress)) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error .invalidRetryBudget)
  else do
    let policy := session.config.policy
    let idempotent := Http.Policy.Retry.isIdempotent request.method
    let notStarted (outcome : Except Error Response) :
        Except (SourceSendFailure Error) (Response × BodyProgress) :=
      match outcome with
      | .error error => .error (.transport error)
      | .ok response => .ok (response, .notStarted)
    let rec go (attempt fuel : Nat) (result : SourceSendResult Error) :
        IO (Except (SourceSendFailure Error) (Response × BodyProgress)) :=
      match result.progress with
      | .started =>
          match result.outcome with
          | .error error => pure (.error (.bodyStarted error))
          | .ok response => pure (.ok (response, .started))
      | .notStarted =>
          match fuel with
          | 0 => pure (notStarted result.outcome)
          | fuel + 1 =>
              let failed : Http.Policy.Retry.Attempt Nat :=
                match result.outcome with
                | .error error =>
                    { attempt := attempt, code := none
                      transportFailure := (session.config.classify error).isRetryable }
                | .ok response =>
                    { attempt := attempt, code := some response.status.code
                      transportFailure := false }
              match Http.Policy.Retry.Policy.decide policy idempotent failed 0 with
              | .stop => pure (notStarted result.outcome)
              | .retry _ => do
                  let jitter ←
                    if policy.jitterCapMs == 0 then pure 0 else session.config.jitter
                  match Http.Policy.Retry.Policy.decide policy idempotent failed jitter with
                  | .stop => pure (notStarted result.outcome)
                  | .retry delayMs => do
                      session.config.sleep delayMs
                      match ← send request with
                      | .error failure => pure (.error failure)
                      | .ok next => do
                          session.config.trace (.attempt request (attempt + 1) next.outcome)
                          go (attempt + 1) fuel next
    match ← send request with
    | .error failure => pure (.error failure)
    | .ok first => do
        session.config.trace (.attempt request 1 first.outcome)
        go 1 policy.maxAttempts first

/-- Drive the exchange after the first source-backed response. Redirect resolution, tracing,
the hop cap, and the typed `unsupportedLocation` failure mirror `follow`. One rule is added: if
the hop that produced the response had already written body bytes and the policy's next request
would carry the body source again, the redirect is not followed. Its event reports the explicit
`.blocked` result and the redirect response is returned. A policy redirect that drops the body
carries no source, so it is followed normally; the dropped source is never reopened. -/
private def followSource (session : Session Error)
    (send : Request → IO (Except (SourceSendFailure Error) (SourceSendResult Error)))
    (sent : Request) (hops remaining : Nat) (progress : BodyProgress)
    (response : Response) : IO (Except (SourceSendFailure Error) Response) :=
  if !Http.Policy.Redirect.isFollowable response.status then
    pure (.ok response)
  else
    match response.header? "Location" with
    | none => pure (.ok response)
    | some reference =>
      match resolveLocation sent.url reference with
      | none => do
        session.config.trace (.redirect sent response reference .unsupported)
        pure (.error (.unsupportedLocation reference))
      | some destination => do
        let decision :=
          Http.Policy.Redirect.decide session.redirectLimits hops sent response.status
            destination
        let retainsSource :=
          match decision with
          | .follow next =>
              match progress with
              | .started => next.request.bodySource.isSome
              | .notStarted => false
          | .notFollowed _ => false
        if retainsSource then do
          session.config.trace
            (.redirect sent response reference (.blocked destination))
          pure (.ok response)
        else do
          session.config.trace
            (.redirect sent response reference (.resolved destination decision))
          match decision with
          | .notFollowed _ => pure (.ok response)
          | .follow next =>
            match remaining with
            | 0 => pure (.ok response)
            | remaining + 1 => do
                match ← sendSourceWithRetry session send next.request with
                | .error failure => pure (.error failure)
                | .ok (nextResponse, nextProgress) =>
                    followSource session send next.request next.followed remaining
                      nextProgress nextResponse

/-- Attach the typed session failure a bounded transport failure reports to a bounded outcome. -/
private def boundedAsFailure (outcome : Except (BoundedFailure Error) Response) :
    Except (BoundedFailure (Failure Error)) Response :=
  match outcome with
  | .error (.error error) => .error (.error (.transport error))
  | .error .cannotEnforceBodyBound => .error .cannotEnforceBodyBound
  | .ok response => .ok response

/-- Send a bounded request and replay it while the retry policy allows, using `send` with the same
`limit` for every attempt. This mirrors `sendWithRetry`, including the trace order and the
zero-budget refusal, and adds one stopping rule: a `cannotEnforceBodyBound` refusal is returned
immediately and is never replayed or converted to an adapter failure, because no bounded attempt
can succeed when the carrier cannot enforce the bound. Only the last outcome is returned, so an
adapter's typed body-too-large failure reaches the caller as itself. -/
private def sendBoundedWithRetry (session : Session Error)
    (send : Nat → Request → IO (Except (BoundedFailure Error) Response))
    (limit : Nat) (request : Request) :
    IO (Except (BoundedFailure (Failure Error)) Response) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error (.error (.invalidRetryBudget)))
  else do
    let policy := session.config.policy
    let idempotent := Http.Policy.Retry.isIdempotent request.method
    let traceAttempt (attempt : Nat) (outcome : Except (BoundedFailure Error) Response) :
        IO Unit :=
      match outcome with
      | .error (.error error) =>
          session.config.trace (.attempt request attempt (.error error))
      | .error .cannotEnforceBodyBound => pure ()
      | .ok response => session.config.trace (.attempt request attempt (.ok response))
    -- The delay a replay should wait, or `none` when the policy stops. Like the legacy driver,
    -- the zero-jitter decision runs first so the sampler is consulted only for an allowed replay.
    let replayDelay? (failed : Http.Policy.Retry.Attempt Nat) : IO (Option Nat) := do
      match Http.Policy.Retry.Policy.decide policy idempotent failed 0 with
      | .stop => pure none
      | .retry _ => do
          let jitter ←
            if policy.jitterCapMs == 0 then pure 0 else session.config.jitter
          match Http.Policy.Retry.Policy.decide policy idempotent failed jitter with
          | .stop => pure none
          | .retry delayMs => pure (some delayMs)
    let rec go (attempt fuel : Nat) (outcome : Except (BoundedFailure Error) Response) :
        IO (Except (BoundedFailure (Failure Error)) Response) := do
      match outcome with
      | .error .cannotEnforceBodyBound => pure (.error .cannotEnforceBodyBound)
      | .error (.error error) =>
          match fuel with
          | 0 => pure (.error (.error (.transport error)))
          | fuel + 1 => do
              let failed : Http.Policy.Retry.Attempt Nat :=
                { attempt := attempt, code := none
                  transportFailure := (session.config.classify error).isRetryable }
              match ← replayDelay? failed with
              | none => pure (boundedAsFailure outcome)
              | some delayMs => do
                  session.config.sleep delayMs
                  let next ← send limit request
                  traceAttempt (attempt + 1) next
                  go (attempt + 1) fuel next
      | .ok response =>
          match fuel with
          | 0 => pure (.ok response)
          | fuel + 1 => do
              let failed : Http.Policy.Retry.Attempt Nat :=
                { attempt := attempt, code := some response.status.code
                  transportFailure := false }
              match ← replayDelay? failed with
              | none => pure (boundedAsFailure outcome)
              | some delayMs => do
                  session.config.sleep delayMs
                  let next ← send limit request
                  traceAttempt (attempt + 1) next
                  go (attempt + 1) fuel next
    let first ← send limit request
    traceAttempt 1 first
    go 1 policy.maxAttempts first

/-- Drive a bounded exchange after the first response, forwarding the same `limit` to every
followed hop's bounded retry. Redirect resolution, tracing, the hop cap, and the typed
`unsupportedLocation` failure are exactly `follow`'s; only the bounded failure shape and the
carried limit differ. -/
private def followBounded (session : Session Error)
    (send : Nat → Request → IO (Except (BoundedFailure Error) Response))
    (limit : Nat) (sent : Request) (hops remaining : Nat) (response : Response) :
    IO (Except (BoundedFailure (Failure Error)) Response) :=
  if !Http.Policy.Redirect.isFollowable response.status then
    pure (.ok response)
  else
    match response.header? "Location" with
    | none => pure (.ok response)
    | some reference =>
      match resolveLocation sent.url reference with
      | none => do
        session.config.trace (.redirect sent response reference .unsupported)
        pure (.error (.error (.unsupportedLocation reference)))
      | some destination => do
        let decision :=
          Http.Policy.Redirect.decide session.redirectLimits hops sent response.status
            destination
        session.config.trace
          (.redirect sent response reference (.resolved destination decision))
        match decision with
        | .notFollowed _ => pure (.ok response)
        | .follow next =>
          match remaining with
          | 0 => pure (.ok response)
          | remaining + 1 => do
              match ← sendBoundedWithRetry session send limit next.request with
              | .error failure => pure (.error failure)
              | .ok nextResponse =>
                  followBounded session send limit next.request next.followed remaining
                    nextResponse

/-- The mutable state one session stream handle shares with its retry driver: the current
underlying transport handle and the caller's terminal signal. Keeping them in one guarded record
means a signal and a handle replacement cannot cross: a signal is recorded before the current
handle is copied out, and a replacement is installed only when no signal is waiting. -/
private structure StreamRun (Error : Type) where
  handle : StreamHandle Error
  signal : Option (StreamFailure Error) := none

/-- Observe and, where the policy allows, replay one multiplexed stream. The handle's own
`unprocessed?` answer is bound to its stream identifier, so a failure that proves the peer did
not process the request may be replayed even for a non-idempotent method; a `.retryable`
transport failure and a retryable response code still require an idempotent method, exactly as
the whole-response route.

A caller signal is recorded in the shared `StreamRun` before it is forwarded to the current
handle. The driver suppresses a replay both before its retry delay and again before resubmitting,
and it installs a replacement handle only when no signal is waiting; a signal that arrives while
the transport is submitting cancels the replacement and remains the reported failure instead of
being lost or overwritten.

Each completed attempt is reported to `Config.streamTrace` with the concrete stream identifier
the transport allocated. A handle still waiting for admission reports no identifier and therefore
emits no event; a replay reports the new attempt's identifier. The attempt budget is the same
`Config.policy.maxAttempts` the other routes use, and delay and jitter are computed the same way. -/
private partial def streamAttempt (session : Session Error)
    (submit : Request → IO (Except (StreamFailure Error) (StreamHandle Error)))
    (request : Request) (state : Std.Mutex (StreamRun Error)) (attempt : Nat) :
    IO (Except (StreamFailure Error) Response) := do
  let signalled? : IO (Option (StreamFailure Error)) :=
    state.atomically do
      let run ← get
      pure run.signal
  let handle ← state.atomically do
    let run ← get
    pure run.handle
  let outcome ← handle.await
  match ← handle.streamId? with
  | some streamId => session.config.streamTrace (.attempt request streamId outcome)
  | none => pure ()
  let policy := session.config.policy
  let idempotent := Http.Policy.Retry.isIdempotent request.method
  -- Wait `delayMs`, then resubmit unless the caller signalled during the wait. A signal is
  -- checked before sleeping and again before the resubmission, so a signal delivered during a
  -- retry delay produces no replay. If a signal arrives while the transport is submitting, the
  -- replacement is cancelled and the caller's signal is reported in place of the submission's
  -- failure.
  let replayAfter (delayMs : Nat) :
      IO (Except (StreamFailure Error) Response) := do
    match ← signalled? with
    | some failure => pure (.error failure)
    | none => do
        session.config.sleep delayMs
        match ← signalled? with
        | some failure => pure (.error failure)
        | none => do
            match ← submit request with
            | .error failure => do
                match ← signalled? with
                | some signal => pure (.error signal)
                | none => pure (.error failure)
            | .ok next => do
                let installed ← state.atomically do
                  let run ← get
                  match run.signal with
                  | some failure => pure (some failure)
                  | none =>
                      set { run with handle := next }
                      pure none
                match installed with
                | some failure => do
                    -- A signal arrived while the transport was submitting. Cancel the
                    -- replacement and report the caller's signal, but surface a cancellation
                    -- failure with the attempt and request context instead of hiding it.
                    try
                      next.cancel
                    catch error =>
                      throw (IO.userError
                        s!"the session could not cancel the replayed stream for {reprStr request.url} on attempt {attempt + 1} after a caller signal: {error}")
                    pure (.error failure)
                | none => streamAttempt session submit request state (attempt + 1)
  let replay (failed : Http.Policy.Retry.Attempt Nat)
      (fallback : Except (StreamFailure Error) Response) :
      IO (Except (StreamFailure Error) Response) := do
    let jitter ← if policy.jitterCapMs == 0 then pure 0 else session.config.jitter
    match Http.Policy.Retry.Policy.decide policy idempotent failed jitter with
    | .stop => pure fallback
    | .retry delayMs => replayAfter delayMs
  match outcome with
  | .ok response =>
      let failed : Http.Policy.Retry.Attempt Nat :=
        { attempt := attempt, code := some response.status.code }
      replay failed (.ok response)
  | .error (.transport error) =>
      let classification : RetryClass :=
        if handle.unprocessed? error then .unprocessed else session.config.classify error
      let fallback : Except (StreamFailure Error) Response := .error (.transport error)
      match classification with
      | .permanent => pure fallback
      | .retryable =>
          replay { attempt := attempt, transportFailure := true } fallback
      | .unprocessed =>
          if attempt >= policy.maxAttempts then
            pure fallback
          else do
            -- A non-idempotent method is safe here because the peer proved it did not process
            -- the request, so the policy's idempotency guard is deliberately bypassed. The
            -- attempt budget, delay, and jitter bounds still apply.
            let jitter ←
              if policy.jitterCapMs == 0 then pure 0 else session.config.jitter
            let jitter :=
              if policy.jitterCapMs == 0 then 0 else jitter % (policy.jitterCapMs + 1)
            let delayMs := min (policy.delayFor attempt + jitter) policy.maxDelayMs
            replayAfter delayMs
  | .error failure => pure (.error failure)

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
def run (session : Session Error) (request : Request) :
    IO (Except (Failure Error) Response) := do
  match ← sendWithRetry session request with
  | .error failure => pure (.error failure)
  | .ok response =>
      follow session request 0 session.redirectLimits.maxRedirects response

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
    (limit : Nat := Http.Wire.defaultMaxBodyBytes) :
    IO (Except (BoundedFailure (Failure Error)) Response) := do
  match session.transport.sendBounded? with
  | none => pure (.error .cannotEnforceBodyBound)
  | some send => do
      match ← sendBoundedWithRetry session send limit request with
      | .error failure => pure (.error failure)
      | .ok response =>
          followBounded session send limit request 0 session.redirectLimits.maxRedirects
            response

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
def runWithBodySource (session : Session Error) (request : Request) :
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
  let drive : IO (Except (SourceSendFailure Error) Response) := do
    match ← sendSourceWithRetry session send request with
    | .error failure => pure (.error failure)
    | .ok (response, progress) =>
        followSource session send request 0 session.redirectLimits.maxRedirects progress
          response
  match request.bodySource with
  | some _ =>
      if !request.body.isEmpty then
        pure (.error .bodyConflict)
      else
        drive
  | none =>
      if request.body.isEmpty then
        drive
      else
        pure (.error .bufferedBody)

/-- Submit `request` as one stream through the transport's `openStream?` capability and return
its handle. A transport without that capability refuses with `StreamFailure.unsupported`; a
policy whose `maxAttempts` is zero refuses with `StreamFailure.invalidRetryBudget` before anything
is submitted.

The returned handle exposes `streamId?`, `await`, `cancel`, `deadline`, and `unprocessed?`.
`streamId?` reports the identifier the transport allocated, or `none` while the transport still
holds the request for admission. `await` applies the session's `Config.policy` attempt budget and
reports the terminal response or a `StreamFailure`. `cancel` and `deadline` carry the caller's
signal to the current underlying handle; the signal also prevents a replay the policy would
otherwise allow, including a replay whose delay is in progress. `Config.sleep` and `Config.jitter`
bound a replay's wait, and `Config.streamTrace` receives one attempt event per handle that
allocated an identifier. The whole-response routes are not used by this method. -/
def openStream (session : Session Error) (request : Request) :
    IO (Except (StreamFailure Error) (StreamHandle Error)) := do
  if session.config.policy.maxAttempts == 0 then
    pure (.error .invalidRetryBudget)
  else
    match session.transport.openStream? with
    | none => pure (.error .unsupported)
    | some submit =>
        match ← submit request with
        | .error failure => pure (.error failure)
        | .ok first => do
            let state ← Std.Mutex.new ({ handle := first } : StreamRun Error)
            pure (.ok {
              streamId? := do
                let handle ← state.atomically do
                  let run ← get
                  pure run.handle
                handle.streamId?
              await := streamAttempt session submit request state 1
              cancel := do
                let handle ← state.atomically do
                  let run ← get
                  set { run with signal := some (.cancelled : StreamFailure Error) }
                  pure run.handle
                handle.cancel
              deadline := do
                let handle ← state.atomically do
                  let run ← get
                  set { run with signal := some (.deadline : StreamFailure Error) }
                  pure run.handle
                handle.deadline })

/-- Run `session` on `request` in the caller's effect `m`, applying the caller's `lift` to the one
`IO` action `run session request`.

`run` is unchanged and stays the direct `IO` entry point; this bridge is additive. It does not
re-implement the driver or thread a second effect through it: `lift` is applied exactly once per
call, to that whole action. The result is therefore exactly the value `run` produces for that
call, including `Failure.invalidRetryBudget` before any send, and the `TraceEvent` order and the
retry and redirect decisions are the ones `run`, `Http.Policy.Retry`, and
`Http.Policy.Redirect` already define.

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
  lift (run session request)

/-- Run the bounded whole-response route on `request` in the caller's effect `m`, applying the
caller's `lift` to the one `IO` action `runWithBodyLimit session request limit`.

This is the bounded counterpart of `runIO` and adds no second driver: the result, the trace
order, the retry and redirect decisions, and the per-call limit carried through them are exactly
what `runWithBodyLimit` produces for that call. `limit` defaults to
`Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets). The runner is call-scoped and is not
stored in the session or the pool, exactly as `runIO` documents. -/
def runIOWithBodyLimit {m : Type → Type} (lift : {α : Type} → IO α → m α)
    (session : Session Error) (request : Request)
    (limit : Nat := Http.Wire.defaultMaxBodyBytes) :
    m (Except (BoundedFailure (Failure Error)) Response) :=
  lift (runWithBodyLimit session request limit)

end Session

end Http.Session

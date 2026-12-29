/-
  Async policy loop shared by `Standalone` and the multi-worker `Client`.

  The loop mirrors `Http.Session`'s pure policy decisions without an IO bridge: it uses
  `Http.Client.prepareBaseRequest`, the profile and destination-bound `RequestSigner` per
  attempt and hop after redirect resolution and credential stripping,
  `Http.Policy.Redirect.decide`, `Http.Policy.Retry.isIdempotent`/`Policy.decide`,
  `Http.Session.Failure` and `Http.Session.StreamPolicyFailure`. Transport attempts run through
  the caller-supplied `Async` callback, so owner-lane actor operations stay cooperative.
-/
import Http.Client.Config
import Http.Client.Profile
import Http.Client.Signer
import Http.Client.HeaderPolicy
import Http.Policy.Redirect
import Http.Policy.Retry
import Http.Session
import Http.Session.Transport
import Http.Telemetry
import Http.Value
import Http.Wire.Types
import LeanIn.Task.Basic
import TransportLeanin.Error
import TransportLeanin.Client.Error
import TransportLeanin.Client.CallOptions

namespace TransportLeanin.Client.Internal

open Http

/-- Policy and signing settings applied per request, attempt and redirect hop. -/
structure PolicySettings where
  profile : Option Http.Client.Profile := none
  signer : Option Http.Client.RequestSigner := none
  now : IO Nat := pure 0
  retry : Http.Policy.Retry.Policy Nat := {}
  redirectLimits : Http.Policy.Redirect.Limits := {}
  maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes
  /-- Observer-agnostic telemetry seam; the default is inert. -/
  telemetry : Http.Telemetry.Observer := {}
  /-- Read-only selected-protocol hint reported in `onClientStart`; `none` when the single
  adaptive handshake has not selected a protocol yet. -/
  protocolHint : IO (Option Http.Protocol.Selected) := pure none
  /-- Client lifecycle token reported on every seam record; `0` when unallocated. -/
  requestId : Nat := 0
  /-- Resolved trace parent reported on every seam record; `none` when root. -/
  parent : Option Http.Telemetry.TraceContext := none
  /-- Optional bounded logical destination role reported on every seam record. -/
  destinationRole : Option Http.Telemetry.DestinationRole := none

/-- One call's resolved telemetry values, captured in the public entry before placement and
token allocation so a `*On` request carries the caller's ambient local and its own token. -/
structure ResolvedCall where
  requestId : Nat
  parent : Option Http.Telemetry.TraceContext
  destinationRole : Option Http.Telemetry.DestinationRole

/-- Resolve one call's parent (`explicit > ambient > none`) and allocate its lifecycle token.
Reads the ambient task-local in the entry that runs this computation. -/
def resolveCall (options : CallOptions) : LeanIn.Task.Async ResolvedCall := do
  let parent ← captureParent options
  let requestId ← LeanIn.Task.Async.ofIO Http.Session.nextRequestId
  pure { requestId := requestId, parent := parent,
         destinationRole := options.destinationRole }

/-- Apply a resolved call's telemetry values to one request's policy settings. -/
def applyResolvedCall (settings : PolicySettings) (call : ResolvedCall) : PolicySettings :=
  { settings with
    requestId := call.requestId
    parent := call.parent
    destinationRole := call.destinationRole }

/-- Classify an adapter error for the retry policy: GOAWAY-unprocessed, a typed HTTP/2 protocol
refusal (such as a peer reset) and active transport loss are retryable (subject to the request's
idempotence and the signer replay gate; no new automatic non-idempotent replay), while drain
deadline, lifecycle, busy, body-bound, owner, protocol refusals and the HTTP/2 response frame
budget refusal are permanent with no replay. -/
def classifyError : Error → Http.Session.RetryClass
  | .goAwayUnprocessed _ => .retryable
  | .connectionLost _ => .retryable
  | .streamProtocol _ => .retryable
  | .h2ResponseFrameBudgetExceeded _ => .permanent
  | .transport error =>
      match error with
      | .resolveFailed _ => .retryable
      | .connectFailed _ => .retryable
      | .sendFailed _ => .retryable
      | .receiveFailed _ => .retryable
      | .protocolFailed (.wire .headIncomplete) => .retryable
      | _ => .permanent
  | _ => .permanent

/-- Whether the configured signer policy permits replay. With no signer configured the existing
rules apply; a profile-only signer permits no replay and a `RequestSigner` requires `allowRetry`. -/
def signerAllowsReplay (settings : PolicySettings) : Bool :=
  match settings.signer with
  | some signer => signer.allowRetry
  | none =>
      match settings.profile with
      | some profile => profile.signer.isNone
      | none => true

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

/-- Prepare a signed request for one attempt and hop from the unsigned hop base. -/
def signAttempt (settings : PolicySettings) (hop attempt : Nat) (base : Request) :
    LeanIn.Task.Async (Except Http.Client.SignerFailure Request) := do
  let profileSigner? :=
    match settings.profile with
    | some profile => profile.signer
    | none => none
  let requestSigner? := settings.signer
  if profileSigner?.isNone && requestSigner?.isNone then
    pure (.ok base)
  else do
    let timestampMs ← LeanIn.Task.Async.ofIO settings.now
    let context : Http.Client.SignerContext :=
      { attempt := attempt, hop := hop, timestampMs := timestampMs }
    let afterProfile : Except Http.Client.SignerFailure Request ←
      match profileSigner? with
      | none => pure (.ok base)
      | some signer =>
          match Http.Client.Signer.apply signer base with
          | .error (.unresolvedDestination url) =>
              pure (.error (.unresolvedDestination url))
          | .error (.wrongOrigin expected actual) =>
              pure (.error (.wrongDestination expected actual))
          | .error (.refused detail) => pure (.error (.refused detail))
          | .ok signed => pure (.ok signed)
    match afterProfile with
    | .error failure => pure (.error failure)
    | .ok current =>
        match requestSigner? with
        | none => pure (.ok current)
        | some signer =>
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
                              match ← LeanIn.Task.Async.ofIO
                                  (foldStreamingDigest source streamingDigest) with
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

/-- The replay delay the retry policy and signer gate allow, or `none` to stop. -/
def replayDelay? (settings : PolicySettings) (idempotent : Bool)
    (failed : Http.Policy.Retry.Attempt Nat) : Option Nat :=
  if !signerAllowsReplay settings then
    none
  else
    match Http.Policy.Retry.Policy.decide settings.retry idempotent failed 0 with
    | .stop => none
    | .retry delayMs => some delayMs

inductive RedirectStep where
  | notFollowable
  | noLocation
  | unsupported (reference : String)
  | decided (reference : String) (destination : Url)
      (decision : Http.Policy.Redirect.Decision)

def resolveRedirectStep (settings : PolicySettings) (base : Request)
    (response : Response) (hops : Nat) : RedirectStep :=
  if !Http.Policy.Redirect.isFollowable response.status then
    .notFollowable
  else
    match response.header? "Location" with
    | none => .noLocation
    | some reference =>
      match Http.Session.resolveLocation? base.url reference with
      | none => .unsupported reference
      | some destination =>
        let decision :=
          Http.Policy.Redirect.decide settings.redirectLimits hops base response.status
            destination
        .decided reference destination decision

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

/-- Wrap one buffered request body source so any non-empty piece delivered to the transport
records that the body started. -/
def observeRequestBody (request : Request) (started : IO.Ref Bool) : Request :=
  match request.bodySource with
  | some source => { request with bodySource := some (observedBodySource source started) }
  | none => request

private def observeRequestBody? (request : Request)
    (bodyStarted? : Option (IO.Ref Bool)) : Request :=
  match bodyStarted? with
  | some started => observeRequestBody request started
  | none => request

/-- Merge headers returned by a preparation hook into `request`. An empty array leaves the
request unchanged; otherwise the shared header policy merges the injected fields over the
request's headers with same-name injection taking precedence. -/
def mergePreparedHeaders (request : Request) (injected : Array Header) : Request :=
  if injected.isEmpty then request
  else
    { request with headers := Http.Client.HeaderPolicy.merge request.headers injected }

/-- Cumulative counters a request carries from its first attempt to its terminal lifecycle. -/
structure TelemetryTotals where
  retries : Nat := 0
  redirects : Nat := 0
  requestBytes : Nat := 0
  responseBytes : Nat := 0

/-- Map a raw transport attempt failure onto the seam's outcome vocabulary. -/
def outcomeOfAttemptError : Error → Http.Telemetry.Outcome
  | .transport error =>
      match error with
      | .protocolFailed .cancelled => .failure .cancelled
      | .protocolFailed .deadlineExpired => .failure .deadline
      | _ => .failure .transport
  | .signer _ => .failure .signer
  | _ => .failure .transport

/-- Map one raw transport attempt result onto the seam's outcome vocabulary. -/
def outcomeOfAttempt : Except Error Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error error => outcomeOfAttemptError error

/-- Map an adapter transport error onto the seam's outcome vocabulary. -/
def outcomeOfTransportError : TransportLeanin.Error → Http.Telemetry.Outcome
  | .protocolFailed .cancelled => .failure .cancelled
  | .protocolFailed .deadlineExpired => .failure .deadline
  | .protocolFailed (.wire (.bodyTooLarge _)) => .failure .bodyTooLarge
  | _ => .failure .transport

/-- Map an adapter client error onto the seam's outcome vocabulary. -/
def outcomeOfError : Error → Http.Telemetry.Outcome
  | .protocolRefused _ => .failure .unsupported
  | .unresolvedDestination _ => .failure .refused
  | .wrongDestination _ _ => .failure .refused
  | .unboundContext => .failure .refused
  | .wrongWorker _ _ => .failure .refused
  | .wrongExecutor => .failure .refused
  | .busy _ => .failure .refused
  | .closing => .failure .refused
  | .closed => .failure .refused
  | .drainDeadline => .failure .timeout
  | .signer _ => .failure .signer
  | .h2ResponseFrameBudgetExceeded _ => .failure .bodyTooLarge
  | .invalidH2ReceiveWindow _ => .failure .refused
  | .connectionLost _ => .failure .transport
  | .goAwayUnprocessed _ => .failure .transport
  | .streamProtocol error =>
      match error with
      | .reset _ => .failure .reset
      | _ => .failure .protocol
  | .transport error => outcomeOfTransportError error

/-- Map a session failure onto the seam's outcome vocabulary. -/
def outcomeOfFailure : Http.Session.Failure Error → Http.Telemetry.Outcome
  | .transport error => outcomeOfError error
  | .unsupportedLocation _ => .failure .unsupportedLocation
  | .invalidRetryBudget => .failure .invalidRetryBudget
  | .signer _ => .failure .signer

/-- Map a whole-response result onto the seam's outcome vocabulary. -/
def outcomeOfResult :
    Except (Http.Session.Failure Error) Response → Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error failure => outcomeOfFailure failure

/-- Map a stream failure onto the seam's outcome vocabulary. -/
def outcomeOfStreamFailure :
    Http.Session.StreamFailure Error → Http.Telemetry.Outcome
  | .transport error => outcomeOfError error
  | .unsupported => .failure .unsupported
  | .invalidRetryBudget => .failure .invalidRetryBudget
  | .cancelled => .failure .cancelled
  | .deadline => .failure .deadline
  | .adapterFailure detail => .failure (.adapterFailure detail)

/-- Map a stream refusal onto the seam's outcome vocabulary. -/
def outcomeOfStreamRefusal : Http.Session.StreamRefusal → Http.Telemetry.Outcome
  | .wrongWorker => .failure .refused
  | .unboundContext => .failure .refused
  | .bodyTooLarge _ => .failure .bodyTooLarge
  | .unsupportedLocation _ => .failure .unsupportedLocation
  | .unsupportedKind _ => .failure .unsupported

/-- Map a unified stream policy failure onto the seam's outcome vocabulary. -/
def outcomeOfPolicyFailure :
    Http.Session.StreamPolicyFailure Error → Http.Telemetry.Outcome
  | .stream failure => outcomeOfStreamFailure failure
  | .deliveryFailed detail => .failure (.adapterFailure detail)
  | .refusal refusal => outcomeOfStreamRefusal refusal

/-- Map a unified stream result onto the seam's outcome vocabulary. -/
def outcomeOfPolicyResult :
    Except (Http.Session.StreamPolicyFailure Error) Response →
    Http.Telemetry.Outcome
  | .ok response => .response response.status
  | .error failure => outcomeOfPolicyFailure failure

/-- Whether a redirect decision followed a hop or declined it, and why. -/
def redirectKindOfDecision :
    Http.Policy.Redirect.Decision → Http.Telemetry.RedirectKind
  | .follow _ => .followed
  | .notFollowed reason =>
      match reason with
      | .hopLimit _ => .hopLimit
      | .notRedirect _ => .notFollowed
      | .unsupportedRedirectStatus _ => .notFollowed

/-- Run `prepareHop` for `hop` on the hop's base request and merge any returned fields. -/
def prepareHopRequest (settings : PolicySettings) (hop : Nat) (request : Request) :
    IO Request := do
  let injected ←
    settings.telemetry.prepareHop
      { hop := hop, requestId := settings.requestId, parent := settings.parent,
        destinationRole := settings.destinationRole } request
  pure (mergePreparedHeaders request injected)

/-- Run `prepareAttempt` for one attempt on the signed request and merge any returned fields. -/
def prepareAttemptRequest (settings : PolicySettings) (hop attempt : Nat)
    (request : Request) : IO Request := do
  let injected ←
    settings.telemetry.prepareAttempt
      { hop := hop, attempt := attempt, requestId := settings.requestId,
        parent := settings.parent, destinationRole := settings.destinationRole } request
  pure (mergePreparedHeaders request injected)

/-- Record one positive payload-byte increment in the request totals and per-attempt bytes and
report it to the observer. Zero-byte increments are ignored. -/
def emitPayload (settings : PolicySettings)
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
    settings.telemetry.onPayload
      { hop := hop, attempt := attempt, direction := direction, bytes := bytes }

/-- Report a whole-body request's payload byte count for one attempt when the request carries no
body source and the body is nonempty. A source-backed request reports its pulled pieces instead. -/
def emitWholeBodyRequestBytes (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (request : Request) : IO Unit :=
  match request.bodySource with
  | none => emitPayload settings totals attemptBytes hop attempt .request request.body.size
  | some _ => pure ()

/-- Report a whole response's payload byte count for one attempt when the attempt returned a
response with a nonempty body. A failure emits no response increment. -/
def emitWholeResponseBytes (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (response? : Option Response) : IO Unit :=
  match response? with
  | some response =>
      emitPayload settings totals attemptBytes hop attempt .response response.body.size
  | none => pure ()

/-- Wrap a request body source so each nonempty piece pulled records a request-byte increment for
the current attempt. The wrapper preserves the source's declared length, piece order, errors and
eager-byte attestation and opens a fresh observed cursor on every `openReader`. -/
def countingBodySource (settings : PolicySettings)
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
              emitPayload settings totals attemptBytes hop attempt .request bytes.size
            pure (.piece bytes)
        | .end => pure .end
        | .error detail => pure (.error detail) } }

/-- The request with its body source wrapped for per-piece request-byte observation, when it has
one. -/
def countRequestBody (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (request : Request) : Request :=
  match request.bodySource with
  | some source =>
      { request with
        bodySource := some
          (countingBodySource settings totals attemptBytes hop attempt source) }
  | none => request

/-- Record one attempt observation using the attempt's accumulated payload bytes. -/
def emitAttempt (settings : PolicySettings)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (outcome : Http.Telemetry.Outcome) : IO Unit := do
  let bytes ← attemptBytes.get
  settings.telemetry.onAttempt
    { hop := hop, attempt := attempt, outcome := outcome, bytes := bytes,
      requestId := settings.requestId, parent := settings.parent,
      destinationRole := settings.destinationRole }

/-- Report one attempt's response bytes and outcome: the whole response increment (if any)
precedes `onAttempt`. -/
def emitAttemptResult (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (outcome : Except Error Response) : IO Unit := do
  match outcome with
  | .ok response =>
      emitWholeResponseBytes settings totals attemptBytes hop attempt (some response)
  | .error _ => pure ()
  emitAttempt settings attemptBytes hop attempt (outcomeOfAttempt outcome)

/-- Record one retry decision, accumulate it in the lifecycle totals, and report it. -/
def emitRetry (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals) (hop attempt delayMs : Nat)
    (outcome : Http.Telemetry.Outcome) : IO Unit := do
  totals.modify fun current => { current with retries := current.retries + 1 }
  settings.telemetry.onRetry
    { hop := hop, attempt := attempt, delayMs := delayMs, outcome := outcome }

/-- Record one redirect decision for the response at `hop`. -/
def emitRedirect (settings : PolicySettings) (hop : Nat) (status : Status)
    (kind : Http.Telemetry.RedirectKind) : IO Unit :=
  settings.telemetry.onRedirect { hop := hop, status := status, kind := kind }

/-- Report one terminal client lifecycle for the caller's request over the accumulated totals. -/
def emitClientComplete (settings : PolicySettings) (request : Request)
    (outcome : Http.Telemetry.Outcome) (totals : TelemetryTotals) : IO Unit :=
  settings.telemetry.onClientComplete
    { method := request.method
      url := request.url
      outcome := outcome
      retries := totals.retries
      redirects := totals.redirects
      bytes := { requestBytes := totals.requestBytes
                 responseBytes := totals.responseBytes }
      requestId := settings.requestId
      parent := settings.parent
      destinationRole := settings.destinationRole }

/-- Prepare one attempt's request for sending: record any whole-body request increment, wrap a
source-backed body for per-piece request counting, and install the body-started observer. -/
private def sendRequestFor (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (attemptBytes : IO.Ref Http.Telemetry.PayloadBytes)
    (hop attempt : Nat) (request : Request)
    (bodyStarted? : Option (IO.Ref Bool)) : IO Request := do
  emitWholeBodyRequestBytes settings totals attemptBytes hop attempt request
  let counted := countRequestBody settings totals attemptBytes hop attempt request
  pure (observeRequestBody? counted bodyStarted?)

private partial def sendBufferedWithRetry (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (send : Request → Nat → LeanIn.Task.Async (Except Error Response))
    (hop : Nat) (base : Request) (limit : Nat)
    (bodyStarted? : Option (IO.Ref Bool)) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) (Response × Request)) := do
  if settings.retry.maxAttempts == 0 then
    pure (.error .invalidRetryBudget)
  else do
    let idempotent := Http.Policy.Retry.isIdempotent base.method
    match ← signAttempt settings hop 1 base with
    | .error signerFailure => pure (.error (.signer signerFailure))
    | .ok signedFirst => do
        let preparedFirst ← LeanIn.Task.Async.ofIO
          (prepareAttemptRequest settings hop 1 signedFirst)
        let rec go (attempt fuel : Nat) (signed : Request)
            (outcome : Except Error Response) :
            LeanIn.Task.Async (Except (Http.Session.Failure Error) (Response × Request)) := do
          match fuel with
          | 0 =>
              match outcome with
              | .error error => pure (.error (.transport error))
              | .ok response => pure (.ok (response, signed))
          | fuel + 1 => do
              let started ←
                match bodyStarted? with
                | some bodyStarted => LeanIn.Task.Async.ofIO bodyStarted.get
                | none => pure false
              let failed : Http.Policy.Retry.Attempt Nat :=
                match outcome with
                | .error error =>
                  { attempt := attempt, code := none
                    transportFailure := (classifyError error).isRetryable }
                | .ok response =>
                  { attempt := attempt, code := some response.status.code
                    transportFailure := false }
              let replay? :=
                if started then none else replayDelay? settings idempotent failed
              match replay? with
              | none =>
                  match outcome with
                  | .error error => pure (.error (.transport error))
                  | .ok response => pure (.ok (response, signed))
              | some delayMs => do
                  LeanIn.Task.Async.ofIO
                    (emitRetry settings totals hop attempt delayMs
                      (outcomeOfAttempt outcome))
                  match ← signAttempt settings hop (attempt + 1) base with
                  | .error signerFailure => pure (.error (.signer signerFailure))
                  | .ok nextSigned => do
                      let nextPrepared ← LeanIn.Task.Async.ofIO
                        (prepareAttemptRequest settings hop (attempt + 1) nextSigned)
                      let attemptBytes ← LeanIn.Task.Async.ofIO
                        (IO.mkRef ({} : Http.Telemetry.PayloadBytes))
                      let nextRequest ← LeanIn.Task.Async.ofIO
                        (sendRequestFor settings totals attemptBytes hop (attempt + 1)
                          nextPrepared bodyStarted?)
                      let next ← send nextRequest limit
                      LeanIn.Task.Async.ofIO
                        (emitAttemptResult settings totals attemptBytes hop (attempt + 1)
                          next)
                      go (attempt + 1) fuel nextSigned next
        let attemptBytes ← LeanIn.Task.Async.ofIO
          (IO.mkRef ({} : Http.Telemetry.PayloadBytes))
        let firstRequest ← LeanIn.Task.Async.ofIO
          (sendRequestFor settings totals attemptBytes hop 1 preparedFirst bodyStarted?)
        let first ← send firstRequest limit
        LeanIn.Task.Async.ofIO
          (emitAttemptResult settings totals attemptBytes hop 1 first)
        go 1 settings.retry.maxAttempts signedFirst first

private partial def followBuffered (settings : PolicySettings)
    (totals : IO.Ref TelemetryTotals)
    (send : Request → Nat → LeanIn.Task.Async (Except Error Response))
    (signed base : Request) (limit : Nat) (hops remaining : Nat) (response : Response)
    (bodyStarted? : Option (IO.Ref Bool)) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  match resolveRedirectStep settings base response hops with
  | .notFollowable => pure (.ok response)
  | .noLocation => pure (.ok response)
  | .unsupported reference => do
      LeanIn.Task.Async.ofIO
        (emitRedirect settings hops response.status .unsupportedLocation)
      pure (.error (.unsupportedLocation reference))
  | .decided _ _ decision => do
      let sourceStarted ←
        match bodyStarted? with
        | some bodyStarted => LeanIn.Task.Async.ofIO bodyStarted.get
        | none => pure false
      let retainsStartedSource :=
        match decision with
        | .follow next => next.request.bodySource.isSome && sourceStarted
        | .notFollowed _ => false
      if retainsStartedSource then do
        LeanIn.Task.Async.ofIO
          (emitRedirect settings hops response.status .blocked)
        pure (.ok response)
      else do
        LeanIn.Task.Async.ofIO
          (emitRedirect settings hops response.status (redirectKindOfDecision decision))
        match decision with
        | .notFollowed _ => pure (.ok response)
        | .follow next =>
            match remaining with
            | 0 => pure (.ok response)
            | remaining + 1 => do
                let hopBase ← LeanIn.Task.Async.ofIO
                  (prepareHopRequest settings next.followed next.request)
                LeanIn.Task.Async.ofIO
                  (totals.modify fun current =>
                    { current with redirects := current.redirects + 1 })
                let nextStarted? : Option (IO.Ref Bool) ←
                  match hopBase.bodySource with
                  | some _ => do
                      let started ← LeanIn.Task.Async.ofIO (IO.mkRef false)
                      pure (some started)
                  | none => pure none
                match ← sendBufferedWithRetry settings totals send next.followed hopBase limit
                    nextStarted? with
                | .error failure => pure (.error failure)
                | .ok (nextResponse, nextSigned) =>
                    followBuffered settings totals send nextSigned hopBase limit
                      next.followed remaining nextResponse nextStarted?

/-- Run one request with the configured profile, signer, retry and redirect policy and the
bounded response-body limit. The `send` callback performs a single attempt for the request's
origin and receives the body limit. A request body source that has delivered a non-empty piece
is never replayed or re-sent through a redirect that keeps the source. -/
def runBuffered (settings : PolicySettings)
    (send : Request → Nat → LeanIn.Task.Async (Except Error Response))
    (request : Request) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  if settings.retry.maxAttempts == 0 then
    pure (.error .invalidRetryBudget)
  else do
    match Http.Client.prepareBaseRequest settings.profile request with
    | .error signerFailure => pure (.error (.signer signerFailure))
    | .ok base => do
        LeanIn.Task.Async.ofIO do
          let protocol ← settings.protocolHint
          settings.telemetry.onClientStart
            { method := request.method, url := request.url, protocol := protocol,
              requestId := settings.requestId, parent := settings.parent,
              destinationRole := settings.destinationRole }
        let hopBase ← LeanIn.Task.Async.ofIO (prepareHopRequest settings 0 base)
        let totals ← LeanIn.Task.Async.ofIO (IO.mkRef ({} : TelemetryTotals))
        let bodyStarted? : Option (IO.Ref Bool) ←
          match base.bodySource with
          | some _ =>
              let started ← LeanIn.Task.Async.ofIO (IO.mkRef false)
              pure (some started)
          | none => pure none
        let outcome ←
          match ← sendBufferedWithRetry settings totals send 0 hopBase
              settings.maxBodyBytes bodyStarted? with
          | .error failure => pure (.error failure)
          | .ok (response, signed) =>
              followBuffered settings totals send signed hopBase settings.maxBodyBytes 0
                settings.redirectLimits.maxRedirects response bodyStarted?
        LeanIn.Task.Async.ofIO do
          let finalTotals ← totals.get
          emitClientComplete settings request (outcomeOfResult outcome) finalTotals
        pure outcome

end TransportLeanin.Client.Internal

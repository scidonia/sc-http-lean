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
import Http.Value
import Http.Wire.Types
import LeanIn.Task.Basic
import TransportLeanin.Error
import TransportLeanin.Client.Error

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

private partial def sendBufferedWithRetry (settings : PolicySettings)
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
              | some _ => do
                  match ← signAttempt settings hop (attempt + 1) base with
                  | .error signerFailure => pure (.error (.signer signerFailure))
                  | .ok nextSigned => do
                      let nextRequest := observeRequestBody? nextSigned bodyStarted?
                      let next ← send nextRequest limit
                      go (attempt + 1) fuel nextSigned next
        let firstRequest := observeRequestBody? signedFirst bodyStarted?
        let first ← send firstRequest limit
        go 1 settings.retry.maxAttempts signedFirst first

private partial def followBuffered (settings : PolicySettings)
    (send : Request → Nat → LeanIn.Task.Async (Except Error Response))
    (signed base : Request) (limit : Nat) (hops remaining : Nat) (response : Response)
    (bodyStarted? : Option (IO.Ref Bool)) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  match resolveRedirectStep settings base response hops with
  | .notFollowable => pure (.ok response)
  | .noLocation => pure (.ok response)
  | .unsupported reference => pure (.error (.unsupportedLocation reference))
  | .decided _ destination decision =>
      match decision with
      | .notFollowed _ => pure (.ok response)
      | .follow next => do
          let sourceStarted ←
            match bodyStarted? with
            | some bodyStarted => LeanIn.Task.Async.ofIO bodyStarted.get
            | none => pure false
          let retainsStartedSource := next.request.bodySource.isSome && sourceStarted
          if retainsStartedSource then
            pure (.ok response)
          else
            match remaining with
            | 0 => pure (.ok response)
            | remaining + 1 => do
                let nextStarted? : Option (IO.Ref Bool) ←
                  match next.request.bodySource with
                  | some _ => do
                      let started ← LeanIn.Task.Async.ofIO (IO.mkRef false)
                      pure (some started)
                  | none => pure none
                match ← sendBufferedWithRetry settings send next.followed next.request limit
                    nextStarted? with
                | .error failure => pure (.error failure)
                | .ok (nextResponse, nextSigned) =>
                    followBuffered settings send nextSigned next.request limit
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
        let bodyStarted? : Option (IO.Ref Bool) ←
          match base.bodySource with
          | some _ =>
              let started ← LeanIn.Task.Async.ofIO (IO.mkRef false)
              pure (some started)
          | none => pure none
        match ← sendBufferedWithRetry settings send 0 base settings.maxBodyBytes bodyStarted? with
        | .error failure => pure (.error failure)
        | .ok (response, signed) =>
            followBuffered settings send signed base settings.maxBodyBytes 0
              settings.redirectLimits.maxRedirects response bodyStarted?

end TransportLeanin.Client.Internal

/-
  The pure request-signer surface for the client core.

  This module is ordinary pure client data and functions: it imports no `LeanIn`, `Std.Async`,
  `IO`, `Task`, or runtime module and opens no connection, reads no clock, and implements no
  signing algorithm. A caller supplies the signing hook; this module carries the request view a
  signer sees (method, URL, headers, and a body view distinguishing whole bytes, an empty body,
  and a streaming body with or without a precomputed or streaming-folded digest), the per-attempt
  and per-hop context, destination binding, typed refusals, and deterministic header merge.

  `prepareBaseRequest` merges a profile's resolved defaults over a request once for a hop, and
  `signHop` is the pure composition that applies the profile's own pure `Signer` first and then
  the destination-, body- and replay-aware `RequestSigner`. The session driver performs the same
  order with the streaming-fold digest hook's cursor reads around `applyBody`.
-/
import Http.Value
import Http.Client.Config
import Http.Client.HeaderPolicy
import Http.Client.Profile
import Http.Policy.Redirect

deriving instance DecidableEq for Http.Query

deriving instance DecidableEq for Http.Url

namespace Http.Client

/-- Where a body digest came from: a caller's precomputed digest or the streaming fold. -/
inductive DigestOrigin where
  /-- Supplied by the caller's `precomputedDigest?` callback. -/
  | precomputed
  /-- Computed by folding a body source through `StreamingDigest`. -/
  | streaming
deriving Repr, BEq

/-- A digest over a body together with the algorithm name and where it came from. No signing or
hashing algorithm is implemented here. -/
structure BodyDigest where
  /-- Caller-defined algorithm name, carried unchanged. -/
  algorithm : String
  /-- The digest octets. -/
  value : ByteArray
  /-- Whether the digest was precomputed or produced by the streaming fold; defaults to
  `.precomputed`. -/
  origin : DigestOrigin := .precomputed

/-- A deterministic pure streaming-fold hook. `update acc piece` folds one body piece into the
accumulator left-to-right; `finish acc` produces the digest octets. The fold starts at `initial`,
applies `update` to each piece in read order, and calls `finish` at end. The session driver
supplies the `BodySource` cursor reads; no hashing algorithm lives here. -/
structure StreamingDigest where
  /-- Algorithm name copied onto the resulting `BodyDigest`. -/
  algorithm : String
  /-- Initial accumulator value. -/
  initial : ByteArray
  /-- Fold one piece into the accumulator. -/
  update : ByteArray → ByteArray → ByteArray
  /-- Produce the final digest octets from the accumulator. -/
  finish : ByteArray → ByteArray

/-- The body view a signer sees without opening any source: no body, whole-body octets, or a
streaming body exposing either no digest or a supplied digest whose origin distinguishes a
precomputed digest from a streaming-folded one. -/
inductive SignerBody where
  /-- The request has no body. -/
  | empty
  /-- The request carries whole-body octets. -/
  | whole (bytes : ByteArray)
  /-- The request carries a body source; `digest?` is absent when no digest is available. -/
  | streaming (digest? : Option BodyDigest)

/-- What body views a signer accepts. `.wholeBytes` refuses every streaming view, `.wholeOrDigest`
accepts either digest origin on a streaming view but refuses a streaming view with no digest, and
`.any` accepts every view. -/
inductive BodyRequirement where
  /-- Accept every body view. -/
  | any
  /-- Accept an empty or whole body, or a streaming body carrying a digest. -/
  | wholeOrDigest
  /-- Accept only an empty or whole body; refuse every streaming body. -/
  | wholeBytes
deriving Repr, BEq, DecidableEq

/-- Per-attempt and per-hop signing context. `attempt` is one-based within the hop, `hop` is
zero-based (the number of followed redirects), and `timestampMs` is the session's injected
timestamp sample for this signing call. -/
structure SignerContext where
  /-- One-based attempt number within the current hop. -/
  attempt : Nat
  /-- Zero-based count of followed redirects. -/
  hop : Nat
  /-- Timestamp sample from the session's injected timestamp source. -/
  timestampMs : Nat
deriving Repr, BEq, DecidableEq

/-- The request as it will be sent for one attempt and hop, after profile defaults merge,
redirect resolution, and cross-origin credential stripping, except for headers the signer itself
adds. -/
structure SignerRequest where
  /-- Request method. -/
  method : Method
  /-- Destination URL. -/
  url : Url
  /-- Headers visible to the signer. -/
  headers : Array Header
  /-- Body view. -/
  body : SignerBody

/-- Destination binding for a request signer. Unresolved URLs are always refused; `.any` is the
explicit allow-any-destination opt-out. -/
inductive SignerDestination where
  /-- Sign only requests whose canonical origin equals `origin`. -/
  | bound (origin : Origin)
  /-- Sign requests for any resolved canonical origin. -/
  | any
deriving Repr, BEq, DecidableEq

/-- Why a request signer or profile preparation refused before any request byte was written. -/
inductive SignerFailure where
  /-- A profile's resolved default headers could not be built. -/
  | header (error : HeaderError)
  /-- The request URL has no accepted canonical origin. -/
  | unresolvedDestination (url : Url)
  /-- The request's canonical origin differs from the signer's bound origin. -/
  | wrongDestination (expected actual : Origin)
  /-- The signer's body requirement cannot be satisfied by the body view. -/
  | unbufferableBody
  /-- Reading a `BodySource` cursor for the streaming-fold digest failed. -/
  | sourceReadFailed (detail : String)
  /-- The signing hook refused with a detail string. -/
  | refused (detail : String)
deriving Repr, BEq, DecidableEq

namespace SignerFailure

/-- A stable printable description of a signer failure, prefixed with `signer: ` so a route that
must carry the refusal through a string detail channel identifies it uniformly. -/
def describe : SignerFailure → String
  | .header error =>
      let detail :=
        match error with
        | .emptyName => "emptyName"
        | .nonTokenName name => s!"nonTokenName {name}"
        | .controlInValue name => s!"controlInValue {name}"
      s!"signer: header {detail}"
  | .unresolvedDestination url => s!"signer: unresolvedDestination {url.render}"
  | .wrongDestination expected actual =>
      s!"signer: wrongDestination expected {expected.scheme}://{expected.host}:{expected.port} actual {actual.scheme}://{actual.host}:{actual.port}"
  | .unbufferableBody => "signer: unbufferableBody"
  | .sourceReadFailed detail => s!"signer: sourceReadFailed {detail}"
  | .refused detail => s!"signer: refused {detail}"

end SignerFailure

/-- Pure configuration and hook for one destination-, body-, context- and replay-aware request
signer. `allowRetry` defaults `false`, so a signer must explicitly permit replay.
`precomputedDigest?` supplies an origin-`.precomputed` digest for a source body without opening
it; `streamingDigest?` supplies a pure fold hook that the session runs over a fresh cursor when no
precomputed digest is returned. No `Repr`/`BEq` instance: the fields carry functions. -/
structure RequestSigner where
  /-- Destination binding policy. -/
  destination : SignerDestination
  /-- Body view requirement enforced before the hook runs. -/
  bodyRequirement : BodyRequirement := .wholeOrDigest
  /-- Whether a replay of a signed request is permitted. Defaults `false`. -/
  allowRetry : Bool := false
  /-- Supply a precomputed digest for a source body, or `none`. -/
  precomputedDigest? : Request → Option BodyDigest := fun _ => none
  /-- Supply the streaming-fold digest hook run over a source body when no precomputed digest is
  returned. -/
  streamingDigest? : Option StreamingDigest := none
  /-- Produce the headers to merge over the request for this context and request view. -/
  sign : SignerContext → SignerRequest → Except String (Array Header)

/-- Resolve the request's canonical origin and check destination binding, without calling any
digest callback, opening a source, or invoking `sign`. Unresolved URLs are always refused. -/
def RequestSigner.checkDestination (signer : RequestSigner) (request : Request) :
    Except SignerFailure Unit :=
  match Origin.ofUrl? request.url with
  | none => .error (.unresolvedDestination request.url)
  | some actual =>
      match signer.destination with
      | .any => .ok ()
      | .bound expected =>
          if actual != expected then .error (.wrongDestination expected actual)
          else .ok ()

/-- Build the pure body view for `request` without reading any source: a body source yields
`.streaming precomputed?`; with no source an empty body yields `.empty` and nonempty body bytes
yield `.whole`. -/
def RequestSigner.bodyView (request : Request)
    (precomputed? : Option BodyDigest := none) : SignerBody :=
  match request.bodySource with
  | some _ => .streaming precomputed?
  | none =>
      if request.body.isEmpty then .empty
      else .whole request.body

/-- Whether `requirement` accepts `body`. `.wholeBytes` accepts `.empty` and `.whole` only;
`.wholeOrDigest` additionally accepts `.streaming (some _)`; `.any` accepts every view. -/
private def bodySatisfies : BodyRequirement → SignerBody → Bool
  | .any, _ => true
  | .wholeOrDigest, .empty => true
  | .wholeOrDigest, .whole _ => true
  | .wholeOrDigest, .streaming (some _) => true
  | .wholeOrDigest, .streaming none => false
  | .wholeBytes, .empty => true
  | .wholeBytes, .whole _ => true
  | .wholeBytes, .streaming _ => false

/-- Apply the signer to `request` with an already resolved body view. Checks destination binding,
enforces `bodyRequirement` on `body` before calling the hook, calls `sign`, maps refusal to
`.refused`, and merges returned headers over the request headers with `HeaderPolicy.merge`
(signer headers override same-name request headers deterministically). -/
def RequestSigner.applyBody (signer : RequestSigner) (context : SignerContext)
    (request : Request) (body : SignerBody) : Except SignerFailure Request :=
  match signer.checkDestination request with
  | .error failure => .error failure
  | .ok () =>
      if !bodySatisfies signer.bodyRequirement body then
        .error .unbufferableBody
      else
        let requestView : SignerRequest :=
          { method := request.method
            url := request.url
            headers := request.headers
            body := body }
        match signer.sign context requestView with
        | .error detail => .error (.refused detail)
        | .ok headers =>
            .ok { request with headers := HeaderPolicy.merge request.headers headers }

/-- Pure non-IO convenience application. Checks destination binding and refuses `.wholeBytes`
before any digest callback for a source body; a source body otherwise resolves to `.streaming`
with the precomputed digest normalized to origin `.precomputed` when supplied, or `.streaming
none` (this pure path never runs the IO streaming fold); a bodyless or whole-body request uses
`.empty`/`.whole`; then `applyBody` enforces the requirement and invokes the hook. -/
def RequestSigner.apply (signer : RequestSigner) (context : SignerContext)
    (request : Request) : Except SignerFailure Request :=
  match signer.checkDestination request with
  | .error failure => .error failure
  | .ok () =>
      match request.bodySource with
      | some _ =>
          if signer.bodyRequirement == .wholeBytes then
            .error .unbufferableBody
          else
            let precomputed? :=
              match signer.precomputedDigest? request with
              | some digest => some { digest with origin := .precomputed }
              | none => none
            RequestSigner.applyBody signer context request
              (RequestSigner.bodyView request precomputed?)
      | none =>
          RequestSigner.applyBody signer context request (RequestSigner.bodyView request)

/-- Prepare the unsigned hop base request from an optional profile: `none` leaves the request
untouched; `some profile` resolves the profile's default headers once (`HeaderError` maps to
`.header`) and merges them over the request headers with `HeaderPolicy.merge`, preserving method,
URL, body, and body source. -/
def prepareBaseRequest (profile? : Option Profile) (request : Request) :
    Except SignerFailure Request :=
  match profile? with
  | none => .ok request
  | some profile =>
      match profile.resolvedDefaults? with
      | .error error => .error (.header error)
      | .ok defaults =>
          .ok { request with headers := HeaderPolicy.merge defaults request.headers }

/-- Pure non-IO per-hop signing convenience: applies the profile's own pure `Signer` first when
present, mapping its `SignerError` to `SignerFailure`, then the `RequestSigner` through
`RequestSigner.apply`; returns the request unchanged when neither is configured. On failure the
`.error` carries the typed refusal and no partially signed request. -/
def signHop (profile? : Option Profile) (signer? : Option RequestSigner)
    (context : SignerContext) (request : Request) : Except SignerFailure Request :=
  let afterProfile : Except SignerFailure Request :=
    match profile? with
    | none => .ok request
    | some profile =>
        match profile.signer with
        | none => .ok request
        | some signer =>
            match Signer.apply signer request with
            | .error (.unresolvedDestination url) => .error (.unresolvedDestination url)
            | .error (.wrongOrigin expected actual) =>
                .error (.wrongDestination expected actual)
            | .error (.refused detail) => .error (.refused detail)
            | .ok signed => .ok signed
  match afterProfile with
  | .error failure => .error failure
  | .ok current =>
      match signer? with
      | none => .ok current
      | some signer => signer.apply context current

end Http.Client

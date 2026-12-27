/-
  How a session sends one exchange.

  This is the single-exchange boundary a session drives: one `Request` goes to the transport, and
  one whole `Response` or the transport's own typed failure comes back. The failure type is the
  adapter's, so a session reports the class the adapter chose — a refused connection, a TLS
  refusal, a deadline — instead of folding it into a status code or a string.

  The structure carries no socket, runtime, clock, or retry decision. A transport that delivers a
  response incrementally assembles it behind this function, and the caller that owns the
  connection decides when a new one is opened.

  Legacy `send` is unbounded: it returns the whole response however many body bytes the peer
  delivers, and that remains its behaviour for compatibility. A caller that needs a response-body
  bound uses the optional `sendBounded?` operation, which must refuse rather than fall back to
  `send` when it cannot enforce the selected limit. The bounded session entry points
  (`Http.Session.Session.runWithBodyLimit` and `runIOWithBodyLimit`) apply the shared default of
  1,048,576 assembled body bytes when the caller selects none, and accept a per-call override.
-/
import Http.Value
import Http.H2.Multiplexer

namespace Http.Session

/-- Why a bounded whole-response exchange produced no complete response: the operation's own
typed failure value, or a refusal because the carrier cannot enforce the selected body bound.
The refusal is not an adapter error, because no exchange was attempted with a bound the carrier
cannot honour. -/
inductive BoundedFailure (α : Type) where
  /-- The operation's own typed failure, such as an adapter error or a session failure. -/
  | error (value : α)
  /-- The carrier cannot enforce a response-body bound, so the bounded call refused instead of
  falling back to the legacy unbounded whole-response route. -/
  | cannotEnforceBodyBound
deriving Repr, BEq, DecidableEq

/-- How much of a request body a source send wrote before returning. -/
inductive BodyProgress where
  /-- No request-body byte was written to the wire. A fresh attempt may start a new cursor over
  the same source, because the peer received no part of the body. -/
  | notStarted
  /-- At least one request-body byte was written to the wire. This counts bytes actually written,
  not bytes merely read or pulled from the source, so an exchange that reached this point is no
  longer safe to replay. -/
  | started
deriving Repr, BEq, DecidableEq

/-- What one `Transport.sendSource?` call reports: how far its request body got and the outcome
of the exchange. -/
structure SourceSendResult (Error : Type) where
  /-- Whether any request-body byte reached the wire. -/
  progress : BodyProgress
  /-- The response, or the transport's typed failure. -/
  outcome : Except Error Response

/-- Why one response-stream handle produced no response: the transport's own typed failure, a
caller signal delivered to that handle, or a refusal because the route has no stream capability
or cannot key the request's origin. -/
inductive StreamFailure (Error : Type) where
  /-- The transport could not carry this stream. The adapter's typed error is preserved. -/
  | transport (error : Error)
  /-- This route has no multiplexed-stream capability, so nothing was submitted. -/
  | unsupported
  /-- The retry policy permits no first attempt (`maxAttempts = 0`), so no stream was submitted. -/
  | invalidRetryBudget
  /-- The caller cancelled this handle. -/
  | cancelled
  /-- The caller delivered the deadline signal to this handle. -/
  | deadline
  /-- The adapter threw instead of reporting a typed failure while opening the stream. The
  thrown error's text is preserved so the handle can still report a terminal outcome. -/
  | adapterFailure (detail : String)
deriving Repr, BEq

/-- A transport's handle for one response stream. Each handle owns its stream identifier and its
terminal outcome: cancelling or signalling the deadline of one handle changes no other handle.
The identifier is available only once the transport has allocated a concrete stream, so a handle
whose request waits in a queue reports `none` until admission rather than a sentinel value. Its
operations are typed in the handle's monad `m`, which is `IO` for the standard driver. -/
structure StreamHandle (Error : Type) (m : Type → Type := IO) where
  /-- The stream identifier once the transport allocated one, or `none` while the request still
  waits for admission. -/
  streamId? : m (Option UInt32)
  /-- Wait for this handle's terminal response or stream failure. -/
  await : m (Except (StreamFailure Error) Response)
  /-- Cancel this handle. A handle whose stream has not started is retired before any request
  octet is written, and no other handle is affected. -/
  cancel : m Unit
  /-- Deliver the caller's deadline signal to this handle, with the same independence as
  `cancel`. -/
  deadline : m Unit
  /-- Whether `error` proves the peer did not process this stream's request, which makes the
  request safe to replay even when its method is not idempotent. The answer is bound to this
  handle's own stream identifier, so a peer's GOAWAY is judged against the stream the request
  occupied. -/
  unprocessed? : Error → Bool := fun _ => false

/-- Whether a peer's HTTP/2 stream failure proves it did not process the request on `streamId`.
`REFUSED_STREAM` (0x7) is the peer's explicit refusal before processing (RFC 9113 §7.2.2). A
GOAWAY proves this only for a stream above the last-stream identifier it reports. Any other reset,
and a GOAWAY at or below `lastStreamId`, does not prove that the peer left the stream unprocessed,
so the caller's ordinary classification still decides. -/
def h2Unprocessed? (streamId : UInt32) : Http.H2.StreamError → Bool
  | .protocol (.reset code) => code == 0x7
  | .protocol (.goAway _ lastStreamId) => streamId > lastStreamId
  | _ => false

/-- Install the HTTP/2 `unprocessed?` mapping on a session stream handle for the HTTP/2 stream
`streamId`. `streamId` is the identifier of the adapted `Http.H2.StreamHandle`, and every other
field — `streamId?`, `await`, `cancel`, and `deadline` — is the handle's own. The installed
closure judges a GOAWAY against the stream this request actually occupied. -/
def h2StreamHandle (streamId : UInt32) (handle : StreamHandle Http.H2.StreamError) :
    StreamHandle Http.H2.StreamError :=
  { handle with unprocessed? := h2Unprocessed? streamId }

/-! ## Owner-lane identity and stream capability -/

/-- One owner worker's identity: the executor instance and the worker index within it. The
constructor and fields are private, but `OwnerToken.ofWorker` is public, so a token is an
observation-level affinity value rather than an unforgeable capability or security boundary.
Adapters mint tokens from the runtime identity they observe. -/
structure OwnerToken where
  private mk ::
  private instanceId : Nat
  private index : Nat
deriving Repr, BEq, DecidableEq

namespace OwnerToken

/-- Mint worker `index` of executor instance `instanceId`. The constructor is public, so the
resulting token records an observed worker identity and is not a secret or capability. -/
def ofWorker (instanceId index : Nat) : OwnerToken := ⟨instanceId, index⟩

end OwnerToken

/-- A resource's owner-lane binding: `.shared` admits any context; `.bound owner` requires the
observed current token to equal `owner`. The guard enforces observation-level worker affinity at
use time; it is not a security boundary, and adapters mint tokens from runtime identity. -/
inductive OwnerGuard where
  | shared
  | bound (owner : OwnerToken)
deriving Repr, BEq, DecidableEq

/-- Typed owner-lane refusal. -/
inductive OwnerRefusal where
  /-- The observed lane belongs to a different worker than the owner the resource is bound to. -/
  | wrongWorker
  /-- No owner-lane identity is available in the current context. -/
  | unboundContext
deriving Repr, BEq, DecidableEq

/-- Check `guard` against the owner token observed in the current context. `.shared` admits every
observation without reading it; `.bound owner` requires an observed token equal to `owner`. -/
def OwnerGuard.check (guard : OwnerGuard) (observed : Option OwnerToken) :
    Except OwnerRefusal Unit :=
  match guard, observed with
  | .shared, _ => .ok ()
  | .bound owner, some token => if token == owner then .ok () else .error .wrongWorker
  | .bound _, none => .error .unboundContext

/-- Adapter observation of the current owner lane, read at every use (never cached). An adapter
mints the observed token from the runtime identity of the caller's current context; the token
records that identity at observation level and is not an unforgeable capability. -/
structure OwnerLane where
  /-- The owning worker token of the caller's current context, or `none` when no lane identity is
  available. -/
  current? : IO (Option OwnerToken)

namespace OwnerLane

/-- Require an observed owner lane in the caller's current context. -/
def require (lane : OwnerLane) : IO (Except OwnerRefusal OwnerToken) := do
  match ← lane.current? with
  | some token => pure (.ok token)
  | none => pure (.error .unboundContext)

end OwnerLane

/-- Which response-stream shape a unified stream request asks for. -/
inductive StreamKind where
  /-- A single response, awaited as one whole response. -/
  | awaitOnly
  /-- A duplex exchange whose response body is delivered incrementally while the request is live. -/
  | duplex
  /-- A subscription whose message payloads are delivered incrementally. -/
  | subscription
  /-- A streaming response whose final response head, DATA pieces, trailers and end are delivered
  incrementally; both HTTP/1.1 and HTTP/2 serve it. -/
  | streaming
deriving Repr, BEq, DecidableEq

/-- One increment observed on a unified incremental stream. -/
inductive StreamEvent where
  /-- A raw response-body piece, carrying data bytes or trailing fields. -/
  | piece (piece : Http.StreamPiece)
  /-- One subscription message payload. -/
  | message (payload : ByteArray)
  /-- The final response head, delivered before any body piece. -/
  | head (response : Http.StreamResponse)
  /-- One non-empty response body piece in wire order. -/
  | data (bytes : ByteArray)
  /-- Trailing fields after the body, only when non-empty and in wire order. -/
  | trailers (fields : Array Http.Header)
  /-- Normal body completion, delivered once after the last `.data` or `.trailers`. -/
  | end

/-- Typed refusal raised by the unified stream policy before or during a stream operation. This
type is distinct from the legacy `StreamFailure` vocabulary, whose constructor set is unchanged. -/
inductive StreamRefusal where
  /-- The current owner lane is a different worker than the resource's owner. -/
  | wrongWorker
  /-- No owner-lane identity is available in the current context. -/
  | unboundContext
  /-- The delivered or assembled body exceeded the selected `limit` octets. -/
  | bodyTooLarge (limit : Nat)
  /-- A followable redirect response's `Location` value is not representable by the shared `Url`
  model. The raw header value is preserved. -/
  | unsupportedLocation (value : String)
  /-- The transport does not serve the requested `kind` of stream. -/
  | unsupportedKind (kind : StreamKind)
deriving Repr, BEq, DecidableEq

/-- Why a unified stream operation produced no result: the adapter's own typed stream failure, or
a policy refusal raised by the owner guard, body bound, redirect resolution or stream kind. -/
inductive StreamPolicyFailure (Error : Type) where
  /-- The adapter's typed stream failure. -/
  | stream (failure : StreamFailure Error)
  /-- The policy refused the operation with a typed stream refusal. -/
  | refusal (refusal : StreamRefusal)
  /-- The subscription delivery worker failed: a message callback threw or the worker exited
  unexpectedly, with the worker's diagnostic text in `detail`. -/
  | deliveryFailed (detail : String)
deriving Repr, BEq

/-- Per-call unified stream controls. -/
structure StreamOptions where
  /-- Whether a followable redirect response's `Location` is followed to the next hop. -/
  followRedirects : Bool := true
  /-- The most response-body octets the policy will deliver or return, counting content-encoded
  bytes as delivered without decoding; `none` leaves the body unbounded. -/
  maxBodyBytes : Option Nat := none
  /-- The owner-lane binding the handle is checked against at open and at every operation. -/
  ownerGuard : OwnerGuard := .shared
  /-- Whether a `.streaming` response body is retained for the terminal `Response`. When `true`
  (the default) both HTTP/1.1 and HTTP/2 `.streaming` keep today's retaining behavior: `next?`
  delivers pieces and `await` returns the assembled body, and HTTP/2 keeps its per-frame event
  path and 1,024-frame response cap. When `false` the `TransportLeanin.Client` HTTP/1.1 and
  HTTP/2 `.streaming` routes are non-retaining: `next?` delivers head, non-empty data pieces,
  non-empty trailers and end without retaining or appending the body, and `await` at any point
  drains any unread pieces without retaining and returns the terminal `Response` with metadata,
  trailers and an empty body (cached on repeated `await`). Both routes count delivered and
  drained response-body payload octets cumulatively against `maxBodyBytes` (content-encoded
  octets as delivered, padding excluded) and return a sticky `.refusal (.bodyTooLarge limit)`
  past it; HTTP/1.1 closes its carrier, while HTTP/2 resets only that stream with `RST_STREAM`
  CANCEL and keeps the connection reusable. On HTTP/2, unconsumed non-retaining data on one
  stream is bounded by that stream's receive window (65,535 octets by default, or the
  connection's configured HTTP/2 receive window) while connection
  credit is restored so sibling streams proceed, and non-retaining DATA frames are not counted
  against the 1,024-frame response budget (header blocks keep that bound); HTTP/2 suspends
  stream credit until each piece is consumed. Non-`.streaming` kinds with `retainBody := false`
  are refused typed `.unsupportedKind` by `TransportLeanin.Client`; `Http.Session`'s own
  transports ignore this field and keep retaining. -/
  retainBody : Bool := true
  /-- Optional HTTP/2 `.streaming` delivery coalescing target in application payload octets.
  `none` (the default) keeps per-piece delivery; `some 0` is treated as disabled; `some n` with
  `n > 0` coalesces already-queued consecutive same-stream `.data` events up to `n` payload
  octets at pop time, without waiting for more network data and with no stall on a lone or
  partial queued piece. A coalesced non-retaining event carries the summed wire credit of its
  source events, so one acknowledgement restores the summed stream credit; unconsumed data
  stays bounded by the stream's receive window (65,535 octets by default, or the connection's
  configured HTTP/2 receive window). Ignored by HTTP/1.1,
  non-`.streaming` kinds and generic `Http.Session` transports. -/
  coalesceChunkSize : Option Nat := none
deriving Repr, BEq, DecidableEq

/-- The raw handle one adapter returns for one unified stream attempt. Its operations are typed in
the transport monad `m`; returned refusals are passed through unchanged by the policy, while a
thrown adapter error is reported as `StreamFailure.adapterFailure`. -/
structure RawStream (Error : Type) (m : Type → Type := IO) where
  /-- The stream identifier once the adapter allocated one, or `none` while the request waits for
  admission. -/
  streamId? : m (Except (StreamPolicyFailure Error) (Option UInt32))
  /-- Wait for this attempt's terminal response or failure. -/
  await : m (Except (StreamPolicyFailure Error) Response)
  /-- Read the next incremental stream event, when the adapter serves one. -/
  next? : Option (m (Except (StreamPolicyFailure Error) (Option StreamEvent))) := none
  /-- Complete the client side of the stream, when the adapter serves that operation. -/
  complete? : Option (m (Except (StreamPolicyFailure Error) Unit)) := none
  /-- Cancel this handle. -/
  cancel : m (Except (StreamPolicyFailure Error) Unit)
  /-- Deliver the caller's deadline signal to this handle. -/
  deadline : m (Except (StreamPolicyFailure Error) Unit)
  /-- Whether `error` proves the peer did not process this stream's request, which makes the
  request safe to replay even when its method is not idempotent. -/
  unprocessed? : Error → Bool := fun _ => false

/-- How a session sends one exchange. -/
structure Transport (Error : Type) (m : Type → Type := IO) where
  /-- Send `request` and return the whole response, or the transport's typed failure. This legacy
  route is unbounded: the response body is assembled without a bound. -/
  send : Request → IO (Except Error Response)
  /-- The bounded whole-response route: send `request` and return the whole response only when
  its assembled body is at most `limit` octets, or a typed failure that includes
  `BoundedFailure.cannotEnforceBodyBound`. Content-encoded body bytes count as delivered, without
  decoding. The default is `none`, which keeps every existing transport literal source-compatible
  and lets a bounded session call refuse instead of using the unbounded `send`. -/
  sendBounded? : Option (Nat → Request → IO (Except (BoundedFailure Error) Response)) := none
  /-- The streaming source route: send `request` from its `bodySource`, opening and pulling the
  source as the response is read, and report whether any body byte reached the wire. This is the
  only transport capability for a request body delivered from a `BodySource`; a session given a
  source-backed request and no `sendSource?` refuses it rather than falling back to `send`. The
  report must be honest about `BodyProgress.started`: a body byte actually written is started,
  even when no response has arrived yet. When a final response arrives before the source is
  exhausted, the remaining source stops: no later open, pull, or write is started. The default is
  `none`. -/
  sendSource? : Option (Request → IO (SourceSendResult Error)) := none
  /-- Submit `request` as one stream over a multiplexed connection and return its handle. The
  call returns without waiting for the response, and a handle may report its stream identifier
  only after admission, so a queued request is represented by `StreamHandle.streamId? = none`
  rather than by blocking or inventing an identifier. The route and the returned handle are
  typed in the transport's monad `m`, which is `IO` for the standard driver. The default is
  `none`, which keeps every existing transport literal source-compatible; a session asked for
  a stream from a transport without it refuses instead of substituting a whole-response
  exchange. -/
  openStream? :
    Option (Request → m (Except (StreamFailure Error) (StreamHandle Error m))) := none
  /-- Unified raw stream capability. When absent, `.awaitOnly` falls back to `openStream?` and
  `.duplex`/`.subscription` refuse with `StreamRefusal.unsupportedKind`. -/
  openStreamPolicy? :
    Option (Request → StreamKind → m (Except (StreamPolicyFailure Error) (RawStream Error m))) :=
    none

end Http.Session

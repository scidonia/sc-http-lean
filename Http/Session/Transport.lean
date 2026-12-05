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

/-- How a session sends one exchange. -/
structure Transport (Error : Type) where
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

end Http.Session

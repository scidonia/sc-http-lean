/-
  A pooled `Http.Session.Transport` over the `Std.Async` adapter.

  `Connection` already carries one exchange at a time and records the response's reuse
  disposition as it is consumed. This module supplies that carrier type to the generic
  `Http.Session.Pool`: open a carrier with `connect`, drain one exchange with
  `Connection.start`/`nextEvent`, expose `Connection.reusable?` as the post-drain veto with its
  boolean answer wrapped as `.ok`, and close with `Connection.close`. The pool, not this adapter,
  decides origin keying, the response framing and the reuse policy; for the buffered route this
  module only assembles the whole `Http.Response` the pool evaluates.

  The legacy buffered `exchange` route is unbounded and keeps that behaviour. `exchangeBounded?`
  is the bounded whole-response route: it assembles body pieces through
  `Http.Wire.BodyAccumulator`, counts them as delivered (including content-encoded bytes, without
  decoding), and refuses an over-limit body with `WireError.bodyTooLarge limit` before the piece
  is retained or joined. `Http.Session.Pool.sendBounded` defaults the limit to
  `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets) and refuses rather than falling back
  to the unbounded route when this capability is absent. The incremental `exchangeStream` route
  is unchanged.

  The optional `exchangeStream` operation is the pooled incremental route: the response head is
  available before the body, each pull is one `nextEvent`, and an abandoned stream drains and
  discards the remainder through a terminal event before the pool closes the carrier. A switched
  `101` carrier is released through `Exchange.takeover?` and `Takeover.close`, never an ordinary
  close while the exchange still holds it; a takeover that reports a close note is that exchange's
  typed failure rather than a clean completion. `Std.Async` has no full client-socket close, so the
  caller-visible close of an abandoned stream can be deferred and the socket's resources may be
  finalized later.

  The module is imported directly by a caller that wants pooling; it is not re-exported from the
  package root. The package root exposes the one-shot `exchange` route and the separate
  `TransportStd.H2Carrier` connection; pooling is neither of those surfaces.
-/
import Http.Session.Pool
import Http.Wire.BodyAccumulator
import TransportStd.Config
import TransportStd.Error
import TransportStd.Event
import TransportStd.Exchange

namespace TransportStd

open Http

/-- Map a connection refusal, including a typed close refusal, onto this adapter's error
channel. -/
private def connectionErrorToError : ConnectionError → Error
  | .exchange error => error
  | .busy => .connectFailed "the connection was already carrying an exchange"
  | .notReusable detail => .connectFailed detail

/-- Close a failed exchange and return its typed failure. `Exchange.close` releases the carrier's
claim before closing the carrier, so a clean close preserves `error` (including a bounded
`bodyTooLarge` refusal) and a non-clean close reports the typed cleanup error instead. -/
private def finishExchangeFailure (exchange : Exchange) (error : Error) :
    IO (Except Error Response) := do
  match ← Exchange.close exchange with
  | .ok none => pure (.error error)
  | .ok (some note) => pure (.error note)
  | .error connectionError =>
      pure (.error (connectionErrorToError connectionError))

/-- Carry one exchange over an open carrier and drain it to completion, assembling the body
through a `BodyAccumulator`. The request uses the keep-alive rendering, so the adapter leaves a
reusable carrier open; a response that ends the carrier is closed by the adapter at completion
and reported by `Connection.reusable?` as the pool's veto.

A bounded accumulator refuses an over-limit piece before retaining it, and the drain then stops
with the adapter's typed `WireError.bodyTooLarge limit` instead of joining the body. On any
failure the active exchange is closed before returning, releasing its carrier claim and closing
the carrier; a clean close preserves the original typed failure and a non-clean close surfaces
the typed cleanup error. The legacy unbounded route uses `BodyAccumulator.unbounded` and is
unchanged in behaviour. -/
private def exchangeOnWithin (limit? : Option Nat) (connection : Connection)
    (request : Request) : IO (Except Error Response) := do
  match ← Connection.start connection request .keepAlive with
  | .error error => pure (.error (connectionErrorToError error))
  | .ok exchange => do
      let mut head : Option Http.Wire.ResponseHead := none
      let mut body :=
        match limit? with
        | some limit => Http.Wire.BodyAccumulator.bounded limit
        | none => Http.Wire.BodyAccumulator.unbounded
      let mut failed : Option Error := none
      let mut done := false
      while !done do
        match ← nextEvent exchange with
        | .error error => do
            failed := some error
            done := true
        | .ok none => done := true
        | .ok (some (.head value)) => head := some value
        | .ok (some (.body bytes)) =>
            match body.add bytes with
            | .error error => do
                failed := some (.protocolFailed (.wire error))
                done := true
            | .ok next => body := next
        | .ok (some (.trailers _)) => pure ()
        | .ok (some .complete) => done := true
      let result : Except Error Response :=
        match failed with
        | some error => .error error
        | none =>
            match head with
            | some value =>
                .ok {
                  version := value.version
                  status := value.status
                  headers := value.headers
                  body := body.body }
            | none => .error (.receiveFailed "the exchange completed without a response head")
      match result with
      | .ok response => pure (.ok response)
      | .error error => finishExchangeFailure exchange error

/-- The legacy whole-response route: assemble without a body bound. -/
private def exchangeOn (connection : Connection) (request : Request) :
    IO (Except Error Response) :=
  exchangeOnWithin none connection request

/-- Read the response head of one exchange, leaving the exchange positioned at the first body
piece. -/
private def readStreamHead (exchange : Exchange) :
    IO (Except Error Http.Wire.ResponseHead) := do
  match ← nextEvent exchange with
  | .error error => pure (.error error)
  | .ok none =>
      pure (.error (.receiveFailed "the exchange completed without a response head"))
  | .ok (some (.head head)) => pure (.ok head)
  | .ok (some (.body _)) =>
      pure (.error (.receiveFailed "the exchange delivered a body piece before a response head"))
  | .ok (some (.trailers _)) =>
      pure (.error (.receiveFailed "the exchange delivered trailers before a response head"))
  | .ok (some .complete) =>
      pure (.error (.receiveFailed "the exchange completed without a response head"))

/-- Release a carrier whose response switched protocols. The exchange's pending switch keeps the
carrier claim after the head, so it is taken over and closed through `Takeover.close`; an ordinary
`Connection.close` refuses the busy carrier. The takeover's close note is returned as the typed
failure it is, so a caller that still has a result to deliver does not report a clean release. -/
private def releaseSwitch (exchange : Exchange) : IO (Except Error Unit) := do
  match ← Exchange.takeover? exchange with
  | some takeover =>
      match ← Takeover.close takeover with
      | some error => pure (.error error)
      | none => pure (.ok ())
  | none => pure (.ok ())

/-- Drain and discard an abandoned exchange through a terminal event. A completed exchange already
released its claim and may have kept a reusable carrier open for the pool's close; a switched one
still holds its claim and is released through the takeover path. A release close note is not
reported here: the drain either keeps an earlier failure or has no result to deliver, and the note
stays on the carrier for the pool's `Carrier.close` to report. -/
private def abandonExchange (exchange : Exchange) : IO Unit := do
  let mut done := false
  while !done do
    match ← nextEvent exchange with
    | .error _ => done := true
    | .ok none => do
        done := true
        -- This source's `close` has no error channel, and a drain that is already abandoning a
        -- failed exchange has a failure to keep. A takeover close note stays on the carrier, so
        -- the pool's later `Carrier.close` observes and reports it.
        let _ ← releaseSwitch exchange
        pure ()
    | .ok (some _) => pure ()

/-- Pull the next piece of a streamed response. A switch reaches `nextEvent` as `none` while the
carrier claim is still held, so that path releases the takeover handle instead of reporting a
completed exchange; a close note from that release is the pull's typed failure. -/
private def streamPiece (exchange : Exchange) :
    IO (Except Error (Option Http.StreamPiece)) := do
  match ← nextEvent exchange with
  | .error error => pure (.error error)
  | .ok none => do
      match ← releaseSwitch exchange with
      | .error error => pure (.error error)
      | .ok () => pure (.ok none)
  | .ok (some (.head _)) =>
      pure (.error (.receiveFailed "the exchange delivered a second response head"))
  | .ok (some (.body bytes)) => pure (.ok (some (.data bytes)))
  | .ok (some (.trailers fields)) => pure (.ok (some (.trailers fields)))
  | .ok (some .complete) => pure (.ok none)

/-- Start one exchange and return its head with a pull-based piece source. The request uses the
keep-alive rendering, so a completed response leaves the carrier for the pool's reuse decision. A
switching response has no HTTP body: its carrier is released through the takeover path before the
head is returned, and a release that reports the carrier's close note fails the start with that
exact error instead of returning a head. Otherwise the source then reports completion. -/
private def exchangeStreamOn (connection : Connection) (request : Request) :
    IO (Except Error (Http.Session.Pool.CarrierStream Error)) := do
  match ← Connection.start connection request .keepAlive with
  | .error error => pure (.error (connectionErrorToError error))
  | .ok exchange => do
      match ← readStreamHead exchange with
      | .error error => do
          abandonExchange exchange
          pure (.error error)
      | .ok head =>
          let response : Http.StreamResponse := {
            version := head.version
            status := head.status
            headers := head.headers }
          if response.status.code == 101 then do
            match ← releaseSwitch exchange with
            | .error error => pure (.error error)
            | .ok () =>
                pure (.ok {
                  head := response
                  read? := pure (.ok none)
                  close := pure () })
          else
            pure (.ok {
              head := response
              read? := streamPiece exchange
              close := abandonExchange exchange })

/-- The adapter operations the generic pool drives. A close failure is a carrier-teardown
diagnostic rather than a response: a pooled exchange has already returned its response or
failure before the pool closes the carrier, so `close` reports the typed failure or the close
note as `some error` and a clean close as `none`, and the pool's sink decides what to do with
it (a caller may surface that failure instead of the earlier outcome). -/
def pooledCarrier (config : Config) : Http.Session.Pool.Carrier Connection Error where
  acquire := fun request => connect config request
  exchange := exchangeOn
  exchangeBounded? := some fun limit connection request => do
    match ← exchangeOnWithin (some limit) connection request with
    | .error error => pure (.error (.error error))
    | .ok response => pure (.ok response)
  exchangeStream := some exchangeStreamOn
  reusable? := fun connection => do
    pure (.ok (← Connection.reusable? connection))
  close := fun connection => do
    match ← Connection.close connection with
    | .ok note => pure note
    | .error error => pure (some (connectionErrorToError error))

/-- The pooled `Std.Async` adapter as an `Http.Session.Pool.Pool`. Callers obtain the unchanged
`Http.Session.Transport` seam with `Http.Session.Pool.toTransport` and may keep the returned pool
to invoke `Http.Session.Pool.sweep`. Acquisition expires only the origin it selects, so a
long-lived caller should call `sweep` explicitly when it may stop acquiring an origin; the pool
runs no timer or background task. -/
def pooledPool (poolConfig : Http.Session.Pool.Config Error) (config : Config) :
    IO (Http.Session.Pool Connection Error) :=
  Http.Session.Pool.new poolConfig (pooledCarrier config)

end TransportStd

/-
  A pooled `Http.Session.Transport` over the LeanIn adapter.

  `Connection` already carries one exchange at a time and records the response's reuse
  disposition as it is consumed. This module supplies that carrier type to the generic
  `Http.Session.Pool`: open a carrier with `connect`, drain one exchange with
  `Connection.start`/`Stream.read?`, expose `Connection.reusable?` as the post-drain veto, and
  close with `Connection.close`. The pool, not this adapter, decides origin keying, the response
  framing and the reuse policy; for the buffered route this module only assembles the whole
  `Http.Response` the pool evaluates.

  The legacy buffered `exchange` route is unbounded and keeps that behaviour. `exchangeBounded?`
  is the bounded whole-response route: it assembles body pieces through
  `Http.Wire.BodyAccumulator`, counts them as delivered (including content-encoded bytes, without
  decoding), and refuses an over-limit body with `WireError.bodyTooLarge limit` before the piece
  is retained or joined. `Http.Session.Pool.sendBounded` defaults the limit to
  `Http.Wire.defaultMaxBodyBytes` (1 MiB, 1,048,576 octets) and refuses rather than falling back
  to the unbounded route when this capability is absent. The incremental `exchangeStream` route
  is unchanged.

  The optional `exchangeStream` operation is the pooled incremental route: the response head is
  available before the body, each pull is one `Stream.read?`, and an abandoned stream calls
  `Stream.close` promptly so its carrier is released before the pool's own close. A switching
  response has no HTTP body: its carrier is released through `Stream.takeover?` and
  `Takeover.close` before the head is returned.

  Every carrier operation is submitted with `Runtime.runOn` on the caller's `CarrierLoop` and the
  matching executor. The loop is caller-owned: it must be the loop the calling thread created with
  `Runtime.withCarrierLoop`, and every operation must be issued from that same thread while the loop
  is alive. An open `Connection` keeps submitting its reads, writes and close to that loop, so the
  pool and its carriers must not outlive the `withCarrierLoop` continuation. Every exchange still
  gets its own `Controls`, so a later exchange is not bound to the stop token, read bound, or
  absolute deadline of an earlier one.

  The module is imported directly by a caller that wants pooling; it is not re-exported from the
  package root, so the one-shot `openStream` route and its documented behaviour stay the
  package's advertised surface.
-/
import Http.Session.Pool
import Http.Wire.BodyAccumulator
import LeanIn.Runtime.Basic
import LeanIn.Sched.Executor
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange

namespace TransportLeanin

open Http

/-- Map a connection refusal, including a typed close refusal, onto this adapter's error
channel. -/
private def connectionErrorToError : ConnectionError → Error
  | .exchange error => error
  | .busy =>
      .connectFailed "the connection was already carrying an exchange or releasing its carrier"
  | .notReusable detail => .connectFailed detail

/-- Pull the rest of one exchange after its head and assemble the whole response the pool
evaluates, retaining pieces through a `BodyAccumulator`. `Stream.read?` ends the exchange's claim
on the carrier; a read failure or a refused over-limit piece is thrown so the carrier is not
returned to the pool. A bounded accumulator refuses the piece before retaining it and reports the
adapter's typed `WireError.bodyTooLarge limit`; the legacy unbounded route uses
`BodyAccumulator.unbounded` and is unchanged in behaviour. -/
private partial def drainStream (stream : Stream)
    (body : Http.Wire.BodyAccumulator) : EA Response := do
  match ← Stream.read? stream with
  | none =>
      pure {
        version := stream.response.version
        status := stream.response.status
        headers := stream.response.headers
        body := body.body }
  | some (.data bytes) =>
      match body.add bytes with
      | .error error => throw (.protocolFailed (.wire error))
      | .ok next => drainStream stream next
  | some (.trailers _) => drainStream stream body

/-- Start and drain one exchange on an open carrier, assembling under `limit?`. -/
private def exchangeProgram (limit? : Option Nat) (controls : Controls)
    (connection : Connection) (request : Request) : EA Response := do
  let body :=
    match limit? with
    | some limit => Http.Wire.BodyAccumulator.bounded limit
    | none => Http.Wire.BodyAccumulator.unbounded
  match ← Connection.start connection request controls .keepAlive with
  | .error error => throw (connectionErrorToError error)
  | .ok stream => drainStream stream body

/-- Carry one exchange over an open carrier and drain it to completion, assembling under
`limit?`. The request uses the keep-alive rendering, so the adapter leaves a reusable carrier
open; a response that ends the carrier is closed by the adapter at completion and reported by
`Connection.reusable?` as the pool's veto. -/
private def exchangeOnWithin {cap : Nat} (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (controls : IO Controls) (limit? : Option Nat) (connection : Connection)
    (request : Request) : IO (Except Error Response) := do
  let exchangeControls ← controls
  LeanIn.Runtime.runOn lp executor (exchangeProgram limit? exchangeControls connection request)

/-- The legacy whole-response route: assemble without a body bound. -/
private def exchangeOn {cap : Nat} (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (controls : IO Controls) (connection : Connection) (request : Request) :
    IO (Except Error Response) :=
  exchangeOnWithin lp executor controls none connection request

/-- Start one exchange and return its head with a pull-based piece source. The request uses the
keep-alive rendering, so a completed response leaves the carrier for the pool's reuse decision. A
switching response has no HTTP body: its carrier is released through `Stream.takeover?` and
`Takeover.close` before the head is returned, and the source then reports completion. A release
failure is the stream-start failure: the carrier is left to the pool, which closes it and reports a
close failure of its own through the pool's `onCloseFailure` hook. -/
private def exchangeStreamOn {cap : Nat} (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : LeanIn.Runtime.Executor cap)
    (controls : IO Controls) (connection : Connection) (request : Request) :
    IO (Except Error (Http.Session.Pool.CarrierStream Error)) := do
  let exchangeControls ← controls
  match ← LeanIn.Runtime.runOn lp executor
      (Connection.start connection request exchangeControls .keepAlive) with
  | .error error => pure (.error error)
  | .ok (.error connectionError) => pure (.error (connectionErrorToError connectionError))
  | .ok (.ok stream) => do
      let head := stream.response
      if head.status.code == 101 then do
        match ← LeanIn.Runtime.runOn lp executor (Stream.takeover? stream) with
        | .error error => do
            let _ ← LeanIn.Runtime.runOn lp executor (Stream.close stream)
            pure (.error error)
        | .ok none => do
            let _ ← LeanIn.Runtime.runOn lp executor (Stream.close stream)
            pure (.error (.receiveFailed
              "the switching response head had no takeover handle"))
        | .ok (some takeover) =>
            match ← LeanIn.Runtime.runOn lp executor (Takeover.close takeover) with
            | .error error => pure (.error error)
            | .ok (some error) => pure (.error error)
            | .ok none => pure (.ok {
                head := head
                read? := pure (.ok none)
                close := pure () })
      else do
        let pull := LeanIn.Runtime.runOn lp executor (Stream.read? stream)
        let stop := do
          match ← LeanIn.Runtime.runOn lp executor (Stream.close stream) with
          | .ok () => pure ()
          | .error error => throw (IO.userError error.toString)
        pure (.ok {
          head := head
          read? := pull
          close := stop })

/-- The adapter operations the generic pool drives. Every operation is a `Runtime.runOn` call
against the caller's loop and the matching executor, so it must run on the loop's thread while the
loop is alive. `reusable?` lifts the carrier's query and returns a `Runtime.runOn` failure as
`.error error`, never as a false answer, so the pool vetoes, closes and reports the diagnostic
rather than merely closing. A close failure is a carrier-teardown diagnostic, not an exchange
outcome: a pooled exchange has already returned its response or failure before the pool closes the
carrier, so `close` reports the typed failure or the published close note as `some error` and a
clean close as `none`, and the pool's sink decides what to do with it. The note is read only after
a successful close, because a failed close leaves it pending and reports its own error. -/
def pooledCarrier {cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) : Http.Session.Pool.Carrier Connection Error where
  acquire := fun request => do
    let exchangeControls ← controls
    LeanIn.Runtime.runOn lp executor (connect config request exchangeControls)
  exchange := fun connection request => exchangeOn lp executor controls connection request
  exchangeBounded? := some fun limit connection request => do
    match ← exchangeOnWithin lp executor controls (some limit) connection request with
    | .error error => pure (.error (.error error))
    | .ok response => pure (.ok response)
  exchangeStream := some (exchangeStreamOn lp executor controls)
  reusable? := fun connection => do
    match ← LeanIn.Runtime.runOn lp executor (Connection.reusable? connection) with
    | .ok eligible => pure (.ok eligible)
    | .error error => pure (.error error)
  close := fun connection => do
    match ← LeanIn.Runtime.runOn lp executor (Connection.close connection) with
    | .error error => pure (some error)
    | .ok (.error error) => pure (some (connectionErrorToError error))
    | .ok (.ok ()) =>
        match ← LeanIn.Runtime.runOn lp executor (Connection.closeNote? connection) with
        | .error error => pure (some error)
        | .ok note => pure note

/-- The pooled LeanIn adapter as an `Http.Session.Pool.Pool`. Callers obtain the unchanged
`Http.Session.Transport` seam with `Http.Session.Pool.toTransport` and may keep the returned pool
to invoke `Http.Session.Pool.sweep`. Acquisition expires only the origin it selects, so a
long-lived caller should call `sweep` explicitly when it may stop acquiring an origin; the pool
runs no timer or background task.

The caller supplies a carrier loop it owns and the executor whose worker drives it. The loop must
come from `Runtime.withCarrierLoop` on the calling thread, and every pool operation, and every
subsequent use of a carrier the pool hands out, must be issued from that thread inside the same
continuation. A pool or carrier that outlives the loop has no driver and its operations cannot
complete. The caller also supplies the `Controls` factory its runtime requires. -/
def pooledPool {cap : Nat} (poolConfig : Http.Session.Pool.Config Error) (config : Config)
    (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO Controls) :
    IO (Http.Session.Pool Connection Error) :=
  Http.Session.Pool.new poolConfig (pooledCarrier config executor lp controls)

end TransportLeanin

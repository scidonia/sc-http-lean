/-
  A pooled `Http.Session.Transport` over the `Std.Async` adapter.

  `Connection` already carries one exchange at a time and records the response's reuse
  disposition as it is consumed. This module supplies that carrier type to the generic
  `Http.Session.Pool`: open a carrier with `connect`, drain one exchange with
  `Connection.start`/`nextEvent`, expose `Connection.reusable?` as the post-drain veto with its
  boolean answer wrapped as `.ok`, and close with `Connection.close`. The pool, not this adapter,
  decides origin keying, the response framing and the reuse policy; this module only assembles the
  whole `Http.Response` the pool evaluates.

  The module is imported directly by a caller that wants pooling; it is not re-exported from the
  package root, so the one-shot `exchange` route and its documented behaviour stay the package's
  advertised surface.
-/
import Http.Session.Pool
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

/-- Join body chunks in arrival order into the whole body the pool's reuse decision reads. -/
private def joinBody (chunks : Array ByteArray) : ByteArray :=
  chunks.foldl (fun body chunk => body ++ chunk) .empty

/-- Carry one exchange over an open carrier and drain it to completion. The request uses the
keep-alive rendering, so the adapter leaves a reusable carrier open; a response that ends the
carrier is closed by the adapter at completion and reported by `Connection.reusable?` as the
pool's veto. -/
private def exchangeOn (connection : Connection) (request : Request) :
    IO (Except Error Response) := do
  match ← Connection.start connection request .keepAlive with
  | .error error => pure (.error (connectionErrorToError error))
  | .ok exchange => do
      let mut head : Option Http.Wire.ResponseHead := none
      let mut chunks : Array ByteArray := #[]
      let mut failed : Option Error := none
      let mut done := false
      while !done do
        match ← nextEvent exchange with
        | .error error => do
            failed := some error
            done := true
        | .ok none => done := true
        | .ok (some (.head value)) => head := some value
        | .ok (some (.body bytes)) => chunks := chunks.push bytes
        | .ok (some (.trailers _)) => pure ()
        | .ok (some .complete) => done := true
      match failed with
      | some error => pure (.error error)
      | none =>
          match head with
          | some value =>
              pure (.ok {
                version := value.version
                status := value.status
                headers := value.headers
                body := joinBody chunks })
          | none =>
              pure (.error (.receiveFailed "the exchange completed without a response head"))

/-- The adapter operations the generic pool drives. A close failure is a carrier-teardown
diagnostic, not an exchange outcome: a pooled exchange has already returned its response or
failure before the pool closes the carrier, so `close` reports the typed failure or the close
note as `some error` and a clean close as `none`, and the pool's sink decides what to do with
it. -/
def pooledCarrier (config : Config) : Http.Session.Pool.Carrier Connection Error where
  acquire := fun request => connect config request
  exchange := exchangeOn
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

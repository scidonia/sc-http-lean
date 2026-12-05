/-
# `TransportStd`

The HTTP/1.1 adapter over `Std.Async`: one exchange runs over one
`Std.Async.TCP.Socket.Client`, and the pure `Http.Engine` decides every wire outcome.

`TransportStd.exchange` resolves and connects to the request's authority, establishes a verified
TLS session for `https`, and writes the request head and body. It returns a live `Exchange`;
`TransportStd.nextEvent` delivers the response head, body chunks, trailers and completion in the
order the engine emits them. The body is never assembled into one buffer here: each `Event.body` is
one chunk as it arrived.

`TransportStd.openExchange` is the additive early-head route. It returns the same `Exchange` after
writing the request head, before a source-backed request body is first pulled. The first
`nextEvent` reads the response, so the final head is delivered while the source is still unpulled;
the next pull writes the body and reports a write failure as the typed error, without changing the
delivered head. It is for a peer that answers before the request body is complete: a peer that
waits for the body blocks the head pull until the exchange deadline or cancellation fires.
`exchange` remains the whole-request route.

`TransportStd.Exchange.nextEventWhileSending` is an additive pull for an `openExchange` handle. It
advances deferred source writes while reading response events. If a final response arrives before
the source is exhausted, no later source pull or transport write is started; an already-running
source callback may finish, but its result is discarded, and an already-issued native write cannot
be preempted. The complete
response stream remains available. After `.complete`, one later pull from either
`nextEvent` or `nextEventWhileSending` reports the abandoned source's typed `Error.sendFailed`;
subsequent pulls return `.ok none`.

`TransportStd.Exchange.close` ends an exchange without another pull: it discards an unwritten
deferred request body without pulling it, releases the carrier through the same best-effort
teardown completion uses, and makes every later `nextEvent` return `none`. It is idempotent and
reports the carrier's close note.

An `https` exchange drives the shared `Tls.Session` over the same socket, so the response keeps
streaming through the same engine and the peer's certificate is verified before a request byte is
written. A deadline and a cancellation handle are carried per exchange: a parked read races
`recvSelector` against the deadline timer and the cancellation selector, and the signal that wins
is fed to the engine. `Config.connectTimeout` bounds how long `exchange` or `connect` waits for name
resolution and for each TCP connect attempt, with one budget shared across every resolved address;
the exchange deadline also bounds that wait when it is earlier. The exact limit is stated in the
[README](README.md): the setup race bounds the caller, not the native call, so a lookup or connect
already in flight continues and may retain its resources, and a write already in flight cannot be
preempted either.

```lean
import TransportStd

open Http TransportStd

def main : IO Unit := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some 8080, path := "/ok" }
  match ← exchange {} { method := .get, url } with
  | .error error => IO.eprintln toString error
  | .ok stream =>
    let rec drain : IO Unit := do
      match ← nextEvent stream with
      | .error error => IO.eprintln toString error
      | .ok none => pure ()
      | .ok (some (.head head)) =>
          IO.println s!"status {head.status.code}"
          drain
      | .ok (some (.body bytes)) =>
          IO.println s!"body {bytes.size} bytes"
          drain
      | .ok (some (.trailers fields)) =>
          IO.println s!"{fields.size} trailer fields"
          drain
      | .ok (some .complete) =>
          IO.println "complete"
    drain
```
-/
import TransportStd.Cancel
import TransportStd.Config
import TransportStd.Error
import TransportStd.Event
import TransportStd.Exchange

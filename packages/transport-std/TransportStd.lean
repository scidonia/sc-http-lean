/-
# `TransportStd`

The HTTP/1.1 adapter over `Std.Async`: one exchange runs over one
`Std.Async.TCP.Socket.Client`, and the pure `Http.Engine` decides every wire outcome.

`TransportStd.exchange` resolves and connects to the request's authority, establishes a verified
TLS session for `https`, and writes the request head and body. It returns a live `Exchange`;
`TransportStd.nextEvent` delivers the response head, body chunks, trailers and completion in the
order the engine emits them. The body is never assembled into one buffer here: each `Event.body` is
one chunk as it arrived.

An `https` exchange drives the shared `Tls.Session` over the same socket, so the response keeps
streaming through the same engine and the peer's certificate is verified before a request byte is
written. A deadline and a cancellation handle are carried per exchange: a parked read races
`recvSelector` against the deadline timer and the cancellation selector, and the signal that wins
is fed to the engine. The exact limit is stated in the [README](README.md): a connect or a write
already in flight cannot be preempted, so it can outlast a deadline or a cancellation signal.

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

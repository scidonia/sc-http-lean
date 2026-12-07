/-
# `TransportStd`

The HTTP/1.1 adapter over `Std.Async`: one exchange runs over one
`Std.Async.TCP.Socket.Client`, and the pure `Http.Engine` decides every wire outcome on the
HTTP/1.1 route. On the one-shot `TransportStd.exchange` route, a carrier whose verified TLS session
negotiated `h2` drives the existing one-stream `Http.H2.exchange`; the pooled `connect` route and
`openExchange` accept only `http/1.1` or no ALPN selection. This adapter adds no general flow
control.

`TransportStd.exchange` resolves and connects to the request's authority, establishes a verified
TLS session for `https`, and, on an `http/1.1` carrier (or one that negotiated no ALPN protocol),
writes the request head and body before returning. It returns a live `Exchange`;
`TransportStd.nextEvent` then delivers the response head, body chunks, trailers and completion in
the order the engine emits them, and the body is never assembled into one buffer: each `Event.body`
is one chunk as it arrived. On a carrier whose negotiated selection is `h2`, `exchange` returns the
handle before any h2 frame is written: the connection preface and request write and the response
read are driven at the caller's first pull, which returns the head. Later pulls return the one
`Event.body` carrying the whole response body the one-stream exchange accumulated when that body is
non-empty, then the trailers, then completion, one event per pull.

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
written. `Config.tlsClientCertFile` and `Config.tlsClientKeyFile` are an optional PEM client
certificate and matching private key, passed together to that session. Supplying neither keeps the
server-only behaviour; supplying only one is refused as `Error.tls .setup` before the handshake, a
certificate or key that cannot be loaded is `.clientCertificate` or `.clientKey`, and a key that
does not match its certificate is `.clientKeyCheck`. A peer that requests the identity decides
whether to trust it, and the server certificate is verified under the same rules. A configured
identity is accepted by the peer on the one-shot HTTP/1.1 `exchange`, through `H2Carrier.connect`,
and on a connection opened by `connect` and reused through `Connection.start`; `openExchange`
reaches the same TLS setup and carries the identity into its handshake. On a one-shot `exchange`
whose ALPN negotiates `h2`, identity acceptance during TLS setup is the only client-identity
result, and no completed H2 response with the configured identity is claimed.

`Config.tlsPostHandshakeAuth` is opt-in TLS 1.3 post-handshake authentication, off by default. With
it on, a peer that requests the client identity after it has received the request bytes has it
answered from `Config.tlsClientCertFile`/`Config.tlsClientKeyFile`, and a request arriving with no
configured identity is reported as `Error.tls .clientIdentityRequired`. Only that
after-request-data timing is covered: a peer that requests the identity before the request is
written is not promised, and its request may surface the existing `Error.sendFailed` outcome,
because the write path feeds ciphertext without servicing the session's read. Acceptance is a TLS
result, not an HTTP one — a peer's non-HTTP post-handshake report is the exchange's ordinary
`Error.protocolFailed` — and no HTTP response, parsed body, or verified client subject is implied.
The setting does not change the reset/`Error.sendFailed` fallback.

A deadline and a cancellation handle are carried per exchange: a parked read races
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

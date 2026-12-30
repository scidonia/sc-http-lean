/-
# `TransportLeanin`

The HTTP/1.1 adapter over LeanIn's carrier and the shared TLS session: one exchange runs over the
TCP client `Config.clientKind` selects — the owner-affine `LeanIn.Net.Tcp.PinnedClient` by
default, or the ordinary `LeanIn.Net.Tcp.Client` — while the pure `Http.Engine` decides every wire
outcome. The
exchange's carrier seam is built from a `Transport` record: one cancelable bounded read (`recv`,
with the TCP clients' own outcome shapes — data, clean end, a stop that won, an expired bound),
one send-all write (`send`), and one release (`close`). Every stop and absolute-deadline
classification stays in the seam above the record, so a carrier observation reaches the engine
through the same mapping whichever record supplies it. For `http` and `https` the record is built
from the selected client: `tcpTransport` builds it from the default pinned client, whose release
reaches `closePinned`, the package's one pinned teardown, and `tcpTransportUnpinned` builds it
from the ordinary `LeanIn.Net.Tcp.Client` a caller selects with `Config.clientKind := .ordinary`,
whose release is not owner-lane. `plainLink` and `tlsLink`,
and the TLS session's handshake, read, write, and release helpers, are built on the record: an
`https` exchange drives a `Tls.Session` over the same record. The pinned handle belongs to the
carrier step that connected it, so every operation on it — an exchange, a stream pull, a takeover,
and the close — runs through `Runtime.runOn` on the loop and executor the caller owns. Pooled use
keeps the `pooledPool` carrier on its caller's loop, and `Http.Session.Pool` callers issue pool
operations the same way.

`TransportLeanin.openStream` resolves and connects the request's authority, writes the request
head and body, and returns a live `Stream` once the final response head has arrived. The head is
`Stream.response`; `Stream.read?` delivers body chunks and the trailer section in engine order and
`none` after completion. The body is never assembled here.

`TransportLeanin.openExchange` is the additive early-head route. It resolves and connects the same
way and writes the request head, then returns an `Exchange` handle before a source-backed request
body is first pulled. `Exchange.nextEvent` yields `ExchangeEvent.head` for the final head while the
source is still unpulled, then `.piece` values in engine order; the pull after the head writes the
deferred request body and reports a write failure as the typed error. It is for a peer that answers
before the request body is complete: a peer that waits for the body blocks the head pull until the
exchange's absolute deadline or stop token fires. `openStream` remains the whole-request route.

`TransportLeanin.Exchange.close` ends an exchange without another pull: it discards an unwritten
deferred request body without pulling it, releases the carrier through the exchange's single-close
reservation, and makes every later `Exchange.nextEvent` return `none`. It is idempotent.

The caller's `Controls.hooks` and `Controls.clock` carry every carrier read. `Controls.readDeadline`
is that read's relative bound; `Controls.deadlineAt` is a separate absolute instant on the same
clock, so a peer that trickles inside every per-read bound still fails once the exchange reaches
it. Each read is bounded by the floored whole-millisecond remainder of the time left before the
instant, a boundary already at or past it fails without starting, and a successful carrier read
re-reads the clock and returns the typed deadline instead of its bytes when the instant has been
reached, because buffered readiness can win the carrier's race. The same check precedes delivery of
buffered pieces, so a late byte is not returned. The stop token, an expired
relative bound, and the absolute deadline are fed to the engine as its `.cancel` and `.deadline`
inputs, so a cancellation, an expired bound, and a peer close remain distinct typed outcomes.
A carrier that reports itself closed during a read is resolved as that read's pending
boundary instead of as a read failure, and an unbounded read with no stop set treats the close
as the end of input.
`deadlineAt` also reduces the connect timeout and bounds TLS protocol-input waits; the pinned
connect API measures that timeout on the live clock, so under `Clock.live` the reduced timeout
bounds the connect, while an injected clock cannot interrupt an in-flight TCP/DNS connect at the
injected instant. The ordinary client's connect caps `LeanIn.Net.Tcp.connectHostWithClock` the same
way and measures its budget on the caller's clock, so an injected clock decides the whole connect
budget. For TLS, a raw transport end is reported with `Tls.Session.inputEof`; only the
session's clean `close_notify` end reaches the engine as `.endOfInput`, and `.truncated` is a TLS
failure. The ALPN offer preserves `Config.tlsAlpn`'s order and only `none` or `http/1.1` is
accepted after the handshake, so another negotiated selection is `Error.unsupportedAlpn` before any
request byte is written. An `https` exchange with `recvChunkSize == 0` is
`Error.invalidRecvChunkSize` before any connect or request effect.

The formal seam between carrier observations and engine inputs is `TransportLeanin.ReadSignal` in
`TransportLeanin/Refinement.lean`, which imports only the pure HTTP package.

The module also exposes two test-only constructors.
`TransportLeanin.InternalTesting.connectionWithLink` is public and builds a `Connection` over a
supplied carrier `Link` after the same origin and render checks `connect` performs. Beside it,
`TransportLeanin.InternalTesting.connectionWithTransport` is public and builds a `Connection` over
a supplied `Transport` record through the plain link, after the same checks. Neither is supported
public API: a check uses the link constructor to inject a carrier whose close fails, and the record
constructor to complete an exchange over an in-memory carrier that is not a pinned TCP client, and
no production path may call either.

```lean
import TransportLeanin

open Http TransportLeanin

def main : IO Unit := do
  let url : Url := { scheme := "https", host := "localhost", port := some 8443, path := "/ok" }
  -- The caller owns the runtime seams; a check injects its own clock on the same fields.
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let controls ← Controls.withoutStop hooks clock
  -- The executor and the carrier loop belong to the caller, and the one loop spans every
  -- operation on the streams it opened: each `Task.EAsync` operation is dispatched through
  -- `Runtime.runOn` on that same loop and executor. Inside an operation, a seam that awaits an
  -- awaitable operation runs on the machine-await composition through `awaitOp` on the caller's
  -- shared push, while a seam that runs a carrier or IO action in the caller's context uses the
  -- library lift `EAsync.ofAsync`; kept spawn and guard shells remain `Task.EAsync` steps on the
  -- same loop.
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let stream ←
      match ← LeanIn.Runtime.runOn lp e (openStream {} { method := .get, url } controls) with
      | .error error => throw (IO.userError s!"{error}")
      | .ok stream => pure stream
    IO.println s!"status {stream.response.status.code}"
    let mut pulling := true
    let mut readError : Option TransportLeanin.Error := none
    while pulling do
      match ← LeanIn.Runtime.runOn lp e (Stream.read? stream) with
      | .error error =>
          readError := some error
          pulling := false
      | .ok none => pulling := false
      | .ok (some (.data bytes)) =>
          IO.println s!"body {bytes.size} bytes"
      | .ok (some (.trailers fields)) =>
          IO.println s!"{fields.size} trailer fields"
    -- If both fail, discard the close error as secondary so the read error remains primary.
    let closeResult ← LeanIn.Runtime.runOn lp e (Stream.close stream)
    match readError, closeResult with
    | some error, _ => throw (IO.userError s!"{error}")
    | none, .error error => throw (IO.userError s!"{error}")
    | none, .ok () => pure ()
  LeanIn.Runtime.Io.stop
```
-/
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange
import TransportLeanin.Refinement
import TransportLeanin.Unix

# transport-leanin

The HTTP/1.1 adapter over LeanIn's TCP carrier and the shared TLS session. One exchange runs over
one `LeanIn.Net.Tcp.Client`; the pure `Http.Engine` decides every wire outcome, and an `https`
exchange drives a `Tls.Session` over that same carrier.

## Requirements

The package depends on the root `http` package and two pinned runtime dependencies:

```lean
require http from "../.."
require leanin from git "https://github.com/scidonia/leanin"@"v0.10.0"
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.6.0"
```

The root dev shell provides the pinned toolchain, `libuv`, OpenSSL, and the C compiler the linked
check executable needs. LeanIn is the `v0.10.0` release (`2279576`), which contains
`LeanIn.Net.Tcp`, `LeanIn.Net.Transport` and `recvSized?`. `sc_tls` stays at `v0.6.0`, which LeanIn
`v0.9.2` itself declares.

The `LeanIn` umbrella target builds the TLS bridge in this package graph under the `sc_tls v0.6.0`
pin. Run this command from the repository root:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/transport-leanin && lake build LeanIn'
```

`LeanIn.Net.Tls` covers all thirteen `sc_tls` `Tls.Error` constructors.

## API

| Entry point | Purpose |
| --- | --- |
| `openStream : Config → Request → Controls → Task.EAsync Error Stream` | Resolve and connect the request's authority, write the request, and return after the final response head. |
| `openExchange : Config → Request → Controls → Task.EAsync Error Exchange` | Resolve and connect the request's authority, write the request head, and return a pull handle before a source-backed request body is first pulled. The first `Exchange.nextEvent` reads the response head; the next pull writes the body and reports a write failure. For peers that answer before the request body completes. |
| `ExchangeEvent` | `.head Http.StreamResponse` or `.piece Http.StreamPiece`. |
| `Exchange.nextEvent : Exchange → Task.EAsync Error (Option ExchangeEvent)` | Pull the final head first, then body pieces and trailers; `none` after completion. |
| `Exchange.nextEventWhileSending : Exchange → Task.EAsync Error (Option ExchangeEvent)` | Admit request-body source steps while reading the response. Once the final head is observed, no further source step is admitted and no later request-body chunk is written. An already-admitted pull is in flight even if its callback begins executing after the head; its result is discarded. One typed `.sendFailed` follows response completion for an abandoned source, then later pulls return `none`. |
| `Exchange.close : Exchange → Task.EAsync Error (Except ConnectionError Unit)` | End the handle early: discard an unwritten deferred request body without pulling it, close the carrier, and make later `nextEvent` calls return `none`. Idempotent. |
| `Stream.response : Http.StreamResponse` | The final head, available before any body byte. |
| `Stream.read? : Stream → Task.EAsync Error (Option Http.StreamPiece)` | Pull one body chunk or the trailer section; `none` after completion. |
| `Stream.close : Stream → Task.EAsync Error Unit` | Release the carrier early. Idempotent. |
| `Config` | The engine's `Limits`, TLS read size and connect timeout (capped by `Controls.deadlineAt`), CA trust anchor (`caFile`), optional paired client certificate/key (`tlsClientCertFile`/`tlsClientKeyFile`, both `none` by default), and ALPN offer. |
| `Controls` | The caller's runtime `hooks` and `clock`, its stop token, the relative `readDeadline` bound for each carrier read, and the absolute `deadlineAt` instant, in nanoseconds on `clock.now`, for the whole exchange. `Controls.withoutStop hooks clock` makes a never-set token with neither bound. |
| `Error` | URL/scheme refusals, resolve/connect/send/receive failures, a typed `Tls.Error`, an unsupported negotiated ALPN, an invalid TLS read geometry, the engine's typed `Failure`, and cleanup failure; a release of a carrier that reports itself already closed is success, not a cleanup failure. A connect refused because the absolute deadline had already passed is `.connectFailed`; an expired TLS handshake or response read is `.protocolFailed .deadlineExpired`. |

`Stream.read?` delivers `Http.StreamPiece.data` and `Http.StreamPiece.trailers` in engine order. The
body is never assembled here: each data piece is one chunk as the engine emitted it. The trailer
section is delivered once, including an empty one, and completion follows as `none`.

## Pool

`TransportLeanin.Pool` exposes the adapter to `Http.Session.Pool`. Callers obtain the unchanged
`Http.Session.Transport` seam with `Http.Session.Pool.toTransport` and may keep the returned pool to
call `Http.Session.Pool.sweep`.

| Entry point | Signature |
| --- | --- |
| `pooledCarrier` | `{cap : Nat} (config : Config) (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) : Http.Session.Pool.Carrier Connection Error` |
| `pooledPool` | `{cap : Nat} (poolConfig : Http.Session.Pool.Config Error) (config : Config) (executor : LeanIn.Runtime.Executor cap) (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls) : IO (Http.Session.Pool Connection Error)` |

Every carrier operation is a `Runtime.runOn` call against the caller's loop and matching executor,
so it must be issued on the loop's thread while the loop is alive. The loop must come from
`Runtime.withCarrierLoop` on the calling thread, and the pool must be created and used, along with
every later use of a carrier it hands out, on that thread inside the same continuation. A pool or
carrier that outlives the loop has no driver and its operations cannot complete. Acquisition
expires only the origin it selects and the pool runs no timer or background task, so a long-lived
caller should call `sweep` explicitly when it may stop acquiring an origin.

## Carrier and engine

`Engine.start` renders the request head and body. The adapter writes those once, then feeds every
received plaintext byte to `Engine.step` as `.received`. The head is delivered before body bytes,
so `openStream` returns at the head and the caller pulls the rest.

`openExchange` writes only the rendered request head before it returns; a request without a source
writes its whole body too. Its first `Exchange.nextEvent` reads the response, so the final head is
delivered while a source-backed request body is still unpulled; the pull after the head writes that
source and reports a write failure as the typed error. A stop or deadline already signalled before
that deferred pull is observed before the source is opened or pulled; a source callback already
running is not preempted, because `BodySource.openReader` and `BodyReader.next` take no stop
parameter. The handle runs one closing-mode exchange, so completion, a terminal failure, or
`Exchange.close` releases the carrier. `Exchange.close` ends the handle early: it discards an
unwritten deferred source without pulling it, closes the carrier, and makes later
`Exchange.nextEvent` calls return `none`; it is idempotent. This route is additive: `openStream`
still writes the whole request before it returns at the head.

`Exchange.nextEventWhileSending` admits each deferred-body source step before arming its response
read. Once a final head is observed, no further source step is admitted and no later request-body
chunk is written. An already-admitted pull is in flight even if its user callback begins executing
after the head; its result is discarded and never written. Ready-step ordering is not covered by a
deterministic test; an already-admitted callback may begin after the final head, but its result is
discarded and not written. The response body and trailers continue
in engine order; after completion, one later pull reports the typed `.sendFailed`, then later pulls
return `none`.

Every carrier read runs on the caller's `Controls.hooks` and `Controls.clock` through
`LeanIn.Net.Tcp.recv?`, which reads at most 65536 bytes per call. Its bound is the caller's relative
`Controls.readDeadline` and the whole-millisecond remainder of the absolute `Controls.deadlineAt` at
that read's start, whichever ends sooner; that remainder is floored, so the requested wait is never
longer than the time left when it is computed. A read boundary already at or past the absolute
instant fails without a carrier read. After a successful carrier read returns bytes, the same
clock is read again and the typed deadline is returned instead of those bytes when the instant has
been reached, because buffered readiness can win the carrier's own race; the same check precedes
delivery of engine- or session-buffered pieces. A buffered peer byte is therefore not delivered
past it. The carrier's stop and bound signals are separate engine inputs: a stop becomes `.cancel`,
an expired relative bound or a reached absolute deadline becomes `.deadline`, and a clean end
becomes `.endOfInput`. A cancellation and an expired bound are therefore distinct
`Http.Engine.Failure` values, and neither is ever reported as an end of input.

A carrier that reports itself closed during a read is not that read's outcome. A read with a bound
stays pending until the bound ends: the caller's relative `readDeadline`, measured from that read's
own start, and the exact absolute instant, re-applied on every wake, so an early close neither
restarts the relative bound nor outlasts `deadlineAt`. A stop that is already set, or that arrives
first, is the cancellation; a bound that ends with no stop set is the typed deadline. An unbounded
read, with neither a relative bound nor an absolute deadline, has no boundary to wait through: an
already-set stop is the cancellation, and an unset stop makes the closed carrier the end of input,
so the engine still validates the framing it has. A close-delimited body completes, and a
truncated fixed-length or chunked one is its typed wire failure.

## TLS

`https` creates a `Tls.Session` for the URL's host. Verification has no off switch: the session
checks the chain against the platform store plus `Config.caFile`, checks the peer name against
the URL host, and requires TLS 1.2 or later. A refused setup, chain, name, or protocol is
`Error.tlsFailed`; a missing or unreadable trust anchor is the same class.

The optional `Config.tlsClientCertFile` and `Config.tlsClientKeyFile` must be supplied together;
both default to `none`, preserving server-only client-auth behavior. A one-sided pair is
`Error.tlsFailed (Tls.Error.setup)` before the handshake. An unreadable client certificate or key
is `Error.tlsFailed (Tls.Error.clientCertificate)` or `Error.tlsFailed (Tls.Error.clientKey)`, and a
valid key that does not match its certificate is `Error.tlsFailed (Tls.Error.clientKeyCheck)`. When
a strict peer requires a client identity and its alert is readable, the result is
`Error.tlsFailed (Tls.Error.clientIdentityRequired)`. Server chain and hostname verification remain
enabled as described above.

The ALPN offer preserves `Config.tlsAlpn`'s order. After the handshake the adapter accepts only
`none` or `some "http/1.1"`; a different negotiated selection is `Error.unsupportedAlpn protocol`,
returned before the carrier is constructed and before any HTTP request bytes are written. An
`https` exchange with `recvChunkSize == 0` is `Error.invalidRecvChunkSize`, refused before the
connect, the session, or any request effect; plain HTTP is not governed by this TLS bound. The
invalid-size message is exactly
`invalid TLS configuration: recvChunkSize must be greater than zero`.

The raw TCP end is not an HTTP end. When the carrier reports it, the adapter calls
`Tls.Session.inputEof` after every received byte has been fed. Only the session's `close_notify`
outcome (`Tls.Session.read` returning `eof`) reaches the engine as `.endOfInput`; a stream that
ends without it is `Tls.Session.read`'s `.truncated`, reported as `Error.tlsFailed .truncated` and
never as a completed HTTP message. `Error.isTlsTruncated` names that case.

## Deadlines and cancellation limits

The cancelable read is `LeanIn.Net.Tcp.recv?`, so a stop or an expired bound ends a parked
response read without consuming buffered bytes; each call returns at most 65536 bytes.
`Controls.readDeadline` is per read: time an exchange spends outside a carrier read does not count
against the next read. `Controls.deadlineAt` is absolute: each read is additionally bounded by the
whole-millisecond remainder of the time left before that instant, taken at the read's own start
and floored so a sub-millisecond remainder never makes the requested wait longer than the time
left. A boundary already at or past it fails without starting the read; a successful carrier read
re-reads the clock and returns the typed deadline instead of its bytes when the instant has been
reached, because buffered readiness can win the carrier's race; and TLS plaintext or engine output
buffered before the instant is not delivered after it because the same check precedes delivery. A
peer that stays inside every per-read bound therefore cannot extend the exchange past
`deadlineAt`.

A `101 Switching Protocols` response ends the HTTP exchange: `Stream.takeover?` transfers the
carrier with the caller's stop token, clock, and relative `readDeadline`, and clears the exchange's
`deadlineAt`, so the absolute HTTP deadline does not extend into raw switched-protocol traffic.

The TCP connect is not raced against the stop token or either bound. A deadline that has already
passed refuses the connect as `.connectFailed` before it starts; otherwise the connect timeout
handed to `LeanIn.Net.Tcp.connectHost` is capped at the time left. That API measures its timeout
on the live clock, so under `Clock.live` the reduced timeout bounds the connect to the remaining
budget (at whole-millisecond resolution), while an injected clock does not interrupt an in-flight
TCP/DNS connect at the injected instant: such a connect can only end at its live-clock timeout,
after which the adapter reads the injected clock again and reports `.connectFailed` if the instant
has passed. Neither a plain request write nor the transport write of TLS ciphertext is preempted
at the instant. A TLS request write can still need more protocol input; that carrier read uses the
caller's `Controls`, so a stop or expired bound can end it while the write is in progress.

During response pumping, these signals pass through `ReadSignal.toEngineInput` as engine `.cancel`
or `.deadline`. During the TLS handshake or a TLS write's protocol-input read, the same signal is
returned directly as `.protocolFailed .cancelled` or `.protocolFailed .deadlineExpired`. A terminal
response-read failure triggers best-effort carrier cleanup; caller-initiated `Stream.close` awaits
the carrier close and is idempotent. A release of a carrier that reports itself already closed has
nothing left to release, so it succeeds and does not replace the exchange's typed outcome with a
cleanup failure; any other close failure is the typed cleanup failure, and the carrier is left
unmarked so its close can be reserved again. `Error.isDeadlineExpired` recognizes the
`.protocolFailed .deadlineExpired` outcome; a connect refused because the absolute deadline had
already passed is `.connectFailed` and does not match it.

## Import closure

The criterion is **direct-source-only**: the sources owned by this package do not import or use
`Std.Async` directly. The literal transitive closure is nevertheless impossible to keep free of
`Std.Async` while LeanIn carries the exchange. `Config` imports `LeanIn.Runtime.Clock` for the
caller's clock type, and that module publicly imports `Std.Async.Timer`, whose `Std` import reaches
`Std.Async`; `LeanIn.Net.Tcp` reaches it too through `LeanIn.Runtime.Basic` and
`LeanIn.Runtime.Io`. That transitive closure is **unmet** by construction and cannot be corrected
in this package without changing LeanIn or abandoning the agreed TCP carrier; neither is done here.
The owned sources also import LeanIn by construction. The root `Http` library, whose closure the
repository requires to contain neither LeanIn nor `Std.Async`, is unchanged.

## Build and check

Run the build and check from the repository root through the root dev shell. The artifact
directory holds both peer binaries and copies of the tracked server certificate fixtures; the
check generates client identity and malformed-load inputs beneath it. A check that exercises
`TransportLeanin.Pool` must create its loop with `Runtime.withCarrierLoop` on the calling thread,
issue every carrier operation through `Runtime.runOn` against that caller's loop, and keep the pool
and its carriers on that thread inside the continuation; neither may outlive it. Build artifacts
stay outside the package tree:

```bash
artifacts=$(mktemp -d /tmp/transport-leanin-check.XXXXXX)
trap 'rm -rf "$artifacts"' EXIT
mkdir -p "$artifacts/certificates"
cp packages/transport-leanin/peer/fixtures/ca.crt \
   packages/transport-leanin/peer/fixtures/server.crt \
   packages/transport-leanin/peer/fixtures/server.key \
   packages/transport-leanin/peer/fixtures/untrusted.crt "$artifacts/certificates/"
export ARTIFACTS="$artifacts"
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-leanin &&
  cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-peer" peer/peer.c -lssl -lcrypto &&
  cc -O2 -std=c11 -Wall -Wextra -o "$ARTIFACTS/transport-leanin-mtls-peer" check/MtlsPeer.c -lssl -lcrypto &&
  lake build &&
  lake build transport-leanin-check &&
  timeout --kill-after=1s 60s lake exe transport-leanin-check "$ARTIFACTS/transport-leanin-peer" "$ARTIFACTS/certificates" "$ARTIFACTS/transport-leanin-mtls-peer"'
```

The 60-second process-group timeout wraps only the executable after the compiler and Lake build
steps; it prevents a stalled peer/alert readiness or check case from hanging the invocation.

The committed fixtures under `peer/fixtures/` are the TLS material: `ca.crt` is the authority the
verified-success case trusts, `server.crt` and `server.key` are a leaf for the DNS name
`localhost` issued by it, and `untrusted.crt` is a different authority used as the trust-refusal
case's anchor. Their validity is fixed (2020-01-01 through 2049-12-31), so a run depends on no
clock-relative certificate creation; the check copies the four files into its artifact directory.
The client-identity checks generate a client CA, certificate, matching and mismatched keys, and
malformed client certificate/key files in that directory.

The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, and serves one connection.
Plain modes are `normal`, `chunked`, `close`, `hold`, `stall`, and `trickle`; TLS modes are
`tls`, `tls-close`, `tls-truncated`, `tls-stall`, `tls-alpn-h1`, `tls-alpn-h2`, and
`tls-alpn-first`; the latter selects the first protocol supported by the peer in the client offer.
All TLS modes take `--cert <dir>/server.crt --key <dir>/server.key`. In `trickle` mode, the peer
prints `READY` after sending a five-byte response head; each line on stdin releases the next body
byte, so the caller controls when the bytes arrive. Stall modes print one `READY` line after the
request is fully received, and ALPN modes report `REQUEST` or `NO_REQUEST` for their decrypted
channel.

The separate strict mTLS peer is built from `check/MtlsPeer.c` and requires a TLS 1.3 client
certificate issued by the generated client CA. It binds only `127.0.0.1`, prints `PORT` and
`LISTENING` after the listener is ready, and reports `SUBJECT` only after accepting the client's
identity. A missing required identity produces `ALERT_SENT` after the peer sends its TLS alert;
the peer serves the same fixed five-byte response as the TLS peer.

The check executable is `transport-leanin-check`, with its root module under `check/`. It is not a
default target, so a plain `lake build` does not require the driver source; build it by name once
its driver is present. The peer executable and certificate directory are the first two arguments,
or `TRANSPORT_LEANIN_PEER` and `TRANSPORT_LEANIN_CERTIFICATES`; the strict mTLS peer is the optional
third argument. Supply it to exercise client-identity success and required-identity refusal; when
omitted, the check notes that those peer cases are skipped while setup/load refusal cases still run.
All paths name artifact copies, never generated paths in the package tree.

The package's checks stay here; the repository conformance suite does not collect them.

## Scope

One request per connection. HTTP/2, HPACK, gRPC, proxy CONNECT, cookie jars, and compression
negotiation are out of scope. `Accept-Encoding` is not sent and no decoding is performed.

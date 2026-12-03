# transport-std

The HTTP/1.1 adapter over `Std.Async`: one exchange runs over one
`Std.Async.TCP.Socket.Client`, and the pure `Http.Engine` decides every wire outcome.

## Scope

The adapter carries both `http` and verified `https`. `TransportStd.exchange` resolves the request's
authority, connects a client socket, writes the request head and body, and returns a live
`TransportStd.Exchange`. For `https`, it first establishes the shared `Tls.Session`, verifies the
peer's certificate, and checks the negotiated ALPN protocol before writing any request bytes.
`TransportStd.nextEvent` delivers the response head, body chunks, trailers, and completion in the
order the engine emits them.

The response body is streamed rather than assembled. Each `Event.body` contains one nonempty chunk
as the transport delivered it; a caller that needs a whole body accumulates it itself.

## Requirements

The package depends on the root `http` package and pins the shared TLS session to its release tag:

```lean
require http from "../.."
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.1.0"
```

The `sc_tls` dependency provides the shared session and its OpenSSL bridge. TLS verification is
always enabled; a caller can add a CA file to the platform trust store through `Config.tlsCaFile`.

## API

| Entry point | Purpose |
| --- | --- |
| `exchange : Config → Request → IO (Except Error Exchange)` | Resolve, connect, perform the verified TLS handshake for `https`, and write the request before returning the live exchange. |
| `nextEvent : Exchange → IO (Except Error (Option Event))` | Pull the next response increment; `none` after completion or terminal failure. |
| `Event` | `.head ResponseHead`, `.body ByteArray`, `.trailers (Array Header)`, or `.complete`. |
| `Config` | `limits`, `recvChunkSize`, `deadline`, `connectTimeout`, `cancel`, `tlsCaFile`, and `tlsAlpn`. |
| `Error` | Typed URL, resolve, connect, send, receive, TLS, ALPN, deadline, cancellation, and engine protocol failures. |
| `Cancel.new` / `Cancel.signal` | Create a one-shot cancellation handle and signal it from another task or thread. |

`Config.deadline` is an optional absolute `Std.Time.Millisecond.Offset` measured from the start of
`exchange` or, on a reused carrier, from the start of `Connection.start`. A parked read waits only
for the remaining time; the deadline is not restarted for each read. `Config.connectTimeout` is an optional absolute budget, measured from the start of `exchange`
or `connect`, for establishing the carrier: name resolution and every resolved-address TCP connect
attempt share this one budget rather than restarting it per attempt. It stops applying once a TCP
connection exists, so the TLS handshake, request writes, and response reads are governed by
`deadline` alone. A setup operation that has not finished by the effective bound — the earlier of
`connectTimeout` and the exchange deadline — returns the typed `Error.deadlineExpired`. With
`connectTimeout` unset, the exchange deadline is that bound. `Config.cancel` is an optional `Cancel`
handle, initially unsignalled. Calling `Cancel.signal token` is idempotent.

For HTTPS, `tlsCaFile` adds a CA file to the platform trust roots; when it is `none`, only the
platform roots are used. Verification cannot be disabled. `tlsAlpn` offers protocols in preference
order. An empty array offers no ALPN extension; no selection is treated as HTTP/1.1. If the peer
selects a protocol other than `http/1.1`, the exchange returns the typed `Error.alpnMismatch`
without writing the HTTP request.

The TLS pump drains session output after every operation and resumes a short plaintext write at the
accepted offset. It passes transport EOF once through `Tls.Session.inputEof`. During response
reading, peer `close_notify` is a clean TLS end; TCP EOF without that alert is
`Error.tls .truncated`. If EOF arrives while a request write waits for input, a clean
`close_notify` returns a typed send failure because the request cannot be completed; bare TCP EOF
remains `Error.tls .truncated`.

TLS failures retain their `Tls.Error` value in `Error.tls` (for example an untrusted CA, hostname
mismatch, or `truncated` stream). Deadline and cancellation failures are `Error.deadlineExpired`
and `Error.cancelled`; wire/decoder failures remain `Error.protocolFailed`. Once `exchange` returns
an `Exchange`, a response-path failure is returned once and every later pull returns `.ok none`.
An initial request-send failure is returned by `exchange` before an `Exchange` exists.

## Streaming and event order

The engine emits the final response head first, then body chunks, the trailer section, and
`.complete`. It does not retain the response body; it retains only the unfinished head or trailer
line it is reading, within `Config.limits`. A caller that needs a whole body accumulates it itself.

One `Exchange` has one consumer: pull events sequentially. The engine state and socket are
single-owner values, so two concurrent `nextEvent` calls on one exchange would race them.

## Deadlines and cancellation limits

A parked read races `Std.Async.TCP.Socket.Client.recvSelector` against the remaining deadline and
the caller's cancellation selector. If either signal wins, it is fed to `Http.Engine.step` as
`.deadline` or `.cancel`; the engine stops the exchange and the adapter returns the corresponding
typed error. The same signals are checked at phase boundaries, including after name resolution,
between resolved-address connection attempts, after connect, before writes, and between reads.

If either `Config.connectTimeout` or the exchange deadline is set, the earlier of the set bounds
limits the caller's wait for carrier setup. Cancellation is observed only at phase boundaries and
does not independently bound an in-flight lookup or connect. `exchange` and `connect` race name
resolution and each TCP connect attempt against that limit, and report the typed
`Error.deadlineExpired` when it passes.
`Std.Async` has no selector for `DNS.getAddrInfo` or TCP connect and no close for a client socket,
so a lookup or connect already in flight continues after the caller has the failure and retains its
own resources until it completes. Its eventual result is not adopted, and a completion observed at
or after the bound is reported as `Error.deadlineExpired` rather than a connect or resolve failure.
The connect budget ends at the TCP connection and does not cover the TLS handshake, request writes,
or response reads.

Socket writes use an API with no selector for cancelling that operation, so a write already in
progress can outlast a deadline or cancellation signal; the signal is observed at the next phase
boundary after control returns. Parked socket reads are cancellable and are not subject to this
limitation.

`Std.Async` also exposes no close operation for a client socket. Plain HTTP asks the peer to close
the one-request connection; the adapter cannot eagerly close its socket handle. For HTTPS, the
adapter calls `Tls.Session.shutdown`, sends the resulting `close_notify`, and frees the TLS session
when the exchange reaches a terminal event. A close failure is available through
`Exchange.closeError?` and does not replace the response outcome.

Pull through completion or a terminal failure to release the TLS session. If a caller abandons a
live exchange without pulling it to a terminal event, the adapter has no explicit socket-close or
exchange-abort operation; the TLS session and socket are not eagerly released.

## Build and check

Run the commands through the repository flake. From the repository root, compile both package-local
HTTP peers and build the package:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  cc -O2 -std=c11 -Wall -Wextra \
    -o peer/transport-std-peer peer/peer.c &&
  cc -O2 -std=c11 -Wall -Wextra \
    -o peer/transport-std-runtime-peer peer/runtime-peer.c &&
  lake build
'
```

`lake build` elaborates the library and both check executables; it does not run the checks. Run the
HTTP and runtime checks separately:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  lake exe transport-std-check
'

nix develop "path:$PWD" -c bash -c '
  cd packages/transport-std &&
  lake exe transport-std-runtime-check
'
```

With the local peer present, `transport-std-check` prints one `PASS` or `FAIL` line per case; it
lists all failed checks in that case's `FAIL` line. The executable exits nonzero if any case fails.

The base and runtime HTTP peers are package-local and bind only to `127.0.0.1`. The base check
covers response framing, request echo, HEAD, the peer-observed single `Connection: close` field,
and terminal receive failure. The runtime check covers deadlines, cancellation, a phase-boundary
signal, TLS request/response streaming, clean `close_notify`, truncated TLS input, and an untrusted
certificate. It compiles the pinned dependency's shared TLS peer on loopback and generates temporary localhost
certificates; `cc` and `openssl` must be on `PATH`. No public network is used.

Override the base HTTP peer with the first argument or `TRANSPORT_STD_PEER`. The runtime peer can
be overridden with its first argument or `TRANSPORT_STD_RUNTIME_PEER`; its second argument or
`SC_TLS_BRIDGE_PEER_C` selects the shared TLS peer source. The runtime check removes its temporary
TLS bridge peer binary and certificate material when it finishes.

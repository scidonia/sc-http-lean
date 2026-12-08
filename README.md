# sc-http-lean

An HTTP/1.1 client library for Lean 4 with a runtime-agnostic core and separate transport
backends.

The core models requests and responses, encodes and decodes HTTP/1.1, drives one exchange as a
pure state machine, and decides retry, redirect and connection-reuse policy. It imports no runtime
adapter, invokes no `IO` action in its pure modules, reads no clock, and opens no socket. The
effects belong to adapters that ship as their own packages: `packages/transport-std` carries an
exchange over `Std.Async`, and `packages/transport-leanin` carries one over LeanIn's TCP carrier.
RFC 6455 WebSocket clients for both native backends ship in `packages/websocket-std` and
`packages/websocket-leanin`.

The core types, codecs and engine are shared, so the same client behaviour is available on either
runtime. Choosing a backend changes who owns the socket, the clock, cancellation and the TLS
session, not what the library sends or accepts.

The package is the home of `Http.Method`, `Http.Status`, `Http.Header`, `Http.Url`, `Http.Request`,
`Http.Response`, and the exchange stream types. `scidonia-cloud-lean` consumes this package for its
client rather than defining a second model.

## The core and its backends

The root `http` package is the runtime-agnostic core. Its dependency manifest is empty, and its
import closure contains neither `LeanIn` nor `Std.Async`.

| Package | Runtime | Role |
| --- | --- | --- |
| root `http` | none | HTTP values, wire codecs, exchange engine, policy, session driver, connection pool, UTC formatting, WebSocket codecs, signing accessors |
| `packages/transport-std` | `Std.Async` | HTTP/1.1 adapter over a `Std.Async.TCP.Socket.Client`, with verified HTTPS |
| `packages/transport-leanin` | LeanIn | HTTP/1.1 adapter over a `LeanIn.Net.Tcp.Client`, with verified HTTPS |
| `packages/websocket-std` | `Std.Async` via `transport-std` | RFC 6455 client |
| `packages/websocket-leanin` | LeanIn via `transport-leanin` | RFC 6455 client |

The pure core — request and response values, the exchange engine, the wire codecs, the policy
decisions, `Http.Time`, and the WebSocket handshake and frame codecs — imports no runtime, invokes
no `IO` action, reads no clock, and opens no socket. `Http.Engine` states the boundary directly:
deadline and cancellation reach it as explicit input values, and it emits the actions a transport
must perform rather than performing them itself.

The session driver and connection pool also import no runtime adapter, but they are not pure. The
session performs its effects through the injected `Http.Session.Transport` and `Config` hooks, and
the pool synchronizes its state with `Std.Sync.Mutex` while performing carrier I/O through
`Http.Session.Pool.Carrier`. Opening a carrier, reading and writing bytes, sleeping between retries,
sampling jitter, reading a clock for idle expiry, and reporting trace events are configuration
operations the caller supplies or overrides.

### What the core contains

| Module | Contents |
| --- | --- |
| `Http.Value` | `Method`, `Status`, `Version`, `Header`, `Url`, `Query`, `Request`, `Response`, `StreamResponse`, `StreamPiece`, `BodySource` and `BodyReader`. Paths and received queries keep their wire spelling; header construction goes through checked entry points. |
| `Http.Wire` | The request-head renderer, the response-head parser, fixed-length, chunked, close-delimited and no-body framing, trailers, and typed refusals for malformed, smuggling and injection cases. `Http.Wire.Coding` is an opt-in one-shot gzip decode over a body that has already ended. |
| `Http.Engine` | The pure exchange state machine: request write actions, response head, body chunks, trailers, completion, protocol switching, and typed wire, deadline and cancellation failures. |
| `Http.Policy` | Retry (attempt budget, idempotence, jitter), redirect (method and body rewriting, cross-origin credential stripping, hop limit) and connection reuse (version, `Connection` tokens, body state). |
| `Http.Session` | The session driver over an injected transport, including RFC 3986 `Location` resolution, an ordered trace, retry and redirect application, and a bounded whole-response route. |
| `Http.Session.Pool` | An origin-keyed connection pool with a per-origin idle bound, a stream route, a bounded whole-response route, and an adapter veto that can only refuse reuse. |
| `Http.Time` | Pure UTC formatting from epoch seconds as RFC 1123 IMF-fixdate, ISO 8601 basic date-time, or ISO 8601 basic date. It reads no clock. |
| `Http.WebSocket` | The pure RFC 6455 pieces: the upgrade request and `101` response check, the SHA-1 accept value, client frames, and message reassembly with byte and fragment bounds and UTF-8 validation across fragments. |

The package also supplies the primitives a signing caller needs, without implementing a signing
scheme:

- `Http.Wire.requestAuthority` returns the exact `Host` value the renderer writes, and
  `Http.Wire.requestTarget` returns the exact origin-form request target.
- `Request.headerValues` and `Response.headerValues` return every value of a field in received
  order, matched case-insensitively.
- `Query.encodedPairs` returns each query pair with its wire spelling, distinguishing an absent
  value from an explicit empty one.
- `Header.of?`, `Header.ofText?`, `Header.ofValid` and `Header.textValue?` are the checked
  construction and decoding routes; a name or value that could inject a second field is a typed
  refusal.

## Transport backends

### `packages/transport-std`

The adapter over `Std.Async`. One exchange runs over one `Std.Async.TCP.Socket.Client`, while the
shared engine decides every wire outcome and the adapter owns the socket, deadline, cancellation and
TLS session.

- `exchange` resolves and connects, performs the verified TLS handshake for `https`, writes the
  request, and returns a live `Exchange`.
- `nextEvent` streams `Event.head`, `Event.body`, `Event.trailers` and `Event.complete` in engine
  order. The body is never assembled by the adapter.
- `openExchange` returns before a source-backed request body is first pulled, for peers that answer
  before the request body completes.
- `Config` carries the engine limits, read size, exchange deadline, connect timeout, cancellation
  handle, CA file, optional client certificate and key PEM paths, an opt-in TLS 1.3 post-handshake
  authentication flag (default `false`), and ALPN offer. Certificate verification cannot be
  disabled. The client identity is supplied as a pair: with neither path the TLS session keeps its
  server-only behaviour, and with only one it is refused as a typed TLS setup error. A peer that
  requests the identity decides whether to trust it. The post-handshake flag is forwarded to the
  shared session: it covers only a peer that requests the identity after it has received the
  application request data, and a before-data request is not promised. Acceptance there is a TLS
  result, not an HTTP response, parsed body, or verified client subject. The one-shot `exchange`
  route accepts `http/1.1` and, when `tlsAlpn` offers it, `h2`; its `h2` path carries one stream and
  does not multiplex. The `openExchange`, `connect`, and pooled HTTP/1.1 carrier APIs accept only
  `http/1.1` or no ALPN selection.
- The module `TransportStd.Pool` exposes `pooledCarrier` and `pooledPool` for the shared pool.

`Std.Async` has no eager close for a client socket, so the adapter's close is a best-effort TLS
`close_notify` and socket write-half shutdown; the handle itself remains for runtime finalization.

### `packages/transport-leanin`

The adapter over LeanIn's TCP carrier. One exchange runs over one `LeanIn.Net.Tcp.Client`, and an
`https` exchange drives a `Tls.Session` over the same carrier.

- `openStream` resolves and connects, writes the request, and returns a `Stream` once the final
  response head has arrived. `Stream.read?` delivers body pieces and the trailer section.
- `openExchange` returns before a source-backed request body is first pulled, and `Exchange.nextEvent`
  streams the head followed by pieces.
- The caller supplies `Controls`: runtime hooks, a clock, a stop token, a relative per-read
  `readDeadline`, and an absolute `deadlineAt`. A stop and an expired bound reach the engine as its
  distinct cancellation and deadline inputs.
- TLS verification is always on. The ALPN offer preserves the caller's order, and only no selection
  or `http/1.1` is accepted.
- `TransportLeanin.ReadSignal`, in `TransportLeanin/Refinement.lean`, is the refinement seam between
  carrier observations and engine inputs and imports only the pure HTTP package.
- The module `TransportLeanin.Pool` exposes `pooledCarrier` and `pooledPool` for the shared pool.
  Both take a caller-supplied `LeanIn.Runtime.Io.CarrierLoop` and submit every carrier operation
  with `Runtime.runOn` on that loop; the loop must come from `Runtime.withCarrierLoop` on the
  calling thread, and the pool and its carriers must not outlive that continuation.

### WebSocket clients

Both native backends have an RFC 6455 client. Each accepts `ws://` and `wss://` (`wss` uses the
carrier's verified TLS), writes the upgrade request, accepts only a validated `101` with the correct
`Upgrade`, `Connection` and `Sec-WebSocket-Accept` fields, and takes over the still-open carrier
together with any bytes already read after the response head.

Both clients send masked text and binary frames, answer ping with pong, reassemble fragmented
messages, validate UTF-8 over the joined text, enforce `maxMessageBytes` (1 MiB by default) and
`maxMessageFragments` (65536 by default) from each frame's header before awaiting its payload, and
perform a close handshake.

- `packages/websocket-std` exposes `WebSocketStd.connect`, `sendText`, `sendBinary`, `receive?` and
  `close`. `connect` reports the failed phase — `.setup`, `.tlsHandshake` or `.httpUpgrade` — and
  `Config.readDeadline` bounds each post-takeover read while `Config.closeTimeout` (5 seconds by
  default) bounds the close handshake. The upgraded connection is never pooled.
- `packages/websocket-leanin` exposes `WebSocketLeanin.connect`, which takes the carrier's
  `Controls`, plus `sendText`, `sendBinary`, `receive?`, `receiveWith?` and `close`. `receiveWith?`
  applies a per-receive stop token and relative deadline; the client holds no timer or clock of its
  own.

## Using the library

Import the core modules you need from an ordinary Lean file. The library's sources are ordinary,
non-module files: a file with a `module` header cannot import them, and importing the root `Http`
module is refused the same way as importing `Http.WebSocket.Handshake`. Keep the importing file
ordinary.

```lean
import Http.Value
import Http.Wire.Head

open Http

def request : Request :=
  { method := .get
    url := { scheme := "https", host := "example.com", path := "/status" } }

def renderedHead : Except Http.Wire.WireError ByteArray :=
  Http.Wire.renderRequestHead request
```

To carry an exchange, use a backend package: `import TransportStd` and call
`TransportStd.exchange`, or `import TransportLeanin` and call `TransportLeanin.openStream` or
`TransportLeanin.openExchange`. The package READMEs document their configuration and event
surfaces.

## Scope and limitations

- The native adapters speak HTTP/1.1; gRPC is not implemented.
- Proxy `CONNECT`, cookie jars and S3 request signing are out of scope.
- The library does not negotiate content coding: it does not send `Accept-Encoding` or select a
  coding automatically. A caller that advertises gzip can decode a complete response body through
  `Http.Wire.Coding`.
- The legacy whole-response routes are unbounded. `Pool.sendBounded` and the session's bounded
  entry points enforce a finite assembled-body limit (1 MiB by default) and refuse rather than fall
  back when a carrier cannot enforce it.
- `Std.Async` offers no full client-socket close, so the `transport-std` and `websocket-std` close
  paths are best effort on the carrier handle, as described above.

## Build and checks

The toolchain is pinned by `lean-toolchain` to Lean 4.35.0, and the flake provides that official
release together with a C compiler, curl, OpenSSL and libuv:

```bash
nix develop "path:$PWD" -c lake build
```

`lake build` builds the `Http` library, the default target. Each adapter package builds separately
from its directory. The conformance suite is its own package and drives the pure engine and policy
cases plus the `std` and `leanin` public routes and the WebSocket cases:

```bash
nix develop "path:$PWD" -c bash -c 'cd tests/suite && lake build && lake exe http-suite'
```

Each adapter package documents its own build and check command, including the loopback peers and
the `cc`/`openssl` requirements:

- [transport-std](packages/transport-std/README.md)
- [transport-leanin](packages/transport-leanin/README.md)
- [websocket-std](packages/websocket-std/README.md)

The root package has no dependencies. The native adapters pin the shared TLS session `sc_tls` at
`v0.6.0`; `transport-leanin` and `websocket-leanin` pin LeanIn at `v0.9.1` (`b365502`). No tracked
source imports a `LeanIn.Net.WebSocket` module; the WebSocket clients and handshake encode through
the core `Http.WebSocket.Base64.encode`. The `leanin` package requirement remains for the TCP
carrier and runtime. The library is Apache-2.0; see `LICENSE` and `NOTICE`.

# transport-leanin

The HTTP/1.1 adapter over LeanIn's TCP carrier and the shared TLS session. One exchange runs over
one `LeanIn.Net.Tcp.Client`; the pure `Http.Engine` decides every wire outcome, and an `https`
exchange drives a `Tls.Session` over that same carrier.

## Requirements

The package depends on the root `http` package and two pinned runtime dependencies:

```lean
require http from "../.."
require leanin from git "https://github.com/scidonia/leanin"@"be15e0f69ca6d922a05db50e3168d77bb2f314ba"
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.1.0"
```

The root dev shell provides the pinned toolchain, `libuv`, OpenSSL, and the C compiler the linked
check executable needs. LeanIn is the immutable commit
`be15e0f69ca6d922a05db50e3168d77bb2f314ba`, not the `v0.6.0` tag: that tag predates
`LeanIn.Net.Tcp` and `LeanIn.Net.Transport`, which this adapter imports.

## API

| Entry point | Purpose |
| --- | --- |
| `openStream : Config → Request → Controls → Task.EAsync Error Stream` | Resolve and connect the request's authority, write the request, and return after the final response head. |
| `Stream.response : Http.StreamResponse` | The final head, available before any body byte. |
| `Stream.read? : Stream → Task.EAsync Error (Option Http.StreamPiece)` | Pull one body chunk or the trailer section; `none` after completion. |
| `Stream.close : Stream → Task.EAsync Error Unit` | Release the carrier early. Idempotent. |
| `Config` | The engine's `Limits`, the TLS plaintext read size, the connect timeout, the TLS trust anchor (`caFile`), and the ALPN offer. |
| `Controls` | The caller's runtime `hooks` and `clock`, its stop token, and the relative `readDeadline` bound for each carrier read. `Controls.withoutStop hooks clock` makes a never-set token with no read bound. |
| `Error` | URL/scheme refusals, resolve/connect/send/receive failures, a typed `Tls.Error`, an unsupported negotiated ALPN, an invalid TLS read geometry, the engine's typed `Failure`, and cleanup failure. |

`Stream.read?` delivers `Http.StreamPiece.data` and `Http.StreamPiece.trailers` in engine order. The
body is never assembled here: each data piece is one chunk as the engine emitted it. The trailer
section is delivered once, including an empty one, and completion follows as `none`.

## Carrier and engine

`Engine.start` renders the request head and body. The adapter writes those once, then feeds every
received plaintext byte to `Engine.step` as `.received`. The head is delivered before body bytes,
so `openStream` returns at the head and the caller pulls the rest.

Every carrier read runs on the caller's `Controls.hooks` and `Controls.clock`, and its bound is the
relative `Controls.readDeadline` handed to `LeanIn.Net.Tcp.recv?`. The carrier's stop and read-bound
signals are separate engine inputs: a stop becomes `.cancel`, an expired bound becomes `.deadline`,
and a clean end becomes `.endOfInput`. A cancellation and an expired bound are therefore distinct
`Http.Engine.Failure` values, and neither is ever reported as an end of input.

## TLS

`https` creates a `Tls.Session` for the URL's host. Verification has no off switch: the session
checks the chain against the platform store plus `Config.caFile`, checks the peer name against
the URL host, and requires TLS 1.2 or later. A refused setup, chain, name, or protocol is
`Error.tlsFailed`; a missing or unreadable trust anchor is the same class.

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

## Cancellation limits

The cancelable read is `LeanIn.Net.Tcp.Client.recv?`, so a stop or an expired read bound ends a
parked response read without consuming buffered bytes. The bound is per read: time an exchange
spends outside a carrier read does not count against the next read. The TCP connect is not raced
against the stop token or bound, and neither is a plain request write or the transport write of
TLS ciphertext. A TLS request write can still need more protocol input; that carrier read uses the
caller's `Controls`, so a stop or expired bound can end it while the write is in progress. During
response pumping, these signals pass through `ReadSignal.toEngineInput` as engine `.cancel` or
`.deadline`. During the TLS handshake or a TLS write's protocol-input read, the same signal is
returned directly as `.protocolFailed .cancelled` or `.protocolFailed .deadlineExpired`. A terminal
response-read failure triggers best-effort carrier cleanup; caller-initiated `Stream.close` awaits
the carrier close and is idempotent.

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

Run the build and check from the repository root through the root dev shell. The artifacts
directory holds the peer binary and copies of the tracked certificate fixtures, so a run never
builds into the package tree:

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
  lake build &&
  lake build transport-leanin-check &&
  lake exe transport-leanin-check "$ARTIFACTS/transport-leanin-peer" "$ARTIFACTS/certificates"'
```

The committed fixtures under `peer/fixtures/` are the TLS material: `ca.crt` is the authority the
verified-success case trusts, `server.crt` and `server.key` are a leaf for the DNS name
`localhost` issued by it, and `untrusted.crt` is a different authority used as the trust-refusal
case's anchor. Their validity is fixed (2020-01-01 through 2049-12-31), so a run depends on no
clock-relative certificate creation; the check copies the four files into its artifact directory.

The peer binds `127.0.0.1` on an ephemeral port, prints `PORT <n>`, and serves one connection.
Plain modes are `normal`, `chunked`, `close`, `hold`, and `stall`; TLS modes are `tls`, `tls-close`,
`tls-truncated`, `tls-stall`, `tls-alpn-h1`, `tls-alpn-h2`, and `tls-alpn-first`; the latter
selects the first protocol supported by the peer in the client offer. All TLS modes take
`--cert <dir>/server.crt --key <dir>/server.key`. The stall modes print one `READY` line after the
request is fully received, and the ALPN modes report `REQUEST` or `NO_REQUEST` for what their
decrypted channel saw.

The check executable is `transport-leanin-check`, with its root module under `check/`. It is not a
default target, so a plain `lake build` does not require the driver source; build it by name once
its driver is present. The peer and certificate directory are the first two arguments, or
`TRANSPORT_LEANIN_PEER` and `TRANSPORT_LEANIN_CERTIFICATES`; both must name the artifact copies,
never a generated path in the package tree.

The package's checks stay here; the repository conformance suite does not collect them.

## Scope

One request per connection. HTTP/2, HPACK, gRPC, proxy CONNECT, cookie jars, and compression
negotiation are out of scope. `Accept-Encoding` is not sent and no decoding is performed.

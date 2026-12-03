# sc-http-lean

This package is being built as a runtime-free HTTP/1.1 client foundation for Lean 4. Its design
target is a library of HTTP values and wire codecs, a pure exchange engine, policy decisions, and
adapters that carry exchanges over sockets owned by each runtime; this scaffold does not yet
implement those capabilities.

The package is intended to be the home of `Http.Method`, `Http.Status`, `Http.Header`, `Http.Url`,
`Http.Request`, `Http.Response`, and the stream type. `scidonia-cloud-lean` will depend on this
package for its client rather than defining a second model. The planned HTTPS adapter will use
TLS from `sc-tls-lean`, driving a `Tls.Session` over the socket it already owns.

## Status

The library is delivered: request and response values with percent-encoding and header
validation; the HTTP/1.1 head and body codecs, with the smuggling and injection cases refused;
a pure exchange engine; the retry, redirect and reuse policy; a session that applies those
decisions with RFC 3986 `Location` resolution and an ordered trace; a pool that reuses
connections by origin; and three transports over the shared engine — `Std.Async` TCP,
LeanIn's carrier, and the `curl` process — each with its own package and check. A conformance
suite drives the same cases across them.

A WebSocket client over the LeanIn carrier lives in `packages/websocket-leanin`: it upgrades
`ws://` or `wss://` through the native transport, takes the open carrier and its prefetched
bytes from the engine's switching-protocols outcome, and then reassembles text and binary
messages under byte and fragment bounds with UTF-8 validated across fragments, answers ping,
performs a bounded close, and lets a stop or deadline cancel only a parked read. The handshake
and frame codecs are pure under `Http/WebSocket`, and the request renderer gained the upgrade
mode that writes `Connection: Upgrade`.

## Design target

- The wire codecs and exchange engine are pure; an adapter owns the socket, the clock,
  cancellation and the TLS session.
- A pool reuses a connection by origin only when the response framing, the peer's `Connection`
  and the reuse decision agree, and the transport may only veto; a request carrying
  `Connection: close` is never reused.
- The client does not yet negotiate compression: it does not send `Accept-Encoding` or decode
  compressed bodies.

## Non-goals

- HTTP/2 framing and HPACK.
- gRPC.
- S3 request signing.
- Compression.
- Proxy `CONNECT` and cookie jars.

## Build

The toolchain is pinned by `lean-toolchain` and provided by the flake:

```bash
nix develop "path:$PWD" -c lake build
```

`lake build` builds the `Http` library, which is the default target. See `AGENTS.md` for the
repository's test decisions, including the distinction between compilation and behavior
evidence.

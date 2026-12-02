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

This tree is the package scaffold. The `Http` library's root module imports nothing and defines
no values yet, and the conformance executable `http-contract` is declared with its sources
arriving later, so there is no runnable client here.

## Design target

- The wire codecs and exchange engine will be pure; an adapter will own the socket, the clock,
  cancellation and the TLS session.
- The initial milestone is one request per connection. Reuse will be a policy decision the engine
  and adapter report; connection pooling is not planned.
- The client will not negotiate compression: it will not send `Accept-Encoding` or decode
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

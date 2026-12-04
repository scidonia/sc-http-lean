# sc-http-lean

A runtime-free HTTP/1.1 client library for Lean 4: HTTP values and wire codecs, a pure
exchange engine, retry and redirect policy, a session that applies those decisions, a pool
that reuses connections, and adapters that carry exchanges over sockets owned by each
runtime.

The package is the home of `Http.Method`, `Http.Status`, `Http.Header`, `Http.Url`,
`Http.Request`, `Http.Response`, and the exchange stream types. `scidonia-cloud-lean`
depends on it for its client rather than defining a second model. The HTTPS transports use
TLS from `sc-tls-lean`, driving a `Tls.Session` over the socket they already own.

## Status

The library is delivered: request and response values with percent-encoding and header
validation; the HTTP/1.1 head and body codecs, with the smuggling and injection cases refused;
a pure exchange engine; the retry, redirect and reuse policy; a session that applies those
decisions with RFC 3986 `Location` resolution and an ordered trace; a pool that reuses
connections by origin; and three transports over the shared engine — `Std.Async` TCP,
LeanIn's carrier, and the `curl` process — each with its own package and check. A conformance
suite drives the same cases across them. The `curl` transport is deprecated and frozen: it is
scheduled for removal once a native HTTP/2 client exists.

A WebSocket client over the LeanIn carrier lives in `packages/websocket-leanin`: it upgrades
`ws://` or `wss://` through the native transport, takes the open carrier and its prefetched
bytes from the engine's switching-protocols outcome, and then reassembles text and binary
messages under byte and fragment bounds with UTF-8 validated across fragments, answers ping,
performs a bounded close, and lets a stop or deadline cancel only a parked read. The handshake
and frame codecs are pure under `Http/WebSocket`, and the request renderer gained the upgrade
mode that writes `Connection: Upgrade`.

## Consuming the library

The library's source files are ordinary, non-module Lean files: none carries a `module` header.
A consumer imports them from an ordinary file as well.

A Lean file with a `module` header cannot import them. A `module` file that imports
`Http.WebSocket.Handshake` is refused with the compiler's exact message:

```text
cannot import non-`module` Http.WebSocket.Handshake from `module`
```

The root module `Http` is refused the same way. Keep the file that imports this library ordinary:
do not add a `module` header to it.

A wrapper does not bridge the boundary. A facade written as an ordinary file is a non-module
import too, so a `module` file is refused when it imports the facade, with the same message
naming it. The existing `TransportStd` adapter facade is refused with:

```text
cannot import non-`module` TransportStd from `module`
```

Writing the facade as a `module` file does not help, because that file then cannot import the
library it wraps. The supported consumer layout is an ordinary file that imports the modules it
needs:

```lean
import Http.Value
import Http.WebSocket.Handshake
```

## Design target

- The wire codecs and exchange engine are pure; an adapter owns the socket, the clock,
  cancellation and the TLS session.
- A pool reuses a connection by origin only when the response framing, the peer's `Connection`
  and the reuse decision agree, and the transport may only veto; a request carrying
  `Connection: close` is never reused.
- The client does not yet negotiate compression: it does not send `Accept-Encoding` or decode
  compressed bodies.

## Canonical request construction

A caller that signs a request builds its canonical description from the public API. This package
supplies the primitives and implements no signing scheme; S3 request signing is a non-goal.

- `Http.Wire.requestAuthority url` is the exact `Host` value the request renderer writes: the
  bracketed host text plus the decimal port when the URL carries one.
  `Http.Wire.requestTarget url` is the exact origin-form target: the empty path as `/` followed
  by the query's received or constructed spelling. `renderRequestHead` computes both through
  these accessors, so a value read here is the value the head writes; the renderer still refuses
  a target it cannot write as a request line.
- `Request.headerValues request name` (and the `Response` counterpart) matches the field name
  case-insensitively and returns every value in the order the message carried it, which is wire
  order. RFC 9110 §§5.2–5.3 combines a list-valued field by appending those values in received
  order, separated by a comma and a space. The definition of the field decides whether it is a
  list: `Set-Cookie` and a singleton field are not combined. This package exposes the ordered
  values rather than a combiner because it cannot tell a list-valued field from a singleton.
- `Query.encodedPairs query` returns each pair with the spelling it has on the wire, in order.
  A constructed pair is `(encodedName, some encodedValue)` because `Query.params` renders the
  `=`. A received item is split at its first `=`: `flag` is `("flag", none)` while `flag=` is
  `("flag", some "")`, so a signature input can distinguish an absent value from an explicit
  empty one, and `a=b=c` is `("a", some "b=c")`. Percent escapes and `+` are kept exactly as
  received.
- `Header.of?` validates a name and a raw octet carrier. `Header.ofText?` encodes a UTF-8 text
  value into that carrier and validates the bytes, and `Header.textValue?` decodes a carrier back
  to text when it is valid UTF-8. A name or value that could inject a second field is refused
  with a typed `HeaderError`.

A builder whose literal pairs are already known valid can use the checked-construction pattern:
`Header.ofValid` takes a proof that the name and value pass the same check, and `by decide`
closes that proof in the kernel. Dynamic input still goes through `Header.of?` or
`Header.ofText?`. The following definition is compiled by `tests/wire/Check.lean`:

```lean
def traceHeaders : Array Header :=
  #[Header.ofValid "X-Trace" "kept" (by decide),
    Header.ofValid "X-Mode" "raw" (by decide)]
```

## Non-goals

- S3 request signing.
- Compression.
- Proxy `CONNECT` and cookie jars.

## Later

- A native HTTP/2 client — framing, HPACK and multiplexing over the shared values and engine
  shape, with conformance rows of its own. It replaces the deprecated `curl` transport, and it
  is the base for gRPC.
- gRPC over that client.

## Build

The toolchain is pinned by `lean-toolchain` and provided by the flake:

```bash
nix develop "path:$PWD" -c lake build
```

`lake build` builds the `Http` library, which is the default target. See `AGENTS.md` for the
repository's test decisions, including the distinction between compilation and behavior
evidence.

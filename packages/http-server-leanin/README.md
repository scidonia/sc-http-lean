# http-server-leanin

The HTTP/1.1 server adapter over LeanIn's runtime. It drives `LeanIn.Runtime.Listener` and
`LeanIn.Runtime.Conn` on a caller-owned `Runtime.withCarrierLoop` loop, serves the shared `Http`
core's streaming handler interface through three package-local routes, and ships two
`Std.Http`-shaped compatibility routes. The three core routes parse request heads and frame request
bodies through the shared `Http.H1` and `Http.Wire` code; the compatibility routes run LeanIn's
pinned H1 machine with the request and response types `Std.Http` defines.

## Requirements

The package is its own Lake workspace. It requires the root `http` package, the existing LeanIn
client adapter for its pool and carrier types, and LeanIn directly at the `v0.9.2` release tag:

```lean
require http from "../.."
require «transport-leanin» from "../transport-leanin"
require leanin from git "https://github.com/scidonia/leanin"@"v0.9.2"
```

The manifest records that tag as `10f532b`; the workspace's `sc_tls` entry stays at `v0.6.0`,
inherited through `transport-leanin`. The root `http` package has no dependencies and does not
require this package, so the build runs from the package directory. The root dev shell provides the
pinned toolchain, `libuv`, and OpenSSL the linked check executables need.

## Routes

`import HttpServerLeanin` brings in the context and all five routes.

| Entry point | Route |
| --- | --- |
| `HttpServerLeanin.serve` | Executor-local route. Each accepted connection is started with `Task.Async.spawn` on the accepting worker's route; the handler is an `Http.Server.Handler (ServerContext cap)` that pulls a live request `BodyReader` and returns a response whose optional `BodySource` the route streams head-first. |
| `HttpServerLeanin.serveUpgrade` | Executor-local route that may hand a connection over. It runs the same accepted-connection path as `serve`, with the handler an `Http.Server.UpgradeHandler (ServerContext cap) (UpgradeChannel cap)` whose result is an ordinary response or a `Handover`. An ordinary response is written exactly as `serve` writes it; a valid handover leaves the HTTP request loop for that connection. The required `onRefusal : HandoverRefusal → IO Unit` receives every refused handover. |
| `HttpServerLeanin.serveShared` | Shared-scheduled route. Each accepted connection is injected into the caller's executor with `Runtime.spawnShared`; the handler is a `HttpServerLeanin.SharedHandler`, the complete request body is read before dispatch and handed over as a `BodyReader`, and the handler's response body is drained before the head declares its size. |
| `HttpServerLeanin.StdHandler.serve` | `Std.Http`-shaped streaming route. The handler has the `Std.Http.Server` request and response shape, and its `onContinue` decides `100-continue`; request head, framing, keep-alive, and interim decisions stay with the pinned H1 streaming driver, and a generated `Date` is added when the response carries none. |
| `HttpServerLeanin.Compat.serve` | Buffered stock-handler route. It serves a `Std.Http.Server.Handler σ` value after the whole request body has been read, generates no `Date`, and never consults the stock `onContinue` or `onFailure` hooks. |

Every route serves the `LeanIn.Runtime.Listener` the caller binds, accepts until the caller's
executor reports stopping, and then drains the connections already in flight.

The three core routes answer a request whose framing fields they cannot process before the handler
runs. A malformed, non-decimal, or duplicated `Content-Length`, a `Content-Length` together with
`Transfer-Encoding`, a transfer-coding list that does not end in `chunked`, or a `chunked` coding
before the final one is `400`; a final `chunked` behind a coding this server does not decode is
`501`; and each refusal closes the connection. The core routes refuse an informational status
returned as an ordinary response before any response byte is written; the only switching-protocols
head they write is a `serveUpgrade` handover.

The three core routes reuse the connection for the next request when the request and the response
are both HTTP/1.1 and neither names `Connection: close`; any other ordinary exchange ends the
connection after its response. A connection a `serveUpgrade` handover took over never returns to
the HTTP request loop.

`serve` keeps its `Http.Server.Handler` signature and runs this same executor-local path through
`Http.Server.Handler.asUpgrade`, so it never hands a connection over: an ordinary `101` response it
returns is refused before any response byte rather than becoming an implicit upgrade.

A `serveUpgrade` handover is refused before any response byte when its status is not `101`, when a
`101` declares a body source or contains a case-insensitive `Content-Length` or `Transfer-Encoding`
field, or when the request's framing is anything but absent or a zero-length fixed count. The
route passes the typed `HandoverRefusal` — `statusNotSwitching`, `responseCarriesBody`,
`responseCarriesForbiddenFraming`, or `requestCarriesEntity` — to the required `onRefusal`, closes
only that connection without a response, and keeps serving other connections. Such response fields
are refused, not removed or rewritten. A handover is admitted only over a request that announces no
entity octets: unframed, or `Content-Length: 0`. A nonzero fixed length and every chunked framing
are refused — including a chunked request whose whole wire body is only the zero-length chunk
terminator — because the route forwards raw bytes after the request head without reading HTTP body
framing.

An admitted handover writes the handler's `101` head and nothing else: the status line and every
field line, `Connection: Upgrade` included, are the handler's, and the route adds or rewrites no
field. The continuation receives the exact bytes the route had already read past the request head —
the new protocol's first bytes, not an HTTP body remainder — and an `UpgradeChannel` the route
builds over the same accepted connection; the channel's `recv` and `send` re-enter the caller's
serving loop and executor, the bridge the live request body uses. The continuation runs inside the
accepted connection's serving body, the connection closes when it returns, and no further request
head is parsed on that connection.

`RequestLimits`, the core routes' optional trailing argument, bounds `maxHeadBytes` and
`maxHeaderFields` (both defaulting to the `Http.Wire.Limits` values) and `maxBodyBytes`
(`none` by default, which leaves the body unbounded; `.some n` accepts exactly `n` decoded octets
and refuses the first one over).

A request head over the head-byte or field-count cap is answered `431`; `serveShared` also answers
`431` when a chunked trailer exceeds the field cap, before dispatch. On streaming `serve`, the
trailer cap may be crossed after dispatch, so the handler's response is suppressed and the
connection closes without a status. A head declaring a fixed body longer than the body cap is
answered `413` before the handler runs. A chunked body that crosses its cap is never answered with
the handler's response: the connection closes without a status, and the streaming route's reader
reports the cap error.

## Context and loop

`ServerContext.create loop executor poolConfig config controls` builds the context a serving loop
carries: the caller's `Runtime.withCarrierLoop` loop, the executor that drives it, and the client
pool `TransportLeanin.pooledPool` builds over exactly that pair. The constructor is private, so a
context cannot pair a loop and executor with a pool built for another one.

The caller binds the listener, builds the context, and runs a route with `LeanIn.Runtime.runOn` on
that same loop and executor, keeping the loop, executor, listener, context, and pool inside the
`withCarrierLoop` continuation. A handler reaches an upstream through `context.pool` — the
`Http.Session.Pool` over `TransportLeanin.Connection` and `TransportLeanin.Error`, with
`Http.Session.Pool.sendBounded` as the bounded whole-response route and `send` as the unbounded
one — because the pool's carriers submit every operation with `Runtime.runOn` against the serving
loop; see `../transport-leanin/README.md` for that rule.

## Std compatibility options

`StdHandler.Config` carries the pinned `H1.Limits`, a per-read `stallTimeout` (12 seconds by
default), and `date?`, the route's only `Date` source: a provider is the default and `none`
disables generation. A response body is `.bytes` or `.stream (length?) write`. A request head the
conversion cannot represent is answered `400` after `onFailure` is told, and a refused
`Expect: 100-continue` is answered `417` without running the handler. The pinned writer's response
policy is preserved: a supplied `Content-Length` is validated against the body it frames, a returned
informational status is written as the handler's answered head, and a 205 still carries its body.

`Compat.Config` carries the same `H1.Limits` and `stallTimeout` and nothing else. The machine writes
its own interim `100 Continue` while `limits.autoContinue` is true, which it is by default, so
`autoContinue := false` suppresses it. Because the body is complete before the handler runs, this
route cannot honour a refused continue, which is why the stock hooks are not consulted.

## Build and check

Run the build and the package checks from the repository root through the root dev shell. The check
executables are not default targets and take no arguments; each binds a listener on `127.0.0.1`,
drives it with a check-owned TCP client, and exits nonzero after printing its pass or fail summary
line. No external network, external peer process, or fixture file is involved; `lake` may fetch the
pinned LeanIn and `sc_tls` dependencies on first use, so the build is not necessarily offline.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build &&
  for n in 3 4 5 6 7 8 9 10 11; do
    lake build "http-server-leanin-c$n-check" &&
    lake exe "http-server-leanin-c$n-check" || exit 1
  done &&
  for n in w2-upgrade-contract sse-websocket-interleaving-contract; do
    lake build "http-server-leanin-$n" &&
    lake exe "http-server-leanin-$n" || exit 1
  done'
```

| Target | What it checks |
| --- | --- |
| `http-server-leanin-c3-check` | `serve` forwards its handler's status and body source over a caller-owned listener and loop. |
| `http-server-leanin-c4-check` | `serveShared` does the same on the shared-scheduled route, including its status and informational-refusal policy. |
| `http-server-leanin-c5-check` | A served handler calls the context's own pool against a route on the same loop and returns the upstream response. |
| `http-server-leanin-c6-check` | Live request and response bodies, response framing, and refusal before commitment on the executor-local route. |
| `http-server-leanin-c7-check` | Sequential HTTP/1.1 exchanges on one connection through `serve` and `serveShared`, with an explicit close ending reuse. |
| `http-server-leanin-c8-check` | `serve` and `serveShared` refuse malformed request framing before dispatch and end the connection after the refusal. |
| `http-server-leanin-c9-check` | `serve` and `serveShared` apply the caller's head-byte, field-count, fixed-body, chunked-body, and trailer-field caps. |
| `http-server-leanin-c10-check` | The `Std.Http`-shaped route: request and peer conversion, `Expect` handling, response status and body policy, known-length enforcement, failure notification. |
| `http-server-leanin-c11-check` | The buffered stock-handler route with a `Std.Http.Server.Handler` value. |
| `http-server-leanin-w2-upgrade-contract` | Check-owned contract for executor-local handover bytes, refusal paths, and bare-101 behavior. |
| `http-server-leanin-sse-websocket-interleaving-contract` | Check-owned integration contract for the W2 SSE/REST/WebSocket interleaving assertions. |

The package keeps its checks; the repository conformance suite does not collect them. The core
`Http.Server` handler and wire framing checks sit in the root workspace at `tests/server/Check.lean`
and `tests/wire/Check.lean`, not here.

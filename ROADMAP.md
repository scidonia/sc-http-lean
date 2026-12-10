# v0.16.0: LeanIn 0.10 adoption (pinned runtime and transport)

The 0.10.0 release makes LeanIn runtime/transport-centred: the `LeanIn.Net.WebSocket*` modules
leave in 0.10, while the HTTP server and TLS removals are the stated 0.11 direction (0.10 keeps
them for the 0.9.x line). Accepted connections are `PinnedConn`, outbound connections are the
owner-only `PinnedClient`, with `Task.Sync.Channel`/`Join`/`Promise` and the cancellation model. This wave
adopts it across the client and server adapters, making the server as lock-free as possible and
the client lock-free by default with an explicit shared/lockful option. No foreign close/cancel
or per-write abort exists in 0.10 (deferred to 0.11): teardown is owner-lane only and the shared
wrapper is the documented escape hatch.

## Items

### A - pins and build (Standard)
Bump the three adapter packages to `@"v0.10.0"`, regenerate the manifests, and compile. Fix the
API deltas the 0.10 runtime/transport exposes (`Runtime.Net`, `Net.Tcp`, the removed
`LeanIn.Net.WebSocket*` modules where imported). No behavior change beyond compiling against the
new line.

### B - pinned transport client (Assurance)
Move `TransportLeanin` onto `PinnedClient`: the connection handle, `connectPinned`, owner-only
recv/send/sendAll/close, multiple connections per loop. Introduce the lifecycle seam (one
package-level close/cancel function, owner-lane today, 0.11-ready) and the explicit shared
wrapper/pool option for cross-thread reuse. TLS remains ours via sc-tls-lean.

### C - server on PinnedConn (Assurance)
`serve`/`serveUpgrade` accept `PinnedConn` and run the handler, body, SSE and handover on the
owner lane; `serveShared`/`StdHandler`/`Compat` remain the documented shared/lockful surface.
C3/C4 (the per-serving-lane `Context.pool`) remain prerequisite-blocked; the pinned `serve`/`serveUpgrade` routes expose no `ServerContext` and no pool. C3-C12 preserve.

### D - WebSocket carrier (Assurance)
Rebase `websocket-leanin` on the pinned transport; keep the v0.15.0 client behavior; the
`websocket-std` path remains the std/lockful route.

### E - session/pool owner-vs-shared split (Standard)
`Http.Session`/`Http.Session.Pool` get the owner-local carrier and the shared pool option; the
pure engine and protocol values are unchanged.

### F - tests, interop, docs, backfill (Standard)
The package checks and interop suites on the pinned surfaces; AGENTS/README pins and the lock
boundary; the 0.11 backfill issue (foreign close/cancel, per-write abort); the LeanIn #104
error-surfacing check.

## Gate
The full repository suite, the three packages' checks, the interop suites, and the import
closure. A build is not behavior evidence; each item's scenarios run on the owner-lane and
shared paths it changes.

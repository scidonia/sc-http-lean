# v0.16.0: LeanIn 0.10 adoption (pinned runtime and transport)

The 0.10.0 release made LeanIn runtime/transport-centred: the `LeanIn.Net.WebSocket*` modules
left in 0.10; at that point, the HTTP server and TLS removals had been stated as the 0.11
direction (0.10 kept them for the 0.9.x line), and the three adapters were then pinned to that line.
Accepted connections were `PinnedConn`; outbound connections were the owner-only `PinnedClient`, with
`Task.Sync.Channel`/`Join`/`Promise` and the cancellation model. This wave adopted it across the
client and server adapters, making the server as lock-free as possible and the client lock-free
by default with an explicit shared/lockful option. At the time of this 0.10 plan, foreign close/cancel
and per-write abort were absent in LeanIn's 0.10 line and deferred to 0.11; teardown was owner-lane
only and the shared wrapper was the documented escape hatch.

**Current pin (0.12.0).** The three adapters pin LeanIn `v0.12.0` (`db79d5b3`) in place of the
0.11 line: it carries the concurrency runtime and the TCP carrier, declares no `sc_tls`
requirement, and ships no HTTP server and no TLS module. TLS in the adapters therefore remains
this repository's `sc_tls` `v0.6.0` session rather than LeanIn's: `transport-leanin`,
`transport-std`, and `websocket-leanin` declare it directly, and `http-server-leanin` inherits
the pin through `transport-leanin`. The `HttpServerLeanin` compatibility routes keep a
package-local driver adapted from the removed `LeanIn.Http` tree. Item A's `v0.10.1` pin below is
the delivered history of this wave, not the current target.

The 0.12 line clears the blocker this roadmap recorded for C3/C4, without this repository
adopting the new surfaces yet. `Runtime.serveShared` (#118) places admitted bodies and
accepted-`Conn` completions on the caller's worker-0 lane through `spawnCallerLane`, with carriers
active at indices 1+; the CMS1 contract proves the handler body runs on the caller's TID. That is
the capability C3/C4 need next: they are available for the next work item rather than
prerequisite-blocked. This repository's `HttpServerLeanin.serveShared` still calls
`Runtime.spawnShared` and has not integrated the new route here. Owner records are real
release/acquire atomics (#103). Cross-executor cancellation compares executor tokens in
`Pinned.cancel`/`Pinned.await`, so a same-numbered worker of a foreign executor is refused
(#68/#88/#111); the general concurrent-waiter and multi-caller surfaces remain unclaimed, and the
global `Runtime.runOn` caller-lane placement was withdrawn. Service placement across carriers is
best-effort (#117): no route selects a carrier, and fairness and per-subscription order are not
promised. Proof credibility (#114-#116) and Windows support (#60) remain deferred. A foreign
close and per-write abort are still absent: cross-executor cancellation is token-checked, but
close stays owner-affine.

## Items

### A - pins and build (Standard)
**Delivered at `@"v0.10.1"`; at the time, the target was `@"v0.11.0"` (see the pin note above).**
This step pinned the three adapter packages to `@"v0.10.1"`, regenerated the manifests, and
compiled against the API deltas exposed by the 0.10 runtime/transport (`Runtime.Net`, `Net.Tcp`,
and the removed `LeanIn.Net.WebSocket*` modules where imported). It changed no behavior beyond
compiling against that line.

### B - pinned transport client (Assurance)
Move `TransportLeanin` onto `PinnedClient`: the connection handle, `connectPinned`, owner-only
recv/send/sendAll/close, multiple connections per loop. The planned lifecycle seam was described
as `0.11-ready` (one package-level close/cancel function, owner-lane only at the time), alongside
the explicit shared wrapper/pool option for cross-thread reuse. TLS remains ours via sc-tls-lean.

### C - server on PinnedConn (Assurance)
`serve`/`serveUpgrade` accept `PinnedConn` and run the handler, body, SSE and handover on the
owner lane; `serveShared`/`StdHandler`/`Compat` remain the documented shared/lockful surface.
C3/C4 (the per-serving-lane `Context.pool`) are no longer prerequisite-blocked: LeanIn
`v0.12.0` carries the upstream `Runtime.serveShared` multi-carrier caller-owned route, with CMS1
proving the handler body runs on the caller's TID and carriers active at indices 1+. They are
available for the next work item; this repository's `HttpServerLeanin.serveShared` still uses
`Runtime.spawnShared`, and the pinned `serve`/`serveUpgrade` routes expose no `ServerContext` and
no pool. C3-C12 preserve.

### D - WebSocket carrier (Assurance)
Rebase `websocket-leanin` on the pinned transport; keep the v0.15.0 client behavior; the
`websocket-std` path remains the std/lockful route.

### E - session/pool owner-vs-shared split (Standard)
`Http.Session`/`Http.Session.Pool` get the owner-local carrier and the shared pool option; the
pure engine and protocol values are unchanged.

### F - tests, interop, docs, backfill (Standard)
The package checks and interop suites on the pinned surfaces; AGENTS/README pins and the lock
boundary; the then-open 0.11 backfill issue (foreign close/cancel, per-write abort); the LeanIn
#104 error-surfacing check.

## Gate
The full repository suite, the three packages' checks, the interop suites, and the import
closure. A build is not behavior evidence; each item's scenarios run on the owner-lane and
shared paths it changes.

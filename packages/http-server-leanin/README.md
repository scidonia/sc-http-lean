# http-server-leanin

The HTTP/1.1 and h2c server adapter over LeanIn's runtime. `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` and
`serveH1CarrierGroupPinnedStreamingUpgrade` run on LeanIn's pinned group-carrier entrypoint: the caller supplies an executor,
its own handler context, the carrier count and the address, the group starts one dedicated worker
per carrier, and the package starts no loop or executor; the group (including `serveH1CarrierGroupQueuedBuffered`
and `serveH1CarrierGroupPinnedBuffered`) and `serveH1SinglePinnedBuffered` bind the callers' addresses;
`serveH1SingleQueuedBuffered` and `serveH1SinglePinnedStreaming` bind their own listeners on the
caller-owned loop.
Every accepted connection is a `PinnedConn`, so the request reads, the
`PinnedStreamingHandler`/`PinnedStreamingUpgradeHandler` work and every socket write — and, on `serveH1CarrierGroupPinnedStreamingUpgrade`, a
handover continuation — stay on that connection's owner lane. Pinned H1 request reads use
`PinnedConn.recvWithPinned` (direct receive) and owner-lane writes use
`PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`. An exact attested eager fixed
response (`BodySource.eagerBytes?` matching its declared `length`) sends its head and body in one
coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without opening a reader or using the
blocking pool; a generic, mismatched, unknown-length, chunked or close-delimited response source
runs `openReader` and `next` on the route-owned blocking pool, while an opted-in eligible
non-attested inline HTTP/2 fast-path response drains in one blocking-pool action and every other
response keeps per-pull streaming. On the HTTP/2 routes an eligible strict attested eager response
(`BodySource.eagerBytes?` matching its declared `length`, at most `h2InlineResponseBufferLimit`
octets, no `Trailer` header field, non-head-only) is delivered from its attested bytes on the
owner lane or as one mailbox response batch event with no reader open or blocking-pool hop
regardless of `inlineResponsePrefetch`, and a bodyless `.mailbox` request takes one direct worker
task with a constant `.end` body reader and no per-stream mailbox channel, work item, pending
queue or close drain. `serveH1SinglePinnedBuffered` is the caller-owned
route over a `ServerContext`: it is called on the caller's `withCarrierLoop` thread and binds and
announces its own listener, `serveH1CarrierGroupQueuedBuffered` serves buffered HTTP/1 on the carrier-group
queued-placement route with `p` workers = `p` carriers = `p` acceptors sharing one group-bound
listener/port and accepted connection bodies rehomed to a chosen target carrier's owner lane
(`Conn.rehome`, round-robin from the other carriers for `p > 1`; `p = 1` stays on its own carrier),
and
`serveH1CarrierGroupPinnedBuffered` serves buffered HTTP/1 on the carrier-group pinned-placement route
with `p` workers = `p` carriers = `p` acceptors sharing one group-bound listener/port, each
accepted `PinnedConn` body kept on its accepting carrier's owner lane and no route-owned blocking
pool, `serveH1SingleQueuedBuffered` serves buffered HTTP/1 on the single-topology
queued-placement route with one dedicated acceptor on the caller-owned loop and `n` queued pool
workers on the caller's executor, and `serveH1SinglePinnedStreaming` serves streaming HTTP/1 on the
single-topology pinned-placement route with one acceptor on the caller-owned loop and worker `0`
on that loop over `Runtime.servePinned`, a lazy `PinnedBodyReader` cursor (bodyless reports
`.end` without allocation and bodyful is live), and an optional response body source that takes
the exact attested eager fixed fast path or streams on the route-owned width-4 blocking pool. The
package also ships `Std.Http`-shaped `StdHandler` and `Compat` compatibility routes. The package also provides two additive non-canonical unified H1/h2c streaming-sink routes, `serveUnifiedCarrierGroupPinnedStreamingSink` and `serveTlsUnifiedCarrierGroupPinnedStreamingSink`, which serve H1 and H2 streaming-sink plans on one cleartext or TLS listener with per-connection protocol selection and no legacy `Upgrade: h2c`. The twelve HTTP/1.1 serving routes (the nine core routes, the two IP H1 streaming-response-sink siblings `serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink`, and the Unix-domain H1 streaming-sink sibling `serveH1SinglePinnedStreamingSinkUnix`) parse request heads and frame request bodies through the shared `Http.H1` and
`Http.Wire` code; `serveH2CarrierGroupPinnedStreaming` serves h2c HTTP/2 over the pure `Http.H2.Server` connection core,
`serveH2CarrierGroupPinnedStreamingInline` exposes the same h2c route as the `h2-carrier-group-pinned-streaming-inline` serving shape with fixed inline
dispatch, and `serveH2SinglePinnedStreaming` exposes the caller-owned h2c route on LeanIn's public
`Runtime.servePinned` over the caller's `CarrierLoop` with the same fixed inline dispatch. Each H2
route has a trailer-aware sibling entry point
(`serveH2CarrierGroupPinnedStreamingTrailers`,
`serveH2CarrierGroupPinnedStreamingInlineTrailers`, and
`serveH2SinglePinnedStreamingTrailers`) taking an `H2TrailerStreamingHandler` over `H2Response`
alongside the existing `H2StreamingHandler` routes. The six streaming-response-sink sibling entry points are
`serveH1CarrierGroupPinnedStreamingSink`, `serveH1SinglePinnedStreamingSink`,
`serveH1SinglePinnedStreamingSinkUnix`, `serveH2CarrierGroupPinnedStreamingSink`,
`serveH2CarrierGroupPinnedStreamingInlineSink` and `serveH2SinglePinnedStreamingSink`. They expose runtime-neutral `Http.Server.StreamingResponseHead` and
`Http.Server.ResponseSinkStatus`, opaque `HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`),
`PinnedResponsePlan`, `ResponsePlan`, `PinnedResponsePlanHandler`, `PinnedStreamingRequest`, `PinnedBodyRead` and
`PinnedStreamingBodyReader`, and opaque `HttpServerLeanin.H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`
EAsync operations), `H2ResponsePlan`, `H2ResponsePlanResult` and `H2ResponsePlanHandler`. Streaming plans commit and
flush a response head before the producer, provide backpressured ready/write pieces, end/trailers and
waitClosed/cancel observation; H1 producers run on the owner lane and expose chunked request trailers through
`PinnedStreamingRequest.body.next`; H2 producers run off-owner through capacity-1 `StreamJob` paths on both dispatch
selections with no blocking-pool worker pinned per idle/gated stream; and `.finite` plans keep the existing
eager, attested, prefetch, mailbox, credit and trailer-aware fast paths unchanged. Under `.mailbox` dispatch,
a compiled reader child spawned on the connection's owner lane awaits
`PinnedConn.recvWith?` under the route's clock and read controls and forwards octets through the
connection's event channel; under `.inline` dispatch, a Pinned-native owner-lane connection loop
reads directly through `PinnedConn.recvOnDeliverRoute` (default) or `PinnedConn.recvWithPinned`
(caller read controls) and writes through `PinnedConn.send`/`sendAll` with no fixed/eager reader
child or event channel (only off-owner completions lazily create the bounded targeted
`LaneHandoff.Mpsc` handoff ring and its reader child). Inline handlers still run one at a time on
the owner lane until return, while a non-fast inline streaming response's body pump runs as an
owner-lane `BlockingPool.spawnBlockingDirect` continuation returning to the owner so the owner
observes a peer reset during a live response. The
compatibility routes run a package-local compatibility driver over LeanIn's runtime and transport
APIs with the request and response types `Std.Http` defines; that driver
keeps the pinned v0.9.2 request parsing, body framing, trailer consumption, and raw response-head
encoding, and no module in the package imports `LeanIn.Http`. The shared `Http` core therefore
remains the protocol implementation of the core routes only: the compatibility driver cannot reuse
its parser, framing, or response encoder, because that code validates targets, fields, and framing
and caps head bytes while the pinned compatibility behavior accepts them. This is a qualified
boundary, and a deviation from the literal "driver on the shared Http core" wording.
`HttpServerLeanin.Sse` supplies the response fields and the body source an event stream is written
with on the pinned routes; `HttpServerLeanin.Upgrade` supplies the scoped, pinned handover
continuation; and `HttpServerLeanin.WebSocket` supplies the reusable WebSocket server component
and its route helpers, re-exported by `HttpServerLeanin`.

The Unix-domain H1 streaming-sink sibling `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix`
serves `PinnedResponsePlanHandler` plans over a filesystem Unix-domain socket path (`ByteArray`)
through `LeanIn.Net.Unix.servePinnedListener` on a caller-owned `CarrierLoop`. It shares the
accepted-connection driver, parser, framing, `RequestLimits`, keep-alive, `autoContinue`, lifecycle,
cancellation, containment and width-4 blocking pool with the IP single-pinned sink route, with no
second accept loop, and adds pre-parse connection admission: `Admission.ConnectionFacts`,
optional `connectionContext?`, required `onBodyFailure` and `onConnectionFailure`, and an optional
`credentialReader?` test seam. A typed credential error or a throwing context factory fails the
connection closed through `onConnectionFailure`; the route fabricates no IP address or port, and
`ServerTelemetry` carries no address or port fields. It is a filesystem-path, Linux-only-contract
first slice: no TLS, HTTP/2, WebSocket or abstract-namespace sockets over Unix.

## Requirements

The package is its own Lake workspace. It requires the root `http` package, the existing LeanIn
client adapter for its pool and carrier types, and LeanIn directly at the `v0.37.0` release tag:

```lean
require http from "../.."
require «transport-leanin» from "../transport-leanin"
require leanin from git "https://github.com/scidonia/leanin"@"v0.37.0"
require sc_tls from git "https://github.com/scidonia/sc-tls-lean.git"@"v0.9.0"
```

The manifest records LeanIn at revision `2e26b6a4ba14334a3b6ccef70828019dda986a52` for the
`v0.37.0` tag and resolves the inherited `«leanin-core»` package-relative at
`.lake/packages/leanin/leanin-core` with no `«leanin-core-proofs»` entry; the package declares
`sc_tls` directly at `v0.9.0` (revision `d6496a88f9a08288b9fb418a40144095175deb86`), matching the
`transport-leanin` pin; the TLS routes use `Tls.Server` from that pin. The `v0.29.0` release line from
`v0.26.1` carries #285 (`leanin-core`/`leanin-core-proofs` package split with the one self-contained
`libleanin_LeanIn.so` loaded through one `--load-dynlib` entry preserved), #291 (netuv event-ready
return, parked wake handshake, owner-loop wheel wake elision, wake-registry unlock, no
write-request allocation on full/partial `uv_try_write`), #290 (owner-origin commit fast paths,
TLS lane provenance and fast owner predicates, targeted per-lane wakes, owner raw delivery wake
skip), #292 (Pinned owner-lane primitives), #293 (chosen-worker placement, rehome and direct
raw-slot lanes), #294 (async/executor primitives), and carried #286/#287 (raw callbacks marked MT
before publication and carrier-loop raw/direct drain on abort/stop); #278 is deferred. Existing
public signatures are unchanged, no production Lean source changes are needed at this pin, and no
new HTTP feature (`finish` or `selectOwner`) is adopted.

The `v0.29.1` patch release from `v0.29.0` carries #295 (owner-lane eager pinned send fast path on
the existing `PinnedConn.sendOnDeliverRoute`, `sendAllOnDeliverRoute`, `send` and `sendAll` APIs
with no public API, signature, typed-outcome or awaitability-row change). On full eager owner-lane
success one synchronous owner-thread borrowed `uv_try_write`/`uv_try_writev` settles inline with
the existing typed outcome and no per-send `Std.Mutex`/`Std.Condvar`, stop/raw/direct registry,
`Leaf.watchCancel`, `sub_lock`/wake/`uv_async_send`, or payload copy or allocation; a fixed
per-connection native atomic write-order guard covers write, writev, shutdown, close and rehome
ordering. Decline, `EAGAIN`, partial-prefix exact remainder (never resent), close, stop and cancel
use the existing fallback engine unchanged. OWN9/OWN10 contracts and callgrind/paired P295 records
are upstream; wall time is inconclusive and no throughput claim is made. Carried v0.28.1 fixes
are unchanged. No public API is removed, no downstream production source adaptation is needed,
and no new HTTP feature is adopted. The package's
`http-server-leanin-h2-pinned-raw-op-contract` check covers the public `PinnedConn` awaited
send/receive operations, their per-call controls, cancellation and close races, and the
caller-owned `Runtime.servePinned` owner-lane and stop-drain behavior at this pin.

The `v0.29.2` patch release from `v0.29.1` carries #297 (owner-lane eager pinned receive fast path
on the existing `PinnedConn.recvOnDeliverRoute`, `recv?`, `recvWithPinned`, `recvWith?` and
`recvAsync` APIs with no public API, signature, typed-outcome, awaitability-row or semantic
change). The eager path uses a new owner-read slot and the lock-free atomic `np_ticket_next`,
removing per-read `carrierLoops` lookup, raw/direct registry registration and withdrawal, per-read
Lean ticket lock, and per-loop table/poll mutex work from eager receive; the native `sub_lock`
park/wake/application handshake remains (+2 `uv_mutex_lock` per read). Decline (foreign, closed,
busy or stopped), direct-view, timed or stalled, and awaited Join receives keep the existing
general/fallback path unchanged; the `recvAsync` mutex/condvar arbiter is unchanged. OWN8-OWN12
contracts and P297 callgrind records are upstream; callgrind gives deterministic symbol-count
evidence only, with no wall-time, throughput, ratio or threshold claim, and there is no
lossless-cancelable receive promise. Retained #298 residuals are stop registration/`commitStopItemCore`,
`Leaf.watchCancel`/context-cancel observer, `Task.Cancel.new`, `ProcessWaits.register`, pinned
scheduling `pinnedTaken`, mailbox basemutex/pthread costs, the metered executor `fireMetered` lock,
and remaining owner-read fast-path costs. The package's `PinnedConn.recvWith?` routes (HTTP/2
direct and reader machines, buffered H1 route head and body reads) gain the eager path without
source change when route controls are the default empty controls; deadline- or stop-controlled
routes use the general controlled path, whose `deadline = none` stop-only arm may still take the
owner-read admission. Carried v0.29.1 fixes are unchanged; no public API is removed, no downstream
production source adaptation is needed, and no new HTTP feature is adopted.

The `v0.29.3` patch release from `v0.29.2` carries #300: a no-controls owner-lane eager
receive/settlement fast path on the direct `PinnedConn.recvOnDeliverRoute`, `recv?`,
`recvWithPinned`, `recvWith?` and `recvAsync` APIs and the narrow internal compiled carried
pinned-body `route.awaitOp` receive shape for `recvWith?`/`recvAsync`, with no public API,
signature, awaitability-row, typed-outcome, stop, fresh-token or fallback-semantics change.
Already-buffered bytes or observed EOF settle inline on the owner lane through the new internal
`np_ctx_owner_read_buffered` export (`OwnerBufferedRead`/`OwnerBufferedReadPlan`/
`ownerBufferedRead` bridge), removing per-request `OwnerStop` registration/commit,
`Leaf.watchCancel`, `Task.Cancel.new`, `ProcessWaits.register` and pinned scheduling
`pinnedTaken` on that common no-controls shape. A decline, controls-present (deadline or stop),
parked or empty buffer, first EOF before EOF observation, closed/cancelled/error gate, or
aliased/stored/ascribed/different-`PinnedConn` operand keeps the existing typed fallback
(`fastControlledRecv`/general controlled receive or `(PinnedConn.route c).awaitOp`). OWN8-OWN14
contracts, including OWN13/OWN14 eager zero-delta and callgrind relations, and P300 callgrind
records are upstream; callgrind supplies deterministic symbol-count evidence only, with no
wall-time, throughput, ratio or threshold claim. Retained #298 residuals remain
mailbox/`Task.Join`/`Drain`, native `sub_lock` (+2 `uv_mutex_lock`/read), owner-thread TLS
admission/direct-gate atomics, per-entry atomic spin bit, `np_ticket_next`, foreign withdrawal
context-registry lock, generic `Pinned.placeOn`/`route.run` wrapper floors and the metered
executor `fireMetered` lock; no lossless-cancelable receive promise and no general weak-memory
proof are claimed. The package's carried `PinnedConn.recvWith?` routes (HTTP/2 direct and reader
machines, buffered H1 route head and body reads) gain the eager path without source change when
route controls are the default empty controls; deadline- or stop-controlled routes use the typed
fallback. Carried v0.29.2 fixes are unchanged; no public API is removed, no downstream
production source adaptation is needed, and no new HTTP feature is adopted. The root
`http` package has no dependencies and does not require this package,
so the build runs from the package directory. The root dev shell provides the pinned toolchain,
`libuv`, and OpenSSL the linked check executables need.

The `v0.30.0` release from `v0.29.3` carries #303, #304, #305 and #298, with carried v0.29.3
#300 unchanged. #303 adds owner-lane non-blocking readiness and select: `PinnedConn.readEvent`
(`Task.EAsync LeanIn.Net.Error PinnedConnEvent` with `.readable bytes`/`.peerClose`/
`.peerReset`), sticky `PinnedConn.state`/`PinnedConnState` (`closed`, `writeShutdown`,
`peerClosed`, `peerReset`), and successful `PinnedConn.shutdown` recording the sticky
`PinnedConnState.writeShutdown` field. #304 adds public Pinned owner-lane client streaming:
`Pinned.liftIO`, `Pinned.awaitTask` (the verified public name; no `Pending.awaitTask`
exists), `PinnedClient.openSession`, and `PinnedBodySource`/`ClientSession`/`StreamHandle`
with one active stream per session, one-chunk pump and backpressure. #305 adds per-carrier
client actor/session ownership and chosen-worker stream jobs through `WorkerBinding`,
`OwnerSession` and `StreamJobOwner`. #298 adds the bounded native `LeanIn.Runtime.StreamJob`
queue over `c/stream_job.c` (fixed positive capacity of accepted-but-unsettled items,
borrowed/owned push, FIFO batches, settle-released backpressure, strict owner-route
single-waiter wakes, idempotent close/cancel/destroy). Limits and residuals: no
wall-time/throughput/ratio/latency threshold or timing claim, and no C/weak-memory/
linearizability/zero-copy/async-borrowed-write proof claim; accepted concurrent native
operations are non-recallable; the `StreamMailbox` per-job ticket/waiter-list path remains
the unchanged explicit fallback and its targeted-wake residual is deferred on #298; #302
remains next-minor work after remeasurement; generic pollable fd/IoSource #308 and FUSE
primitives remain separate future/0.31.0 work (FUSE adapter-side); #311 BlockingPool
cooperative cancellation remains a later general candidate; #309/#310/#312/#313 closed with
no separate LeanIn work requested; the carried #300 eager no-controls receive/settlement
fast path and its documented fallback and retained costs are unchanged. No downstream
production Lean source adaptation is needed and no new HTTP route or feature is adopted;
the standard full gate, focused contracts, upstream v0.30.0 readiness/streaming/queue/
ownership contracts, and #217 probes are recorded in `docs/PERFORMANCE.md` under **Recorded
LeanIn v0.30.0 pin adoption and runtime verification**.

The `v0.34.0` release from `v0.30.0` carries #308, #315, #316, #317, #298, #302, #319, #311,
#322 and #323. #315 makes `Pinned.finally` run a refused finalizer's first step inline on the
registered owner lane during owner-executor stop drain and preserve the closed cause; the
streaming-response-sink driver teardown in `HttpServerLeanin/Server.lean` now uses
`LeanIn.Runtime.Pinned.finally` and the former try/catch inline `PinnedConn.awaitLeaf` workaround
is removed, while synchronous teardown bookkeeping keeps the private `pinnedCallback`
(`PinnedConn.awaitLeaf`) because `Pinned.liftIO`/`PinnedConn.liftIO` refuse when
`env.routeLive` is false and unrelated mailbox/`awaitLeaf` uses are preserved. #316 adds
teardown-safe owner-lane delivery and opt-in `Submitted.cancel`/`drain`/`cancelAndDrain`;
#317 adds `PinnedConnReadiness`/`observeReadiness`/`readinessAsync` with connection-private
lookahead drained in order by every receive surface; #298 adds the bounded owner-wake fast path
for `StreamJob`/`Mpsc`; #302 adds bounded client and internal fast paths and removes
`PinnedClient.requireOwner` with zero downstream call sites; #319 trims `FastRecvState`
allocations; #311 adds cooperative `BlockingToken` cancellation for `BlockingPool`; #322/#323
add the opt-in `LeanIn.FS` File bridge and path-based `LeanIn.FS.Namespace` with
`libfile_core.a` folded into `libleanin_LeanIn.so`. Limits and residuals: `StreamMailbox` list
bookkeeping remains deferred under #298; broader client runtime #302 asks and the `Pinned`
representation cleanup remain deferred; #319 makes no strict lock-free sequential-receive
claim; #311 is cooperative only with no forced syscall preemption; #322/#323 cover POSIX
regular files and directories only, with no `io_uring`, no FIFO/buffered sequential wrapper, no
`openat` or fd-relative handles, and cancellation cannot recall an admitted syscall; no timing,
ratio, throughput or weak-memory claim is made. The initial pin adoption needed no downstream
production Lean source adaptation and no new HTTP route or feature; `#233` subsequently adopts the
`#316` `Submitted.start`/`SelectArm.submitted`/`Submitted.cancelAndDrain` read and job waits in the
H1 streaming-response-sink driver while preserving the capacity-1 `StreamJob` queue,
`pinnedClosedMessage`, and synchronous `pinnedCallback` teardown bookkeeping. The pin, audit,
stop-drain SC7 red/green evidence, focused contract results and verification commands for this pin
are recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn v0.34.0 pin adoption and runtime
verification**.

The `v0.34.1` release from `v0.34.0` carries upstream #325, which places
`LeanIn.Runtime.Pinned.spawn`'s child first step on the owner pinned lane with no public API or
awaitability change. The three local spawn-start workaround helpers and their doc comments in
`HttpServerLeanin/WebSocket.lean`, `Server.lean` and `H2.lean` are removed, and all eight uses
(six in `WebSocket.lean`, one in `Server.lean` and one in `H2.lean`) call plain
`LeanIn.Runtime.Pinned.spawn`; no public route or API changes, and `sc_tls` stays at `v0.9.0`
(`d6496a88f9a08288b9fb418a40144095175deb86`). The pin, #325 adoption, workaround removal and
observed shape/build results are recorded in `docs/PERFORMANCE.md` under **Recorded LeanIn v0.34.1
pin adoption and runtime verification**.

The `v0.37.0` release is the current pin: it carries upstream #337 fail-closed Unix peer
credentials and #338 listener-generic long-lived pinned serve and Unix connection abstraction,
with additive public API and no production Lean source adaptation; `sc_tls` unchanged at `v0.9.0`.
The `v0.36.0` release carried upstream #334 `Pinned.local`/`Pinned.withLocal` for ambient
`Task.Local` in Pinned computations (additive; no existing Pinned signatures or public
route/API behavior changed), on top of v0.35.0's #327/#328 `Task.Local`/`TraceContext`, #329
metered lifecycle counters, #319 bounded owner-wait Stage 0 and carried #332 (IoSource
cross-carrier wake), and the hand-written `runWithAbort` call site in `HttpServerLeanin.H2`
continues to pass `ctx.«local»`. The v0.36.0 adoption remains recorded in
`docs/PERFORMANCE.md` under **Recorded LeanIn v0.36.0 pin adoption and runtime verification**;
the v0.37.0 adoption is recorded under **Recorded LeanIn v0.37.0 pin adoption and runtime
verification**.

H1P owner-lane adoption on this pin: `serveH1CarrierGroupPinnedStreaming`,
`serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedBuffered`,
`serveH1SinglePinnedStreaming` and `serveH1CarrierGroupPinnedDispatch` adopt the LeanIn `v0.30.0`
owner-lane primitives. Pinned streaming reads through `PinnedConn.recvWithPinned` (direct
receive) and writes through `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`,
with `PinnedConn.liftIO` bookkeeping and `OwnerLaneCell` state; the pinned buffered group runs a
direct owner-lane `Pinned` loop (not a compiled `recvWith?`/`sendAsync` machine) with the owner
context bound once per connection; dispatch inline uses fused owner-lane bookkeeping; and the
dispatch mailbox selection remains the merged base implementation deferred on `#298`/`#302`/`#316`,
not claimed lock-free or faster. The P2 streaming-response-sink routes (`ResponseSink`,
`StreamJob`, `PinnedResponsePlan`) are preserved unchanged. Under the approved revision-11
acceptance criterion, the owner-lane eager/ready fast path is lock-free (no per-request
route/runtime mutex, condvar, global registry, stop-table lock or wake-all) for attested
eager/fixed response sources, already-buffered or parse-pending bodyless requests, and ready
owner-lane send/receive, with bounded targeted handoff only for gated or off-owner sources.
Sequential empty-buffer keep-alive fallback remains documented residual `#319`:
`std::mutex`/`lean_io_basemutex` lock `5.000/req` group streaming and `8.015/req` single streaming
(`5.000/req` dispatch inline), `Leaf.watchCancel` observer lock `8.000/req` wrapper-inclusive,
`pinnedTaken` `2/req`, and dispatch inline `Task.Cancel.new` allocating `2.000/req` `Std.Mutex`
cells downstream, with one stop-table registration/commit (`3.000/req`). Disclosed adverse rows:
pipelined group streaming Ir `+6.3%` and alloc `+11.5%`, pipelined single streaming Ir `+6.4%`
and alloc `+11.6%`, and dispatch inline pipelined throughput `-22.9%`; sequential paired
throughput ratios are `1.042x` group streaming, `1.043x` single streaming, `1.366x` dispatch
inline, `1.230x` dispatch mailbox (deferred baseline) and `1.962x` pinned buffered, with
callgrind sequential Ir
`-26.9%`/`-27.5%`/`-49.1%`. `http-server-leanin-h1-fastpath-adoption-contract` records 412
assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions;
paired parameters are h2load `-n 2000 -c 4`, 3 rounds, warmup 500, workers=1, and the pipelined
external Node client `N=10000`. Evidence, units and limits are recorded in
`docs/PERFORMANCE.md` under **Recorded H1P owner-lane adoption (LeanIn v0.30.0)**.

H1Q queued placement and rehome rows are recorded in `docs/PERFORMANCE.md` under **Recorded H1Q
queued placement and rehome (LeanIn v0.30.0)**: `serveH1CarrierGroupQueuedBuffered` rehomes
fresh connections to target owner lanes for `p > 1` with `hits=0 fallbacks=0` direct-slot records
on the pinned group-listener path, and `serveH1SingleQueuedBuffered` assigns round-robin, rehomes
through `Conn.rehome`, and places the body through `Spawn.spawnOn`. The v0.27.0 streaming proxy
primitives and test-only fixture, including the explicit no-library-proxy-route/policy/config
rule and the historical `#235` H2 downstream request-body streaming/duplex gap, are recorded under
**Recorded v0.27.0 streaming proxy primitives and fixture (LeanIn v0.30.0)**. The current opt-in
composition documents `serveH2CarrierGroupPinnedStreamingSink`'s trailing
`ownerLaneHandler : Bool := false` option and `H2BodyReader.toBodySource : H2BodyReader → IO Http.BodySource` below; no library product proxy route, policy, or configuration is added. Mailbox route
adoption and speedups remain deferred (`#298` option 2+1 / scope ruling, `#302`), while the `#316`
cancel/drain waits are adopted by the H1 streaming-response-sink driver per `#233`, with the
existing merged mailbox rows preserved and not claimed lock-free or faster; sequential
empty-buffer keep-alive fallback remains documented residual `#319`; unmatched-thread rows are
diagnostic-only and matched-thread rows are the only accepted Node and hyper comparison; LeanIn
`v0.37.0` is the current pin and carries upstream #337 fail-closed Unix peer credentials and #338
listener-generic long-lived pinned serve and Unix connection abstraction, on top of the v0.36.0
#334 `Pinned.local`/`Pinned.withLocal` for ambient
`Task.Local` in Pinned computations, #327/#328 `Task.Local`/`TraceContext`, #329 metered
lifecycle counters, #319 bounded owner-wait Stage 0, #332 (IoSource cross-carrier wake), #325
`Pinned.spawn` first-step owner-lane placement with the three local spawn-start workarounds
removed, and the `#315`/`#316` teardown fixes and `#319`/`#298`/`#302` bounded fast paths under
**Recorded LeanIn v0.37.0 pin adoption and runtime verification**; the v0.36.0 adoption is
preserved under **Recorded LeanIn v0.36.0 pin adoption and runtime verification**.

The final v0.27.0 matched-thread reference instance, including the 26-arm matched-worker serving
matrix, the focused 17-arm shared scaling, lock/wake and stage evidence, and the focused H1,
client, proxy, and WebSocket rows, is recorded in `docs/PERFORMANCE.md` under **Recorded v0.27.0
matched-thread reference instance (LeanIn v0.34.0)**; the H1 reference verification is in
`bench/scripts/H1-VERIFICATION.md` under **Recorded v0.27.0 reference-instance H1 verification
(LeanIn v0.34.0)**.

## Routes

`import HttpServerLeanin` brings in the context, all fourteen canonical serving routes plus six streaming-response-sink sibling entry points (five IP plus the Unix-domain H1 sibling `serveH1SinglePinnedStreamingSinkUnix`) and three trailer-aware H2 sibling entry points, two additive non-canonical unified H1/h2c streaming-sink routes (`serveUnifiedCarrierGroupPinnedStreamingSink` and `serveTlsUnifiedCarrierGroupPinnedStreamingSink`), the
streaming-response-sink API types, the server-sent-events response module, and the WebSocket server
component module. Together these are 23 named serving entry points, or 25 including the two
unified routes; the fourteen canonical route-table rows are unchanged.

Every serving route is described on five axes: topology (`single` or `carrier-group`), placement
(`pinned` or `queued`), handler contract (`streaming` or `buffered`), protocol (`h1` or `h2`), and
the worker/accept count `n`. A `single` route has one acceptor and one worker, with the acceptor
on worker 0 where named (`serveH1SinglePinnedStreaming` is `single` with one acceptor on the
caller-owned loop and worker `0` on that loop, `n = 1`), except `serveH1SingleQueuedBuffered`,
which is `single` with one dedicated
acceptor on the caller-owned loop and `n` queued pool workers (`n` pool carriers at worker
indices `0..n-1`, the acceptor not one of the `n` pool workers); a `carrier-group` route with `n`
has `n` workers = `n` carriers = `n` acceptors, one acceptor on each carrier/worker, sharing one
group-bound listener/port across the carriers. `pinned` placement runs the accepted connection
body on its accepting owner lane; `queued` placement rehomes the accepted connection body to a
chosen target carrier's owner lane (round-robin before any I/O; `p = 1` stays on its own carrier)
and runs its buffered body and handler inline there with a per-connection delivery route
installed. A `streaming` handler runs with a live body cursor; a `buffered` handler receives the
complete request body before dispatch.

| Entry point | Route |
| --- | --- |
| `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` | Carrier-group pinned-placement buffered HTTP/1.1 route. Topology is `carrier-group`: `p` workers = `p` carriers = `p` acceptors, one acceptor on each carrier/worker sharing one group-bound listener/port, with `p = 1` its single-acceptor instance. Placement is `pinned`: the route runs on LeanIn's pinned group route `Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`), so every accepted connection's body, request parsing, buffered request-body read, handler computation, buffered response preparation/drain and response write stay on the accepting carrier's owner lane, with no queued placement, no shared inject, no cross-carrier migration and no route-owned blocking pool; a blocking response-body producer occupies its accepting carrier. Handler contract is `buffered` over the generic `BufferedHandler Context` alias: the complete request body is read before dispatch and the response body is drained before the head declares its size; protocol is `h1`. The connection loop runs directly in `Pinned` on the owner lane (not a compiled `recvWith?`/`sendAsync` machine): it reads through `PinnedConn.recvWithPinned` under the resolved `ReadControls`, writes response chunks through `PinnedConn.sendOnDeliverRoute` or one coalesced `PinnedConn.sendAllOnDeliverRoute` batch, keeps per-connection state in one unpublished `OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping, and binds its handler owner context once per connection so the handler's `EAsync` steps on that owner lane; unlike `serveH1SinglePinnedBuffered`, it has no raw `Conn`/direct-view slot table. Buffered semantics match `serveH1SinglePinnedBuffered`: complete request body before dispatch, response body drained before the head declares size; `431` head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap and `501` unsupported final coding refusals close before the handler; keep-alive reuse, at most one final response, informational `101` refused before any response byte, no handover, and `204`/`205`/`HEAD`/no-body handling. A pending or connection-scoped failure (handler throw, response preparation failure, malformed body, transport failure) is contained to its connection: it closes with zero bytes when before a response, the exact `IO.Error` is reported once to the required `onBodyFailure`, and the route keeps serving with result `.ok ()`; a failure raised by `onBodyFailure` propagates as the route's exact error, and startup, accept or close errors surface in the route result. A synchronous or scheduled raw throw after handler outcome settlement follows `serveH1SinglePinnedBuffered`'s fail-exchange arbitration: it is not dropped or contained and becomes the route's exact `.error` without calling `onBodyFailure`. The public signature is `{cap : Nat} {Context : Type} → (executor : LeanIn.Runtime.Executor cap) → (handlerContext : Context) → (p : Nat) → (address : Std.Net.SocketAddress) → (handler : BufferedHandler Context) → (requestLimits : RequestLimits := {}) → (count? : Option Nat := none) → (forceHandoff : Bool := false) → (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit := fun _ _ => pure ()) → (onBodyFailure : IO.Error → IO Unit) → (onAccepted? : Option (Option Nat → IO Unit) := none) → (readControls : ReadControls := {}) → IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)`. `count?` bounds group accepts, `forceHandoff` selects LeanIn's single-acceptor fallback, `announce` reports the bound address and listener route once, `requestLimits` applies the head, field and body caps, `onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane (`none` makes no observation call and changes no semantics), and `readControls` governs the head and buffered body reads (default live clock, no per-read deadline and no stop arm). The contract `http-server-leanin-h1-pinned-buffered-group-contract` pins 178 PASS assertions across rows R1–R7 with no measured values asserted. |
| `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` | Carrier-group queued-placement buffered HTTP/1.1 route. Topology is `carrier-group`: `p` workers = `p` carriers = `p` acceptors, one acceptor on each carrier/worker, sharing one group-bound listener/port. Placement is `queued` with rehome: for `p > 1`, each accepted fresh connection is rehomed through `Conn.rehome` to a target carrier's loop chosen round-robin from the other carriers and its buffered body and handler run inline on that target carrier's owner lane with per-connection delivery installed (`Conn.setDelivery`, direct view when qualified and general fallback otherwise); `p = 1` stays on its own carrier's owner lane without rehome; on the v0.30.0 pinned group-listener path `Io.directViewPlan` returns `none` and direct-slot counts record `hits=0 fallbacks=0`. Handler contract is `buffered` over the generic `BufferedHandler Context` alias: the complete request body is read before dispatch and the response body is drained before the head declares its size; protocol is `h1`. The route takes the executor, caller handler context, `p`, address, handler, optional `RequestLimits`, `count?`, `forceHandoff` and `announce`, required `onBodyFailure : IO.Error → IO Unit`, and optional `onAccepted? : Option (Option Nat → IO Unit)`. A failure while serving one admitted connection is contained to that connection: the connection closes, `onBodyFailure` receives the error once, and the route keeps serving while its result stays `.ok ()`; a callback error, or a startup, accept, or close failure, surfaces in the route result. With `onAccepted? := some observe`, the accepting carrier reads public `Conn.acceptedLoopId?` once before any rehome and passes that accepting-loop value to `observe` on the target body lane; `none` performs no observation call. `p = 1` is one worker = one carrier = one acceptor, the same route's single-carrier instance. Existing `serveH1SinglePinnedBuffered` stays single/pinned/buffered/h1 unchanged. |
| `HttpServerLeanin.serveH1SingleQueuedBuffered` | Single-topology queued-placement buffered HTTP/1.1 route. Topology is `single` with one dedicated acceptor on the caller-owned loop and the count is `n` queued pool workers; the acceptor is not one of the `n` pool workers because the caller-owned loop owner must keep driving the loop (running handler callbacks on the acceptor thread or parking the loop would stall it). Placement is `queued` with rehome: each accepted fresh connection is assigned round-robin to a pool worker `w` in `0..n-1`, rehomed through `Conn.rehome` to that worker's carrier loop before any I/O, and its body task is placed on that target worker's owner lane through `Spawn.spawnOn`; the task publishes the target's home-lane delivery route on the connection, installs a direct view when one qualifies, and drives the buffered connection machine inline; body completion and refusal deliveries target the acceptor executor's worker-0 lane through its installed home wake, falling back to its live owner-poll session. Handler contract is `buffered` over the generic `BufferedHandler Context` alias (complete request body before dispatch, response body drained before the head declares its size); protocol is `h1`. The route takes the caller's `CarrierLoop`, an `Executor cap` with at least `n` workers, caller handler context, `n`, address, handler, optional `RequestLimits`, `count?`, `announce` and `onAccepted?`, and the required `onBodyFailure : IO.Error → IO Unit`, and is called on the loop's owning thread inside `Runtime.withCarrierLoop`. It binds `address` on the caller-owned loop with `Listener.bind`, announces once, runs one accept loop on a route-owned single-worker acceptor executor through `Runtime.runOn`, and starts `n` pool carriers at worker indices `0..n-1` through `Runtime.startCarriersFrom`. Request and response semantics reuse `serveH1SinglePinnedBuffered`'s `serveSharedConnectionMachine`/`handleConnectionBuffered` machine: `431` head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap and `501` unsupported final coding refusals before the handler, keep-alive reuse, at most one final response, informational `101` refused before any response byte as a contained connection error reported once to `onBodyFailure` with the exact user error `the response status 101 is informational; this route writes one final response` and zero response bytes, no handover, and `204`/`205`/`HEAD`/no-body handling. A per-connection failure is contained: it closes with zero bytes when before a response, the exact `IO.Error` is reported once to `onBodyFailure`, and the route keeps serving with result `.ok ()`; a callback error becomes the route's exact error and stops accepting, and startup, accept or close failures surface in the route result. `onAccepted?` reads public `Conn.acceptedLoopId?` once per accepted connection on the acceptor thread before any rehome and invokes `observe` with that cached value once on its pool body worker (`none` makes no call); `count?` bounds admits; `announce` reports the bound address and listener route once; `n = 0`, `n` greater than the executor's worker count, an absent carrier loop, or a loop owned by another thread are rejected with named `IO.userError`s before bind, announce or carrier start. The route stops and joins its pool carriers, stops the acceptor executor, drains every admitted body, closes its listener once, and returns the stopped `Carriers cap` capability with the serving outcome. No `ServerContext` or client pool is exposed: the handler uses the caller's generic `Context` and may run on any pool worker, so a blocking handler occupies one pool worker rather than the acceptor (`n = 1` is one dedicated acceptor plus one pool worker; `n >= 2` distributes across the pool workers). |
| `HttpServerLeanin.serveH1SinglePinnedStreaming` | Single-topology pinned-placement streaming HTTP/1.1 route. Topology is `single` with one acceptor on the caller-owned `CarrierLoop` and worker `0` on that same loop and thread (`n = 1`); placement is `pinned`; handler contract is `streaming` over `PinnedStreamingHandler Context` with a live `PinnedRequest` and a lazy `PinnedBodyReader` cursor (bodyless reports `.end` without allocation and bodyful is live) plus an optional response body source that takes the exact attested eager fixed fast path or streams; protocol is `h1`. The route adopts LeanIn's public `Runtime.servePinned`: the caller creates and owns the loop, executor and generic handler context with `Runtime.withCarrierLoop` on the loop's owning thread and calls the route there with the address, handler, optional `RequestLimits`, `count?`, `announce`, required `onBodyFailure : IO.Error → IO Unit`, optional `onAccepted? : Option (Option Nat → IO Unit)` and optional trailing `(readControls : ReadControls := {})`; it returns `IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`. The caller loop and executor are checked before any bind, the listener is bound and announced on that loop, each accepted connection launches non-blockingly as a `PinnedConn` body on worker `0`'s owner lane, and the runtime owns typed pre-start refusals (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`), stop-safe drain and listener close-once. No carrier group, carriers, queued placement (`Runtime.spawnShared`, `Runtime.startCarriersFrom` and `serveGroupCarriers` are not used), `ServerContext` or caller client pool is created or exposed; the route starts no loop and stops no executor. Connection, request, body, handler, framing and send work stay on the owner lane. A bodyless request takes the lazy request-body cursor whose next observation is `.end` without allocating a body cursor or owner-lane bookkeeping, request reads use `PinnedConn.recvWithPinned`, writes use `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, an exact attested eager fixed response sends its head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the owner lane without opening a reader or using the route-owned width-4 blocking pool, and a generic, mismatched, unknown-length, chunked or close-delimited response source runs its `openReader` and `next` pulls on the route-owned width-4 blocking pool. Request limits and refusals (`431` head/field count, `400` malformed/duplicate framing, `413` fixed body over cap before dispatch, `501` unsupported final coding, and streaming chunked body/trailer caps), keep-alive reuse and response policy are `serveH1CarrierGroupPinnedStreaming`'s. A connection-scoped failure is contained to its connection: it writes no response byte before commitment, closes the connection through `PinnedConn.serve`'s close-on-exit lifetime, reports the exact `IO.Error` once to the required `onBodyFailure` on the owner lane, and the route keeps serving with result `.ok ()`; a throw from `onBodyFailure` stops accepting and returns `.error (.failed callbackError)`, and a throw from `onAccepted?` returns `.error (.failed observeError)`. When an executor stop closes an awaited operation in flight, that closed-settlement error is contained and reported once to `onBodyFailure`, and the route still returns `.ok ()` after draining when no other error was recorded. Blocking-pool shutdown runs once after `Runtime.servePinned` returns or throws and its failure is never swallowed; with a successful shutdown the runtime's result returns unchanged. `count?` bounds accepts, `announce` reports the bound address and listener route once, `onAccepted? := some observe` calls `PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane (`none` makes no observation call), and `readControls` governs the head and live body reads with an empty default using the route's own live clock, no per-read deadline and no stop arm. The contract `http-server-leanin-h1-single-pinned-streaming-contract` pins 346 PASS assertions across rows R1–R8 (including R8 owner-lane/refusals/containment/stop-drain) with no measured values asserted. |
| `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` | Pinned group-carrier route. The group binds the caller's address on the executor's carriers and delivers each accepted connection as a `PinnedConn`; the handler is a `PinnedStreamingHandler Context` whose request body pulls and later work are pinned operations on that connection's owner lane, and whose optional response body source takes the exact attested eager fixed path as one coalesced owner-lane head-and-body send, otherwise streams with every `openReader`/`next` on its blocking pool; a HEAD or no-body response sends the head alone and never opens its source. The route reads each connection through `PinnedConn.recvWithPinned` (direct receive), writes through `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, and takes an optional trailing `(readControls : ReadControls := {})`. |
| `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` | Pinned group-carrier route that may hand a connection over. It runs the same accepted-connection path as `serveH1CarrierGroupPinnedStreaming`, with the handler a `PinnedStreamingUpgradeHandler Context (UpgradeChannel cap)` whose `PinnedHandlerResult` is an ordinary response or a `PinnedHandover`; a handover's pinned continuation receives the bytes already read past the request head and an `UpgradeChannel` over the same accepted `PinnedConn`. An ordinary response is written exactly as `serveH1CarrierGroupPinnedStreaming` writes it; a valid handover leaves the HTTP request loop for that connection. The required `onRefusal : HandoverRefusal → IO Unit` receives every refused handover. It takes the same trailing `readControls` parameter as `serveH1CarrierGroupPinnedStreaming` and carries the route's resolved clock and controls on the accepted `UpgradeChannel`. |
| `HttpServerLeanin.serveH1SinglePinnedBuffered` | Caller-owned route. The caller creates the loop and executor with `Runtime.withCarrierLoop` and calls this route on that owning thread; it binds `address` on the context's loop, announces the bound address, and runs on LeanIn's single-owner direct route. Its body schedules the compiled connection machine on worker 0's pinned lane through public `Runtime.Spawn.spawnCallerLane` and returns after scheduling, with the machine's terminal forwarded to the route `CompletionOf`; a qualifying connection accepted on the loop owner thread is a direct view whose raw receive/send leaves take the owner-only direct slot table, and every other shape falls back to the general path unchanged. `count?` bounds the accepts, `announce` reports readiness, and the required `onBodyFailure` callback receives a contained per-connection body failure (a failure the callback raises is the route's error). The handler is a `HttpServerLeanin.BufferedHandler (ServerContext cap)`, the complete request body is read before dispatch and handed over as a `BodyReader`, and the handler's response body is drained before the head declares its size. Its per-connection loop runs as a compiled `async def`/`recurse` machine over raw `Io.recvRaw`/`Io.sendAllRaw` leaves with one per-request `RawCell` completion slot; the route's one-final-response, containment and worker-0 lane contract is unchanged. |
| `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` | Pinned group-carrier dispatch route. It serves through a `DispatchSelection`: `.inline` gives a `DispatchHandler Context` the connection's owner lane with fused owner-lane bookkeeping and `serveH1CarrierGroupPinnedStreaming`'s pipeline, refusal, limits, framing, reuse and handler-error behavior; `.mailbox` remains the merged base implementation (request state and route counters under their base locks, `PinnedConn.awaitLeaf` result delivery, base mailbox job code and drain loops) and buffers each request body on the owner lane, offering the handler computation to a `RequestMailbox`'s bounded `Mailbox`, suspending the connection in `PinnedConn.awaitLeaf` until the outcome returns so a full mailbox withholds that connection without parking its lane. A failed mailbox handler computation closes only its connection without a response byte, calls the required `onHandlerFailure` callback, and leaves the route serving. `DispatchOptions.admission?` bounds the connections currently being served at the accept boundary (occupancy released when an admitted connection ends; `none` admits every connection), and `DispatchRequest.lane?`/`BufferedRequest.lane?` carry the serving lane's `PinnedConn.acceptedLoopId?` identity, constant across a keep-alive session. Each dispatched request holds one teardown ticket through its response write or no-response close decision; `DispatchOptions.teardown` selects the route handler drain policy (`.settle` lossless default, `.abort`, or `.cancelAfter` on the caller's clock), `DispatchOptions.stop?` and the per-request `cancel?` tokens drive route and handler cancellation, and `serveH1CarrierGroupPinnedDispatchWithReport` returns the route's typed `DispatchReport`. The `.inline` selection uses fused owner-lane bookkeeping and `OwnerLaneCell` state; the `.mailbox` selection remains the merged base implementation deferred on `#298`/`#302`/`#316` and is not claimed lock-free or faster. Both `serveH1CarrierGroupPinnedDispatch` and `serveH1CarrierGroupPinnedDispatchWithReport` take an optional trailing `(readControls : ReadControls := {})` for their connection reads, and `DispatchOptions.stop?` remains route teardown only. |
| `HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming` | `Std.Http`-shaped streaming route. The handler has the `Std.Http.Server` request and response shape, and its `onContinue` decides `100-continue`; request head, framing, keep-alive, and interim decisions stay with the package-local streaming driver on the pinned v0.9.2 behavior, and a generated `Date` is added when the response carries none. |
| `HttpServerLeanin.Compat.serveH1SinglePinnedBuffered` | Buffered stock-handler route. It serves a `Std.Http.Server.Handler σ` value after the whole request body has been read, generates no `Date`, and never consults the stock `onContinue` or `onFailure` hooks. |
| `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` | Pinned group-carrier h2c HTTP/2 route. One accepted `PinnedConn` owns the protocol on its owner lane: it answers the client connection preface and initial SETTINGS with the server's SETTINGS and SETTINGS acknowledgement, frames request streams on distinct identifiers through the pure `Http.H2.Server` core, and writes every frame the core emits. `H2Options.dispatch` selects how each stream's handler work runs: the default `.mailbox` offers a bodyful stream's work to its own bounded mailbox with one receiving computation and `trySend`-only offers, so a stalled worker withholds that stream's receive credit while sibling streams complete, while a bodyless request (head with `END_STREAM`) takes one direct worker task with a constant `.end` body reader and no per-stream mailbox channel, work item, pending queue or close drain, started at the complete-frame-batch flush so a same-batch reset retires it before the handler starts while concurrency across bodyless streams is preserved; `.inline` buffers the request body on the owner lane and runs the handler on the connection's owner lane with no per-stream mailbox channel or worker. Body pieces carry cumulative stream offsets; a `.mailbox` route spawns one compiled connection reader child on the owner lane feeding the connection event channel while an `.inline` route uses a Pinned-native owner-lane connection loop reading through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and writing through `PinnedConn.send`/`sendAll` with no fixed/eager reader child or event channel (only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff ring and its reader child), and non-attested response body sources' IO runs on the route's H2 blocking pool (width `serveH2SharedPoolWidth = 16`); response body pumps are credit-bounded by `Http.H2.Server.maxResponsePendingBytes` (65536) through `State.responseCredit` (a per-stream capacity-1 credit channel on `.mailbox`, direct owner-lane slicing on `.inline`), and every non-head-only trailer-free response uses uniform framing (each non-empty source piece as non-final DATA, then one empty final DATA with `END_STREAM`); an eligible strict attested eager response (`BodySource.eagerBytes?` matching its declared length, at most `h2InlineResponseBufferLimit` octets, no `Trailer` header field, non-head-only) is delivered from its attested bytes regardless of `inlineResponsePrefetch`, as one response batch event from the stream worker to the owner lane with no reader open or blocking-pool hop. A stream-local failure before any response byte resets only that stream (`RST_STREAM` INTERNAL_ERROR); connection-level failures write a GOAWAY with the mapped RFC 9113 error code before closing. The required `onFailure : H2Failure → IO Unit` receives every failure, including on every connection end. The handler is an `H2StreamingHandler Context` over an `H2Request` and `H2BodyReader`, and its trailer-aware sibling `serveH2CarrierGroupPinnedStreamingTrailers` takes an `H2TrailerStreamingHandler Context` over `H2Response` (`head : Http.Server.Response`, `trailers : Array Http.Header := #[]`) whose nonempty trailers are emitted as a trailing HEADERS block with `END_STREAM` after the body drains; `H2Options.serverSettings` configures the advertised SETTINGS; `H2Options.readControls` (default `{}`) governs the connection reader's `PinnedConn.recvWith?` reads; `H2Options.inlineResponsePrefetch : Bool := false` gates non-attested inline response delivery: the default `false` streams every non-attested inline response body source (`HEADERS` before opening or pulling, terminal `.end`), `true` opts non-attested inline sources into the bounded `h2InlineResponseBufferLimit` fast path for a known exact `source.length` at most 4096 with no `Trailer` header field (`true` is the caller's pre-read attestation), and the option is ignored under `.mailbox` for non-attested sources; `H2Options.telemetry` (inert `Http.Telemetry.Observer.inert` default), `H2Options.routeTemplate` (default `none`), `H2Options.streamLocal` (default `none`) and `H2Options.serverTelemetry : Option H2ServerTelemetry := none` expose the HTTP/2 telemetry seam, with `serverTelemetry` authoritative over legacy `telemetry`/`streamLocal` when present (see the HTTP/2 telemetry section); the route is h2c only with no admission bound. |
| `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` | Pinned group-carrier h2c HTTP/2 route with fixed `.inline` dispatch: the `h2-carrier-group-pinned-streaming-inline` serving shape. The group accepts on `p` carriers of the executor, every accepted connection is a `PinnedConn` body owned by the loop that accepted it, and each stream's handler runs on that connection's owner lane with no per-stream mailbox channel, worker computation or channel work item and with handler execution serialized per connection. `H2InlineOptions` carries `serverSettings`, `readControls` (both with the `H2Options` defaults), `inlineResponsePrefetch : Bool := false`, and the inert-by-default `telemetry`, `routeTemplate`, `streamLocal` and `serverTelemetry : Option H2ServerTelemetry := none` fields, so mailbox dispatch is unrepresentable; `serverTelemetry` is authoritative over legacy `telemetry`/`streamLocal` when present (see the HTTP/2 telemetry section). The Pinned-native owner-lane connection loop, writer, body cursors, failure policy, non-attested blocking-pool response sources (width `serveH2SharedPoolWidth = 16`), uniform non-final DATA plus empty final DATA `END_STREAM` framing, credit-bounded response pumps and stage instrument are those of `serveH2CarrierGroupPinnedStreaming`; the owner-lane loop reads through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and writes through `PinnedConn.send`/`sendAll`, no fixed/eager inline path creates a reader child or event channel (only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff ring and its reader child), and non-fast streaming response pumps run as owner-lane `BlockingPool.spawnBlockingDirect` continuations returning to the owner so the owner observes a peer reset during a live response; the trailer-aware sibling `serveH2CarrierGroupPinnedStreamingInlineTrailers` takes an `H2TrailerStreamingHandler Context` over `H2Response`; an eligible strict attested eager response is delivered from its attested bytes on the owner lane regardless of `inlineResponsePrefetch`, and `serveH2CarrierGroupPinnedStreamingInline` maps `H2InlineOptions.inlineResponsePrefetch` into inline delivery for non-attested sources (default `false` streams every non-attested inline source with `HEADERS` before opening or pulling and terminal `.end`; `true` opts non-attested inline sources into the bounded `h2InlineResponseBufferLimit` fast path for a known exact `source.length` at most 4096 with no `Trailer` header field as the caller's pre-read attestation); public route signatures are unchanged except for the two additive option fields; `serveH2CarrierGroupPinnedStreaming` and `serveH2CarrierGroupPinnedStreamingInline` keep their existing behavior when the optional trailing `onAccepted? : Option (Option Nat → IO Unit) := none` observer is omitted, while gaining that optional accepted-connection observer (`none` performs no observation call). It takes the same `count?`/`forceHandoff`/`announce` startup controls, `H2StreamingHandler Context` and required `onFailure : H2Failure → IO Unit` as `serveH2CarrierGroupPinnedStreaming`. |
| `HttpServerLeanin.serveH2SinglePinnedStreaming` | Caller-owned h2c HTTP/2 route on LeanIn's public `Runtime.servePinned`. The caller supplies its own `CarrierLoop`, executor, handler context, address, `H2StreamingHandler Context` and required `onFailure : H2Failure → IO Unit`, with `H2InlineOptions` (`serverSettings`, `readControls`, `inlineResponsePrefetch : Bool := false`, inert `telemetry`, `routeTemplate`, `streamLocal` and `serverTelemetry : Option H2ServerTelemetry := none`, fixed `.inline` dispatch), `count?` and `announce`. `Runtime.servePinned` accepts on the caller's loop with `count?`/announce/close-once rollback and stop-safe drain, launches each accepted `PinnedConn` body non-blockingly on the accepting worker's owner lane with pinned delivery installed, and returns typed `PinnedServeRefusal` (`.nonOwner`, `.unregisteredThread`, `.stoppedLane`) and `PinnedServeFailure` (`.refused`, `.failed`) unchanged in `IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`. The Pinned-native owner-lane connection loop, writer, body cursors, failure policy and non-attested blocking-pool response path (width `serveH2SharedPoolWidth = 16`) are `serveH2CarrierGroupPinnedStreaming`'s with fixed `.inline`; the owner-lane loop reads through `PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and writes through `PinnedConn.send`/`sendAll`, with no fixed/eager reader child or event channel (only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff ring and its reader child); its trailer-aware sibling `serveH2SinglePinnedStreamingTrailers` takes an `H2TrailerStreamingHandler Context` over `H2Response`; non-fast inline streaming response pumps run as owner-lane `BlockingPool.spawnBlockingDirect` continuations returning to the owner so the owner observes a peer reset during a live response; an eligible strict attested eager response is delivered from its attested bytes on the owner lane regardless of the option; every non-head-only trailer-free response uses uniform non-final DATA plus one empty final DATA `END_STREAM` framing and every streaming pump is credit-bounded by `Http.H2.Server.maxResponsePendingBytes`; the route maps `inlineResponsePrefetch` for non-attested sources (default `false` streams every non-attested inline source; `true` opts non-attested inline sources into the bounded `h2InlineResponseBufferLimit` fast path for a known exact `source.length` at most 4096 with no `Trailer` header field as the caller's pre-read attestation); public route signatures are unchanged except for the additive option fields; the route owns and shuts down its response-source blocking pool (width `serveH2SharedPoolWidth = 16`, `shutdownAndWait` waits for every worker and is unbounded if a job never returns) and reads the diagnostic `H2_STAGE_INSTRUMENT` as `serveH2CarrierGroupPinnedStreaming` does. |
| `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` | Streaming-response-sink sibling entry point reusing the h1/carrier-group/pinned/streaming route cell. It takes a `PinnedResponsePlanHandler Context` over `PinnedStreamingRequest`, whose `body` is a `PinnedStreamingBodyReader` exposing chunked request trailers before `.end`; a `.finite` `ResponsePlan` is written by the existing response writer, while a `.streaming` plan commits and flushes its `StreamingResponseHead` before running its producer against an opaque `ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`). The owner-lane driver services a capacity-1 `StreamJob` with retained `Submitted` read/job waits (`SelectArm.submitted`/`Submitted.cancelAndDrain`, `#233`), never uses the blocking pool for streaming plans, validates response trailers before any response byte, and closes the sink/cancels the producer on peer close/reset/route stop. A malformed request head is answered with a fixed bounded HTTP/1.1 `400` response (no reflected bytes, `Content-Length: 0`, `Connection: close`) and closes only that connection; truncated/timed-out/closed head reads and pre-head handler/plan failures write zero response bytes, and post-head producer failures leave the committed head and any already-written pieces without a terminal chunk while siblings and the accept group keep serving and the route result stays `.ok ()`. The route takes an additive trailing optional `onBodyFailure : IO.Error → IO Unit := fun _ => pure ()`, invoked once on the connection's owner lane with the exact `IO.Error` for each contained per-connection failure (an answered malformed-head `400` is a request refusal and does not invoke it; the default no-op is documented silent containment; a callback throw remains group-fatal), followed by the additive trailing optional `autoContinue : Bool := true` (`Expect: 100-continue` interim policy: default sends exactly `HttpServerLeanin.H1.continueBytes` before dispatch for a valid bodyful `Expect: 100-continue`; `false` answers `417` with `Content-Length: 0`, one `Connection: close`, empty reason phrase and no body read, handler dispatch or `onBodyFailure` report; bodyless, unknown `Expect` and no `Expect` are unchanged; admission `400`/`501`/`431`/`413` refusals run first with no interim). Listener, bind, startup, accept and executor-stop failures remain group-fatal and surface as the route's error. |
| `HttpServerLeanin.serveH1SinglePinnedStreamingSink` | Streaming-response-sink sibling entry point reusing the h1/single/pinned/streaming route cell on a caller-owned `CarrierLoop` (`n = 1`). It takes the same `PinnedResponsePlanHandler Context`, `PinnedStreamingRequest`/`PinnedStreamingBodyReader` and opaque `ResponseSink`; `.finite` plans use the existing response writer and `.streaming` plans commit/flush the head before the owner-lane producer, expose chunked request trailers before `.end`, use no blocking-pool worker for streaming plans, and preserve the single-pinned route's typed refusals, stop-safe drain, containment and width-4 finite compatibility pool. A malformed request head is answered with the same fixed bounded HTTP/1.1 `400` response (no reflected bytes, `Content-Length: 0`, `Connection: close`) and closes only that connection; truncated/timed-out/closed head reads and pre-head handler/plan failures write zero response bytes, and post-head producer failures leave the committed head and any already-written pieces without a terminal chunk while siblings keep serving and the route result stays `.ok ()`. Each contained error is reported once to the required `onBodyFailure` (an answered malformed-head `400` is a request refusal and invokes no callback); a callback throw stops accepting and returns the route's error, while startup, listener, accept and executor-stop failures remain group-fatal. The route also takes an additive trailing optional `autoContinue : Bool := true` after `readControls` (the required `onBodyFailure` position is unchanged): default-enabled valid bodyful `Expect: 100-continue` requests receive exactly `HttpServerLeanin.H1.continueBytes` before dispatch, `autoContinue := false` answers `417` with `Content-Length: 0`, one `Connection: close`, empty reason phrase and no body read, handler dispatch or `onBodyFailure` report, and bodyless, unknown `Expect` and no `Expect` requests are unchanged; admission `400`/`501`/`431`/`413` refusals run before the continue decision with no interim. |
| `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` | Unix-domain H1 streaming-response-sink sibling entry point reusing the h1/single/pinned/streaming route cell over a filesystem Unix-domain socket path (`ByteArray`) on a caller-owned `CarrierLoop` (`n = 1`), served through `LeanIn.Net.Unix.servePinnedListener` with one acceptor on worker 0's owner lane. It takes the same `PinnedResponsePlanHandler Context`, `PinnedStreamingRequest`/`PinnedStreamingBodyReader` and opaque `ResponseSink`, `RequestLimits`, `count?`, `announce : ByteArray → LeanIn.Runtime.ListenerRoute → IO Unit` receiving the exact bound path bytes, required `onBodyFailure`, defaulted `onAccepted?`, `readControls`, `autoContinue`, `connectionContext? : Option (Admission.ConnectionFacts → Context → IO Context) := none`, required `onConnectionFailure`, defaulted `telemetry?`, and an optional trailing `credentialReader?` test seam. At accepted-connection body entry on the owner lane and before any head read, context factory or `onAccepted?`, it reads the peer credentials once (default `LeanIn.Net.Unix.pinnedPeerCredentials`), builds `Admission.ConnectionFacts` (`path : ByteArray`, `peerCredentials : LeanIn.Net.Unix.PeerCredentials`), maps a typed credential error through `Admission.peerCredentialsError` and reports it once to `onConnectionFailure`, and fails closed with zero response bytes and no head/request parse, factory, `onAccepted?`, handler, `onBodyFailure` or request/limit lifecycle while sibling connections keep serving; a throwing factory reports its exact `IO.Error` once and fails closed identically, and a throwing `onConnectionFailure` surfaces as `.error (.failed callbackError)`. Parser, limits, keep-alive, `autoContinue`, lifecycle, cancellation, containment, typed pre-start refusals (`.nonOwner`/`.unregisteredThread`/`.stoppedLane` bind nothing) and the width-4 blocking pool are shared with the IP single-pinned sink route, with no second accept loop; no IP address or port is queried or fabricated; the contract and peer-credential semantics are Linux-only; no TLS, HTTP/2, WebSocket or abstract-namespace sockets over Unix. |
| `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink` | Streaming-response-sink sibling entry point reusing the h2/carrier-group/pinned/streaming route cell and `H2Options.dispatch` (`.mailbox` default or `.inline`). It takes an `H2ResponsePlanHandler Context`; a `ResponsePlanResult.finite` response delegates to the existing H2 fast paths, while `.streaming` validates status/head-only/trailers before any byte, commits the head on the owner lane, and runs the producer off-owner against an opaque `H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status` EAsync operations) through a capacity-1 `StreamJob` with response-credit backpressure, trailers/end framing, reset/GOAWAY/stop cancellation and no blocking-pool pinning. An optional trailing `(ownerLaneHandler : Bool := false)` selects the opt-in bodyful `.mailbox` receiver execution: `true` runs a bodyful `.mailbox` handler as a plain `Task.Async` receiver through `connection.spawnWorker` with the firing worker's owner-lane identity, while the mailbox channel, per-stream cursor, bounded capacity, pending queue, credit reporting and reset/GOAWAY drain are unchanged; `false` keeps the existing compiled receiver and handler behavior byte-for-byte. |
| `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink` | Streaming-response-sink sibling entry point reusing the h2/carrier-group/pinned/streaming route cell with fixed `.inline` dispatch and `H2InlineOptions`. It takes an `H2ResponsePlanHandler Context` and preserves the inline finite fast paths; streaming plans commit the head on the owner lane and run the producer off-owner through the same capacity-1 `StreamJob`/sink-op path as the group sink sibling, with status/head-only/trailer refusal, credit-bounded writes and reset/GOAWAY/stop cancellation. |
| `HttpServerLeanin.serveH2SinglePinnedStreamingSink` | Streaming-response-sink sibling entry point reusing the h2/single/pinned/streaming route cell on the caller-owned `CarrierLoop` with fixed `.inline` dispatch and `H2InlineOptions`. It takes an `H2ResponsePlanHandler Context`, delegates `.finite` results to the existing single-route delivery, and commits/flushes streaming heads before off-owner capacity-1 `StreamJob` producers, with the same `H2ResponseSink` operations, trailer/end framing, credit backpressure, cancellation and typed refusals as the group sink siblings. |

Failure containment of the streaming-response-sink routes. The two IP H1 sink routes contain every
per-connection failure as described under the HTTP/1.1 request-head and connection-failure
narrative below: a malformed request head is answered with the fixed bounded `400`, head-read
failures write zero response bytes, pre-head handler/plan failures write zero response bytes, and
post-head streaming producer failures abort only that connection with the committed head and
already-written pieces and no terminal chunk while siblings and the accept group keep serving with
result `.ok ()`. The group sink route's additive trailing optional
`onBodyFailure : IO.Error → IO Unit := fun _ => pure ()` is invoked once on the owner lane with the
exact error for each contained per-connection failure (answered malformed-head `400` refusals are
request refusals and invoke neither route's callback); the default no-op is documented silent
containment, and a callback throw remains group-fatal. Listener, bind, startup, accept and
executor-stop failures remain group-fatal and surface as the route's error. The three H2
streaming-response-sink sibling routes were assessed against the same containment matrix and need
no source change: pre-head handler/plan failures are stream-local `RST_STREAM(INTERNAL_ERROR)` plus
`onFailure (.stream …)` with sibling streams continuing; post-head response-source failures are
connection-level `GOAWAY` plus `failAll` reported through `onFailure`; malformed preface/frame/head
and read EOF/timeout/closed/stop failures are handled as typed connection failures inside the
connection runtime; and listener/accept/executor-stop failures remain group-fatal. The two additive
non-canonical unified H1/h2c streaming-sink routes (`serveUnifiedCarrierGroupPinnedStreamingSink`
and `serveTlsUnifiedCarrierGroupPinnedStreamingSink`) serve the same H1/H2 sink plans over one
cleartext or TLS listener with per-connection protocol selection and connection-local failure
containment; see `### Unified cleartext and TLS streaming-sink routes`.

On the three H1 streaming-response-sink routes (the two IP H1 sink routes and the Unix-domain
`serveH1SinglePinnedStreamingSinkUnix`) the additive trailing optional
`autoContinue : Bool := true` governs `Expect: 100-continue`. A bodyful request whose `Expect`
field lists the `100-continue` token (comma-split, trimmed, ASCII case-insensitive, the
`HttpServerLeanin.H1.expectsContinue` rule) receives exactly
`HttpServerLeanin.H1.continueBytes` on the connection before the handler runs or its body cursor
is built when `autoContinue` is `true` (the default). When `autoContinue := false`, such a
request is answered before any body read, cursor allocation or handler invocation with the final
`417` refusal (`Content-Length: 0`, one `Connection: close`, empty reason phrase), the connection
closes, and `onBodyFailure` is not invoked because it is an answered request refusal. Admission
runs first and unchanged: a `400`, `501`, `431` or `413` refusal is written and closed with no
`100`, and an over-limit fixed body keeps its existing `413`. A bodyless request (including
`Content-Length: 0`), an unknown `Expect` token or no `Expect` leaves the route's behavior
unchanged with no `100` and no `417`; no interim is written after a final response head, and the
HTTP/2 routes never write an HTTP/1.1 interim. Before this option the two IP routes sent no interim
for `Expect: 100-continue` and had no `417` path: the `417` refusal is the explicit
`autoContinue := false` behavior rather than a preserved refusal.

Current HTTP/2 response contract (shared by all three serving routes and their trailer-aware
siblings): `H2Response` carries `head : Http.Server.Response` and `trailers : Array Http.Header := #[]`; `H2TrailerStreamingHandler` is the trailer-aware handler alias; and
`Http.H2.Server.Event.responseTrailers` with `Http.H2.Server.encodeResponseTrailers` frames
trailing headers as a trailing HEADERS/CONTINUATION block carrying `END_STREAM` after every
buffered body DATA octet drains under flow control. Trailers are validated after the response
head and before local close or a final body chunk; pseudo-header fields, connection-specific
fields, trailers before the head, after local close or after a final piece, and duplicate
trailers blocks are refused as local `.invalidEvent`s. A trailer-bearing response never takes the
attested or prefetch fast path; a head-only response (HEAD, a no-body status, or 205) with
nonempty trailers is a pre-byte stream-local refusal, and reset, GOAWAY or connection failure
discards pending trailers through the existing typed failure path. Every non-head-only
trailer-free response uses uniform framing on both dispatch selections: each non-empty source
piece is emitted immediately as non-final DATA (zero-sized pieces skipped, no one-piece
lookahead), and completion emits one empty final DATA with `END_STREAM`; prefetch and attested
responses use the same wire framing while attested keeps zero source opens and one action batch.
`Http.H2.Server.maxResponsePendingBytes` (`65536`) bounds one stream's buffered unsent response
body; `State.responsePendingBytes` and `State.responseCredit` expose the pending octets and
remaining budget, and an over-bound `.responseChunk` is refused as a typed `.invalidEvent`.
Every route streaming pump requests response pending credit through
`ServerEvent.responseCreditRequest`, slices each source piece to the granted credit, sends one
chunk at a time, and awaits a fresh grant on a per-stream capacity-1 credit channel after each
DATA chunk without pulling while credit is zero; a reset, retirement, GOAWAY or connection
failure closes the credit channel and stops the pump. A `.mailbox` route spawns one compiled
connection reader child per connection feeding the connection's event channel; an `.inline` route
uses a Pinned-native owner-lane connection loop reading through `PinnedConn.recvOnDeliverRoute`
or `PinnedConn.recvWithPinned` and writing through `PinnedConn.send`/`sendAll`, with no fixed/eager
reader child or event channel (only off-owner completions lazily create the bounded targeted
`LaneHandoff.Mpsc` handoff ring and its reader child). Inline handlers still run serially on the
owner lane until return, while a non-fast inline streaming response's pump runs as an owner-lane
`BlockingPool.spawnBlockingDirect` continuation returning to the owner so independent long-lived
streams progress and the owner observes a peer `RST_STREAM`/GOAWAY during a live response.
Non-attested response sources on the H2 routes use the
route's H2 response-source blocking pool at `serveH2SharedPoolWidth = 16`, so more than four
concurrent long-lived streaming responses progress; H1 routes keep their own width-4 pool.

The inline HTTP/2 response fast path is gated by the additive `H2Options.inlineResponsePrefetch : Bool := false` and `H2InlineOptions.inlineResponsePrefetch : Bool := false` options for non-attested sources, with public
`HttpServerLeanin.h2InlineResponseBufferLimit` (`4096`) as its bound. An eligible strict attested
eager response — `BodySource.eagerBytes?` present with declared `length` equal to its bytes' size,
at most `4096` octets, no `Trailer` header field (matched ASCII-case-insensitively), on a
non-head-only final response — is delivered from its attested bytes regardless of
`inlineResponsePrefetch`: on inline routes the owner lane steps its head and body as one action
batch with no reader open and no blocking-pool hop, and on `.mailbox` routes the stream worker
hands it to the owner lane as one response batch event with no reader open or blocking-pool hop.
Otherwise, with the default `false`, every non-attested inline response body source streams
through the generic streaming machine: `HEADERS` is written on the owner lane before the source
is opened or pulled, an owner-lane response pump pulls the source to its terminal `.end` through
`BlockingPool.spawnBlockingDirect` continuations returning to the owner lane and feeds every
non-empty piece as non-final DATA plus one empty final DATA with `END_STREAM` under the response
pending credit bound, including known-small sources gated at `openReader` or first pull, and the
owner observes a peer reset during a live response. With `true`, a non-attested response body source is eligible when its
known exact `source.length` is at most `4096` and the response carries no `Trailer` header field
(matched ASCII-case-insensitively); an eligible response drains its source in one blocking-pool
action (opening the source and pulling its pieces up to the exact declared length, with no
terminal `.end` pull for a positive length) and its `HEADERS`/`CONTINUATION` and `DATA` events are
stepped through the pure core as one action batch so they coalesce into one write batch where
flow control permits; `true` is the caller's attestation that response body sources on the route
are safe to pre-read (do not block `openReader` or the first `next`). Under peer flow-control
backpressure, such as a zero or small initial stream send window, an eligible response remains on
its fast path: it handles only its declared body of at most `4096` octets, buffers that bounded
body in the pure core response body, writes `HEADERS`, and withholds `DATA` until a peer
`WINDOW_UPDATE` supplies send credit, preserving header and body order with no loss; core flow
control is never bypassed. Source-side gated or backpressured sources stay on the streaming
machine under the default `inlineResponsePrefetch := false` and in ineligible-shape fallback,
while `true` remains the caller's attestation that route sources are safe to pre-read; no send
window is bypassed. Head-only and bodyless responses send the head with `END_STREAM` and never
open their source. Unknown-length and streaming sources, sources longer than `4096`, responses
carrying a `Trailer` header field, and a source that overruns its declared length keep the
existing streaming delivery machine under either option value for non-attested sources; flow
control, failure mapping, reset, stop and cancellation behavior are preserved.
`inlineResponsePrefetch` is ignored under `.mailbox` for non-attested response sources, whose
generic streaming response machine uses the same credit-bounded uniform framing; `serveH2CarrierGroupPinnedStreamingInline` and
`serveH2SinglePinnedStreaming` map `H2InlineOptions.inlineResponsePrefetch` into inline delivery,
and the public route signatures are unchanged except for the two additive option fields. A
bodyless `.mailbox` request (head with `END_STREAM`) takes one direct worker task with a constant
`.end` body reader and no per-stream mailbox channel, work item, pending queue or close drain,
started at the complete-frame-batch flush so a same-batch reset retires it before the handler
starts while concurrency across bodyless streams is preserved; bodyful `.mailbox` requests keep
the per-stream mailbox. In `bench/ServeBench.lean`, the bench handler's fixed 200-byte
`BodySource.ofBytes` response is a strict attested eager response, so the
`h2-carrier-group-pinned-streaming-dispatch-inline` and
`h2-carrier-group-pinned-streaming-inline` arms take the attested fast path regardless of
`inlineResponsePrefetch`; the inline arms set `inlineResponsePrefetch := true` for non-attested
sources, `h2-carrier-group-pinned-streaming` sends the attested response as one response batch
event and uses the direct worker for bodyless requests, and default routes
(`inlineResponsePrefetch := false`) stream non-attested inline sources and ignore the option on
non-attested `.mailbox` sources.

`ReadControls` carries optional `clock?`, `stop?` and `readDeadline?` fields for the pinned
routes' connection reads; its empty default uses the route's own live clock with no per-call
deadline and no stop arm, preserving the existing read behavior. `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`,
`serveH1CarrierGroupPinnedBuffered`, `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedDispatchWithReport` and
`serveH1CarrierGroupPinnedDispatch` accept it as an
optional trailing `(readControls : ReadControls := {})`, and `serveH2CarrierGroupPinnedStreaming` accepts it as
`H2Options.readControls` while `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` accept it as
`H2InlineOptions.readControls`.
Each pinned H1 connection is read through `PinnedConn.recvWithPinned` (direct receive) and
written through `PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute` under the
route's resolved clock and per-call controls; the HTTP/2 routes read through `PinnedConn.recvWith?`
from their compiled connection reader child: on the server routes they govern the request-head read, the live request-body
pull and `UpgradeChannel.recv` (including `serveH1SinglePinnedStreaming`'s head and live body
reads); on `serveH1CarrierGroupPinnedBuffered` they govern the request-head read
and buffered body reads; on `serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline` and `serveH2SinglePinnedStreaming` they govern the
connection reader. `DispatchOptions.stop?`
remains route teardown only and is not a connection-read control.

The group binds the caller's address on its carriers for the pinned `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`,
`serveH1CarrierGroupPinnedBuffered`, `serveH1CarrierGroupPinnedDispatch`, `serveH2CarrierGroupPinnedStreaming` and `serveH2CarrierGroupPinnedStreamingInline` routes;
`serveH2SinglePinnedStreaming` and `serveH1SinglePinnedStreaming` instead bind and announce on the caller's own
loop through `Runtime.servePinned`.
On `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingUpgrade`, LeanIn stops accepting after the first handler error, and neither
route promises whether already-accepted
sibling bodies complete or are cancelled relative to route return; each accepted connection closes
on its own owner when its body or handover returns. After the group result the
route shuts its blocking pool down with `shutdownAndWait`, which waits for every worker and is
unbounded if a job never returns. `serveH1CarrierGroupPinnedDispatch` is the exception with a route-owned teardown
episode. One ticket per dispatched request covers handler execution through the response write or
no-response close decision, and teardown is claimed first-wins by `DispatchOptions.stop?` (fired
with `LeanIn.Task.Cancel.cancel`), an actual inline handler failure, or natural group return. It
stops accepting handlers, closes the route handler drain under `DispatchOptions.teardown`
(`.settle` waits every ticket without cancelling, `.abort` requests cancellation once, and
`.cancelAfter clock after` cancels at the caller-supplied `Clock`'s deadline and reads no live
clock), shuts a `.mailbox` selection's mailbox down, shuts and waits for the blocking pool, and
observes the group's connection drain. `serveH1CarrierGroupPinnedDispatch` keeps its pair result;
`serveH1CarrierGroupPinnedDispatchWithReport` returns the `DispatchReport` with the terminal `CloseOutcome`, one
`StepRecord` per step in fixed order (`stopAccepting`, `drainHandlers`, `closeMailboxes`,
`closeBlockingPool`, `waitConnections`), the group and handler `Drain.Report` values, first-wins
`HandlerCounts`, `refusedConnections`, and `mailbox?`. `DispatchOptions.stop?` stops route
admission and handlers, not LeanIn's listener: a post-stop connection is closed at the route
boundary with zero request or response bytes and counted in `refusedConnections`, a post-stop
request on an existing connection is refused with zero response bytes and counted in
`handlerOutcomes.refused`, and LeanIn's listener ends only on `count?` exhaustion, a first handler
error, or executor stop, so an unbounded stop-token run keeps serving refused connections until
executor stop. An inline handler that ignores cancellation keeps its ticket unsettled and close
waits; with the default `readControls`, an idle keep-alive connection parked in a request read is
not interrupted (a supplied `readControls.stop?` or `readControls.readDeadline?` applies to those
reads); and a blocking-pool response-body producer that never returns keeps its response write,
ticket and pool wait open.
`serveH1SinglePinnedBuffered` binds its own listener on the caller's loop,
stops accepting when `count?` is reached or an accept failure stops it, and returns with
its serving result. It runs on LeanIn's single-owner direct route (`Runtime.serveSingleOwner`):
that route's documented inline-body precondition is that the body's initial call runs inline on
the accept loop owner-thread step (no per-body `Runtime.Spawn.spawnCallerLaneOn` launch), that a
body never invoking `completion` stays unsettled like a parked `serveH1SinglePinnedBuffered` body, and that a raw
`IO.Error` thrown before the terminal becomes the body's `.error` terminal while one thrown
after the terminal is rethrown unchanged. This route's body schedules the compiled
`serveSharedConnectionMachine` on worker 0's pinned lane through public
`Runtime.Spawn.spawnCallerLane` and returns after scheduling, satisfying that precondition; its
wrapper forwards the machine's typed terminal to the route `CompletionOf`
(`completion.done`/`completion.fail`), maps a raw throw before the terminal to `completion.fail`,
and rethrows one after the terminal. When the
accept launch runs on the loop owner thread the body receives the route's direct-view `Conn`, so a qualifying connection's raw
receive and send leaves take LeanIn's owner-only direct slot table, and every other shape falls
back to the general path unchanged. The compiled connection machine sets up the connection's
cancellation token and push once and runs `handleConnectionBuffered` as a compiled
`async def`/`recurse` loop through a `try`/`catch`; the loop awaits one per-request `RawCell`
exchange whose plain IO callbacks use manual `Io.recvRaw` leaves and writes each prepared
response with one `Io.sendAllRaw` leaf. A raw throw while the request
exchange is pending settles that request's cell error and is contained to the connection; a raw
throw after settlement rethrows unchanged as the route's error. A per-connection body failure is
contained: the connection closes,
`onBodyFailure` receives the error, and the route keeps accepting the remaining `count?`
connections, so its result stays `.ok` unless startup, accept, or close fails. The callback is
required, and a failure it raises is not contained: it becomes the route's error. LeanIn's bare
single-owner route instead stops accepting on the first admitted-body failure and reports it as
the call's error; that fail-stop policy is available only by not using this adapter route.
`StdHandler` and `Compat` serve the caller-bound listener, accept until the caller's executor
reports stopping, and then drain the connections already in flight.

On the five axes `serveH1SinglePinnedBuffered` is single/pinned/buffered/h1: one caller-owned loop with 1
acceptor and 1 worker, the acceptor being worker 0 on that loop, and the compiled connection
body scheduled on worker 0's pinned lane; the existing `bench-serving --mode h1-single-pinned-buffered` mode
(legacy `h1-shared` accepted as an input alias) drives it and is preserved for the historical
20-arm matrix.

`serveH1CarrierGroupQueuedBuffered` serves HTTP/1.1 on the carrier-group/queued/buffered/h1 route. The caller
supplies the executor, its own generic handler `Context`, `p` carriers, the address, a
`BufferedHandler Context` handler, optional `RequestLimits`, optional `count?`, `forceHandoff` and
`announce` startup controls, the required `onBodyFailure : IO.Error → IO Unit` callback, and
optional `onAccepted? : Option (Option Nat → IO Unit)`. On the five axes: topology is
`carrier-group`, with `p` workers = `p` carriers = `p` acceptors, one acceptor on each
carrier/worker sharing one group-bound listener/port; placement is `queued` with rehome: for
`p > 1`, each accepted fresh connection is rehomed through public `Conn.rehome` to a target
carrier's loop chosen round-robin from the other carriers, and its buffered body and handler run
inline on that target carrier's owner lane with a per-connection delivery route installed
(`Conn.setDelivery`, direct view when qualified and the general fallback otherwise); `p = 1`
runs the body on its own carrier's owner lane without rehome, and on the v0.30.0 pinned
group-listener path accepted connections are `pinned := true` so `Io.directViewPlan` returns
`none` and direct-slot counts record `hits=0` and `fallbacks=0`; handler contract is `buffered`
over the `BufferedHandler` alias (`Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response`; the identifier names the
handler type, not a placement), so the complete request body is read before dispatch and the
response body is drained before the head declares its size; protocol is `h1`. Request semantics
match `serveH1SinglePinnedBuffered`: request-limits refusals, keep-alive reuse, at most one final response per
exchange, and a complete buffered response. A failure while serving one admitted connection is
contained to that connection: the connection closes, `onBodyFailure` receives the error once, and
the route keeps serving while its result stays `.ok ()`; a failure raised by `onBodyFailure`
itself propagates as the route's result error, and startup, accept, or close failures surface in
the route result as well. When `onAccepted?` is `some observe`, the accepting carrier reads
public `Conn.acceptedLoopId?` once before any rehome and passes that accepting-loop value to
`observe` on the target body lane before serving; `none` performs no observation call, and
observation changes no serving semantics. `p = 1` is one worker = one carrier = one acceptor, the
same route's single-carrier instance. The existing `serveH1SinglePinnedBuffered` stays
single/pinned/buffered/h1 unchanged.

`serveH1CarrierGroupPinnedBuffered` serves HTTP/1.1 on the carrier-group/pinned/buffered/h1 route. The
caller supplies the executor, its own generic handler `Context`, `p` carriers, the address, a
`BufferedHandler Context` handler, optional `RequestLimits`, optional `count?`, `forceHandoff` and
`announce` startup controls, the required `onBodyFailure : IO.Error → IO Unit` callback, optional
`onAccepted? : Option (Option Nat → IO Unit)` and optional trailing
`(readControls : ReadControls := {})`. On the five axes: topology is `carrier-group`, with
`p` workers = `p` carriers = `p` acceptors, one acceptor on each carrier/worker sharing one
group-bound listener/port (`p = 1` is its single-acceptor instance); placement is `pinned`, with
each accepted connection a `PinnedConn` body on the accepting carrier's owner lane through LeanIn's
pinned group route `Runtime.serveGroupCarriers` (`PinnedConn → Pinned Unit`): request parsing, the
buffered body read, handler computation, buffered response preparation/drain and response write
stay on that owner lane, with no queued placement, no shared inject, no cross-carrier migration and
no route-owned blocking pool; handler contract is `buffered` over the `BufferedHandler` alias, so the
complete request body is read before dispatch and the response body is drained before the head
declares its size; protocol is `h1`. The connection loop runs directly in `Pinned` on the owner
lane (not a compiled `recvWith?`/`sendAsync` machine): it reads through
`PinnedConn.recvWithPinned` under the resolved `ReadControls` and per-call controls, writes
response chunks through `PinnedConn.sendOnDeliverRoute` or one coalesced
`PinnedConn.sendAllOnDeliverRoute` batch, keeps per-connection state in one unpublished
`OwnerLaneCell` with `PinnedConn.liftIO` bookkeeping, and binds its handler owner context once
per connection so the handler's `EAsync` steps on that owner lane; unlike
`serveH1SinglePinnedBuffered`, this route has no raw `Conn`/direct-view slot table.
Because there is no route-owned blocking pool, buffered response-source drain and preparation run
on the accepting owner lane, so a blocking response-body producer occupies its accepting carrier.
Buffered semantics match `serveH1SinglePinnedBuffered`: a complete request body before dispatch and a drained
response body before the head declares its size, with `431` head/trailer, `400`
malformed/duplicate framing, `413` fixed body over cap and `501` unsupported final coding refusals
closing before the handler runs, keep-alive reuse, at most one final response, an informational
`101` refused before any response byte, no handover, and `204`/`205`/`HEAD`/no-body handling. A
pending or connection-scoped failure — a handler throw, response preparation failure, malformed
body or transport failure — is contained to its connection: it closes with zero bytes when it
occurs before a response, the exact `IO.Error` is reported once to `onBodyFailure`, and the route
keeps serving with result `.ok ()`; a failure raised by `onBodyFailure` propagates as the route's
exact error, and startup, accept or close errors surface in the route result. A synchronous or
scheduled raw throw after handler outcome settlement follows `serveH1SinglePinnedBuffered`'s fail-exchange
arbitration: it is not dropped or contained and becomes the route's exact `.error` without calling
`onBodyFailure`. When `onAccepted?` is `some observe`, each accepted connection calls public
`PinnedConn.acceptedLoopId?` once on its owner lane and passes the result to `observe`; `none`
performs no observation call and changes no serving semantics. `count?` bounds the group's accepts
and `forceHandoff` selects LeanIn's single-acceptor fallback; `announce` reports the bound address
and listener route once; `readControls` governs the head and buffered body reads with an empty
default using the route's own live clock, no per-read deadline and no stop arm. The focused
scaling harness drives it as `h1-carrier-group-pinned-buffered-n`
(`bench-serving --mode h1-carrier-group-pinned-buffered --workers n` for `n` in `{1,2,4,8}`); the historical
single shapes `serveH1SinglePinnedBuffered` (single/pinned/buffered/h1) and `serveH2SinglePinnedStreaming`
(single/pinned/streaming/h2) are not scaling arms, and the single-topology arms are
`h1-single-queued-buffered-n` driving `serveH1SingleQueuedBuffered` and `h1-single-pinned-streaming-1` driving
`serveH1SinglePinnedStreaming`. The contract
`http-server-leanin-h1-pinned-buffered-group-contract` pins its behavior in 178 PASS assertions
across rows R1–R7 with no measured values asserted.

`serveH1SingleQueuedBuffered` serves HTTP/1.1 on the single/queued/buffered/h1 route. The caller
supplies its `CarrierLoop`, an `Executor cap` with at least `n` workers, its own generic handler
`Context`, `n`, the address, a `BufferedHandler Context` handler, optional `RequestLimits`, `count?`,
`announce` and `onAccepted?`, the required `onBodyFailure : IO.Error → IO Unit` callback, and
calls the route on the loop's owning thread inside `Runtime.withCarrierLoop`. On the five axes:
topology is `single` with one dedicated acceptor on the caller-owned loop, placement is `queued`,
handler contract is `buffered` over the `BufferedHandler` alias (`Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response`), protocol is `h1`, and the count is `n` queued
pool workers. The acceptor is dedicated rather than one of the `n` pool workers because the
caller-owned loop owner must keep driving the loop; running handler callbacks on the acceptor
thread or parking the loop in a handler would stall it. The route binds `address` on the
caller-owned loop with `Listener.bind`, announces once, runs one accept loop on a route-owned
single-worker acceptor executor through `Runtime.runOn`, starts `n` pool carriers at worker
indices `0..n-1` on the caller's executor through `Runtime.startCarriersFrom`, assigns each
accepted fresh connection round-robin to a pool worker `w` in `0..n-1`, rehomes it to that
worker's carrier loop before any I/O through `Conn.rehome`, and places its body task on that
target worker's owner lane through `Spawn.spawnOn`; the task publishes the target's home-lane
delivery route on the connection, installs a direct view when one qualifies, and drives the
existing buffered connection machine inline; body completion and refusal deliveries target the
acceptor executor's worker-0 lane through its installed home wake, falling back to its live
owner-poll session. Request and response semantics reuse `serveH1SinglePinnedBuffered`'s
`serveSharedConnectionMachine`/`handleConnectionBuffered` machine. Refusals match `serveH1SinglePinnedBuffered`
(`431` head/trailer, `400` malformed/duplicate framing, `413` fixed body over cap, `501`
unsupported final coding) and close before the handler runs; keep-alive reuse, at most one final
response, an informational `101` refused before any response byte as a contained connection error
reported once to `onBodyFailure` with the exact user error `the response status 101 is informational; this route writes one final response` and zero response bytes, no handover, and
`204`/`205`/`HEAD`/no-body handling all match `serveH1SinglePinnedBuffered`. A per-connection failure is contained
to its connection: it closes with zero bytes when before a response, the exact `IO.Error` is
reported once to the required `onBodyFailure`, and the route keeps serving with result `.ok ()`;
a failure raised by `onBodyFailure` becomes the route's exact error and stops accepting, and
startup, accept or close failures surface in the route result. When `onAccepted?` is `some observe`, the accepting carrier calls public `Conn.acceptedLoopId?` once on the acceptor thread before any rehome and invokes `observe` with that cached value once on its pool body worker before serving; `none` performs no observation call and changes no
serving semantics. `count?` bounds admits, `announce` reports the bound address and listener route
once, and `n = 0`, `n` greater than the executor's worker count, an absent carrier loop, or a
loop owned by another thread are rejected with named `IO.userError`s before bind, announce or
carrier start. The route stops and joins its pool carriers, stops the acceptor executor, drains
every admitted body, closes its listener once, and returns the stopped `Carriers cap` capability
with the serving outcome. No `ServerContext` or client pool is exposed: the handler uses the
caller's generic `Context` and may run on any pool worker, so a blocking handler occupies one
pool worker rather than the acceptor (`n = 1` is one dedicated acceptor plus one pool worker;
`n >= 2` distributes accepted connection bodies across the pool workers). Post-terminal raw throws
are not separately claimed beyond the existing machine behavior. The focused scaling harness
drives it as `h1-single-queued-buffered-n` (`bench-serving --mode h1-single-queued-buffered --workers n` for `n` in
`{1,2,4,8}`); the contract `http-server-leanin-h1-single-queued-contract` pins its behavior in
215 PASS assertions across rows R1–R7 with no measured values asserted.

`serveH1SinglePinnedStreaming` serves HTTP/1.1 on the single/pinned/streaming/h1 route. The caller
supplies its `CarrierLoop`, an `Executor cap`, its own generic handler `Context`, the address, a
`PinnedStreamingHandler Context` handler, optional `RequestLimits`, `count?`, `announce` and `onAccepted?`,
the required `onBodyFailure : IO.Error → IO Unit` callback and optional trailing
`(readControls : ReadControls := {})`, and calls the route on the loop's owning thread
inside `Runtime.withCarrierLoop`; it returns `IO (Except LeanIn.Runtime.PinnedServeFailure Unit)`.
On the five axes: topology is `single` with one acceptor on the caller-owned loop and worker `0`
on that same loop and thread (`n = 1`), placement is `pinned`, handler contract is `streaming`
over `PinnedStreamingHandler Context` with a live `PinnedRequest` and incremental `PinnedBodyReader` cursor
plus an optional streamed response body source, and protocol is `h1`. The route adopts LeanIn's
public `Runtime.servePinned`: the caller loop and executor are checked before any bind, the
listener is bound and announced on that loop, each accepted connection launches non-blockingly as
a `PinnedConn` body on worker `0`'s owner lane, and the runtime owns typed pre-start refusals
(`.nonOwner`, `.unregisteredThread`, `.stoppedLane`), stop-safe drain and listener close-once. No
carrier group, carriers, queued placement (`Runtime.spawnShared`, `Runtime.startCarriersFrom` and
`serveGroupCarriers` are not used), `ServerContext` or caller client pool is created or exposed;
the route starts no loop and stops no executor. Connection, request, body, handler, framing and
send work stay on the owner lane. A bodyless request takes the lazy request-body cursor whose
next observation is `.end` without allocating a body cursor or owner-lane bookkeeping, request
reads use `PinnedConn.recvWithPinned`, writes use
`PinnedConn.sendOnDeliverRoute`/`PinnedConn.sendAllOnDeliverRoute`, an exact attested eager fixed
response sends its head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the
owner lane without opening a reader or using the route-owned width-4 blocking pool, and a
generic, mismatched, unknown-length, chunked or close-delimited response source runs its
`openReader` and `next` pulls on the route-owned width-4 blocking pool. Request limits and refusals (`431` head/field count,
`400` malformed/duplicate framing, `413` fixed body over cap before dispatch, `501` unsupported
final coding, and streaming chunked body/trailer caps), keep-alive reuse and response policy are
`serveH1CarrierGroupPinnedStreaming`'s. A connection-scoped failure is contained to its connection: it writes no response byte
before commitment, closes the connection through `PinnedConn.serve`'s close-on-exit lifetime,
reports the exact `IO.Error` once to the required `onBodyFailure` on the owner lane, and the route
keeps serving with result `.ok ()`; a throw from `onBodyFailure` stops accepting and returns
`.error (.failed callbackError)`, and a throw from `onAccepted?` returns
`.error (.failed observeError)`. When an executor stop closes an awaited operation in flight, that
closed-settlement error is contained and reported once to `onBodyFailure`, and the route still
returns `.ok ()` after draining when no other error was recorded. Blocking-pool shutdown runs once
after `Runtime.servePinned` returns or throws and its failure is never swallowed; with a
successful shutdown the runtime's result returns unchanged. `count?` bounds accepts, `announce`
reports the bound address and listener route once, `onAccepted? := some observe` calls
`PinnedConn.acceptedLoopId?` once per accepted connection on its owner lane (`none` makes no
observation call), and `readControls` governs the head and live body reads with an empty default
using the route's own live clock, no per-read deadline and no stop arm. The focused scaling
harness drives it as `h1-single-pinned-streaming-1` (`bench-serving --mode h1-single-pinned-streaming --workers 1`);
the contract `http-server-leanin-h1-single-pinned-streaming-contract` pins its behavior in 346
PASS assertions across rows R1–R8 (including R8 owner-lane/refusals/containment/stop-drain) with no measured values asserted.

The twelve HTTP/1.1 serving routes (the nine core routes, the two IP H1 streaming-response-sink siblings `serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink`, and the Unix-domain H1 streaming-response-sink sibling `serveH1SinglePinnedStreamingSinkUnix`) answer a request whose framing fields they cannot process before the handler
runs. A malformed, non-decimal, or duplicated `Content-Length`, a `Content-Length` together with
`Transfer-Encoding`, a transfer-coding list that does not end in `chunked`, or a `chunked` coding
before the final one is `400`; a final `chunked` behind a coding this server does not decode is
`501`; and each refusal closes the connection. The core routes refuse an informational status
returned as an ordinary response before any response byte is written; the only switching-protocols
head they write is a `serveH1CarrierGroupPinnedStreamingUpgrade` handover.

On the two IP H1 streaming-response-sink routes (`serveH1CarrierGroupPinnedStreamingSink` and
`serveH1SinglePinnedStreamingSink`), a request head the `Http.H1` parser refuses — including a
bare-LF line ending, a malformed request line, an invalid method, target or version, and a
malformed or obs-fold field line — is answered with a fixed, bounded HTTP/1.1 `400` response
carrying `Content-Length: 0` and `Connection: close` and reflecting no request bytes, and only that
connection closes; sibling connections and the accept group keep serving and a count-bounded route
returns `.ok ()`. This answered malformed-head refusal is a request refusal: neither the single
route's required `onBodyFailure` nor the group route's optional `onBodyFailure` is invoked for it.
A pending or connection-scoped failure on those routes is contained per connection: a peer that
closes before a complete head, a head-read timeout, or a closed or errored connection during head
read writes zero response bytes and closes only that connection; a pre-head handler or
response-plan failure writes zero response bytes; a post-head streaming producer failure leaves
the committed head and any already-written pieces and closes the connection without a terminal
chunk while a live sibling completes and the route keeps serving with result `.ok ()`. The single
sink route reports the exact `IO.Error` once on the owner lane to its required `onBodyFailure`; the
group sink route takes an additive trailing optional
`onBodyFailure : IO.Error → IO Unit := fun _ => pure ()`, invoked once on the owner lane with the
exact error for each contained per-connection failure, with the default no-op giving documented
silent containment. A throw from `onBodyFailure` is not contained: it remains the route's error
(`.error (.failed callbackError)` on the single route). Listener, bind, startup, accept and
executor-stop failures remain group-fatal and surface as the route's error rather than being
swallowed by per-connection containment; non-sink H1 routes keep their malformed-head throw and
handler-error group-fatal behavior.

`serveH1SinglePinnedStreamingSinkUnix` adds pre-parse connection admission to the shared H1
single-pinned streaming-sink driver. It binds a filesystem Unix-domain socket path (`ByteArray`) on
the caller-owned `CarrierLoop` through `LeanIn.Net.Unix.listener.bind`, captures the exact bound
path bytes with `LeanIn.Net.Unix.listener.sockName`, and serves through
`LeanIn.Net.Unix.servePinnedListener`; `announce` receives the exact bound path `ByteArray` and its
`ListenerRoute` once, no IP address or port is queried or fabricated, and the bound path is unlinked
and immediately rebindable after the count-bounded route returns `.ok ()`. `count?`, stop-safe drain,
the width-4 blocking pool shutdown and error wrapping, and typed pre-start refusals (`.nonOwner`,
`.unregisteredThread`, `.stoppedLane`, which bind nothing, announce nothing and run no handler)
match `serveH1SinglePinnedStreamingSink`. At each accepted connection's body entry, on the owner
lane and before any head read, context factory or `onAccepted?`, the route reads the connection's
peer credentials once: through `credentialReader?` when supplied (an optional test seam defaulting
to the real `LeanIn.Net.Unix.pinnedPeerCredentials` kernel snapshot), otherwise through
`pinnedPeerCredentials`. `HttpServerLeanin.Admission.ConnectionFacts` carries the public fields
`path : ByteArray` and `peerCredentials : LeanIn.Net.Unix.PeerCredentials` with `BEq`,
`DecidableEq` and a custom `Repr`. A typed `LeanIn.Net.Unix.PeerCredentialsError` is mapped by
`HttpServerLeanin.Admission.peerCredentialsError`: `.unsupported` becomes the user error
`Unix peer credentials are unsupported on this host` and `.unavailable cause` becomes
`Unix peer credentials are unavailable: {cause}`. `connectionContext? = some factory` runs
`factory facts handlerContext` in `IO` on the owner lane once per connection after the credential
read and before `onAccepted?` and handler dispatch, deriving the immutable per-connection context
that every keep-alive request on that connection observes; `connectionContext? = none` keeps the
static `handlerContext` unchanged. A typed credential error or a throwing factory fails the
connection closed: zero response bytes, no head or request parse, no factory (on a credential
error), no `onAccepted?`, no handler, no `onBodyFailure`, no request or limit lifecycle, the exact
mapped or thrown `IO.Error` reported once to the required `onConnectionFailure` on the owner lane,
and the connection body returns normally so siblings and the route keep serving with `.ok ()`. A
throw from `onConnectionFailure` itself is not caught: it fails the connection body and surfaces
as the route's `.error (.failed callbackError)` after drain. The separate required `onBodyFailure`
keeps the shared single-pinned sink route's post-admission role for contained request and
connection failures; admission failures report only to `onConnectionFailure` and never to
`onBodyFailure`. Request parsing, limits (`400`/`501`/`431`/`413` and streaming body/chunked-trailer
caps), keep-alive reuse, `autoContinue`, lifecycle, cancellation and the width-4 blocking pool are
shared with `serveH1SinglePinnedStreamingSink`, with no second accept loop. The route serves
filesystem Unix-domain paths only: no abstract-namespace sockets, and no TLS, HTTP/2 or WebSocket
over Unix.

The twelve HTTP/1.1 serving routes (the nine core routes, the two IP H1 streaming-response-sink siblings `serveH1CarrierGroupPinnedStreamingSink` and `serveH1SinglePinnedStreamingSink`, and the Unix-domain H1 streaming-response-sink sibling `serveH1SinglePinnedStreamingSinkUnix`) reuse the connection for the next request when the request and the response
are both HTTP/1.1 and neither names `Connection: close`; any other ordinary exchange ends the
connection after its response. A connection a `serveH1CarrierGroupPinnedStreamingUpgrade` handover took over never returns to
the HTTP request loop.

`serveH1CarrierGroupPinnedStreaming` takes a `PinnedStreamingHandler` and writes its ordinary response; it never hands a connection
over, so an informational status it returns — `101 Switching Protocols` included — is refused
before any response byte and ends that connection. `serveH1CarrierGroupPinnedStreamingUpgrade` is the only route that executes
a handover.

A `serveH1CarrierGroupPinnedStreaming` handler that raises before returning sends no response byte and closes that connection.
The route's outer `IO` task still completes normally, carrying the handler's exact typed `IO.Error`
in the inner `Except`, so a caller reads the handler's own failure from the route result. This is
how a handler failure surfaces on the public `serveH1CarrierGroupPinnedStreaming` route, not a coded refusal. `serveH1CarrierGroupPinnedStreamingUpgrade`
runs the same accepted-connection path; its public check covers handover and refusal, not a
separate handler-error outcome.

`serveH1CarrierGroupPinnedDispatch` serves HTTP/1.1 through a `DispatchSelection`. `.inline` runs a
`DispatchHandler Context` on the connection's owner lane with fused owner-lane bookkeeping and
`serveH1CarrierGroupPinnedStreaming`'s pipeline, refusal, limits, framing, reuse and handler-error
behavior. `.mailbox` remains the merged base implementation (request state and route counters
under their base locks, base mailbox job code and drain loops), deferred on `#298`/`#302`/`#316`
and not claimed lock-free or faster; it buffers the request body on the owner lane
and offers the handler computation to a `RequestMailbox`'s bounded `Mailbox`, suspending the
connection in `PinnedConn.awaitLeaf` until the outcome returns to the owner lane: a full mailbox
withholds that connection without parking its lane, and a failed mailbox handler computation
closes only its own connection without a response byte, calls the required `onHandlerFailure`
callback, and leaves the route serving. `DispatchOptions.admission?` bounds the connections
currently being served at the accept boundary; a connection accepted while the bound is full is
closed on its own owner without reading a request byte or writing a response byte while the route
keeps serving its admitted connections. The bound counts occupancy, released when an admitted
connection ends, and `none` admits every accepted connection. `DispatchRequest.lane?` and
`BufferedRequest.lane?` carry the serving lane's `PinnedConn.acceptedLoopId?` identity, constant
across a keep-alive session.

`DispatchOptions.teardown` selects the route handler drain policy (`.settle` default, `.abort`, or
`.cancelAfter` on the caller's clock) and `DispatchOptions.stop?` is an optional caller token for
route teardown. `DispatchRequest.cancel?` and `BufferedRequest.cancel?` carry a per-request
cooperative token minted per handler dispatch: a running handler observes it with
`Task.Cancel.isSet` or `Task.Cancel.watch`, the route fires it with `Task.Cancel.cancel`, and a
running mailbox handler's task is also cancelled with `Task.Task.cancel`. `serveH1CarrierGroupPinnedDispatchWithReport`
takes the same parameters as `serveH1CarrierGroupPinnedDispatch` and returns the `DispatchReport`. Its `HandlerOutcome`
classifies each request first-wins as `completed`, `handlerFailed`, `cancelledBeforeStart`,
`cancelledRunning` or `refused`, and a stopped route reports a typed `CloseOutcome` (`closed`,
`handlerFailed`, `timedOut`, `aborted` or `stepFailed`). `DispatchReport.mailbox?` is
`some MailboxCloseReport` (with `loopsStopped` and `withheldDrained`) for a `.mailbox` selection
whose `closeMailboxes` step is clean, and `none` for the inline selection (step `notNeeded`) or a
failed mailbox close (the failed step and outcome carry the error). `Mailbox` is opaque over a
pool of bounded `LeanIn.Runtime.LaneHandoff.Mpsc` queues, one `LeanIn.Runtime.SharedWake`
registration per mailbox; `MailboxLaneHandoffContract` pins the public mailbox behavior. The
mailbox lifecycle surface is additive: `Mailbox.shutdown` refuses later offers with the named
`IO.userError` `HttpServerLeanin.Dispatch.Mailbox.offer: the mailbox has been shut down`, drains
every queued and withheld job without dropping any, seals each mailbox queue, waits for every
drain loop to exit, finishes and destroys the queues and closes the wake registrations;
`Mailbox.counts` and clock-free `Mailbox.waitFor` observe `admitted`, `withheld`, `running` and
`completed`; `Mailbox.closeChannels` is the non-waiting close for the route's pre-carrier
startup-error path. `OfferOutcome` and pre-shutdown `Mailbox.offer` behavior are unchanged.

A `serveH1CarrierGroupPinnedStreamingUpgrade` handover is refused before any response byte when its status is not `101`, when a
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
builds over the same accepted `PinnedConn`; the channel's `recv`, `recvWith?` and `send` are pinned
operations on that connection's owner lane, the same lane the live request body uses, with no
caller-loop `Runtime.runOn` bridge. `recv` applies the route's resolved clock and per-call controls
(with the requested size) and throws named user errors for an expired, stopped or closed receive;
the additive `recvWith?` takes per-call `LeanIn.Runtime.PinnedRecvControls` (default `{}`) on the
channel's route clock and returns the typed receive outcome
`Pinned (Except LeanIn.Net.Error (Option (Option ByteArray)))` unchanged. Both default to
preserving the existing receive behavior. The continuation runs inside the accepted connection's
pinned body, the group closes the connection when it returns, and no further request head is parsed
on that connection.

`RequestLimits`, an optional argument to every core HTTP/1.1 route, bounds `maxHeadBytes` and
`maxHeaderFields` (both defaulting to the `Http.Wire.Limits` values) and `maxBodyBytes`
(`none` by default, which leaves the body unbounded; `.some n` accepts exactly `n` decoded octets
and refuses the first one over).

A request head over the head-byte or field-count cap is answered `431`; `serveH1SinglePinnedBuffered` also answers
`431` when a chunked trailer exceeds the field cap, before dispatch. On the streaming pinned
routes, the trailer cap may be crossed after dispatch, so the handler's response is suppressed and
the connection closes without a status. A head declaring a fixed body longer than the body cap is
answered `413` before the handler runs. A chunked body that crosses its cap is never answered with
the handler's response: the connection closes without a status, and the pinned route's body reader
reports the cap error.

`RequestLimits` is unchanged by the three H1 streaming-response-sink routes' additive trailing
`autoContinue : Bool := true` option; admission's `400`, `501`, `431` and `413` refusals precede
the continue decision, so an over-limit fixed body keeps its existing `413` with no `100` interim.

The H1 serving routes also accept an inert-by-default trailing
`telemetry? : Option ServerTelemetry := none`: `serveH1CarrierGroupPinnedStreaming`,
`serveH1CarrierGroupPinnedStreamingSink`, `serveH1CarrierGroupPinnedStreamingUpgrade`,
`serveH1SinglePinnedBuffered`, `serveH1CarrierGroupQueuedBuffered`, `serveH1SingleQueuedBuffered`,
`serveH1SinglePinnedStreaming`, `serveH1SinglePinnedStreamingSink`,
`serveH1SinglePinnedStreamingSinkUnix`, `serveH1CarrierGroupPinnedBuffered`, and the TLS H1 routes
(`serveTlsH1CarrierGroupPinnedStreaming`, `serveTlsH1CarrierGroupPinnedStreamingUpgrade`).
`serveH1CarrierGroupPinnedDispatch` and
`serveH1CarrierGroupPinnedDispatchWithReport` take it as `DispatchOptions.telemetry?`;
`StdHandler.Config.telemetry?` and `Compat.Config.telemetry?` carry the same option. Omitted and
explicit `none` are inert with no callback, clock read or behavior change. `ServerTelemetry` carries
no address or port fields, and the Unix route `serveH1SinglePinnedStreamingSinkUnix` calls no
IP-specific peer or port observation and reports no synthetic address or port: its `announce`
callback receives the exact bound path bytes and `ListenerRoute` outside the telemetry records.
Applications that wire `HttpOtel.ServerOptions` into the H1 telemetry adapter omit `serverAddress?`
and `serverPort?` for Unix connections rather than supplying the socket path or a synthetic
address/port.

`serveH2CarrierGroupPinnedStreaming` serves h2c HTTP/2 over LeanIn's pinned group-carrier entrypoint, with the same executor,
caller handler context, carrier count, address and `count?`/`forceHandoff`/`announce` startup
controls as `serveH1CarrierGroupPinnedStreaming`, plus `H2Options.serverSettings` (the advertised SETTINGS),
`H2Options.dispatch` (default `.mailbox`), `H2Options.readControls` (default `{}`, the
`ReadControls` governing the connection reader's `PinnedConn.recvWith?` reads),
`H2Options.inlineResponsePrefetch : Bool := false` (the opt-in bounded inline response fast-path
gate for non-attested sources described above; an eligible strict attested eager response takes
its own fast path regardless of this option), `H2Options.telemetry` (inert `Http.Telemetry.Observer`
default), `H2Options.routeTemplate` (optional matrix/factory resolver; default `none`),
`H2Options.streamLocal` (optional per-stream `Task.Local` factory; default `none`) and
`H2Options.serverTelemetry : Option H2ServerTelemetry := none` (the additive start/complete seam,
authoritative over legacy `telemetry` and `streamLocal` when `some`; see the HTTP/2 telemetry
section), and the required
`onFailure : H2Failure → IO Unit` callback. The route is
h2c only and takes no admission
bound. One accepted `PinnedConn` owns the protocol on its owner lane: it answers the 24-octet
client connection preface and initial SETTINGS with the server's own SETTINGS and the
acknowledgement of the client's SETTINGS, reads frames in wire order through the pure
`Http.H2.Server` core, and writes every frame the core emits. The connection reader reads through
`PinnedConn.recvWith?` under `H2Options.readControls`; the default empty controls preserve the
route's live clock, no per-call deadline and no stop arm. Under `.mailbox` dispatch a compiled
reader child spawned on the owner lane awaits `PinnedConn.recvWith?` under the route's clock and
read controls and forwards octets through the connection's event channel; under `.inline`
dispatch a Pinned-native owner-lane connection loop reads directly through
`PinnedConn.recvOnDeliverRoute` (default) or `PinnedConn.recvWithPinned` (caller read controls)
and writes through `PinnedConn.send`/`sendAll`, with no fixed/eager reader child or event channel
(only off-owner completions lazily create the bounded targeted `LaneHandoff.Mpsc` handoff ring
and its reader child). Owner-lane synchronous head, body, trailers, publish and inline-work
bookkeeping actions run in step in the owner-lane step with no stop registration, machine
crossing or carrier wake. Under `.inline`, the handler computation still runs on connection's
owner lane one handler at a time; after a handler returns a non-fast streaming response, its
response body pump runs as an owner-lane `BlockingPool.spawnBlockingDirect` continuation returning
to the owner so the owner keeps processing connection frames and events, observes peer
`RST_STREAM`/GOAWAY during a live response, and stops the pump with no further DATA. Request streams are framed on distinct
stream identifiers under receive-side flow control: credit is withheld until the handler consumes
the body bytes. `H2Options.dispatch` selects how
each stream's handler work runs. Under the default `.mailbox`, a bodyful stream's handler work
goes through its own bounded mailbox with one receiving computation (an `H2WorkItem` implementing
`Dispatch.MailboxJob` in the h2 module, leaving `Dispatch.lean` unchanged). The owner offers with
`trySend` only and never parks on a mailbox, so a stalled worker's stream gets no `WINDOW_UPDATE`
while its sibling streams complete. A bodyless request (head with `END_STREAM`) takes one direct
worker task with a constant `.end` body reader and no per-stream mailbox channel, work item,
pending queue or close drain, and the owner spawns it at the complete-frame-batch flush so a
same-batch reset retires it before the handler starts while bodyless handlers stay concurrent
across streams. Under `.inline`, no per-stream mailbox channel is created, no
per-stream worker computation is spawned, and no `H2WorkItem` is offered through a channel: the
owner buffers the request body on its lane (reporting each buffered piece as consumed) and, once
the request side is complete — immediately for a bodyless request — runs the handler computation
on the connection's owner lane, so a later inline stream's handler starts only after the previous
one returns. The inline request body cursor is lazy: a bodyless `initialEndStream` cursor holds no
progress ref and reports `.end` directly, while a request with a body owns one cursor-owned
progress ref whose state is created on first pull; inline consumption advances by a head index
without array copies, and buffer append/drop avoid copies when the buffer is empty or wholly
consumed. A peer `RST_STREAM` drains and closes that stream's mailbox, or retires its inline
stream with its reset flag set, so no queued work starts and a body cursor reports the reset
instead of a queued piece. Request body pieces carry the core's cumulative stream offsets, and
the body cursor asserts contiguity under both selections; under `.mailbox` handler computations
run as cooperative async work on the executor, while under `.inline` the owner lane runs them,
and a non-attested response body source's `openReader` and every `next` pull run on the route's
H2 blocking pool (width `serveH2SharedPoolWidth = 16`). Inline response delivery is gated by
`H2Options.inlineResponsePrefetch : Bool := false` for non-attested sources: with the default
`false` every non-attested inline response body source uses the generic owner-lane streaming
machine (`HEADERS` on the owner lane before opening or pulling, every non-empty piece as
non-final DATA and one empty final DATA with `END_STREAM`, credit-bounded so pulls stop at the
pending bound); with `true` a non-attested eligible known-length response at most
`h2InlineResponseBufferLimit` octets with no `Trailer` header field drains in one blocking-pool
action while other responses keep per-pull streaming, and `true` is the caller's attestation that
response body sources on the route are safe to pre-read; `inlineResponsePrefetch` is ignored
under `.mailbox` for non-attested sources, whose response delivery uses the same generic
credit-bounded uniform streaming machine. An eligible strict attested eager response is delivered
from its attested bytes regardless of the option, as one response batch event from the stream
worker to the owner lane on `.mailbox` or an owner-lane action batch inline, with no reader open
or blocking-pool hop, using the same non-final DATA plus empty final DATA `END_STREAM` framing.
A trailer-bearing `H2Response` skips the attested and prefetch fast paths and uses the generic
streaming or bodyless-head path, handing its trailing headers to the owner through
`ServerEvent.responseTrailers` after body completion. The
non-attested response path runs response body sources on the route's blocking pool (one
blocking-pool action for an eligible opted-in `inlineResponsePrefetch := true` response, per-pull
streaming otherwise). The inline path adopts LeanIn v0.30.0's eager owner-lane read
(`recvOnDeliverRoute` default, `recvWithPinned` with caller controls), `PinnedConn.state` sticky
snapshot and direct owner-lane sends; `readEvent` is not used for the default read because its
fallback delegates to `recvAsync`'s mutex/condvar arbiter, and the inline bounded handoff ring
remains `LaneHandoff.Mpsc` rather than the single-producer `StreamJob`, while P2 keeps its
per-stream capacity-1 `StreamJob` sink queue. The approved inline owner-lane acceptance scope is
the eager/ready fast path: attested eager/fixed response sources, already-buffered or bodyless
requests, and ready owner-lane send/receive carry no per-request route/runtime mutex, condvar,
global registry/stop-table lock, or wake-all, with bounded owner-targeted handoff only for
gated/off-owner work. Sequential empty-buffer receive fallback remains a documented residual
(#319): stop-registration/commit basemutex ~5/req, global `Leaf.watchCancel` observer locks (3/req,
8 wrapper-inclusive), `pinnedTaken` 2/req, and downstream inline `Task.Cancel.new` token-mint
allocations (2 `Std.Mutex` allocs/req, downstream); H2 non-eager `pthread_mutex` and
`CarrierLoop.notePoll` costs remain (`pthread_mutex_lock` increment 0.381/req; `CarrierLoop.notePoll`
increment 0.127/req, floor 3). Adverse rows are disclosed: inline allocator calls/req 1138.93→1195.36
and dispatch-inline 1151.93→1195.05 (with
Ir/req 196,155.1→141,093.3 and 198,503.8→141,050.6). Mailbox route adoption and speedups remain
deferred (#302/#298/#316) and are not claimed lock-free. No strict lock-free
sequential-empty-buffer, zero-allocation, or speedup claim is made. The
awaited handler computation, blocking-pool response action and controlled
`PinnedConn.recvWithPinned` reads remain pinned route awaits with LeanIn `v0.30.0` stop
registration and carrier wake. Paired workstation
measurement at LeanIn `v0.26.1` under `MemoryMax=6G`, `MemorySwapMax=0`, and `CPUQuota=400%`
(`nproc=4`) recorded median `h2-carrier-group-pinned-streaming-inline-n` req/s changes of
+40.36% (n=1), +81.52% (n=2), +139.72% (n=4), and +89.93% (n=8), with n=8 still CPU-bound near
the 4-core cap (4 connections on 4 carriers, server CPU near 3.9 cores); callgrind total Ir fell
24.16% (`h2-carrier-group-pinned-streaming-inline`) and 24.30%
(`h2-carrier-group-pinned-streaming-dispatch-inline`), and inline stage `spawns` fell from 1 to 0.
Values are recorded, never asserted; raw rows, construction, limits, and cadence are in
`docs/PERFORMANCE.md` under **Recorded workstation development-loop HTTP/2 inline connection
overhead measurement (LeanIn v0.26.1)**. The focused structural contract
`bench/contracts/h2-inline-overhead.sh` pins inline `spawns=0`/`channel=0` against the `.mailbox`
`h2-carrier-group-pinned-streaming` control with no timing or throughput assertion. The final
v0.26.0 workstation development-loop verification at LeanIn `v0.26.1` (measured code state
`0537c96`, incomplete shared-scaling rows under issue #217, H1 old-shape and callgrind rows, H2
callgrind and stage attribution, and paired client fast-path and client scaling rows) is
recorded in `docs/PERFORMANCE.md` under **Final v0.26.0 workstation development-loop verification
(LeanIn v0.26.1)** and in `bench/scripts/H1-VERIFICATION.md` under **Recorded v0.26.0 final
verification (LeanIn v0.26.1)**; canonical reference-instance rows remain pending. The route
also reads the diagnostic environment variable `H2_STAGE_INSTRUMENT` once when
it starts: an absent value leaves the stage instrument dormant with no clock read or ring
touch, while its value names a dump path optionally followed by `|N` to sample one request in
`N` (default 64; an empty path uses `/tmp/h2-stage-instrument.dump`), keeps a bounded ring of
1024 request records (oldest overwritten), and writes one single-line record per sampled
request at route end; the record has 23 fields in order: `request`, `connection`, `stream`,
`accept`, `read`, `decode`, `stream-open`, `handler-start`, `handler-done`, `response-encode`,
`write-complete`, `spawns`, `channel`, `outcome-awaits`, `locks`, `waits`, `wake-alls`,
`owner-stops`, `targeted-wakes`, `ring`, `sync-handlers`, `deferred-handlers`. The `spawns` and
`channel` counters are structural crossing counts: an attested eager or head-only inline request
sample reports `spawns=0` and `channel=0`, and a non-attested inline streaming response keeps
`spawns=0` and `channel=0` through its owner-lane pump, with `outcome-awaits`/`ring`/
`targeted-wakes` reporting blocking-pool continuations and handoff wakes where they occur;
`locks`, `waits` and `wake-alls` count H2 route-level lock/condition-variable/wake-all operations
instrumented by the route (not LeanIn-internal runtime work, which is measured externally) and
report zero on the eager inline path; `owner-stops` counts connection owner-lane stop/handoff
registrations made by route deferred handoffs, `targeted-wakes` counts owner-lane targeted
handoff completions, `ring` counts entries placed through the connection's bounded targeted
handoff queue and blocking-completion handoffs, and `sync-handlers`/`deferred-handlers` count
inline handlers completing on their first synchronous step or suspending into the bounded
owner-lane handoff. A `.mailbox` bodyless request sample records `spawns=1` and
`channel=1` when its response is an eligible attested eager source, `spawns=4` and `channel=5`
for a non-attested streaming response, `spawns=0` and `channel=0` when reset retires it before its
worker starts, `spawns=1` and `channel=0` for a reset after handler start or an active-stream
`failAll` row, `spawns=1` and `channel=1` for a bodyless handler failure, and a bodyful mailbox
control records `spawns>=1` and `channel>=1`; no request or option field is added to the public
surface. On the five
axes `serveH2CarrierGroupPinnedStreaming` is carrier-group/pinned/streaming/h2 with `n` workers = `n` carriers = `n`
acceptors, one per carrier/worker; `H2StreamingHandler` receives an `H2Request` whose `body` is a live
`H2BodyReader` cursor. An optional trailing `onAccepted? : Option (Option Nat → IO Unit) := none`
observes accepted connections: with `some observe`, each accepted connection calls public
`PinnedConn.acceptedLoopId?` once on its owner lane and passes the result to `observe` before
serving; `none` performs no observation call, and observation changes no serving semantics.

`serveH2CarrierGroupPinnedStreaming`'s failure policy: a handler or response-policy failure before any response byte is
stream-local: the route writes `RST_STREAM(INTERNAL_ERROR)` for that stream, writes no response
bytes for it, retires it with its withheld connection credit returned, and keeps serving its
other streams. A body-source failure after the response head has started is connection-level, not
stream-local; together with a malformed or oversized header block, a flow-control or frame
refusal, and any other connection-inconsistent event it ends the connection: the route writes a
GOAWAY carrying the failure's mapped RFC 9113 error code before closing, applies `failAll` so
each active stream's mailbox is closed and drained (or its inline stream reset and cleared) with
its reset flag set, closes the event channel, and writes no frame after the GOAWAY. The required
`onFailure` callback receives every failure: `H2Failure.stream streamId detail` for a
stream-local failure and for each active stream's `failAll` outcome, and one
`H2Failure.connection detail` for the connection-level failure. It fires on every connection end
— a transport-closed row plus one row per active stream on a normal disconnect — so callers do
not treat disconnect noise as faults.

`serveH2CarrierGroupPinnedStreaming` is paired with the repository's dispatched HTTP/2 client, `TransportLeanin.H2.Outbound`,
by the outbound seam contract: the client opens one session to a `serveH2CarrierGroupPinnedStreaming` listener over a single
loopback `127.0.0.1` TCP connection with `Outbound.connect` on the carrier-loop owning thread,
opens streams with `Outbound.Session.openStream` on that thread before awaiting either, awaits
each stream's own handle with `Outbound.StreamHandle.await` (the owner awaits C; a non-owner thread
awaits A), and closes with `Outbound.Session.close`. In the pinned scenario, stream A
(`GET /parked`) and sibling stream C (`GET /released`) are opened on that connection before
awaiting either; the route's scripted `/parked` handler parks on an in-process gate before
returning A's response, so the non-owner thread's await on A is outstanding while the owner awaits
C, whose handle returns its scripted status, headers, body octets, and version major 2 while the
gate is still closed and A's await is still unresolved — the parked client-side await does not
occupy the connection lane while the server completes the sibling — and after the gate releases,
A's own handle (owner side and parked thread alike) returns A's own scripted status, headers,
body octets, and version major 2. The handler register records both request paths as started and
completed with distinct peer stream identifiers 1 and 3 in some assignment, and `Session.close`
returns none. A second scenario, `outbound-seam-cancel-witness`, opens a request (`GET /held`)
whose server-side scripted handler is held by a second in-process one-shot gate; the owner calls
`StreamHandle.cancel` and it returns `.ok`, awaits that stream's own handle to drive the loop, and
the parked non-owner consumer's recorded outcome is the typed `StreamFailure.cancelled` — an
entered non-owner await receiving an owner-caused typed cancellation through the real pairing —
before the gate releases and the session closes. The pinned property is the lane-release content
plus this typed entered-await witness: when a parked consumer enters its await during the sibling
window is not observable from the public API, so the contract states that limit rather than
pinning the literal entry timing.

`serveH2CarrierGroupPinnedStreamingInline` is the `h2-carrier-group-pinned-streaming-inline` serving shape built on the same connection core. It takes the
same executor, caller handler context, carrier count `p`, address, `H2StreamingHandler Context` and
required `onFailure` callback as `serveH2CarrierGroupPinnedStreaming`, with `count?`/`forceHandoff`/`announce` startup
controls unchanged, plus `H2InlineOptions` carrying the advertised `serverSettings`, `readControls`
(default `{}`, the `ReadControls` governing the connection reader's `PinnedConn.recvWith?`
reads), `inlineResponsePrefetch : Bool := false`, and the inert-by-default `telemetry`
(`Http.Telemetry.Observer.inert`), `routeTemplate` (default `none`), `streamLocal` (default
`none`) and `serverTelemetry : Option H2ServerTelemetry := none` fields; `serverTelemetry` is
authoritative over legacy `telemetry`/`streamLocal` when present (see the HTTP/2 telemetry
section). The group accepts on `p` carriers, every
accepted connection is a `PinnedConn` whose connection body is owned by the accepting carrier's
loop, and
`H2InlineOptions` has no `dispatch` field: the route fixes `.inline`, so no per-stream mailbox
channel, worker computation or channel work item is created, each stream's request body is
buffered on the connection's owner lane, and the handler computation runs on that owner lane with
the next inline stream's handler starting only after the previous one returns — handler execution
is serialized per connection. The trailer-aware sibling `serveH2CarrierGroupPinnedStreamingInlineTrailers`
takes an `H2TrailerStreamingHandler Context` over `H2Response`; the Pinned-native owner-lane
connection loop, writer, body cursors, failure policy, non-attested blocking-pool response sources
(width `serveH2SharedPoolWidth = 16`), credit-bounded uniform response framing, stage instrument
and group startup controls are `serveH2CarrierGroupPinnedStreaming`'s unchanged; non-fast
streaming inline response pumps run as owner-lane `BlockingPool.spawnBlockingDirect` continuations
returning to the owner so the owner observes a peer reset during a live response, with no
fixed/eager reader child or event channel (only off-owner completions lazily create the bounded
targeted `LaneHandoff.Mpsc` handoff ring and its reader child). An eligible strict attested eager
response is delivered from its attested bytes on the owner lane regardless of the option, and
`serveH2CarrierGroupPinnedStreamingInline` maps `H2InlineOptions.inlineResponsePrefetch` into
inline delivery for non-attested sources:
with the default `false`, every non-attested inline response body source streams through the
generic streaming machine (`HEADERS` on the owner lane before opening or pulling, owner-lane pump
feeding non-final DATA per non-empty piece and one empty final DATA `END_STREAM` through
`BlockingPool.spawnBlockingDirect` continuations returning to the owner under the response pending
credit bound); with `true`,
the shared inline response fast path applies to `serveH2CarrierGroupPinnedStreamingInline` for an
eligible non-attested known-length body source at most
`HttpServerLeanin.h2InlineResponseBufferLimit` (`4096`) octets whose response carries no
`Trailer` header field, draining its source in one blocking-pool action and coalescing
`HEADERS`/`CONTINUATION` and `DATA` into one write batch where flow control allows, while
head-only/bodyless responses send the head with `END_STREAM` and never open their source and
unknown-length, over-limit, `Trailer`-header and overrunning non-attested responses keep the
streaming machine; `true` is the caller's attestation that non-attested response body sources on
the route are safe to pre-read, and flow control, failure, reset and stop behavior is preserved. Under peer
flow-control backpressure, such as a zero or small initial stream send window, an eligible opted-in
response remains on the bounded fast path: it drains only its declared body of at most `4096`
octets, buffers that bounded body in the pure core response body, writes `HEADERS`, and withholds
`DATA` until a peer `WINDOW_UPDATE` supplies send credit, preserving header and body order with no
loss; core flow control is never bypassed. Source-side gated or backpressured sources stay on the
streaming machine under the default `inlineResponsePrefetch := false` and in ineligible-shape
fallback, while `true` remains the caller's attestation that route sources are safe to pre-read;
no send window is bypassed. `serveH2CarrierGroupPinnedStreaming` keeps
its existing behavior when `onAccepted?` is `none` (its optional trailing observer), and the
public route signatures are unchanged except for the two additive option fields. On the five axes
`serveH2CarrierGroupPinnedStreamingInline` is carrier-group/pinned/streaming/h2 with `n` workers = `n` carriers = `n`
acceptors, one per carrier/worker. It is the route the focused `h2-carrier-group-pinned-streaming-inline-n` arms drive
(`bench-serving --mode h2-carrier-group-pinned-streaming-inline --workers n` for `n` in `{1,2,4,8}`). Its optional trailing
`onAccepted? : Option (Option Nat → IO Unit) := none` observes accepted connections through
`PinnedConn.acceptedLoopId?` on each connection's owner lane, with `none` performing no
observation call.

`serveH2SinglePinnedStreaming` is the caller-owned h2c route on LeanIn `v0.30.0`'s public `Runtime.servePinned`.
It takes the caller's `CarrierLoop`, executor, handler context, address, `H2StreamingHandler Context`,
required `onFailure : H2Failure → IO Unit`, `H2InlineOptions` (default `{}`: `serverSettings`,
`readControls`, and `inlineResponsePrefetch : Bool := false`), optional `count? : Option Nat` and
optional `announce`, and returns
`IO (Except LeanIn.Runtime.PinnedServeFailure Unit)` unchanged. The trailer-aware sibling
`serveH2SinglePinnedStreamingTrailers` takes an `H2TrailerStreamingHandler Context` over
`H2Response`. `Runtime.servePinned` performs the
caller-loop accept with `count?`/announce/close-once rollback and stop-safe drain, launches each
accepted `PinnedConn → Pinned Unit` body non-blockingly on the accepting worker's owner lane with
pinned delivery installed, and returns typed `PinnedServeRefusal` (`.nonOwner`,
`.unregisteredThread`, `.stoppedLane`) and `PinnedServeFailure` (`.refused`, `.failed`). The
connection core is `serveH2CarrierGroupPinnedStreaming`'s unchanged with fixed `.inline` dispatch from `H2InlineOptions`, so
each stream's handler runs on the connection's owner lane serially and mailbox dispatch is
unrepresentable; the Pinned-native owner-lane connection loop reads through
`PinnedConn.recvOnDeliverRoute` or `PinnedConn.recvWithPinned` and writes through
`PinnedConn.send`/`sendAll` under `.inline`, and non-fast inline streaming response pumps run as
owner-lane `BlockingPool.spawnBlockingDirect` continuations returning to the owner so the owner
observes a peer reset during a live response; an eligible strict attested eager response is
delivered from its attested bytes on the owner lane regardless of the option; every non-head-only
trailer-free response uses uniform non-final DATA plus one empty final DATA `END_STREAM` framing
and every streaming pump is credit-bounded by `Http.H2.Server.maxResponsePendingBytes`; and it
maps `H2InlineOptions.inlineResponsePrefetch` into inline delivery for non-attested sources: with
the default `false`, every non-attested inline response body source streams through the generic
streaming machine (`HEADERS` on the owner lane before opening or pulling, owner-lane pump feeding
non-final DATA per non-empty piece and one empty final DATA `END_STREAM` through
`BlockingPool.spawnBlockingDirect` continuations returning to the owner); with `true`, it shares
the bounded inline response fast path (`h2InlineResponseBufferLimit`, 4096) for eligible
non-attested known-length non-`Trailer` response bodies while other responses keep streaming, and
`true` is the caller's attestation that response body sources on the route are safe to pre-read;
the public route signature is unchanged except for the additive option fields.
The route owns a response-source blocking pool of width `serveH2SharedPoolWidth` (16) and shuts it
down with `shutdownAndWait` after the runtime call returns or throws, which waits for every worker
and is unbounded if a response-source job never returns, and it reads the diagnostic
`H2_STAGE_INSTRUMENT` exactly as `serveH2CarrierGroupPinnedStreaming` does. On the five axes `serveH2SinglePinnedStreaming` is
single/pinned/streaming/h2: one caller-owned `CarrierLoop` with 1 acceptor on the caller loop and
worker 0. It is not a scaling arm of the focused harness and takes no `onAccepted?` parameter.

On executor stop, `Runtime.servePinned` closes registered pinned awaits with
`LeanIn.Runtime.pinnedClosedMessage`. The route stays in flight while an admitted body is parked
and returns `.error (.failed (.userError LeanIn.Runtime.pinnedClosedMessage))` after the body's
terminal; no response is written and `onFailure` receives no row. Executor stop is therefore not
an `.ok ()` result, a response, or a clean-close callback. Stream-local `onFailure` rows are pinned
for the unchanged connection core by `http-server-leanin-h2-shared-serve-contract` and
`http-server-leanin-h2-failure-contract`, and the inline HTTP/2 response fast-path opt-in fast and
fallback rows, default-false streaming rows (including known-small sources gated at `openReader`
or first pull delivering `HEADERS` while the gate is held), and the `.mailbox` control by
`http-server-leanin-h2-inline-fastpath-contract`; the caller-owned route's check pins the connection
callback rows and the empty failure register under executor stop, while blocking-pool shutdown
and the stage-instrument dump are inherited implementation and diagnostic behavior rather than
contract-row assertions.

`Runtime.serveShared` still publishes its delivery route before the body runs (the direct-view
branch installs it before the handler; the fallback `Conn.serveBody` publishes it in its first
step), and `Conn.servePinned` still refuses an already-served connection through its one-shot
`Conn.setDelivery` with the already-served message; `Runtime.servePinnedJoin` remains fixed-count
batch join only. The runtime-prerequisite row of `http-server-leanin-h2-shared-serve-contract`
therefore remains valid.

## Server-sent events

`HttpServerLeanin.Sse` supplies the transport-facing half of an event stream and serialises
nothing: the producer supplies the bytes of one event at a time. `Sse.headers` is the response's
`Content-Type: text/event-stream` and `Cache-Control: no-cache` fields, and `Sse.bodySource next`
wraps a producer's successive `IO (Option ByteArray)` observations as a response `BodySource` —
each `some piece` is one body piece, and `none` ends the stream.

The source declares no length. On HTTP/1.1 the pinned routes frame such a body with
`Transfer-Encoding: chunked`: the head is written before the source is opened, and each nonempty
piece is written as one complete chunk before the next is pulled. On the pinned routes, a
response body source's `openReader` and every pull run on the route-owned blocking pool for a
generic, mismatched, unknown-length, chunked or close-delimited source, while an exact attested
eager fixed response sends its head and body in one coalesced `PinnedConn.sendAllOnDeliverRoute` batch on the
owner lane without opening the reader or using the pool (and an opted-in eligible inline HTTP/2
response fast path drains a bound-sized known-length non-`Trailer` source in one blocking-pool
action while other responses keep per-pull streaming), with the HTTP framing and socket writes
staying on the connection's owner
lane; a
producer that waits between events therefore does not occupy the carrier, and other connections on
the same group are served meanwhile. `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingUpgrade` shut the pool down after the group
result, and `serveH1CarrierGroupPinnedDispatch` closes it in its teardown report's `closeBlockingPool` step; that
shutdown waits for every pool worker — unbounded if a job never returns. `serveH1SinglePinnedBuffered` drains
the whole response body before the head declares its size, so a stream that stays open until the
producer ends it is written on `serveH1CarrierGroupPinnedStreaming` or `serveH1CarrierGroupPinnedStreamingUpgrade`.

An exception the producer raises reaches the route as that connection's failure and ends the
stream without a terminal chunk. `openReader` repeats the producer action, so a producer that may
be opened more than once has to be restartable; a live event stream opens it once.

## WebSocket server component

`HttpServerLeanin.WebSocket` (re-exported by `HttpServerLeanin`) is the public WebSocket server
component over the H1.1 `serveH1CarrierGroupPinnedStreamingUpgrade` handover or the TLS
`serveTlsH1CarrierGroupPinnedStreamingUpgrade` handover
(`PinnedStreamingUpgradeHandler`, `PinnedHandover`, `UpgradeChannel`). It reuses the shared pure
`Http.WebSocket` handshake, frame, message/reassembly and send-queue codecs and adds the pure
`Http.WebSocket.ServerSession` module (no `IO`, `LeanIn`, or `Std.Async` imports) for the
server-side session decisions: pending input and masked-client header preflight, reassembly
handoff, bounds, close state and close-code mapping, server close payload construction and
outbound queue transitions with close fencing.

`WebSocketConfig` configures one component:

- `subprotocols : Array String := #[]` — the subprotocols the server supports, in server
  preference order.
- `requireSubprotocol : Bool := false` — refuse a valid handshake that selects none.
- `bounds : Http.WebSocket.Message.Bounds := {}` — the reassembled message byte bound
  (`maxMessageBytes := 1048576`) and fragment-count bound (`maxMessageFragments := 65536`). A
  frame header announcing more than the message bound, or a fragmented message crossing either
  bound, is refused from the header before its payload is retained.
- `maxPendingBytes : Nat := 1048576` — the most unread octets the pending input may hold before
  the buffer bound refuses.
- `readChunkBytes : Nat := 65536` — the size of one bounded carrier read.
- `readControls : LeanIn.Runtime.PinnedRecvControls := {}` — the caller-supplied receive stop arm
  and relative read deadline passed to `UpgradeChannel.recvWith?` together with `readChunkBytes`.
- `clock? : Option LeanIn.Runtime.Clock := none` — arms the parked-send and close-wait deadline
  timers only when supplied together with `readControls.deadline`; `none` arms no parked-send or
  close-wait timer.
- `sendQueue : Http.WebSocket.SendQueueConfig := {}` — outbound queue bounds and coalescing:
  `maxQueuedMessages := 256`, `maxQueuedBytes := 1048576`, `maxBatchMessages := 32`,
  `maxBatchBytes := 1048576`, `coalesce := true`. One message alone over the queue byte bound is
  refused as `.messageTooLarge`.
- `closeReplyOnPeerClose : Bool := true` — answer a peer close with a close echo.

Receive deadlines use the channel's route clock through `UpgradeChannel.recvWith?` with
`config.readControls`; there is no `UpgradeChannel` route-accessor merge and `Server.lean` is
unchanged. `config.clock?` governs only the parked-send and close-wait deadline timers and is used
only when `config.readControls.deadline` is also supplied. When neither `readControls.deadline` nor
`clock?` is supplied, no deadline bounds the wait: a locally committed close (including the
graceful close after a normal handler return) waits until the peer's close or clean connection
end, the stop arm cancels the connection, or a read or transport failure ends it.

The handshake surface validates one request head through RFC 6455
`Http.WebSocket.Handshake.validateServerRequest`, selecting the server's preference-ordered
subprotocol and enforcing `requireSubprotocol`: `webSocketHandshake config head` returns
`Except WebSocketHandshakeRefusal WebSocketHandshake`, where `WebSocketHandshake` carries the
`acceptValue` and `selectedProtocol : Option String`; `WebSocketHandshakeRefusal` is
`.malformed ServerHandshakeError` or `.subprotocolRequired`. `webSocketHandshakeResponse` builds
the HTTP/1.1 101 response with exactly `Upgrade: websocket`, `Connection: Upgrade`,
`Sec-WebSocket-Accept`, and the selected `Sec-WebSocket-Protocol` when one was selected, in that
order, returning a typed error rather than a written head when a field value is invalid.
`webSocketRefusalResponse` builds the deterministic bodyless HTTP/1.1 refusal: 426
`Upgrade Required` with one `Upgrade: websocket` field for `.malformed .missingUpgrade`,
`.malformed (.upgradeNotWebsocket _)`, `.malformed .missingConnection`,
`.malformed (.connectionNotUpgrade _)` and `.subprotocolRequired`; 400 `Bad Request` with no field
for every other malformed error.

The connection surface delivers `WebSocketEvent` values (`.text`, `.binary`, `.ping`, `.pong`,
`.close`) and classifies failures and outcomes:

- `WebSocketFailure` — `.protocol String`, `.frame FrameError`, `.messageLimit Nat`,
  `.fragmentLimit Nat`, `.bufferLimit Nat`, `.cancelled`, `.deadlineExpired`, `.transport String`.
- `WebSocketSendFailure` — `.closed`, `.cancelled`, `.deadlineExpired`,
  `.messageTooLarge Nat`, `.protocol String`, `.transport String`.
- `WebSocketOutcome` — `.closed (info : Option CloseInfo)`, `.peerClosed CloseInfo`,
  `.protocolError (code : Nat) (failure : WebSocketFailure)`,
  `.limitExceeded (failure : WebSocketFailure)`, `.cancelled`, `.deadlineExpired`,
  `.transportFailure String`, `.handlerFailure String`.

Masked client frames are required; unmasked frames, reserved bits and opcodes, non-canonical
length forms, fragmented or extended-length controls, invalid UTF-8 over the joined text, and
invalid close codes, reasons or lengths are refused with the server close code the failure maps
to: 1002 for protocol and frame violations, 1007 for UTF-8 violations, 1009 for bound refusals and
1011 for internal or handler failures; normal and going-away closes use their close codes. Ping,
pong and close are handled in wire order: a peer ping is answered automatically with an identical
pong before the `.ping` event is delivered, a peer close is validated and echoed once (subject to
`closeReplyOnPeerClose`), a local close is committed once, and no application frame is written
after the close frame. Accepted application sends drain in acceptance order through one serialized
writer.

`WebSocketConnection` is an opaque token over one live connection, with no public constructor,
field or eliminator. Its operations are `next? : Pinned (Except WebSocketFailure WebSocketEvent)`,
`sendText`, `sendBinary`, `sendPing`, `sendPong`, `close : Option Nat → String → Pinned (Except WebSocketSendFailure Unit)`, `outcome? : Pinned (Option WebSocketOutcome)` and
`isClosed? : Pinned Bool`. `serveWebSocketConnection config channel afterHead handler` is the
core: `afterHead` seeds the initial pending input, the handler receives the connection token, a
normal return commits a graceful close after draining accepted sends, and the function always
returns one `WebSocketOutcome` after cancelling and draining that connection's own reader and
writer tasks; only that connection ends and the enclosing route keeps serving.

Three route helpers build on the component. `webSocketHandover config request handler` returns
`Pinned (Except WebSocketHandshakeRefusal (PinnedHandover (UpgradeChannel cap)))`, a typed
handover for a mixed HTTP/SSE/WebSocket route so the caller can answer a refusal itself.
`webSocketUpgrade config request handler onOutcome onRefusal` returns
`Pinned (PinnedHandlerResult (UpgradeChannel cap))`: an accepted request returns `.handover` with
the exact 101 head, a refused request invokes `onRefusal` and returns `.response` with
`webSocketRefusalResponse`, and `onOutcome` receives the connection outcome before the
continuation returns. `webSocketHandler config handler onOutcome onRefusal` is the
`PinnedStreamingUpgradeHandler` wrapper over the same helper, suitable for
`serveH1CarrierGroupPinnedStreamingUpgrade` and mixed-path handlers. Existing
`serveUpgrade`/`serveH1CarrierGroupPinnedStreamingUpgrade` handover and refusal semantics are
unchanged, and the component and its handlers are not a canonical route-matrix row and change no
route count. The component itself adds no TLS, compression or extension support (RSV bits remain
refused) and no HTTP/2 extended-CONNECT WebSocket; it works over either upgrade route because both
hand over a channel, and the TLS route hands over a TLS-backed `UpgradeChannel` with no raw TCP
access after the handover.

## Server-side TLS

`HttpServerLeanin.Tls` (re-exported by `HttpServerLeanin`) adds server-side TLS serving over one
validated `Tls.Server.Context` from `sc_tls` `v0.9.0`.

`ServerTlsConfig` configures a context: `serverCertFile` (PEM certificate chain path),
`serverKeyFile` (matching PEM private key path), `caFile : Option String := none` (optional
client-certificate trust extension, permitted only when `requireClientCert` is true),
`requireClientCert : Bool := false` (fail-closed client-certificate verification), `alpn : Array String := #[]` (ALPN protocols in server preference order), `alpnPolicy : Tls.Server.AlpnPolicy := .require` (policy for a client offering no ALPN extension), and
`handshakeDeadline? : Option Std.Time.Millisecond.Offset := none` (optional per-route handshake
bound). `ServerTlsContext` is opaque: `ServerTlsContext.new` validates the configuration and
returns the exact typed setup refusal, `free` releases it idempotently, and `alpn`, `alpnPolicy`,
`handshakeDeadline?`, `isReleased` and `config` are read-only accessors. `ServerTlsFailure`
derives `BEq` and `Repr` and has the constructors `.handshake (error : Tls.Server.Error)`,
`.handshakeDeadline`, `.handshakeCancelled`, `.unsupportedAlpn (protocol : Option String)`,
`.read (error : Tls.Server.Error)`, `.write (error : Tls.Server.Error)` and
`.transport (error : LeanIn.Net.Error)`.

Four public TLS routes in `HttpServerLeanin.Tls` and the unified TLS streaming-sink route in
`HttpServerLeanin.Unified` (all re-exported by `HttpServerLeanin`) each require
`onTlsFailure : ServerTlsFailure → IO Unit` and take one `tlsContext : ServerTlsContext`:

- `serveTlsH1CarrierGroupPinnedStreaming` — H1-only listener; ALPN must be `["http/1.1"]` or empty
  under `.allowNone`; accepts a `PinnedStreamingHandler Context`, request limits, read controls,
  `count?`, `forceHandoff` and `announce`.
- `serveTlsH2CarrierGroupPinnedStreaming` — H2-only listener; ALPN must be exactly `["h2"]` under
  `.require`; uses fixed `.inline` owner-lane H2 dispatch and accepts an `H2StreamingHandler Context`, `onFailure : H2Failure → IO Unit` and `H2InlineOptions`.
- `serveTlsH1CarrierGroupPinnedStreamingUpgrade` — upgrade-capable H1 over TLS; a WSS handover
  carries the TLS session through the TLS-backed `UpgradeChannel`.
- `serveTlsCarrierGroupPinned` — unified ALPN listener; configured ALPN is a non-empty subset of
  `["h2","http/1.1"]`; a selected `h2` runs the inline H2 core, a selected `http/1.1` or no
  protocol under `.allowNone` runs upgrade-capable H1, and any other selection reports
  `.unsupportedAlpn`.
- `serveTlsUnifiedCarrierGroupPinnedStreamingSink` — unified ALPN streaming-sink listener;
  configured ALPN is a non-empty subset of `["h2","http/1.1"]`; a selected `h2` runs the fixed
  inline H2 streaming-sink core with `H2InlineOptions`, a selected `http/1.1` or no protocol under
  `.allowNone` runs the H1 streaming-sink core, and any other selection reports
  `.unsupportedAlpn`. It takes `PinnedResponsePlanHandler`/`H2ResponsePlanHandler`, `onFailure`,
  `RequestLimits`, `onBodyFailure`, `autoContinue`, `readControls`, H1 `ServerTelemetry` and H2
  `H2InlineOptions` including `serverTelemetry`, performs the same pre-bind checks and
  connection-local failure containment as `serveTlsCarrierGroupPinned`, and sends TLS
  shutdown/drains `close_notify` on normal close.

Limits and preservation:

- TLS 1.3 only. A TLS 1.2-only peer is refused during the handshake with `.refused .protocolVersion (some 70)` and no fallback version is offered.
- One validated shared `Tls.Server.Context` is created before bind; a pre-bind released context
  and an incompatible ALPN configuration refuse with `.refused .setup none` and zero bind. Each
  accepted connection constructs its own `Tls.Server.Session` on its owner lane.
- Optional fail-closed client-certificate verification through `caFile` and `requireClientCert`;
  missing, untrusted, expired and invalid client certificates map to the typed handshake
  refusals.
- Handshake deadlines and caller cancellation are typed (`.handshakeDeadline` and
  `.handshakeCancelled`). Every handshake, ALPN, client-certificate, read, write and transport
  failure is connection-local, reported once through `onTlsFailure`, and siblings and the listener
  continue serving; accept, listener and executor-stop failures remain the route's outer error.
- Normal completion sends the TLS write-half shutdown and drains `close_notify`; a peer
  `close_notify` is a clean end, a transport end without it reports `ServerTlsFailure.read (.refused .truncated _)`, and writes after shutdown stay typed.
- H2 over TLS reuses the H2 server core and the fixed owner-lane inline loop; the `.mailbox`
  dispatch is not offered over TLS.
- A WebSocket upgrade/WSS handover carries the TLS session through `UpgradeChannel` with no raw
  TCP access after handover.
- These five routes are additive, non-canonical wrappers over the existing H1/H2/upgrade and
  streaming-sink route cells:
  they add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts.
  All existing cleartext h1c/h2c/WebSocket routes and external TLS termination remain supported
  and unchanged.

### Unified cleartext and TLS streaming-sink routes

`HttpServerLeanin.Unified` (re-exported by `HttpServerLeanin`) provides two additive
non-canonical routes that let one listener serve H1 streaming-sink plans and H2
streaming-sink plans on separate connections; they add no canonical route-table rows, benchmark
arms or changes to the 20/26/17 arm counts, offer no HTTP/3, and implement no legacy HTTP/1.1
`Upgrade: h2c`. The existing separate H1 and H2 sink routes and their semantics are unchanged.

`HttpServerLeanin.serveUnifiedCarrierGroupPinnedStreamingSink` is the cleartext entry:

```lean
def serveUnifiedCarrierGroupPinnedStreamingSink {cap : Nat} {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Context : H1Context) (h2Context : H2Context)
    (p : Nat) (address : Std.Net.SocketAddress)
    (h1Handler : PinnedResponsePlanHandler H1Context)
    (h2Handler : H2ResponsePlanHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)
```

It starts one group listener (`executor`, `p`, `address`, `count?`, `forceHandoff`, `announce`),
observes `onAccepted?` once per accepted connection before protocol selection, and selects the
protocol per connection by sniffing a buffered prefix byte-by-byte against the exact 24-octet
HTTP/2 client preface `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n`: proper prefixes wait for more bytes, a
match dispatches the H2 `H2ResponsePlanHandler` with the complete buffered prefix preserved, and a
mismatch dispatches the H1 `PinnedResponsePlanHandler` with all buffered bytes as its pending
request head. An empty EOF closes the connection cleanly. Unknown or garbage prefixes take the H1
malformed-head policy (`400`, connection closed); partial or truncated prefixes, read
timeouts/stops and read errors are contained connection-locally, reported once through
`onBodyFailure`, and do not stop accept. H1 and H2 callbacks route as on their separate routes:
H1 handler/body/head failures go to `onBodyFailure`, H2 failures go to `onFailure`. H1 uses
`H1Context`/`PinnedResponsePlanHandler`, `RequestLimits`, `autoContinue` (default `true`),
`onBodyFailure` and trailing `telemetry? : Option ServerTelemetry`; H2 uses
`H2Context`/`H2ResponsePlanHandler`, `options : H2Options` (including `dispatch`, `readControls`,
`serverTelemetry` and legacy `telemetry`/`routeTemplate`/`streamLocal`) and `onFailure`. The route
`readControls` applies to sniff and H1 reads; `options.readControls` applies to the H2 connection
reader. Both telemetry branches flow through unchanged, and per-connection failures are contained
while group startup/listener failures remain the route's error.

`HttpServerLeanin.serveTlsUnifiedCarrierGroupPinnedStreamingSink` is the TLS entry:

```lean
def serveTlsUnifiedCarrierGroupPinnedStreamingSink {cap : Nat}
    {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Context : H1Context) (h2Context : H2Context)
    (p : Nat) (address : Std.Net.SocketAddress)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (h1Handler : PinnedResponsePlanHandler H1Context)
    (h2Handler : H2ResponsePlanHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))
```

It takes one `tlsContext : ServerTlsContext` and `onTlsFailure : ServerTlsFailure → IO Unit`,
performs the same pre-bind checks as `serveTlsCarrierGroupPinned` (a released context or an
empty/incompatible ALPN configuration returns `.error (.refused .setup none)` with zero bind;
compatible ALPN is a non-empty subset of `["h2", "http/1.1"]`), and selects the branch from the
handshake's ALPN protocol: `h2` runs the fixed inline H2 streaming-sink core over the TLS byte
seam with `H2InlineOptions` (`serverSettings`, `readControls`, `inlineResponsePrefetch`,
`telemetry`/`routeTemplate`/`streamLocal` and `serverTelemetry`; dispatch is fixed `.inline`),
`http/1.1` or absent ALPN under `.allowNone` runs the H1 streaming-sink core over the TLS seam, and
any other selection is reported as `ServerTlsFailure.unsupportedAlpn` through `onTlsFailure`.
Handshake, ALPN, read, write and transport failures are connection-local, reported once through
`onTlsFailure`, free the session and leave accept serving siblings; normal completion sends the
TLS write-half shutdown/`close_notify` and drains the peer `close_notify`. H1 carries
`RequestLimits`, `autoContinue` (default `true`), `onBodyFailure` and trailing `ServerTelemetry`;
H2 carries `H2InlineOptions` including `serverTelemetry`; route `readControls` applies to
handshake and H1 reads and `options.readControls` to the H2 reader. The route is additive and
non-canonical with no canonical rows, benchmark arms or 20/26/17 count changes, no HTTP/3 and no
legacy `Upgrade: h2c`.

## Context and loop

`ServerContext.create loop executor poolConfig config controls` builds the context `serveH1SinglePinnedBuffered`,
`StdHandler.serveH1SinglePinnedStreaming` and `Compat.serveH1SinglePinnedBuffered` carry: the caller's `Runtime.withCarrierLoop` loop, the
executor that drives it, and the client pool `TransportLeanin.sharedPooledPool` builds over exactly
that pair. The constructor is private, so a context cannot pair a loop and executor with a pool
built for another one.

The caller builds the context and, for `serveH1SinglePinnedBuffered`, calls it directly on the owning thread of
that same loop and executor with the address, the `count?` bound, and an `announce` callback; the
route binds the listener and returns with its serving result. `StdHandler.serveH1SinglePinnedStreaming` and
`Compat.serveH1SinglePinnedBuffered` keep taking the caller-bound listener and are run with `LeanIn.Runtime.runOn` on
that same pair. The loop, executor, context, and pool stay inside the `withCarrierLoop`
continuation. A `serveH1SinglePinnedBuffered` handler enters on the caller's worker-0 lane and reaches an upstream
through `context.pool` — the `Http.Session.Pool` over `TransportLeanin.Connection` and
`TransportLeanin.Error`, with `Http.Session.Pool.sendBounded` as the bounded whole-response route
and `send` as the unbounded one. The pool is the shared bridge: on the supplied loop's owner
thread the owner-sensitive program is pinned to worker 0's lane, and `Runtime.runOn` drives worker
0 and the loop only until the operation completes, so the handler can perform a `sendBounded`
exchange. A caller that owns no carrier loop may also call the pool while the application keeps
worker 0 and the loop actively driven; a caller that owns a different loop is refused, and a
LeanIn carrier worker is not a supported caller. No thread affinity is promised for code resumed
after the pool call, for the `onBodyFailure` callback, or for the response source, and a handler
that directly re-enters `Runtime.runOn` for its own client exchange stays outside the claimed
boundary. The pinned `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade` and `serveH1SinglePinnedStreaming` routes take no `ServerContext`: their handler
receives the caller's own context value, and the route owns the connection's owner lane and its
blocking pool.

## Std compatibility options

`StdHandler.Config` carries `HttpServerLeanin.H1.Limits`, the package-local compatibility limits,
a per-read `stallTimeout` (12 seconds by default), `telemetry? : Option ServerTelemetry := none`
(inert when absent), and `date?`, the route's only `Date` source: a
provider is the default and `none` disables generation. A response body is `.bytes` or
`.stream (length?) write`. A request head the conversion cannot represent is answered `400` after
`onFailure` is told, and a refused `Expect: 100-continue` is answered `417` without running the
handler. The route preserves the pinned writer's response policy: a supplied `Content-Length` is
validated against the body it frames, a returned informational status is written as the handler's
answered head, and a 205 still carries its body. The head itself is written by the package-local
raw encoder, which interpolates the status, reason phrase, and field strings verbatim; the legacy
risk that a crafted reason or field value injects head lines therefore remains, and this route is
not hardened against it.

`Compat.Config` carries the same `HttpServerLeanin.H1.Limits`, `stallTimeout` and
`telemetry? : Option ServerTelemetry := none` (inert when absent).
The machine writes its own interim `100 Continue` while `limits.autoContinue` is true, which it is
by default, so `autoContinue := false` suppresses it. Because the body is complete before the
handler runs, this route cannot honour a refused continue, which is why the stock hooks are not
consulted.

`HttpServerLeanin.H1.Limits` is the type both `Config.limits` fields take, for `StdHandler` and
`Compat` alike. Its fields and defaults are those of the pinned v0.9.2 `H1.Limits`:
`maxHeaders = 100`, `maxMessages = 100`, `maxBody = 1048576`, and `autoContinue = true`.
`maxHeaders` bounds the field lines of a request head only; the compatibility routes add no
head-byte cap, so a head within that field count is not refused for its size. The package
re-exports no `LeanIn.Http` type, so a consumer that constructs or annotates
`LeanIn.Http.H1.Limits` must migrate to this local type; type identity with the pinned one is not
claimed.

## Telemetry

The server package exposes the observer-agnostic `Http.Telemetry` seam through `ServerTelemetry`
on HTTP/1.1 and through `H2Options`/`H2InlineOptions` on HTTP/2. Both are inert by default: with
the defaults no hook runs, no clock is read, no route-template resolver runs, no body-byte
bookkeeping is added and no `Task.Local` is installed, so existing wire and handler behavior is
unchanged. `docs/TELEMETRY.md` documents the core seam and the client/server options in full.

### HTTP/1.1: `ServerTelemetry`

`ServerTelemetry` is passed as `telemetry? : Option ServerTelemetry := none` on the H1 serving
routes, `DispatchOptions.telemetry?`, `StdHandler.Config.telemetry?` and `Compat.Config.telemetry?`.
Its fields are:

- `observer : Http.Telemetry.Observer := {}` - the observer seam; completion is delivered through
  `observer.onServerComplete`.
- `routeTemplate : Http.H1.RequestHead → Option Http.Telemetry.RouteTemplate := fun _ => none` -
  application template lookup called once per parsed head before framing/limit refusals and before
  the handler; its result is the only route identifier reported and the raw target never enters a
  telemetry record.
- `onStart : ServerStart → IO Unit := fun _ => pure ()` - start observation, called once per
  lifecycle including parse refusals before any handler runs.
- `onComplete : ServerComplete → IO Unit := fun _ => pure ()` - paired completion observation.
- `localContext : ServerStart → IO (Option LeanIn.Task.Local) := fun _ => pure none` - builds the
  per-request ambient context; `some local` is installed on the handler computation and `none`
  leaves the ambient context untouched.
- `nowMs : IO Nat := IO.monoMsNow` - millisecond timestamp source used only for
  `ServerLifecycle.durationMs` when telemetry is active; read once at start and once at completion.

`ServerStart` carries `requestId : Nat` (per-route monotonic token correlating start and
completion), `parseRefusal : Bool`, `method : Option Http.Method := none`, `routeTemplate : Option Http.Telemetry.RouteTemplate := none` and `headers : Array (String × String) := #[]` (decoded
request header pairs for W3C parent extraction; no raw target). `ServerComplete` pairs a
`ServerStart` with `Http.Telemetry.ServerLifecycle`. `ServerRouteTemplate` aliases the lookup type.

With `telemetry? := none` no callback, clock read, route-template lookup or `Task.Local`
installation occurs. With `some config`, each request runs one start/completion bracket keyed by
`requestId`: start allocates the id, builds `ServerStart`, reads `nowMs` once, calls `onStart`,
then `localContext`; completion computes payload totals and `durationMs := some (endMs - startMs)`
(saturating at zero), calls `onComplete`, then `observer.onServerComplete lifecycle`. Completion is
first-wins so handler, transport and cancellation paths cannot double-report; a hook exception is
not swallowed and fails that request/connection through the existing failure path. A parse refusal
with no parsed head records `parseRefusal := true`, `method := none`, `routeTemplate := none` and
no headers; a parsed head resolves the template once and uses it for both refusal and dispatch
lifecycles. `localContext` is installed through `LeanIn.Runtime.Pinned.withLocal` on pinned
handlers (including upgrade handovers and sink producers) and `LeanIn.Task.Async.withLocal` on
buffered/mailbox dispatch, so handlers read `LeanIn.Task.Local.traceContext`; the `StdHandler` and
`Compat` stock handlers run in `LeanIn.Runtime.VM`, which has no `Task.Local` channel in LeanIn
v0.37.0.

Lifecycle outcome and byte semantics:

- Decoded/entity request body pieces actually read through the request cursor and response body
  payload octets actually sent are counted (for the streaming sink, successful `ResponseSink.write`
  pieces). Heads, chunk-size lines, CRLF, trailers, `100 Continue` and telemetry-synthesized bytes
  are excluded; HEAD/no-body responses count zero; a request-body cap overflow counts the admitted
  prefix only; refused responses count zero.
- A written response (including an admitted `101` handover) is `.response status`; malformed-head
  `400` and head-limit `431` parse refusals are `.response` with no method/template; a parse
  refusal without a response is `.failure .parse`; framing refusals (`400`/`501`), fixed-body
  `413`, `Expect` `417` and trailer-limit `431` are `.response status`; body parse/framing failure
  is `.failure .parse`; body/trailer cap suppression is `.failure .bodyTooLarge`/`.failure .refused`; handler failure is `.failure .handler`; transport/send/peer close is `.failure .transport`; read timeout is `.failure .deadline`; route stop/cancel is `.failure .cancelled`;
  route/dispatch refusal or refused handover is `.failure .refused`; an admitted handover is
  `.response {code := 101}`. A clean connection end with no request bytes reports no lifecycle.

### HTTP/2: `H2Options` and `H2InlineOptions`

`H2Options` (group routes) and `H2InlineOptions` (inline and single-pinned routes) carry:

- `telemetry : Http.Telemetry.Observer := Http.Telemetry.Observer.inert` - legacy observer called
  once per request stream through `onServerComplete` when `serverTelemetry` is `none`.
- `routeTemplate : Option (Http.H2.Server.RequestHead → Option Http.Telemetry.RouteTemplate) := none` -
  resolves the application template once per delivered request head before start; only its
  `RouteTemplate` result is retained.
- `streamLocal : Option (H2StreamTelemetry → IO (Option LeanIn.Task.Local)) := none` - legacy
  per-stream local factory called once when a stream starts, after template resolution and before
  the handler, only when `serverTelemetry` is `none`.
- `serverTelemetry : Option H2ServerTelemetry := none` - additive start/complete seam. When
  `some config`, it is authoritative over legacy `telemetry.onServerComplete` and `streamLocal`:
  the legacy callbacks and factories are never called and there are no double callbacks or locals.
  When `none`, the legacy path is unchanged.

`H2StreamTelemetry` carries `streamId : UInt32`, `method : Http.Method` and `routeTemplate : Option Http.Telemetry.RouteTemplate`; it has no raw request path. A legacy returned `some local` is
installed through `Pinned.withLocal` on inline owner-lane handler execution and
`Task.Async.withLocal` on mailbox worker dispatch and the route-spawned off-owner
streaming-response producer, so handlers read `Task.Local.traceContext`. With legacy
`serverTelemetry := none`, for every request stream the route calls `onServerComplete` exactly once
with the parsed method (or `none` for a parse refusal before a method is known), the application
route template (never a raw path), the terminal outcome, application request/response DATA payload
bytes (excluding padding/framing) and a route-measured monotonic `durationMs`. A parse refusal
reports method `none`, route `none`, `.failure .parse`, zero bytes and a present duration. With
inert defaults no resolver, factory or `withLocal` runs and existing route behavior is preserved.

`H2ServerTelemetry` has defaulted inert hooks `onStart : H2ServerStart → IO Unit`,
`onComplete : H2ServerComplete → IO Unit` and
`localContext : H2ServerStart → IO (Option LeanIn.Task.Local)`. `H2ServerStart` carries
`streamId : UInt32`, `parseRefusal : Bool`, `method? : Option Http.Method := none`,
`routeTemplate? : Option Http.Telemetry.RouteTemplate := none` and
`headers : Array (String × String) := #[]` (decoded regular request header fields in received
name/value order, with no pseudo-headers, raw request path or query). `H2ServerComplete` carries
`start : H2ServerStart` and `lifecycle : Http.Telemetry.ServerLifecycle`. `routeTemplate` resolves
the application template once per parsed head before `onStart`; the same result feeds the start
record and completion lifecycle, never a raw path. `serverTelemetry = some config` semantics:

- `onStart` runs once per new stream before handler dispatch and local installation.
  `localContext` runs once per non-refusal stream after `onStart`; a returned `some local` is
  installed through `Pinned.withLocal` on inline owner-lane handler execution and
  `Task.Async.withLocal` on mailbox worker dispatch and the route-spawned off-owner
  streaming/sink response producer.
- A parse refusal naming a known nonzero stream with no registered telemetry entry emits a start
  with `parseRefusal := true`, `method? := none`, `routeTemplate? := none` and empty `headers`,
  skips `localContext`, and
  completes immediately with `.failure .parse`, zero payload bytes and a present duration.
  Connection-level failures with no identifiable stream emit no start or completion.
- Exactly one `onComplete` runs per started stream, first-wins across normal completion, reset,
  GOAWAY, connection failure and teardown; a completion and a late teardown path cannot
  double-report.
- Hook failures are not swallowed: a throwing `onStart` propagates through the connection failure
  path and the stream has no telemetry entry or completion; a failure after a successful start
  (from `localContext` or the handler) completes that stream once with a failure outcome; a
  throwing `onComplete` propagates after the completion claim was removed and cannot produce a
  second completion.
- Start and lifecycle records carry no raw request path. With `serverTelemetry := none` the legacy
  `telemetry`/`streamLocal` behavior above is unchanged.

### Optional `http-otel` adapter

Applications can map the seam to `leanin-otel-api` v0.4.0 with the optional `packages/http-otel`
package. For HTTP/1.1, wrap `HttpOtel.ServerAdapter` callbacks in `ServerTelemetry` (see
`packages/http-otel/README.md` for the `toOtelStart` glue and `onStart`/`onComplete`/
`localContext` wiring; the `ServerTelemetry.observer` field remains the application
`onServerComplete` seam, for example `{}` when no application observer is needed). For HTTP/2, use
`HttpOtel.ServerH2StartAdapter.new` and wire `onStart`/`localContext`/`onComplete` into
`H2ServerTelemetry` passed as `H2Options.serverTelemetry`/`H2InlineOptions.serverTelemetry`:

```lean
import HttpOtel
import HttpServerLeanin

private def toOtelH2Start (s : HttpServerLeanin.H2ServerStart) : HttpOtel.ServerH2Start :=
  { streamId := s.streamId
    parseRefusal := s.parseRefusal
    method? := s.method?
    routeTemplate? := s.routeTemplate?
    headers := s.headers }

def h2ServerTelemetry (adapter : HttpOtel.ServerH2StartAdapter) :
    HttpServerLeanin.H2ServerTelemetry :=
  { onStart := fun s => adapter.onStart (toOtelH2Start s)
    localContext := fun s => adapter.localContext (toOtelH2Start s)
    onComplete := fun c =>
      adapter.onComplete
        { start := toOtelH2Start c.start, lifecycle := c.lifecycle } }

let adapter ← HttpOtel.ServerH2StartAdapter.new otel
    { scheme := "http", serverAddress? := some "127.0.0.1", serverPort? := some port }
let options : HttpServerLeanin.H2Options :=
  { serverTelemetry := some (h2ServerTelemetry adapter)
    routeTemplate := fun head => ... }
-- or H2InlineOptions with the same `serverTelemetry` field
```

The start-based adapter extracts W3C parents from decoded headers case-insensitively (first
occurrence wins), validates route templates, starts a per-stream server span, records the
active-request gauge and body histograms, installs `Task.Local.traceContext` through
`localContext`, handles parse-refusal start/end pairing, and ends the span with status/error and
span-derived duration and logs; disabled, unsampled and non-recording starts perform no table,
metric, clock or formatting work, and the adapter reads no clock. The legacy completion-only
`HttpOtel.ServerH2Adapter` over `H2Options.telemetry`/`H2InlineOptions.telemetry` remains
available: it records duration seconds from `lifecycle.durationMs`, both `bodySize` histograms and
parse-refusal metrics, and starts no HTTP/2 span, active-request gauge or generic logs. Raw paths,
URLs and headers never enter adapter attributes. `docs/TELEMETRY.md` and
`packages/http-otel/README.md` carry the full usage and limits; limits include no HTTP/2 spans,
active-request gauge or generic logs on the legacy completion-only adapter, and no raw path in any
HTTP/2 start or lifecycle record.

## Build and check

Run the build and the package checks from the repository root through the root dev shell. No check
target is a default target and none takes arguments. The Linux-only
`http-server-leanin-unix-streaming-sink-contract` is a non-default target: it is not built or run by
a plain default `lake build` and is not part of the repository default gate, and it does not run on
non-Linux hosts. The C3–C12 route checks, the W2 upgrade
contract, the C2 pinned-upgrade contract, the WebSocket server component contract, the H1
machine-seam contract, the H1 compatibility
fast-path contract, the H1 shared fast-path contract, the H1 shared-loop check, the H1
shared-group contract, the H1 pinned-buffered group contract, the H1 single-queued contract, the H1 single-pinned streaming contract, the H1 fast-path adoption contract, the H1 route fast-path
contract, the proxy streaming-sink contract, the H1 sink head containment, producer containment,
failure notification and `Expect: 100-continue` contracts, the nine HTTP/2
route contracts, and the two pinned-receive contracts under `check/contracts/` each bind a loopback
listener with a check-owned client; the HTTP/2 seam contract binds one `127.0.0.1` listener per
scenario and drives it with the repository's own HTTP/2 client stack, the HTTP/2 outbound seam
contract pairs that stack's dispatched client `TransportLeanin.H2.Outbound` with one `serveH2CarrierGroupPinnedStreaming`
listener per scenario, the HTTP/2 shared-serve contract binds a `serveH2CarrierGroupPinnedStreamingInline` listener per
scenario with a check-owned raw HTTP/2 client while its runtime-prerequisite row opens public
runtime loopback connections, the HTTP/2 inline fast-path contract drives `serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline`
and `serveH2SinglePinnedStreaming` over check-owned loopback with a check-owned raw HTTP/2 client to pin
opt-in-true fast-path wire/source parity, entry points, fallback controls, flow control, typed
failures, reset/stop, and bounded buffering, default-false streaming rows (including known-small
exact-length sources and sources gated at `openReader` or first pull delivering `HEADERS` while
the gate is held and then completing with terminal `.end`, each beside an opt-in-true fast
control), attested inline and mailbox rows (H2FP8–H2FP19: attested wire parity, entry points,
fallback gates, flow control, head-only/bodyless, gated sources, mailbox bodyful requests, reset
and failure parity), H2FP20 immediate-data/no-lookahead uniform framing under both dispatch routes
with a HEAD control, H2FP21–H2FP23 inline owner-lane/v0.30 rows (synchronous attested fast path,
deferred-handler bounded handoff, gated prefetch/default-false generic/reset-during-pull
fallbacks, and the eager/controlled-read path with pre-fired read-control stop), and the
non-attested `serveH2CarrierGroupPinnedStreaming` `.mailbox` control
with `inlineResponsePrefetch := true` keeping the streaming machine and draining to `.end`, and the HTTP/2 caller-owned serve contract drives `serveH2SinglePinnedStreaming`
on a caller-owned `CarrierLoop` over loopback with a check-owned raw HTTP/2 client and a same-run
valid control; each exits nonzero after printing its pass or fail summary line; the WebSocket
server component contract's WS2 and WS12 rows are pure and bind no listener, while its WS1 and
WS3–WS11 rows bind loopback through check-owned clients and drive the public component on
`serveH1CarrierGroupPinnedStreamingUpgrade`; the SSE/WebSocket interleaving contract binds one
`serveH1CarrierGroupPinnedStreamingUpgrade` listener per case and drives both the existing
direct-handover case (WSI1) and the component-backed `/ws/component` case (WSI2) the same way;
the pure `http-server-leanin-h2-server-core-contract` binds nothing and drives the public pure
server core; the H1 machine-seam contract pins the scheduled `recvTimed` route branches under a
non-swept harness clock and the buffered route's response-body source IO-error capture with a
scripted throwing response body source; the H1 compatibility fast-path contract drives the public
`HttpServerLeanin.H1.serveConn` route over check-owned loopback with the live swept clock,
pinning keep-alive and message/close rules, request-body framing and limits, the header
field-line bound, automatic and application `100-continue`, streamed request and response bodies
and status/body policy, refusals and handler failure mapping, public reader/writer operation
errors and writer status, raw response-head interpolation, and repeated bodyless keep-alive
responses with a body-bearing control; the H1 shared fast-path contract drives the public
`HttpServerLeanin.serveH1SinglePinnedBuffered` route over check-owned loopback, pinning the bodyless request
reader, exact-length and unknown-length response bodies, bodyless and `HEAD` responses,
`Content-Length` refusal, and the connection-reuse policy; the H1 shared-loop check drives the
public `HttpServerLeanin.serveH1SinglePinnedBuffered` route over check-owned loopback, pinning multi-request
keep-alive reuse across bodyless, fixed-length and chunked requests with an explicit
`Connection: close` response and follow-up, the head, framing, fixed-body and chunked-trailer
refusal paths with a same-run valid control, per-connection failure containment and a throwing
`onBodyFailure` callback, handler entry on the caller's worker-0 lane, the informational-status
refusal with zero response bytes beside a normal response parsing as exactly one complete framed
response, and the late raw-failure paths (a pending raw item
throw contained to its connection with a same-run control, and a synchronous or scheduled raw
throw after settlement becoming the route's exact error without calling `onBodyFailure`); the H1
shared-group contract drives the public `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` route over
check-owned loopback for carrier-group/queued/buffered/h1: p=2 carrier-group listener/port and
buffered handler exchange, refusal paths, containment and callback-error propagation,
accepted-connection observation, and the p=1 single-carrier instance; G1
`queued-carrier-rehome-placement` pins target-lane placement (p=4, 12 ordered connections, handler
TID equals target-lane observer TID and differs from the accepting-loop ID) with direct-slot
counts recorded `hits=0 fallbacks=0` on the group-listener path; it prints 242 PASS across rows
R1–R6 and G1 and asserts no measured values. The H1
pinned-buffered group contract drives the public `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` route
over check-owned loopback for carrier-group/pinned/buffered/h1: with `p = 2` carriers one
announce/port and both carriers on distinct threads with worker-loop observations `[0,1]`;
buffered keep-alive exchanges and refusal paths bound to scripted responses and a same-run
101/200 control; handler entry thread ids constant across sequential requests and members of the
carrier thread ids; per-connection containment through `onBodyFailure` with the exact error once
and zero bytes, and callback-error propagation; accepted-connection observation through
`onAccepted?` with a `none` control; the `p = 1` one-worker = one-carrier = one-acceptor
instance; and late raw-failure arbitration for a pending contained throw and a post-settlement
route error without `onBodyFailure`; it prints 178 PASS across rows R1–R7 and asserts no measured
values. The H1 single-queued contract drives the public
`HttpServerLeanin.serveH1SingleQueuedBuffered` route over check-owned loopback for
single/queued/buffered/h1: with `n = 2` pool workers one announce on IPv4 loopback and two pool
carriers on distinct threads with worker-loop observations `[0,1]`; accepted loop ids equal the
caller loop owner thread id and never a pool carrier thread id, while handler entry thread ids are
pool carrier thread ids and never the caller thread id; each accepted fresh connection is rehomed
to its assigned pool worker's carrier loop before any I/O and its body task is placed through
`Spawn.spawnOn`; two connections whose handlers enter a mutex barrier distribute across two
distinct pool worker thread ids while one handler blocks synchronously; buffered keep-alive
exchanges and refusal paths bound to scripted responses and a same-run 101/200 control;
per-connection containment through `onBodyFailure` with the exact error once and zero bytes, and
callback-error propagation; the `n = 1` one-acceptor plus one-pool-worker control; `count?`
admission, `onAccepted?` some-vs-none observation, exact validation user errors, and idempotent
stop/join; it prints 215 PASS across rows R1–R7 and asserts no measured values.
The H1 single-pinned streaming contract drives the public
`HttpServerLeanin.serveH1SinglePinnedStreaming` route over check-owned loopback for
single/pinned/streaming/h1: a `count? := some 2` route announces IPv4 loopback once, the route
call thread equals the caller loop owner thread, every accepted connection observes the owner
thread id through `onAccepted?` and every handler entry runs on that owner lane; an incremental
request body is observed before the tail is sent; a gated unknown-length response source delivers
its head and first piece while a second connection completes; keep-alive exchanges and refusal
paths bound to a same-run control; per-connection containment through `onBodyFailure` with the
exact error once and zero bytes, a thrown `onBodyFailure` returning `.error (.failed callbackError)`, and a thrown `onAccepted?` returning `.error (.failed observeError)`; `count?`
admission, `onAccepted?` some-vs-none observation, and pre-fired `readControls.stop?` and expired
`readControls.readDeadline?` failures each beside a default-control route; typed `.refused .stoppedLane`, `.nonOwner` and `.unregisteredThread` outcomes beside a valid serve control; and
stop-drain leaving the route in flight until a gated response source releases, containing the
closed-settlement error once and returning `.ok ()`; it prints 346 PASS across rows R1–R8 and
asserts no measured values; R8 covers the streaming-response-sink route owner-lane affinity, typed refusals, containment and stop-drain.
The H1 route fast-path contract drives the public
`HttpServerLeanin.serveH1CarrierGroupPinnedStreaming`,
`HttpServerLeanin.serveH1SinglePinnedStreaming`,
`HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade`,
`HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` (inline and mailbox), and the buffered
`HttpServerLeanin.serveH1SinglePinnedBuffered`,
`HttpServerLeanin.serveH1CarrierGroupPinnedBuffered`,
`HttpServerLeanin.serveH1CarrierGroupQueuedBuffered`, and
`HttpServerLeanin.serveH1SingleQueuedBuffered` routes over check-owned loopback: exact attested
eager fixed responses serve with zero source opens and match same-run generic `onePieceReader`
controls in raw wire and parsed status, headers and body; bodyless and bodyful request-cursor
parity, keep-alive and pipelined rest bytes, throwing eager sources, moved-attestation fallback,
declared-length mismatches, generic error containment and gated fallback controls, and upgrade
handover continuation bytes are pinned across rows R1–R6 (including R4-e, R5-f, R5-g and R6 finite streaming-response-sink route parity); it
prints 1135 PASS assertions for the route fast-path contract and one `PASS`/`FAIL` line per assertion, exiting nonzero on failure.
The H1
fast-path adoption contract drives the public `Runtime.Pinned.start`/`startOn`/`startShared`/
`startOnShared` and `PinnedEntry.await`/`awaitShared`/`cancelShared` entry with loopback client
streaming over a check-owned peer, the public `Task.Async.currentOwnerLane?`/`worker?`
observations on live carriers, synthetic and compiled ownerless contexts, and the H1 owner-lane
adoption rows over check-owned loopback: public `serveH1SinglePinnedStreaming`,
`serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedBuffered`,
`serveH1CarrierGroupPinnedDispatch` and `serveH1CarrierGroupPinnedDispatchWithReport` steady-state
exact-wire parity with bounded `pinnedTaken`/zero `pinnedBroadcasts`, eager-receive pipelined and
EOF preservation controls, sequential empty-buffer fallback parity and typed
deadline/stop/close/error controls, and the qualifying
`HttpServerLeanin.serveH1SinglePinnedBuffered` direct-op counts (`Io.CarrierLoop.directOpCounts`) with a same-run
non-direct connection control; it records 412 assertions (`412 PASS / 0 FAIL`) with base
`c8f963d` red on its own `pinnedTaken` assertions; the
dispatch contracts under
`check/contracts/` each bind
a loopback listener, D1 drives `.cancelAfter` with `HarnessClock` only, and the pinned-receive
contracts use loopback-only clients and a wrapped non-swept `HarnessClock` for their deadline
rows; the import-closure check binds no listener and instead resolves every package library and
check module with `Lean.importModules`. Because it resolves
every check module, the block below builds every check target before it, including
`http-server-leanin-websocket-server-contract`, `http-server-leanin-h1-machine-contract`,
`http-server-leanin-h1-compat-fastpath-contract`,
`http-server-leanin-h1-shared-fastpath-contract`, `http-server-leanin-h1-shared-loop-contract`,
`http-server-leanin-h1-shared-group-contract`,
`http-server-leanin-h1-pinned-buffered-group-contract`,
`http-server-leanin-h1-single-queued-contract`,
`http-server-leanin-h1-single-pinned-streaming-contract`,
`http-server-leanin-h1-fastpath-adoption-contract`,
`http-server-leanin-h1-route-fastpath-contract`, `http-server-leanin-proxy-streaming-sink-contract`,
`http-server-leanin-h1-sink-head-containment-contract`,
`http-server-leanin-h1-sink-producer-containment-contract`,
`http-server-leanin-h1-sink-failure-notification-contract`,
`http-server-leanin-h1-sink-expect-continue-contract`, `http-server-leanin-h2-inline-fastpath-contract`,
`http-server-leanin-h2-shared-serve-contract`,
`http-server-leanin-h2-caller-owned-serve-contract`,
`http-server-leanin-h2-pinned-raw-op-contract`, and `http-server-leanin-c12-check`. No external
network,
external peer process, or fixture file is involved; `lake` may fetch the pinned LeanIn and
`sc_tls` dependencies on first use, so the build is not necessarily offline.

The C2 pinned-upgrade contract is its own target (`http-server-leanin-c2-pinned-upgrade-contract`),
not a `c$n-check`, so it gets its own build-and-run line.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build &&
  for n in 3 4 5 6 7 8 9 10 11; do
    lake build "http-server-leanin-c$n-check" &&
    lake exe "http-server-leanin-c$n-check" || exit 1
  done &&
  lake build http-server-leanin-c2-pinned-upgrade-contract &&
  lake exe http-server-leanin-c2-pinned-upgrade-contract &&
  for n in w2-upgrade-contract sse-websocket-interleaving-contract; do
    lake build "http-server-leanin-$n" &&
    lake exe "http-server-leanin-$n" || exit 1
  done &&
  lake build http-server-leanin-h1-compat-fastpath-contract &&
  lake exe http-server-leanin-h1-compat-fastpath-contract &&
  lake build http-server-leanin-h1-shared-fastpath-contract &&
  lake exe http-server-leanin-h1-shared-fastpath-contract &&
  lake build http-server-leanin-h1-shared-loop-contract &&
  lake exe http-server-leanin-h1-shared-loop-contract &&
  lake build http-server-leanin-h1-shared-group-contract &&
  lake exe http-server-leanin-h1-shared-group-contract &&
  lake build http-server-leanin-h1-pinned-buffered-group-contract &&
  lake exe http-server-leanin-h1-pinned-buffered-group-contract &&
  lake build http-server-leanin-h1-single-queued-contract &&
  lake exe http-server-leanin-h1-single-queued-contract &&
  lake build http-server-leanin-h1-single-pinned-streaming-contract &&
  lake exe http-server-leanin-h1-single-pinned-streaming-contract &&
  lake build http-server-leanin-h1-route-fastpath-contract &&
  lake exe http-server-leanin-h1-route-fastpath-contract &&
  lake build http-server-leanin-proxy-streaming-sink-contract &&
  lake exe http-server-leanin-proxy-streaming-sink-contract &&
  lake build http-server-leanin-h1-sink-head-containment-contract &&
  lake exe http-server-leanin-h1-sink-head-containment-contract &&
  lake build http-server-leanin-h1-sink-producer-containment-contract &&
  lake exe http-server-leanin-h1-sink-producer-containment-contract &&
  lake build http-server-leanin-h1-sink-failure-notification-contract &&
  lake exe http-server-leanin-h1-sink-failure-notification-contract &&
  lake build http-server-leanin-h1-sink-expect-continue-contract &&
  lake exe http-server-leanin-h1-sink-expect-continue-contract &&
  lake build http-server-leanin-h1-fastpath-adoption-contract &&
  lake exe http-server-leanin-h1-fastpath-adoption-contract &&
  lake build http-server-leanin-h1-machine-contract &&
  lake exe http-server-leanin-h1-machine-contract &&
  lake build http-server-leanin-c12-check &&
  lake build http-server-leanin-h2-inline-fastpath-contract &&
  lake build http-server-leanin-h2-shared-serve-contract &&
  lake build http-server-leanin-h2-caller-owned-serve-contract &&
  lake build http-server-leanin-h2-pinned-raw-op-contract &&
  lake build http-server-leanin-websocket-server-contract &&
  lake exe http-server-leanin-websocket-server-contract &&
  lake build http-server-leanin-import-closure-check &&
  lake exe http-server-leanin-import-closure-check'
```

The `c12` event-stream check runs on its own under an outer `timeout`: the check's own 10-second
watchdog releases the gated event producer, so a route that parks its carrier fails its
independence assertion instead of hanging, and the guard ends the process if anything else stalls.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build http-server-leanin-c12-check &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-c12-check'
```

The server TLS checks run `check/server-tls-pin-check.sh --root .`, which checks the active
lakefile `sc_tls` requires and all 13 active manifests carrying `sc_tls` at `v0.9.0`
(`d6496a88f9a08288b9fb418a40144095175deb86`) with same-run controls and historical occurrences
ignored, and build four native executables from the package directory:
`http-server-leanin-server-tls-context-contract`, `http-server-leanin-server-tls-h1-contract`,
`http-server-leanin-server-tls-h2-contract` and
`http-server-leanin-server-tls-upgrade-contract`. They generate temporary certificates/CA with
local `openssl` in a private temporary directory outside the repository and build independent
OpenSSL peer processes for the H1, H2 and upgrade contracts into a temporary directory, using
loopback only and no public network.

```bash
bash packages/http-server-leanin/check/server-tls-pin-check.sh --root .
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build http-server-leanin-server-tls-context-contract &&
  lake exe http-server-leanin-server-tls-context-contract &&
  lake build http-server-leanin-server-tls-h1-contract &&
  bash check/contracts/server-tls-h1-contract.sh &&
  lake build http-server-leanin-server-tls-h2-contract &&
  bash check/contracts/server-tls-h2-contract.sh &&
  lake build http-server-leanin-server-tls-upgrade-contract &&
  bash check/contracts/server-tls-upgrade-contract.sh'
```

The server telemetry and HTTP/2 telemetry contracts run from the package directory as their own
executables against loopback peers; the HTTP/2 telemetry contract runs under an outer `timeout`:

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build http-server-leanin-telemetry-contract &&
  lake exe http-server-leanin-telemetry-contract &&
  lake build http-server-leanin-h2-telemetry-contract &&
  timeout --kill-after=1s 60s lake exe http-server-leanin-h2-telemetry-contract'
```

The unified H1/h2c streaming-sink route contract (`http-server-leanin-unified-sink-contract`,
rows `U1`-`U12` including `U11-E`) drives the cleartext and TLS unified streaming-sink routes
through their public options, callbacks and wire bytes. It prints one `PASS`/`FAIL` line per
assertion and exits nonzero on failure. It compiles the tracked `check/contracts/server-tls-h2-peer.c`
peer into a temporary directory with `cc -O2 -Wall -Wextra`, passes the peer with `--peer <path>`,
removes the temporary directory and runs under an outer timeout:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unified-sink-contract && tmp=$(mktemp -d "${TMPDIR:-/tmp}/unified-sink-peer.XXXXXX") && cc -O2 -Wall -Wextra -o "$tmp/server-tls-h2-peer" check/contracts/server-tls-h2-peer.c -lssl -lcrypto && timeout --kill-after=1s 150s lake exe http-server-leanin-unified-sink-contract --peer "$tmp/server-tls-h2-peer"; status=$?; if [ -n "${tmp:-}" ]; then rm -rf "$tmp"; fi; exit $status'
```

The Unix-domain H1 streaming-sink contract (`http-server-leanin-unix-streaming-sink-contract`,
rows `R1`–`R11`) is a Linux-only, non-default Lake target: it is not built or run by a plain
default `lake build`, is not part of the repository default gate, and does not run on non-Linux
hosts. It drives real AF_UNIX clients against a check-owned temporary filesystem socket path
through the public `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` route, with one optional
injected `credentialReader?` for the fail-closed rows and no wall-clock or elapsed-time assertion.
It prints one `PASS`/`FAIL` line per assertion, reports 324 assertions across rows R1–R11, and
exits nonzero on failure:

```bash
nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-unix-streaming-sink-contract && timeout --kill-after=1s 60s lake exe http-server-leanin-unix-streaming-sink-contract'
```

The HTTP/2 contract targets run from the package directory as outer-package executables; the
gated credit and reset-drain contracts, the HTTP/2 dispatch and inline fast-path contracts, and
the failure, seam, shared-serve, caller-owned serve and pinned raw-op contracts run under an
outer `timeout`.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin &&
  lake build http-server-leanin-h2-server-core-contract &&
  lake exe http-server-leanin-h2-server-core-contract &&
  lake build http-server-leanin-h2-preface-contract &&
  lake exe http-server-leanin-h2-preface-contract &&
  lake build http-server-leanin-h2-credit-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-credit-contract &&
  lake build http-server-leanin-h2-reset-drain-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-reset-drain-contract &&
  lake build http-server-leanin-h2-body-order-contract &&
  lake exe http-server-leanin-h2-body-order-contract &&
  lake build http-server-leanin-h2-failure-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-failure-contract &&
  lake build http-server-leanin-h2-dispatch-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-dispatch-contract &&
  lake build http-server-leanin-h2-inline-fastpath-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-inline-fastpath-contract &&
  lake build http-server-leanin-h2-seam-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-seam-contract &&
  lake build http-server-leanin-h2-outbound-seam-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-outbound-seam-contract &&
  lake build http-server-leanin-h2-shared-serve-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-shared-serve-contract &&
  lake build http-server-leanin-h2-caller-owned-serve-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-caller-owned-serve-contract &&
  lake build http-server-leanin-h2-pinned-raw-op-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-pinned-raw-op-contract'
```

| Target | What it checks |
| --- | --- |
| `http-server-leanin-h1-pinned-buffered-group-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` route (carrier-group/pinned/buffered/h1), 178 assertions across rows R1–R7 with no measured values asserted: `pinned-group-listener-port-p2` (p=2 single announce on IPv4 loopback nonzero port, two carriers with distinct thread ids and loop observations `[0,1]`, both clients on one port get the fixed 200-byte body with explicit `Content-Length`, accepted observations in carrier tids, route `.ok`, clean teardown, no body failures); `pinned-buffered-handler-exchange-p2` (keep-alive bodyless, fixed, chunked-with-trailer, second-bodyless and close exchange bound to scripted statuses, bodies and `Content-Length`, bodyless reader `.end`, exact fixed/chunked request bytes, reusable response with no `Connection` field, close with exactly one `Connection: close` and ended follow-up, `101` with zero bytes beside a same-run 200 control, exact handler invocation order); `pinned-owner-lane-affinity-no-migration-p2` (handler entry thread ids constant across three keep-alive requests and members of the carrier thread ids, accepted loop id equal to handler entry thread id, no distribution-balance assertion); `pinned-containment-and-callback-error-p2` (contained handler throw reports the exact error once to `onBodyFailure`, zero bytes, route `.ok`, following 200 control; a throwing `onBodyFailure` returns the exact callback error with the handler error registered once and zero bytes on the failing connection); `pinned-p1-single-carrier` (p=1 one worker/carrier at worker index `[0]`, announce once, exact response, accepted observation, contained throw with following 200 control); `pinned-accepted-connection-observation` (four sequential connections observed once each with member carrier thread ids, and an `onAccepted? := none` control returning the same responses with zero observations); `late-raw-failure-arbitration` (pending raw item throw contained to its connection with exact error once and route `.ok` plus following control; synchronous and scheduled post-settlement raw throws become the route's exact `.error` with an empty `onBodyFailure` register). |
| `http-server-leanin-h1-shared-group-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` route (carrier-group/queued/buffered/h1), 242 assertions across rows R1–R6 and G1 with no measured values asserted: `carrier-group-listener-port-p2` (single announce on IPv4 loopback nonzero port, two carriers with distinct thread ids and loop observations `[0,1]`, both clients on one port get the fixed 200-byte body with explicit `Content-Length`, `onAccepted?` once per accept with ids in `Carriers.tids`, route `.ok`, clean teardown, no body failures); `queued-buffered-handler-exchange-p2` (keep-alive bodyless, fixed, chunked-with-trailer, second-bodyless and close exchange bound to scripted statuses, bodies and `Content-Length`, complete request bodies observed by the buffered handler before response, reusable responses with no `Connection` field, close response with exactly one `Connection: close` and closed follow-up, informational 101 committing zero bytes beside a same-run 200 control); `queued-refusal-paths-p2` (431 over-cap head, 400 duplicate `Content-Length`, 413 over-cap fixed body and 431 over-cap chunked trailer each close with no handler invocation, then a same-run valid 200/body control with the handler register containing only that control); `queued-containment-and-callback-error-p2` (contained handler throw reports the exact error once to `onBodyFailure` with zero response bytes, route `.ok ()`, and a following 200 control served; a fresh route with throwing `onBodyFailure` returns the exact callback error as the route result with zero response bytes and the callback register holding the exact handler error once); `queued-p1-single-carrier` (p=1 announces once, returns one carrier with worker index `[0]`, `onAccepted?` entry some id in carrier tids, scripted 200 response, and p=1 contained failure with a following 200 control and route `.ok ()`); `queued-accepted-connection-observation` (p=2 four connections invoke `onAccepted?` exactly four times with every value a member of `Carriers.tids`, all responses exact, and a same-run `onAccepted? := none` control serves the same responses with route `.ok ()`); `queued-carrier-rehome-placement` (p=4, 12 ordered `Connection: close` connections, every handler TID equals its target-lane observer TID and differs from the observed accepting-loop ID, handler TIDs span at least two returned carrier TIDs, `directOpCounts` records `hits=0 fallbacks=0`). |
| `http-server-leanin-h1-single-queued-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1SingleQueuedBuffered` route (single/queued/buffered/h1), 215 assertions across rows R1–R7 with no measured values asserted: `single-acceptor-dedicated-pool-p2` (n=2 single announce on IPv4 loopback nonzero port, two pool carriers with distinct thread ids and loop observations `[0,1]`, caller loop owner thread id recorded, accepted loop ids equal the caller loop thread id and never a pool carrier thread id, handler `IO.getTID` values pool carrier thread ids never the caller thread id, two fixed 200 responses with explicit `Content-Length`, route `.ok`, clean teardown, no body failures); `queued-pool-distribution-p2` (two connections whose handlers enter a mutex barrier distribute across two distinct pool worker thread ids while one handler blocks synchronously, client sends both requests before awaiting, both scripted 200 responses arrive); `buffered-handler-exchange-p2` (keep-alive bodyless, fixed, chunked-with-trailer, second-bodyless and close exchange bound to scripted statuses, bodies and `Content-Length`, informational 101 refusal reported once to `onBodyFailure` with the exact user error and zero response bytes beside a same-run 200 control, no follow-up after close); `refusal-paths-and-limits-p2` (oversized head 431, duplicate Content-Length 400, over-cap fixed body 413, over-cap chunked trailer 431 with handler not invoked, following 200 control); `containment-and-callback-error-p2` (throwing handler contained with zero bytes and exact error once to `onBodyFailure`, following 200 control served, fresh route whose callback throws reports the exact callback error as the route error with the handler error registered once); `n1-degenerate-single-pool-worker` (n=1 one carrier with loop observation `[0]`, accepted loop id caller loop TID differing from the single pool carrier TID, handler TID the single pool carrier TID, keep-alive and contained throw with following 200 control); `controls-count-announce-observe-and-validation` (`count? = some 2` admits exactly two connections, `onAccepted?` some vs none, `n=0`, `n > workerCount` and missing or foreign carrier loop rejected with exact named `IO.userError`s before announce or carrier start beside a valid n=1 control, idempotent stop/join). |
| `http-server-leanin-h1-single-pinned-streaming-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1SinglePinnedStreaming` route (single/pinned/streaming/h1), 346 assertions across rows R1–R8 with no measured values asserted: `single-acceptor-owner-lane-affinity` (count? = some 2 route announces IPv4 loopback once, route-call thread equals the caller loop owner thread, accepted observations record `some routeCallTid`, handler `IO.getTID` equals the route-call thread, exact fixed 200 responses, route `.ok`, empty `onBodyFailure`); `streaming-request-body-incremental` (handler observes the first body piece before the gated tail is sent, then pulls the live cursor to `.end`, with a complete-body control); `streamed-response-and-owner-lane-responsiveness` (unknown-length response source delivers head and first piece while gated, a second connection completes its exact 200 response during the gate, and release yields the terminal chunk and exact combined body); `handler-exchange-refusals-and-limits` (keep-alive exchanges, `431`/`400`/`413`/`501` refusals before dispatch, streaming body/trailer caps, informational `101` refused with zero response bytes and exact error once, each beside same-run controls); `containment-and-callback-error` (throwing handler and throwing response source each contained with exact error once and zero bytes, following 200 control served, route `.ok ()`; throwing `onBodyFailure` returns `.error (.failed callbackError)` with one recorded handler error; throwing `onAccepted?` returns `.error (.failed observeError)` with no contained callback); `controls-count-announce-observe-readcontrols` (`count? := some 2` admits two, announce once, `onAccepted?` some-vs-none, pre-fired `readControls.stop?` and expired `readControls.readDeadline?` under a harness clock each contain the exact error once with no handler invocation and zero response bytes beside default controls); `typed-refusals-and-stop-drain` (`.refused .stoppedLane`, `.nonOwner` and `.unregisteredThread` with no announce or handler beside a valid serve control; stop-drain leaves the route in flight until a gated source releases, then returns `.ok ()` with one exact `pinnedClosedMessage` to `onBodyFailure`, chunked-200 head with no body bytes, and listener refusing new connections); R8 covers the streaming-response-sink route owner-lane affinity, typed refusals, containment and stop-drain). |
| `http-server-leanin-h1-route-fastpath-contract` | Check-owned loopback contract for the H1 attested eager fixed response fast path and generic fallback controls across `serveH1CarrierGroupPinnedStreaming`, `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedStreamingSink`, `serveH1CarrierGroupPinnedDispatch` (inline/mailbox), and the buffered `serveH1SinglePinnedBuffered`/`serveH1CarrierGroupPinnedBuffered`/`serveH1CarrierGroupQueuedBuffered`/`serveH1SingleQueuedBuffered` routes, 1135 assertions including R6 finite streaming-sink route parity: eager fixed sources open zero readers and match generic `onePieceReader` controls in raw wire and parsed status/headers/body; bodyless and bodyful cursor parity, keep-alive and pipeline rest bytes, throwing eager sources, moved-attestation fallback, declared-length mismatches, generic error containment, gated unknown-length fallback controls, and upgrade handover continuation bytes; no measured values asserted. |
| `http-server-leanin-c2-pinned-upgrade-contract` | Check-owned contract for the pinned `serveH1CarrierGroupPinnedStreamingUpgrade` handover: the raw bytes after the parsed head equal the shared tail the client sent, the channel response equals the continuation's sent bytes, a typed refusal emits no wire byte, and the route keeps serving after it. |
| `http-server-leanin-c3-check` | `serveH1CarrierGroupPinnedStreaming` forwards its handler's status and body source over the pinned group-carrier route with a caller-owned handler context. |
| `http-server-leanin-c4-check` | `serveH1SinglePinnedBuffered` does the same on the caller-owned route, including its status and informational-refusal policy. |
| `http-server-leanin-c5-check` | A `serveH1SinglePinnedBuffered` handler calls the context's own pool against a route on the same loop and returns the upstream response. |
| `http-server-leanin-c6-check` | Live request and response bodies, response framing, and refusal before commitment on the pinned `serveH1CarrierGroupPinnedStreaming` route. |
| `http-server-leanin-c7-check` | Sequential HTTP/1.1 exchanges on one connection through `serveH1CarrierGroupPinnedStreaming` and `serveH1SinglePinnedBuffered`, with an explicit close ending reuse. |
| `http-server-leanin-c8-check` | `serveH1CarrierGroupPinnedStreaming` and `serveH1SinglePinnedBuffered` refuse malformed request framing before dispatch and end the connection after the refusal. |
| `http-server-leanin-c9-check` | `serveH1CarrierGroupPinnedStreaming` and `serveH1SinglePinnedBuffered` apply the caller's head-byte, field-count, fixed-body, chunked-body, and trailer-field caps. |
| `http-server-leanin-c10-check` | The `Std.Http`-shaped route: request and peer conversion, `Expect` handling, response status and body policy, known-length enforcement, failure notification. |
| `http-server-leanin-c11-check` | The buffered stock-handler route with a `Std.Http.Server.Handler` value. |
| `http-server-leanin-c12-check` | `serveH1CarrierGroupPinnedStreaming` writes an event stream: the head fields, chunked framing, one complete chunk per piece and the terminal chunk, and a REST response on another connection while the event producer is still blocked. |
| `http-server-leanin-import-closure-check` | Every package library and check module resolves without any `LeanIn.Http` module in its compiler-resolved import closure. |
| `http-server-leanin-h1-machine-contract` | Check-owned contract for the scheduled `HttpServerLeanin.H1.serveConn` route over check-owned loopback sockets under a non-swept harness clock: deadline expiry, bytes, and end-of-stream branches; and the buffered `serveH1SinglePinnedBuffered` route's response-body source IO-error capture with a scripted throwing response body source (control response intact, throwing connection zero response bytes, route result `.ok ()`, `onBodyFailure` receives the exact thrown `IO.Error`). |
| `http-server-leanin-h1-compat-fastpath-contract` | Check-owned loopback contract for the public `HttpServerLeanin.H1.serveConn` route under the live swept clock: keep-alive reuse and `maxMessages`/close rules including a response-only `Connection: close` not stopping reuse, request-body framing and limits including trailers beyond `maxHeaders` and a colon-less malformed trailer consumed, the header field-line bound with no head-byte cap, automatic and application `Expect: 100-continue`, streamed request and response bodies and status/body policy, refusals and handler failure mapping, public reader/writer operation errors and writer status, raw response-head interpolation, and repeated bodyless keep-alive responses with a body-bearing control. |
| `http-server-leanin-h1-shared-fastpath-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route: the bodyless request reader's first pull is the end with a body-bearing `POST` control, exact-length multi-piece and unknown-length response bodies, bodyless `body := none` and `HEAD` responses, a declared `Content-Length` mismatch refused before any response byte with a same-run 200 control, and the connection-reuse policy including `Connection: close`. |
| `http-server-leanin-h1-shared-loop-contract` | Focused check for the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route's compiled connection loop: multi-request keep-alive reuse across bodyless, fixed-length and chunked requests with an explicit `Connection: close` response and follow-up; head, framing, fixed-body and chunked-trailer refusals answered with their status and a same-run valid control; handler-failure containment through `onBodyFailure`, and a throwing callback becoming the route's exact error; handler entry on the caller's worker-0 lane; the informational-status refusal with zero response bytes beside a normal response parsing as exactly one complete framed response; and the late raw-failure paths (a pending raw item throw contained to its connection with a same-run control, and a synchronous or scheduled raw throw after settlement becoming the route's exact error without calling `onBodyFailure`). |
| `http-server-leanin-h1-fastpath-adoption-contract` | Check-owned adoption contract for the public `Runtime.Pinned.start`/`startOn`/`startShared`/`startOnShared` and `PinnedEntry` pinned-lane entry over loopback client streaming, the public `Task.Async.currentOwnerLane?`/`worker?` observations on live carriers, synthetic and compiled ownerless contexts, typed refusal/cancel settlements, the H1 owner-lane adoption rows over check-owned loopback for `serveH1SinglePinnedStreaming`, `serveH1CarrierGroupPinnedStreaming`, `serveH1CarrierGroupPinnedBuffered`, `serveH1CarrierGroupPinnedDispatch` and `serveH1CarrierGroupPinnedDispatchWithReport` (steady-state wire parity, bounded `pinnedTaken`/zero `pinnedBroadcasts`, eager-receive pipelined and EOF preservation controls, sequential empty-buffer fallback and typed deadline/stop/close/error controls), and the qualifying `HttpServerLeanin.serveH1SinglePinnedBuffered` direct-op counts with a same-run non-direct connection control; records 412 assertions (`412 PASS / 0 FAIL`) with base `c8f963d` red on its own `pinnedTaken` assertions. |
| `http-server-leanin-w2-upgrade-contract` | Check-owned contract for pinned handover bytes, refusal paths, bare-101 behavior, and the `serveH1CarrierGroupPinnedDispatch` alternate-route exclusion pins. |
| `http-server-leanin-d1-drain-contract` | Check-owned loopback contract for the dispatched route's teardown report: stop-token refusal with accepted and settled group connections, fixed step order, lossless `.settle` handler and mailbox close, typed `.abort` and `HarnessClock`-driven `.cancelAfter` cancellation outcomes, inline failure propagation with cooperative sibling cancellation, mailbox failure containment, pre-carrier startup-error cleanup at `p = 0` with post-close offer refusal, the already-set stop-token startup path, and `DispatchReport.mailbox?` bound to `Mailbox.counts`/`waitFor` observations. |
| `http-server-leanin-server-pinned-recv-contract` | Check-owned loopback contract for the server and upgrade-channel pinned receive controls: `serveH1CarrierGroupPinnedStreaming`'s request-head read stop and deadline with default-control serving; `request.body.next` stop and deadline with each handler response still parsing on the wire; the inline selection on `serveH1CarrierGroupPinnedDispatchWithReport` observing the head and body stop and deadline bounds, `serveH1CarrierGroupPinnedDispatch` forwarding the trailing controls, and a default-control keep-alive pair; `UpgradeChannel.recvWith?` typed data, clean end of stream, per-call stop and per-call deadline outcomes beside `UpgradeChannel.recv`'s named user errors for a stopped or expired receive. |
| `http-server-leanin-h2-pinned-recv-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming`'s `H2Options.readControls`: a pre-fired route stop and a harness-clock deadline expiry each settle the connection reader with the typed `H2Failure.connection` detail (`"the HTTP/2 connection read was stopped"` or `"the HTTP/2 connection read expired"`) and no stream failure, handler invocation or frame, with a `.ok ()` route outcome; default controls serve the handshake and one bodyless request with parsed 200 status and scripted body bytes. |
| `http-server-leanin-telemetry-contract` | Check-owned loopback contract for the H1 `ServerTelemetry` seam (`SH1-NORMAL`, `SH1-PARSE`, `SH1-LIMITS`, `SH1-FRAMING`, `SH1-STREAM`, `SH1-LOCAL`, `SH1-INERT`) on `serveH1CarrierGroupPinnedStreaming` and `serveH1CarrierGroupPinnedStreamingSink`: ordered `ServerStart`/`ServerComplete` brackets and observer lifecycles with the application template, decoded headers, exact payload octets (excluding heads/framing/chunk lines/trailers), injected duration, parse/framing/limit refusals, streamed request and response bodies, per-request `Task.Local`/`TraceContext`, and identical wire and handler observations for omitted and explicit `telemetry? := none`. |
| `http-server-leanin-h2-telemetry-contract` | Check-owned loopback raw-h2c contract for `H2Options`/`H2InlineOptions` telemetry (legacy `H2T1`-`H2T9` plus start-seam `H2S1`-`H2S10`) on the group mailbox, inline, single-pinned, trailer and sink routes: legacy one-lifecycle behavior with parsed method, application template, outcome, application payload bytes and present duration, no raw path, parse refusal, peer reset with a sibling completion, handler failure without logs, `streamLocal`, and peer GOAWAY; start-seam decoded regular headers with no pseudo-headers/raw path/query, `streamId`/`method?`/`routeTemplate?` start records, route-template resolution once per parsed head before `onStart`, `localContext` on inline handlers, mailbox workers and off-owner sink producers, authoritative `serverTelemetry` precedence leaving legacy `onServerComplete`/`streamLocal` uncalled, parse-refusal start/completion with skipped `localContext` and no lifecycle for stream-free connection failures, exactly one first-wins completion across reset/GOAWAY/teardown, and `onStart`/`localContext`/`onComplete` throw semantics. |
| `http-server-leanin-h2-server-core-contract` | Check-owned pure contract for `Http.H2.Server`: the handshake answer and typed preface/SETTINGS refusals, each request-head rule and trailers handling, DATA offset contiguity with credit withheld until `bodyConsumed` releases it, connection-level flow-control refusal with once-only `failAll` outcomes, response DATA under the send windows with `END_STREAM` on the final frame, response pending bound/credit accessors with typed `.invalidEvent` refusal above `maxResponsePendingBytes` (65536), and `responseTrailersCase` covering trailing HEADERS/CONTINUATION framing, validation refusals beside valid controls, zero-window deferral, bodyless head-plus-trailers and reset disposal. |
| `http-server-leanin-h2-preface-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming`: the server's SETTINGS and SETTINGS ACK answer the preface, two requests frame on distinct streams with exact parsed heads, both responses arrive, and a third request completes on the still-serving connection. |
| `http-server-leanin-h2-credit-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming` receive and response credit: a gated bodyful stream worker receives no `WINDOW_UPDATE` while its gate holds, a bodyless sibling completes through the direct worker (H2K1) while that credit stays withheld with stage counts `spawns=4`/`channel=5`, and after release the stream increments total the constructed wire payload; H2K2–H2K5 cover response pending backpressure under a zero peer window (8 pulls/65536 octets, no ninth pull until `WINDOW_UPDATE`, full body on release), reset and read-control stop during a credit wait, and the normal-window uniform HEADERS/non-final DATA/empty final DATA control; 198 assertions across H2K1–H2K7 with no measured values asserted; H2K6 adds streaming-sink zero-window credit-bound write-slice/resume rows and H2K7 streaming-sink reset-during-credit-wait rows on both `.inline` and `.mailbox` dispatch. |
| `http-server-leanin-h2-reset-drain-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming` reset draining: after `RST_STREAM` no queued work starts for a reset bodyful stream, its first post-reset body observation is the reset error rather than a queued piece, and no late frame is written for it; for a bodyless mailbox stream a reset before the deferred worker start (H2R1) spawns no worker and records no handler start, a handler already started observes its constant `.end` cursor after reset (H2R2) and post-reset response frames are suppressed, and a sibling completes untouched; 86 assertions across H2R1–H2R4 with no measured values asserted; H2R3/H2R4 cover streaming-sink reset/GOAWAY cancellation, `.closed` operations, no late frames and sibling completion on both dispatch selections. |
| `http-server-leanin-proxy-streaming-sink-contract` | Check-owned loopback contract for the H1/H2 streaming-response-sink API and sibling routes, 1316 assertions across PS1–PS10 with no measured values asserted: H1/H2 head-flush/no-lookahead/pieces/trailers/cancel/finite parity, N=20 concurrency/no-pool, and bounded backpressure/credit/reset across both dispatch selections; the PS1/PS2/PS4 group-route pre-head refusal rows assert the refusal is contained per connection and leaves the group route at `.ok ()` while preserving the same wire outcomes. |
| `http-server-leanin-h1-sink-head-containment-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes, 80 assertions across rows HC1–HC4 with no measured values asserted: `HC1 malformed-request-heads` (bare-LF and long malformed request lines each answered with the fixed 55-octet bounded `400` response — no reflected bytes, `Content-Length: 0`, `Connection: close` — beside a same-run valid sibling 200 on both routes with route `.ok ()`, neither route's callback invoked for an answered `400`, and handler invocation only for the valid request); `HC2 truncated-head-peer-close` (partial head then write-half close reads zero bytes, sibling 200, both routes `.ok ()`, and the single route's `onBodyFailure` reports the exact peer-close error once); `HC3 head-read-timeout` (a HarnessClock deadline arm expiry reads zero bytes, sibling 200, both routes `.ok ()`, and the exact expired error once on the single callback); `HC4 closed-connection-during-head-read` (a partial head then full close leaves a zero-byte close, sibling 200, both routes `.ok ()`, and the exact error once on the single callback). |
| `http-server-leanin-h1-sink-producer-containment-contract` | Check-owned loopback contract for the public `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and `HttpServerLeanin.serveH1SinglePinnedStreamingSink` routes, 76 assertions across rows PC1–PC4 with no measured values asserted: `PC1 pre-head-handler-failure` (handler throw before a plan writes zero bytes, sibling 200, both routes `.ok ()`, single callback receives the exact error once); `PC2 pre-head-response-plan-failure` (an informational `101` plan refusal writes zero bytes, runs no producer, sibling 200, both routes `.ok ()`, single callback receives the exact error once); `PC3 post-head-producer-failure` (producer writes one piece then throws, the client observes the committed 200 chunked head plus only one chunk frame and no terminal chunk, a sibling completes 200, both routes `.ok ()`, single callback receives the exact producer error once); `PC4 group-fatal-startup-control` (`p = 0` and `p = 2` group startup refusals return the exact LeanIn errors with no announce or handler call, and a bundled valid `p = 1` route with a contained handler failure stays `.ok ()`); the single-route rows are same-run existing-behavior controls. |
| `http-server-leanin-h1-sink-failure-notification-contract` | Check-owned loopback contract for the additive trailing optional `onBodyFailure : IO.Error → IO Unit := fun _ => pure ()` on `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink`, 115 assertions across rows NF1–NF7 with no measured values asserted: `NF1 supplied-callback-notified` (truncated head, timeout and closed head-read failures report the exact error once to the supplied callback on the owner lane with zero bytes where readable, sibling 200, route `.ok ()`); `NF2 answered-malformed-not-notified` (an answered malformed `400` invokes no callback); `NF3 default-noop-silent` (the default call form remains silent containment with sibling 200 and `.ok ()`); `NF4 callback-error-precedence` (a throwing callback returns the exact callback error as the group-fatal route error with the contained error registered once); `NF5 pre-head-callback-notified` (handler and plan failures report the exact error once with zero bytes and sibling 200); `NF6 post-head-producer-callback-notified` (a producer failure reports the exact error once, leaves only the committed head and one chunk frame with no terminal chunk, and a live sibling completes 200); `NF7 callback-error-precedence-handler-producer` (a throwing callback on handler or producer failure returns the exact callback error as the route error, with a same-run valid control). |
| `http-server-leanin-h1-sink-expect-continue-contract` | Check-owned loopback contract for the additive trailing optional `autoContinue : Bool := true` on `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink` and `HttpServerLeanin.serveH1SinglePinnedStreamingSink`, 397 assertions across rows EC1–EC10 with no measured values asserted: `EC1 wait-for-100-before-body` (a client sends only a bodyful `Expect: 100-continue` head, reads the exact `HttpServerLeanin.H1.continueBytes` interim before sending the body, then reads the exact final 200 and the handler reads the body to `.end`); `EC2 interim-before-final-immediate-body` (head and body in one write reads exact `continueBytes` first, then the exact final response); `EC3 no-expect-control` (ordinary bodyful and bodyless requests without `Expect` read exactly their final response with zero interim bytes); `EC4 disabled-417` (`autoContinue := false` answers a bodyful `Expect: 100-continue` head with the exact 55-octet `417` refusal, `Content-Length: 0`, one `Connection: close`, empty reason phrase, zero interim bytes, zero handler invocations and zero `onBodyFailure` reports, beside a default-enabled control); `EC5 over-limit-admission-control` (`maxBodyBytes := some 3` with declared `Content-Length: 4` keeps the exact 55-octet `413` refusal with zero interim bytes beside an in-limit expecting control); `EC6 unknown-and-token-list-expect` (unknown token and bodyless `Expect` get no interim, a mixed-case comma list containing `100-continue` gets the interim then the same final 200); `EC7 streaming-plan-expect-wire` (streaming head, chunk frames, terminal chunk and trailers equal `continueBytes` followed by the same no-Expect plan bytes); `EC8 contained-producer-failure-preserved` (interim then committed head and one chunk without terminal chunk beside sibling 200 and `.ok ()`); `EC9 keep-alive-after-expect` (interim plus final 200, reused connection, and `Connection: close` Expect exchange); `EC10 h2-no-interim-control` (HTTP/2 `expect: 100-continue` receives only final HEADERS/DATA frames). |
| `http-server-leanin-h2-body-order-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming` body order: fragmented padded and unpadded DATA frames deliver contiguous offsets and the exact application octets, a one-frame control echo is byte-identical, a trailers variant reports `.trailers` with the sent fields, H2B1 pairs a bodyless stream on the direct mailbox worker with a bodyful stream and uses uniform non-final DATA plus empty final DATA framing; H2B2 covers response-trailers wire parity across the group mailbox, group inline and single trailer routes with trailer-free, zero-window deferral and bodyless head-plus-trailers rows; H2B3 covers fast-path skip, head-only pre-byte stream-local refusal, preserved request `H2BodyRead.trailers`, reset/GOAWAY/read-stop pending discard, and an `H2StreamingHandler` route control. |
| `http-server-leanin-h2-failure-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming` failure policy: a pre-response handler failure writes `RST_STREAM(INTERNAL_ERROR)` and no response bytes with one stream-scoped callback, connection-level flow-control and oversized-head refusals write GOAWAY before closing with connection-scoped and per-active-stream callback rows, and a full mailbox delivers every body piece and trailers without loss while a sibling completes; H2F4–H2F6 keep the bodyless mailbox typed handler failure, connection-refusal `failAll` and peer-close callback rows on the direct worker with no mailbox drain crossings. |
| `http-server-leanin-h2-dispatch-contract` | Check-owned loopback contract for `serveH2CarrierGroupPinnedStreaming` dispatch selection: `.mailbox` and `.inline` serve byte-identical uniform HEADERS/non-final DATA/empty final DATA responses for the same fixed 200-byte body, inline handler execution is serialized on the connection's owner lane, a multi-piece request body is delivered in full to an inline handler, and an inline pre-response handler failure stays stream-local with a subsequent request on the same connection completing; H2D5–H2D8 cover the bodyless mailbox direct worker's constant `.end` cursor, bodyless concurrency, early response beside a bodyful stream, and exact crossing counts (`4`/`5` bodyless streaming and `1`/`1` attested eager bodyless against the bodyful control); H2D9 asserts eight concurrent inline long-lived streaming streams receive HEADERS plus first non-final DATA while their gates hold and complete on their own gate releases, and H2D10 asserts a peer `RST_STREAM` during a live gated inline response is observed and stops further DATA while a sibling completes. |
| `http-server-leanin-h2-inline-fastpath-contract` | Check-owned loopback raw-HTTP/2 contract for the shared inline response fast path (`h2InlineResponseBufferLimit`, 4096) and uniform response framing across `serveH2CarrierGroupPinnedStreamingInline`, `serveH2CarrierGroupPinnedStreaming` (`.inline` and `.mailbox`), and `serveH2SinglePinnedStreaming`: H2FP1–H2FP19 cover inline opt-in-true fast-wire parity (200 single/multi-piece, 4096 at the bound, zero, early-end and overrun sources match unknown-length controls, with eligible exact-length sources opening once and stopping at their declared length without a terminal `.end` pull), inline entry points, fallback controls, zero-window flow control, typed failures, reset/stop, bounded buffering, and attested inline and mailbox wire parity; H2FP20 `immediate-data-no-lookahead` asserts a gated non-attested source delivers piece 1 as non-final DATA while the gate holds under both inline and mailbox routes, then remaining non-final pieces and exactly one empty final DATA `END_STREAM`, with zero-sized pieces skipped and a HEAD control writing HEADERS with `END_STREAM` and zero source opens; H2FP21 `inline-owner-lane-fastpath` and H2FP22 `inline-owner-lane-gated-fallback` pin the synchronous attested fast path, deferred-handler bounded handoff, gated prefetch, default-false generic and reset-during-pull stage fields by name; H2FP23 `inline-v030-eager-fastpath-fallback` pins the v0.30.0 eager/controlled-read inline path and pre-fired read-control stop. |
| `http-server-leanin-h2-seam-contract` | Check-owned loopback contract pairing the repository's HTTP/2 client stack with `serveH2CarrierGroupPinnedStreaming` on one connection per scenario: a single stream returns the handler's scripted status, headers and body octets; two concurrent streams report distinct peer stream identifiers 1 and 3 in some assignment, each matching the handler's recorded stream identifier for its path, and each returns its own scripted response; and a pre-response handler failure yields a typed `StreamFailure.transport` carrying `TransportLeanin.Error.receiveFailed` with `RST_STREAM(INTERNAL_ERROR)` while the sibling completes. |
| `http-server-leanin-h2-outbound-seam-contract` | Check-owned loopback contract pairing the dispatched client `TransportLeanin.H2.Outbound` with `serveH2CarrierGroupPinnedStreaming` over one connection: an outstanding parked client-side handle await — parked because that stream's server-side scripted response is held by an in-process gate — does not occupy the connection lane; the sibling's own handle returns its scripted status, headers, body octets and version major 2 while the gate is still closed and the parked await is still unresolved, and after release the parked handle returns its own scripted response; the handler register records both paths as started and completed with distinct stream identifiers 1 and 3, and `Session.close` returns none. A second scenario opens `GET /held` whose server-side handler is held by a second gate, pins `StreamHandle.cancel` returning `.ok`, and pins the parked non-owner consumer's recorded outcome as the typed `StreamFailure.cancelled`. |
| `http-server-leanin-h2-shared-serve-contract` | Check-owned loopback raw-HTTP/2 contract for `serveH2CarrierGroupPinnedStreamingInline`'s `h2-carrier-group-pinned-streaming-inline` route: with `p = 2` carriers both carriers and workers start and each accepted connection is served on its accepting carrier's owner lane; the server SETTINGS frame carries the configured `H2InlineOptions.serverSettings`, both connections return the constructed fixed 200-byte response, and two streams on one connection serialize their inline handlers in owner-lane order with constant handler entry TIDs within each connection; a pre-response handler failure writes only `RST_STREAM(INTERNAL_ERROR)` for its stream, reports one stream-scoped failure, and leaves a follow-up stream on the same connection served; a pre-fired `readControls.stop?` prevents handler invocation and reports the typed read-stopped connection failure with a default-control part on the same register serving the fixed response; and the runtime-prerequisite row observes the public `Runtime.serveShared` body calling `Conn.servePinned` on an already-served connection refused with the exact typed already-served message and an empty peer wire, beside an ordinary caller-lane `Listener.accept` + `Conn.servePinned` control that records its accepting loop and writes the fixed reply. |
| `http-server-leanin-h2-caller-owned-serve-contract` | Check-owned loopback contract for `serveH2SinglePinnedStreaming` on a caller-owned `CarrierLoop` with a check-owned raw HTTP/2 client and four rows: `caller-owned-route` serves the fixed 200-byte response with configured SETTINGS, an `.exclusive` announce route, stream-1 response HEADERS/DATA frames and one clean-close connection callback; `refusal-control` pairs `.refused .stoppedLane`, `.nonOwner` and `.unregisteredThread` probes (no announce, no handler invocation) with a same-run valid serve returning `.ok ()` and invoking the handler once; `stop-drain` asserts executor stop during a parked accepted body leaves the route in flight until the gate releases, returns `.error (.failed (.userError LeanIn.Runtime.pinnedClosedMessage))`, writes no response and leaves the failure register empty; `owner-lane` asserts a parked first connection does not block a second connection's exchange and both inline handler entries carry the route-call worker-0 owner-lane TID in started-then-completed order. Its stream-local failure callback rows, blocking-pool shutdown and stage-instrument dump are covered by source inspection and the existing shared-serve/failure contracts rather than this check. |
| `http-server-leanin-h2-pinned-raw-op-contract` | Check-owned loopback contract for the public `PinnedConn` awaited raw operations and `Runtime.servePinned` with three rows: `pinned-await-exchange` pins `send`/`sendAll`/`sendAsync`/`sendAllAsync` program-order bytes, `recvAsync`/`recvWith?`/`recv?`/`recv` scripted bytes and clean EOF, zero-size/empty async sends as `.ok ()` with no wire bytes beside a one-byte control, owner-lane identity of every awaited op against the route-call lane, and `.ok ()`; `pinned-await-stop-cancel-close-race` pins a fired stop's `.error .cancelled` once beside a valid control, a wrapped non-swept `HarnessClock` deadline's `.ok none` beside a data control, owner executor stop's `.error .closed` once and connection close for a pending `recvAsync`, an explicit live-owner close during a pending `recvAsync` yielding `.error (.io detail)` once with non-empty detail, never `.error .closed`, connection close with no extra bytes and a same-row data-returning read control, operation-context cancellation's `.error .cancelled` once for `recvAsync`/`sendAsync`/`sendAllAsync`, and explicit live-owner close followed by non-empty sends as `.error (.io detail)` with no extra bytes; `serve-pinned-owner-lane-stop-drain` pins unbound-loop and another-thread `.error (.refused .nonOwner)` refusals with no announce/body, a two-connection worker-0 owner-lane run with the second connection served while the first is parked, lossless echo, `.ok ()`, executor-stop `.error (.failed)` closed-await detail with no wire bytes after gate release, and a no-stop `.ok ()` control. |
| `http-server-leanin-websocket-server-contract` | Check-owned contract for the public `HttpServerLeanin.WebSocket` server component: pure handshake acceptance, subprotocol preference and `requireSubprotocol` policy plus malformed refusal mapping and deterministic bodyless 400/426 responses (WS2); pure `Http.WebSocket.ServerSession` masked header preflight, reassembly, close-code mapping, server close payload and outbound queue fencing (WS12); and check-owned loopback rows through the component on `serveH1CarrierGroupPinnedStreamingUpgrade` for accepted 101 and server-preference subprotocol selection (WS1), fragmented and empty messages (WS3), ping/pong (WS4), close handshake (WS5), invalid frames and UTF-8/close validation (WS6), configured bounds (WS7), ordered writes and backpressure (WS8), stop/deadline/teardown (WS9), failure containment (WS10) and concurrent HTTP interleaving (WS11); no measured values asserted. |
| `http-server-leanin-sse-websocket-interleaving-contract` | Check-owned integration contract for the SSE/REST/WebSocket interleaving assertions: the direct `UpgradeChannel` handover rows (WSI1) and the component-backed `/ws/component` row (WSI2) through the public `HttpServerLeanin.webSocketUpgrade` helper beside gated SSE and ordinary REST on one `serveH1CarrierGroupPinnedStreamingUpgrade` listener. |
| `http-server-leanin-server-tls-context-contract` | Check-owned contract for `ServerTlsContext.new`/`free` and its read-only accessors: validation of certificate, key, CA, client-certificate policy, ALPN and ALPN policy with typed setup refusals, idempotent free, released-context route refusal before bind, and shared-context concurrent session use. |
| `http-server-leanin-server-tls-h1-contract` | Check-owned loopback contract for H1 over TLS: handshake and keep-alive/streaming exchange, ALPN `http/1.1` selection and absent/no-overlap refusal, TLS 1.2 refusal, handshake deadline/cancel, optional fail-closed client-certificate verified/missing/untrusted/expired/invalid rows, connection-local failure reporting and sibling serving, and clean `close_notify` versus typed truncation. |
| `http-server-leanin-server-tls-h2-contract` | Check-owned loopback contract for H2 over TLS through the fixed inline owner-lane route: preface/SETTINGS, multiplexed streams, flow control, reset, GOAWAY, ALPN `h2` mapping/refusal, TLS 1.2 refusal and h2c control rows. |
| `http-server-leanin-server-tls-upgrade-contract` | Check-owned loopback contract for WSS and the unified ALPN listener: handshake/frame echo/close over TLS, no raw TCP access after 101, clean close versus truncation, unified `h2`/`http/1.1`/`allowNone` mapping and refusal, sibling failure isolation and cleanup. |
| `http-server-leanin-unified-sink-contract` | Check-owned loopback cleartext and TLS contract for the public `HttpServerLeanin.serveUnifiedCarrierGroupPinnedStreamingSink` and `HttpServerLeanin.serveTlsUnifiedCarrierGroupPinnedStreamingSink` routes across rows `U1`-`U12` including `U11-E`: segmented and buffered h2c preface prefix preservation under `.mailbox` and `.inline`, concurrent H1/h2c streaming plans with backpressure and empty-write behavior, unknown/garbage preface H1 `400` refusal, partial/truncated/stop/deadline/EOF connection-local containment, H1 `RequestLimits`/`autoContinue`/`onAccepted?`/`announce`, callback routing (`onBodyFailure` vs `onFailure`), both-branch `ServerTelemetry`/`H2ServerTelemetry` with inert defaults and option forwarding, TLS ALPN H1/h2 selection, pre-bind `.refused .setup none` for released and empty-ALPN contexts, `.unsupportedAlpn` refusal, handshake/truncation containment, TLS H1 streaming semantics including `Connection: close` (`U11-E`), and TLS both-branch telemetry; it compiles the tracked `check/contracts/server-tls-h2-peer.c` peer for `--peer <path>`, prints one `PASS`/`FAIL` line per assertion and exits nonzero on failure. |
| `http-server-leanin-unix-streaming-sink-contract` | Check-owned Linux-only AF_UNIX contract for the public `HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix` route over a check-owned temporary filesystem socket path with real AF_UNIX clients and real kernel peer credentials: R1 `fixed-chunked-keepalive-host-parity-announce-telemetry-cleanup`, R2 `streaming-sink-owner-lane-backpressure-sibling`, R3 `half-close-finite-and-streaming`, R4 `abort-before-first-byte-and-midstream`, R5 `peer-credential-success-and-static-context`, R6 `factory-once-before-head-and-accepted`, R7 `fail-closed-credential-error-with-limits-control`, R8 `fail-closed-factory-error-and-callback-error`, R9 `request-limit-lifecycle-independence`, R10 `stop-drain-and-listener-cleanup`, and R11 `prestart-refusals-bind-nothing`. It prints one `PASS`/`FAIL` line per assertion, reports 324 assertions across R1–R11 with no wall-clock or elapsed assertion, uses one optional injected `credentialReader?` seam for the fail-closed rows, and exits nonzero on failure. It is a non-default target, not built or run by a plain default `lake build` or the repository default gate, and Linux-only (no non-Linux claim). |

The contracts under `check/contracts/` are a nested Lake package; each contract is its own
executable built and run from that directory, linking the same native libraries as the route
checks. The D1 drain contract exercises the dispatched route's public teardown report, lossless
`.settle` close, typed `.abort` and `.cancelAfter` cancellation, inline failure propagation with
cooperative sibling cancellation, mailbox failure containment, the pre-carrier startup-error
cleanup with post-close offer refusal, and the already-set stop-token startup path over loopback
connections and a harness clock, with the pre-carrier case calling the route directly; no external
network, peer process or fixture file is involved. The two pinned-receive contracts cover the
additive pinned-route read controls: `server-pinned-recv-contract` drives the public `serveH1CarrierGroupPinnedStreaming`,
`serveH1CarrierGroupPinnedStreamingUpgrade`, `serveH1CarrierGroupPinnedDispatchWithReport` and `serveH1CarrierGroupPinnedDispatch` routes and the
`UpgradeChannel` operations with loopback-only check-owned clients, scripted handlers and gates,
and a wrapped non-swept `HarnessClock` for its deadline rows; `h2-pinned-recv-contract` drives the
public `serveH2CarrierGroupPinnedStreaming` route's connection reader through `H2Options.readControls` with a raw loopback
HTTP/2 client and the same wrapped harness clock; no external network, peer process or fixture
file is involved, and each executable runs under an outer timeout.

```bash
nix develop "path:$PWD" -c bash -c '
  cd packages/http-server-leanin/check/contracts &&
  lake build http-server-leanin-c1-mailbox-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-c1-mailbox-contract &&
  lake build http-server-leanin-c2-dispatch-inline-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-c2-dispatch-inline-contract &&
  lake build http-server-leanin-c3-mailbox-dispatch-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-c3-mailbox-dispatch-contract &&
  lake build http-server-leanin-c4-admission-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-c4-admission-contract &&
  lake build http-server-leanin-d1-drain-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-d1-drain-contract &&
  lake build http-server-leanin-server-pinned-recv-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-server-pinned-recv-contract &&
  lake build http-server-leanin-h2-pinned-recv-contract &&
  timeout --kill-after=1s 40s lake exe http-server-leanin-h2-pinned-recv-contract'
```

The package keeps its checks; the repository conformance suite does not collect them. The core
`Http.Server` handler and wire framing checks sit in the root workspace at `tests/server/Check.lean`
and `tests/wire/Check.lean`, not here.

## Route-matrix glossary

Every serving route is described by four orthogonal axes plus an explicit count convention, with
dispatch kept separate from the four axes. The canonical route-function grammar is
`serve<Protocol><Topology><Placement><HandlerContract>` with an optional `<Variant>` suffix
(`Upgrade`, `WithReport`, `Inline`, `Trailers`) outside the four axes.

- **protocol**: `h1` (HTTP/1.1) or `h2` (h2c HTTP/2).
- **topology**: `single` (one acceptor on a caller-owned loop, no carrier group) or
  `carrier-group` (a group-bound listener shared across carriers).
- **placement**: `pinned` (the accepted connection body stays on its accepting owner lane) or
  `queued` (the accepted connection body is rehomed to a chosen target carrier's owner lane,
  round-robin, before any I/O; `p = 1` stays on its own carrier's owner lane).
- **handler contract**: `streaming` (the handler runs with a live body cursor) or `buffered`
  (the complete request body is read before dispatch).
- **dispatch is separate**: dispatch is not a fifth axis. It is either a route option
  (`H2Options.dispatch`, `DispatchSelection` for the H1 dispatch route) or an explicit `...Inline`
  suffix naming a fixed-dispatch convenience entry in the same matrix cell.
- **acceptor**: the accept loop bound to a listener; in `carrier-group`, the acceptor runs on a
  carrier/worker.
- **worker**: a worker lane; a carrier executes a worker's tasks.
- **carrier**: a runtime carrier thread running a worker and, in `carrier-group`, an acceptor.
- **single-owner**: the caller-owned loop/executor whose owning thread drives the route
  (`Runtime.serveSingleOwner`).
- **direct-view**: a qualifying connection accepted on the loop owner thread whose raw
  receive/send leaves use the owner-only direct slot table.
- **group-bound listener**: one listener/port shared across a carrier group where each carrier
  runs one acceptor on each worker/carrier.
- **blocking pool**: the route-owned pool where a non-eager response body source's `openReader`/`next`
  pulls run (an exact attested eager fixed response bypasses it); it never owns a connection body.

### Count convention

- **carrier-group**: count convention `n` (or `p`) workers = carriers = acceptors: one acceptor
  on each worker/carrier sharing one group-bound listener/port. `p = 1` is the single-acceptor
  instance of the same carrier-group route (still topology `carrier-group`).
- **single pinned streaming**: 1 acceptor on the caller-owned `CarrierLoop`, and worker `0` on
  that same loop; `n = 1`; no carrier group and no queued pool.
- **single pinned buffered**: 1 acceptor and 1 worker, the acceptor being worker `0` on the
  caller-owned loop; handled connection bodies are scheduled on worker `0`'s pinned lane; the
  caller supplies `ServerContext`.
- **single queued buffered**: 1 dedicated acceptor on the caller-owned loop not one of the pool
  workers, plus `n` queued pool workers on the caller's executor (worker indices `0..n-1`).
- **Std compatibility routes**: 1 acceptor polling the caller-bound listener on the
  caller-driven loop/executor, and connection bodies launched on worker `0`'s pinned lane (1
  acceptor + worker `0`; no carrier group and no queued pool).
- **dispatch**: p workers = carriers = acceptors on the pinned carrier-group route; the selection
  decides handler placement (inline owner lane vs mailbox worker pool), not the route's
  topology/placement axes.

## Route matrix

Canonical route table (dispatch-adjacent rows are marked; the low-level helper
`HttpServerLeanin.serveGroupCarriersPinned` is not a matrix route):

| Canonical route | Axes (protocol / topology / placement / contract) | Count / acceptor convention | Old name (alias) |
| --- | --- | --- | --- |
| `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` | h1 / carrier-group / pinned / streaming | p workers = p carriers = p acceptors; one acceptor on each worker/carrier | `HttpServerLeanin.serve` |
| `HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade` | h1 / carrier-group / pinned / streaming + handover | same p workers = carriers = acceptors | `HttpServerLeanin.serveUpgrade` |
| `HttpServerLeanin.serveH1CarrierGroupPinnedBuffered` | h1 / carrier-group / pinned / buffered | same p workers = carriers = acceptors | `HttpServerLeanin.servePinnedBufferedGroup` |
| `HttpServerLeanin.serveH1CarrierGroupQueuedBuffered` | h1 / carrier-group / queued / buffered | same p workers = carriers = acceptors | `HttpServerLeanin.serveSharedGroup` |
| `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` | h1 / carrier-group / pinned / dispatch-selected | dispatch-adjacent; p workers = carriers = acceptors; selection decides inline streaming live `DispatchBody.live` cursor vs mailbox buffered request body | `HttpServerLeanin.serveDispatched` |
| `HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport` | h1 / carrier-group / pinned / dispatch-selected + `DispatchReport` | dispatch-adjacent; same p; returns `DispatchReport` | `HttpServerLeanin.serveDispatchedWithReport` |
| `HttpServerLeanin.serveH1SinglePinnedBuffered` | h1 / single / pinned / buffered | 1 acceptor and 1 worker (worker `0`); caller-owned loop + `ServerContext` | `HttpServerLeanin.serveShared` |
| `HttpServerLeanin.serveH1SinglePinnedStreaming` | h1 / single / pinned / streaming | 1 acceptor on the caller-owned `CarrierLoop` + worker `0` on that same loop; n = 1 | `HttpServerLeanin.serveSinglePinnedStreaming` |
| `HttpServerLeanin.serveH1SingleQueuedBuffered` | h1 / single / queued / buffered | 1 dedicated acceptor on the caller-owned loop + n queued pool workers (acceptor not one of the pool workers; indices 0..n-1) | `HttpServerLeanin.serveSingleQueuedBuffered` |
| `HttpServerLeanin.serveH2CarrierGroupPinnedStreaming` | h2 / carrier-group / pinned / streaming | p workers = carriers = acceptors; `H2Options.dispatch` separate (default `.mailbox`) | `HttpServerLeanin.serveH2` |
| `HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline` | h2 / carrier-group / pinned / streaming | p workers = carriers = acceptors; fixed `.inline` dispatch; `H2InlineOptions` | `HttpServerLeanin.serveH2Inline` |
| `HttpServerLeanin.serveH2SinglePinnedStreaming` | h2 / single / pinned / streaming | 1 acceptor on the caller-owned loop + worker `0`; n = 1; fixed `.inline` dispatch; `H2InlineOptions` | `HttpServerLeanin.serveH2Shared` |
| `HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming` | h1 / single / pinned / streaming (`Std.Http`-shaped handler) | 1 acceptor on the caller-bound listener + worker `0`; caller-owned loop/executor | `HttpServerLeanin.StdHandler.serve` |
| `HttpServerLeanin.Compat.serveH1SinglePinnedBuffered` | h1 / single / pinned / buffered (stock `Std.Http.Server.Handler`) | 1 acceptor on the caller-bound listener + worker `0`; caller-owned loop/executor | `HttpServerLeanin.Compat.serve` |
| `HttpServerLeanin.serveGroupCarriersPinned` | low-level runtime group-carrier helper; not a matrix route | wraps `LeanIn.Runtime.serveGroupCarriers` with the package blocking pool and `ReadControls` | `HttpServerLeanin.servePinned` |

The three trailer-aware sibling entry points
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingTrailers`,
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineTrailers`, and
`HttpServerLeanin.serveH2SinglePinnedStreamingTrailers` take an `H2TrailerStreamingHandler` over
`H2Response` and reuse the three H2 route-matrix cells above; they add no canonical route-table
rows, benchmark arms, or changes to the 20/26/17 arm counts. The six streaming-response-sink sibling entry points
`HttpServerLeanin.serveH1CarrierGroupPinnedStreamingSink`,
`HttpServerLeanin.serveH1SinglePinnedStreamingSink`,
`HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix`,
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingSink`,
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineSink`, and
`HttpServerLeanin.serveH2SinglePinnedStreamingSink` reuse the five corresponding route-matrix cells (the Unix-domain H1 sibling reuses the h1/single/pinned/streaming cell); they add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts. The Unix-domain H1 sibling adds no canonical route row and no benchmark arm, and the canonical table stays at fourteen rows. They take `PinnedResponsePlanHandler`/`H2ResponsePlanHandler` over opaque `ResponseSink`/`H2ResponseSink` tokens, commit/flush the streaming head before the producer, keep `.finite` delivery unchanged, run H1 on the owner lane and H2 off-owner through capacity-1 `StreamJob` paths with no blocking-pool pinning per idle/gated stream, and preserve the canonical table and arm counts.

The four existing server-side TLS listener routes `HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming`, `HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming`, `HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreamingUpgrade` and `HttpServerLeanin.serveTlsCarrierGroupPinned` and the two additive unified H1/h2c streaming-sink routes `HttpServerLeanin.serveUnifiedCarrierGroupPinnedStreamingSink` and `HttpServerLeanin.serveTlsUnifiedCarrierGroupPinnedStreamingSink` are additive non-canonical wrappers over the existing H1/H2/upgrade and streaming-sink route cells; they add no canonical route-table rows, benchmark arms, or changes to the 20/26/17 arm counts, and are described under `## Server-side TLS` and `### Unified cleartext and TLS streaming-sink routes`.

### Dispatch-adjacent table

Dispatch is separate from the route-matrix axes; the `Dispatch.*` types keep their names. The H1
dispatch routes are `HttpServerLeanin.serveH1CarrierGroupPinnedDispatch` and
`HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport`. The H2 routes
`serveH2CarrierGroupPinnedStreaming`, `serveH2CarrierGroupPinnedStreamingInline`, and
`serveH2SinglePinnedStreaming` take `H2Options.dispatch` (default `.mailbox`) or fixed `.inline`
through `H2InlineOptions`; each has a trailer-aware sibling entry point (`...Trailers`) taking
`H2TrailerStreamingHandler` over `H2Response` with the same dispatch selection. The H2 streaming-response-sink siblings
`serveH2CarrierGroupPinnedStreamingSink`, `serveH2CarrierGroupPinnedStreamingInlineSink` and
`serveH2SinglePinnedStreamingSink` use the same `.mailbox`/fixed `.inline` dispatch selection for their
off-owner `H2ResponseSink` producers. The dispatch surface comprises `DispatchSelection`, `DispatchOptions`,
`DispatchRequest`, `DispatchBody`, `DispatchHandler`, `MailboxHandler`, `RequestMailbox`,
`DispatchReport`, and `Mailbox`. Under `.inline`, the handler receives a streaming live
`DispatchBody.live` cursor and a streamed response; under `.mailbox`, each request body is buffered
to a `BufferedRequest.body : ByteArray` with a streamed response and handler work offered to a
bounded mailbox. `Dispatch.*` types and `Dispatch.lean` are unchanged.

## Handler and contract types

| Handler / contract type | Old name (alias) | Notes |
| --- | --- | --- |
| `BufferedHandler` | `SharedHandler` | buffered handler alias; distinct from core `Http.Server.BufferedHandler`; `HttpServerLeanin.BufferedHandler` names the package type |
| `PinnedStreamingHandler` | `PinnedHandler` | streaming handler on a pinned connection |
| `PinnedStreamingUpgradeHandler` | `PinnedUpgradeHandler` | streaming handler with handover capability |
| `H2StreamingHandler` | `H2Handler` | h2c streaming handler returning `Http.Server.Response` |
| `H2Response` | no old name (new response value) | new H2 handler response value: `head : Http.Server.Response` and `trailers : Array Http.Header := #[]` |
| `H2TrailerStreamingHandler` | no old name (trailer sibling) | trailer-aware H2 handler alias `Context → H2Request → EAsync IO.Error H2Response`, taken by the three `*Trailers` sibling routes |
| `Http.Server.StreamingResponseHead` | no old name (runtime-neutral sink head) | runtime-neutral response head committed and flushed before a streaming producer runs |
| `Http.Server.ResponseSinkStatus` | no old name (runtime-neutral sink status) | `.ok`/`.closed` result of sink operations |
| `ResponseSink` | no old name (H1 streaming sink) | opaque H1 sink token with `ready`/`write`/`end`/`waitClosed`/`status` operations; no public constructor, field, or eliminator |
| `PinnedResponsePlan` | no old name (H1 streaming plan) | H1 plan `trailers : Array Http.Header := #[]` and `produce : ResponseSink → Pinned Unit`; commit/flush head before producer, no blocking-pool worker pinned per idle/gated stream |
| `ResponsePlan` | no old name (H1 plan result) | `.finite Http.Server.Response` or `.streaming StreamingResponseHead PinnedResponsePlan` |
| `PinnedResponsePlanHandler` | no old name (H1 sink handler) | handler alias `Context → PinnedStreamingRequest → Pinned ResponsePlan` |
| `PinnedStreamingRequest` | no old name (H1 sink request) | H1 request with `head : Http.H1.RequestHead` and live `body : PinnedStreamingBodyReader` exposing chunked request trailers before `end` |
| `PinnedStreamingBodyReader` | no old name (H1 sink body reader) | live body reader whose `next : Pinned PinnedBodyRead` returns pieces, trailers, end or error |
| `PinnedBodyRead` | no old name (H1 sink body read) | `.piece`/`.trailers`/`.end`/`.error` streaming-body observation |
| `H2ResponseSink` | no old name (H2 streaming sink) | opaque H2 sink token with EAsync `ready`/`write`/`end`/`waitClosed`/`status` operations; no public constructor, field, or eliminator |
| `H2ResponsePlan` | no old name (H2 streaming plan) | H2 plan `trailers : Array Http.Header := #[]` and off-owner `produce : H2ResponseSink → EAsync IO.Error Unit`; committed head, capacity-1 StreamJob and no blocking-pool pinning |
| `H2ResponsePlanResult` | no old name (H2 plan result) | `.finite H2Response` or `.streaming StreamingResponseHead H2ResponsePlan` |
| `H2ResponsePlanHandler` | no old name (H2 sink handler) | handler alias `Context → H2Request → EAsync IO.Error H2ResponsePlanResult` |
| `ReadControls` | `PinnedReadControls` | optional `clock?`, `stop?`, `readDeadline?`; fields and defaults unchanged |
| `Admission.ConnectionFacts` | no old name (Unix admission facts) | public fields `path : ByteArray` and `peerCredentials : LeanIn.Net.Unix.PeerCredentials`; `BEq`, `DecidableEq` and a custom `Repr`; immutable per-connection admission data read on the owner lane before any head read, factory or `onAccepted?` |
| `Admission.peerCredentialsError` | no old name (Unix credential error mapping) | maps `LeanIn.Net.Unix.PeerCredentialsError` to the exact `IO.Error` reported once to `onConnectionFailure`: `.unsupported` becomes `userError "Unix peer credentials are unsupported on this host"` and `.unavailable cause` becomes `userError "Unix peer credentials are unavailable: {cause}"` |

Unchanged names: `RequestLimits`, `PinnedRequest`, `PinnedBodyReader`, `PinnedHandover`,
`PinnedHandlerResult`, `UpgradeChannel`, `HandoverRefusal`, `H2Failure`, `H2Request`,
`H2BodyReader`, `H2BodyRead`, `H2WorkItem`, `h2InlineResponseBufferLimit`, `ServerContext`,
`ClientPool`, and the `H2Options`, `H2InlineOptions`, `H2Dispatch` and `Dispatch.*` surfaces.

The opt-in live H2 request-body surface adds `H2BodyReader.toBodySource (reader : H2BodyReader) : IO Http.BodySource`, which allocates a fresh single-use source claim and maps the live body cursor
to `Http.BodySource` with `length := none`, no eager attestation, ordered `.piece` bytes with
empty non-final pieces skipped, request trailers mapped to `.end`, and cursor reset/GOAWAY/error
details preserved as `.error`. Its `openReader` is single-use (a second open returns a reader
whose first pull is a typed `.error`) and each pull steps the cursor's `EAsync` computation under
an unbound context with a no-op push while the cursor's captured route push drives awaits, waiting
on a mutex and condition variable for the completion; it is an off-owner consumer bridge, so a
handler must not block the connection owner lane on a pull. A handler composes the live source by
lifting the `IO` action (`let source ← request.body.toBodySource`), setting
`Request.bodySource := some source`, and opening an upstream `Standalone.openStream` of kind
`.streaming`: the upstream client's `bodyWorker` pumps the source independently of the response
kind while `.streaming` produces `.head` then `.data`/`.trailers`/`.end`, giving response
head/status/headers pass-through with concurrent request-body forwarding. `.duplex` remains raw
piece-level only and makes no response head pass-through claim. The test-only fixture
`tests/proxy/ProxyStreamingFixtureCheck.lean` carries PX9 rows for this opt-in composition:
H2-to-H1 bodyful streaming (the H1 origin observes a request piece before downstream
`END_STREAM`), H2-to-H2 `.streaming` head pass-through with a concurrent open request body,
bodyless controls, default-gap controls with `h2OwnerLaneHandler := false` (deterministic finite
502 before any upstream request), and downstream reset-mid-body scoping where only the reset live
upstream stream cancels while a sibling and bodyless control complete. Bodyful rows send the
fixture-only `x-proxy-forward-body: h2` header, which alone selects the live path on an opted-in
route; live upstream client operations run on a dedicated test-only upstream-client executor
worker-0 owner lane separate from the single-worker server route executor, and PX7 remains the
default-dispatch gap/bodyless control.

The H2 response-trailer and streaming surface adds `HttpServerLeanin.H2Response` and
`HttpServerLeanin.H2TrailerStreamingHandler`; the trailer-aware sibling routes
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingTrailers`,
`HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInlineTrailers`, and
`HttpServerLeanin.serveH2SinglePinnedStreamingTrailers`; and the pure-core API
`Http.H2.Server.Event.responseTrailers`, `Http.H2.Server.encodeResponseTrailers`,
`Http.H2.Server.maxResponsePendingBytes` (`65536`), `Http.H2.Server.State.responsePendingBytes`,
and `Http.H2.Server.State.responseCredit`. The streaming-response-sink surface adds
`Http.Server.StreamingResponseHead`, `Http.Server.ResponseSinkStatus`, opaque
`HttpServerLeanin.ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`), `PinnedResponsePlan`,
`ResponsePlan`, `PinnedResponsePlanHandler`, `PinnedStreamingRequest`, `PinnedBodyRead`,
`PinnedStreamingBodyReader`, opaque `HttpServerLeanin.H2ResponseSink` (`ready`/`write`/`end`/`waitClosed`/`status`
EAsync operations), `H2ResponsePlan`, `H2ResponsePlanResult`, and `H2ResponsePlanHandler`; its
streaming plans commit/flush heads before producers, use capacity-1 `StreamJob` paths with no
blocking-pool pinning per idle/gated stream, and keep `.finite` eager/attested fast paths and existing routes unchanged. Existing `H2StreamingHandler` handlers, route
signatures and deprecated aliases (`H2Handler`, `serveH2`, `serveH2Inline`, `serveH2Shared`) are
unchanged; the only additions are the trailing optional `ownerLaneHandler` parameter on the H2
streaming-sink route and the `H2BodyReader.toBodySource` adapter, with `.mailbox` default dispatch
and `.inline` whole-body buffering preserved.

## Benchmark vocabulary

### Serving modes (`bench-serving --mode`)

| Legacy token (deprecated input alias) | Canonical token | Route driven |
| --- | --- | --- |
| `h1-serve` | `h1-carrier-group-pinned-streaming` | `serveH1CarrierGroupPinnedStreaming` (`--workers n`, default 1; n workers = n carriers = n acceptors) |
| `h1-shared` | `h1-single-pinned-buffered` | `serveH1SinglePinnedBuffered` |
| `h1-shared-group` | `h1-carrier-group-queued-buffered` | `serveH1CarrierGroupQueuedBuffered` (`--workers n`) |
| `h1-pinned-buffered` | `h1-carrier-group-pinned-buffered` | `serveH1CarrierGroupPinnedBuffered` (`--workers n`) |
| `h1-single-pinned` | `h1-single-pinned-streaming` | `serveH1SinglePinnedStreaming` |
| `h1-single-queued` | `h1-single-queued-buffered` | `serveH1SingleQueuedBuffered` (`--workers n`) |
| `h1-dispatched-1` | `h1-carrier-group-pinned-dispatch-inline-1` | `serveH1CarrierGroupPinnedDispatch` inline, default 1 worker |
| `h1-dispatched-n` | `h1-carrier-group-pinned-dispatch-inline-4` | `serveH1CarrierGroupPinnedDispatch` inline, default 4 workers |
| `h1-dispatched-mailbox` | `h1-carrier-group-pinned-dispatch-mailbox` | `serveH1CarrierGroupPinnedDispatch` mailbox |
| `h2-serve` | `h2-carrier-group-pinned-streaming` | `serveH2CarrierGroupPinnedStreaming` (default `.mailbox`) |
| `h2-inline` | `h2-carrier-group-pinned-streaming-dispatch-inline` | `serveH2CarrierGroupPinnedStreaming` with `.inline` |
| `h2-shared` | `h2-carrier-group-pinned-streaming-inline` | `serveH2CarrierGroupPinnedStreamingInline` |
| `ws-serve` | `h1-carrier-group-pinned-streaming-upgrade` | `serveH1CarrierGroupPinnedStreamingUpgrade` |

Legacy mode tokens remain accepted as a deprecated input alias; canonical tokens are what usage and help document and what emitted rows and metadata carry.

### Serving-matrix arms (20 arms)

| Legacy arm | Canonical arm |
| --- | --- |
| `h1-serve` | `h1-carrier-group-pinned-streaming` |
| `h1-shared` | `h1-single-pinned-buffered` |
| `h1-dispatched-1` | `h1-carrier-group-pinned-dispatch-inline-1` |
| `h1-dispatched-n` | `h1-carrier-group-pinned-dispatch-inline-4` |
| `h1-dispatched-mailbox` | `h1-carrier-group-pinned-dispatch-mailbox` |
| `h2-serve` | `h2-carrier-group-pinned-streaming` |
| `h2-serve-m1` | `h2-carrier-group-pinned-streaming-m1` |
| `h2-serve-4` | `h2-carrier-group-pinned-streaming-4` |
| `h2-inline` | `h2-carrier-group-pinned-streaming-dispatch-inline` |
| `h2-inline-m1` | `h2-carrier-group-pinned-streaming-dispatch-inline-m1` |
| `h2-inline-4` | `h2-carrier-group-pinned-streaming-dispatch-inline-4` |
| `h2-shared` | `h2-carrier-group-pinned-streaming-inline` |
| `h2-shared-m1` | `h2-carrier-group-pinned-streaming-inline-m1` |
| `h2-shared-4` | `h2-carrier-group-pinned-streaming-inline-4` |
| `node-h1`, `hyper-h1`, `node-h2`, `node-h2-m1`, `hyper-h2`, `hyper-h2-m1` | unchanged anchor arms |

### Matched-worker serving-matrix profile (26 arms)

The serving-matrix driver `bench/scripts/run-serving-matrix.sh` takes `--profile default|matched`;
`default` is the historical 20-arm profile above, and `matched` declares the 26 matched-worker arms
below in order (Node cluster, hyper single and explicit-multi, and Lean carrier-group workers at
1/2/4/8 for HTTP/1.1 and HTTP/2 under one fixed h2load construction). The matched profile pairs one
fresh server process per (arm, round), h2load `-n <nrequests> -c 4` with `--h1` for H1 and
`-p h2c -m 8` for H2, and one discard 1000-request warmup on `h1-carrier-group-pinned-streaming`;
worker-count matching pairs the server's request-processing worker/thread count, not a CPU budget,
and unmatched-thread comparisons are diagnostic-only, never headline or acceptance evidence.

| Canonical matched arm | Protocol | Server runtime / worker control |
| --- | --- | --- |
| `node-h1-cluster-1` | h1 | Node cluster, 1 worker process (`--execution cluster --workers 1`) |
| `node-h1-cluster-2` | h1 | Node cluster, 2 worker processes (`--execution cluster --workers 2`) |
| `node-h1-cluster-4` | h1 | Node cluster, 4 worker processes (`--execution cluster --workers 4`) |
| `node-h1-cluster-8` | h1 | Node cluster, 8 worker processes (`--execution cluster --workers 8`) |
| `hyper-h1-single` | h1 | hyper current-thread runtime (`--runtime single`, workers=1) |
| `hyper-h1-multi-1` | h1 | hyper explicit multi-thread Tokio, 1 worker thread (`--runtime multi --tokio-workers 1`) |
| `hyper-h1-multi-2` | h1 | hyper explicit multi-thread Tokio, 2 worker threads (`--runtime multi --tokio-workers 2`) |
| `hyper-h1-multi-4` | h1 | hyper explicit multi-thread Tokio, 4 worker threads (`--runtime multi --tokio-workers 4`) |
| `hyper-h1-multi-8` | h1 | hyper explicit multi-thread Tokio, 8 worker threads (`--runtime multi --tokio-workers 8`) |
| `h1-carrier-group-queued-buffered-w1` | h1 | Lean carrier-group queued buffered, 1 worker/carrier (`--workers 1`) |
| `h1-carrier-group-queued-buffered-w2` | h1 | Lean carrier-group queued buffered, 2 workers/carriers (`--workers 2`) |
| `h1-carrier-group-queued-buffered-w4` | h1 | Lean carrier-group queued buffered, 4 workers/carriers (`--workers 4`) |
| `h1-carrier-group-queued-buffered-w8` | h1 | Lean carrier-group queued buffered, 8 workers/carriers (`--workers 8`) |
| `node-h2-cluster-1` | h2 | Node cluster, 1 worker process (`--execution cluster --workers 1`) |
| `node-h2-cluster-2` | h2 | Node cluster, 2 worker processes (`--execution cluster --workers 2`) |
| `node-h2-cluster-4` | h2 | Node cluster, 4 worker processes (`--execution cluster --workers 4`) |
| `node-h2-cluster-8` | h2 | Node cluster, 8 worker processes (`--execution cluster --workers 8`) |
| `hyper-h2-single` | h2 | hyper current-thread runtime (`--runtime single`, workers=1) |
| `hyper-h2-multi-1` | h2 | hyper explicit multi-thread Tokio, 1 worker thread (`--runtime multi --tokio-workers 1`) |
| `hyper-h2-multi-2` | h2 | hyper explicit multi-thread Tokio, 2 worker threads (`--runtime multi --tokio-workers 2`) |
| `hyper-h2-multi-4` | h2 | hyper explicit multi-thread Tokio, 4 worker threads (`--runtime multi --tokio-workers 4`) |
| `hyper-h2-multi-8` | h2 | hyper explicit multi-thread Tokio, 8 worker threads (`--runtime multi --tokio-workers 8`) |
| `h2-carrier-group-pinned-streaming-inline-w1` | h2 | Lean carrier-group pinned streaming inline, 1 worker/carrier (`--workers 1`) |
| `h2-carrier-group-pinned-streaming-inline-w2` | h2 | Lean carrier-group pinned streaming inline, 2 workers/carriers (`--workers 2`) |
| `h2-carrier-group-pinned-streaming-inline-w4` | h2 | Lean carrier-group pinned streaming inline, 4 workers/carriers (`--workers 4`) |
| `h2-carrier-group-pinned-streaming-inline-w8` | h2 | Lean carrier-group pinned streaming inline, 8 workers/carriers (`--workers 8`) |

### Serving-matrix server controls and row metadata

- **Driver profiles.** `bench/scripts/run-serving-matrix.sh` accepts `--profile default|matched`,
  `--rounds N`, `--nrequests N`, `--out DIR`, and `--skip-arm NAME`; `default` is the 20-arm
  profile above and `matched` is the 26-arm profile above.
- **Lean serving modes and workers.** Every worker-aware mode honors `--workers N` (default 1);
  `h1-carrier-group-pinned-streaming` honors `--workers N` (default 1) and emits N `serve-carrier`
  rows, and it emits no `serve-connection` rows because its route has no `onAccepted?` observer.
  Fixed-shape modes keep their fixed worker/carrier count and ignore `--workers`
  (`h1-carrier-group-pinned-dispatch-inline-1`, `h1-carrier-group-pinned-dispatch-mailbox`,
  `h1-single-pinned-buffered`, `h1-single-pinned-streaming`, and
  `h1-carrier-group-pinned-streaming-upgrade` are fixed at 1); `h1-carrier-group-pinned-dispatch-inline-4`
  defaults to 4 workers when `--workers` is omitted, and the H2 modes default to 1.
  Matched Lean H1 uses `h1-carrier-group-queued-buffered` and matched Lean H2 uses
  `h2-carrier-group-pinned-streaming-inline`; both emit sorted `serve-connection` rows and one
  `serve-connection-total` row. Every HTTP serving mode emits one truthful
  `serve-server mode=<canonical mode> runtime=leanin workers=<actual> declared_workers=<declared>`
  row after `PORT <n>` and before serving.
- **Node cluster anchor.** `node bench/anchor-node/server.mjs --proto h1|h2` keeps the
  single-process anchor (`--execution single --workers 1`, the default) and adds
  `--execution cluster --workers N`, which forks N Node cluster worker processes sharing one
  announced loopback listener. The primary prints `serve-server runtime=single workers=1 declared_workers=1` or `serve-server runtime=cluster workers=N declared_workers=N` after
  `PORT <n>`; invalid worker or execution combinations refuse with usage text and no `PORT`.
- **Hyper server controls.** `anchor-hyper` server role accepts `--runtime single|multi` and
  `--tokio-workers N` (positive; `--tokio-workers` requires explicit `--runtime multi`).
  `--runtime single` builds the current-thread runtime and reports `serve-server runtime=single workers=1 declared_workers=1`; `--runtime multi --tokio-workers N` builds explicit multi-thread
  Tokio with N worker threads and reports `serve-server runtime=multi workers=N declared_workers=N`;
  the default unsized multi-thread runtime reports `serve-server runtime=multi workers=<available_parallelism> declared_workers=auto`. Invalid combinations refuse with usage
  text and no `PORT`.
- **Matrix attestation and rows.** The driver validates each server's `serve-server` line against
  the arm's expected runtime and worker count and fails on a missing, duplicate, or mismatched
  row. It emits `matrix-meta profile=<default|matched>`, keyed `server_workers`, and
  `construction`; one `matrix-server round=<r> arm=<arm> runtime=<token> workers=<N> declared_workers=<N|auto>` row immediately before each `matrix round=<r> arm=<arm> url_port=<port> workers=<N> runtime=<token> req_s=<number> p50=<latency> p99=<latency> max=<latency>` row, where `max` is the h2load maximum request latency; sorted `matrix-carrier`
  rows beside each measured Lean arm; and `matrix-connection` rows with one
  `matrix-connection-total` row forwarding Lean accepted-loop connection distribution for observer
  arms (every matched Lean arm; anchors emit none). The 26-arm matched profile's recorded rows and
  diagnostic-only unmatched-thread rule live in `docs/PERFORMANCE.md` under **Recorded workstation
  development-loop matched-worker serving matrix (2026-12-21)**; raw outputs are kept outside the
  tracked repository and measured values are never asserted.

### Focused scaling arms (17 arms)

| Legacy arm pattern | Canonical arm pattern | Route / axes |
| --- | --- | --- |
| `h1-shared-1/2/4/8` | `h1-carrier-group-queued-buffered-1/2/4/8` | `serveH1CarrierGroupQueuedBuffered` (`h1` carrier-group queued buffered; n workers = carriers = acceptors) |
| `h1-pinned-buffered-1/2/4/8` | `h1-carrier-group-pinned-buffered-1/2/4/8` | `serveH1CarrierGroupPinnedBuffered` (`h1` carrier-group pinned buffered; n workers = carriers = acceptors) |
| `h1-single-queued-1/2/4/8` | `h1-single-queued-buffered-1/2/4/8` | `serveH1SingleQueuedBuffered` (`h1` single queued buffered; 1 dedicated acceptor + n queued pool workers) |
| `h1-single-pinned-1` | `h1-single-pinned-streaming-1` | `serveH1SinglePinnedStreaming` (`h1` single pinned streaming; 1 acceptor + worker 0) |
| `h2-shared-1/2/4/8` | `h2-carrier-group-pinned-streaming-inline-1/2/4/8` | `serveH2CarrierGroupPinnedStreamingInline` (`h2` carrier-group pinned streaming; n workers = carriers = acceptors) |

The canonical arm tokens `h1-carrier-group-pinned-streaming`,
`h1-single-pinned-buffered`, `h1-carrier-group-pinned-buffered`,
`h1-carrier-group-queued-buffered`, `h1-single-pinned-streaming`,
`h1-single-queued-buffered`, `h1-carrier-group-pinned-dispatch-inline-1`,
`h1-carrier-group-pinned-dispatch-inline-4`, `h1-carrier-group-pinned-dispatch-mailbox`,
`h2-carrier-group-pinned-streaming`, `h2-carrier-group-pinned-streaming-m1`,
`h2-carrier-group-pinned-streaming-4`,
`h2-carrier-group-pinned-streaming-dispatch-inline`,
`h2-carrier-group-pinned-streaming-dispatch-inline-m1`,
`h2-carrier-group-pinned-streaming-dispatch-inline-4`,
`h2-carrier-group-pinned-streaming-inline`,
`h2-carrier-group-pinned-streaming-inline-m1`,
`h2-carrier-group-pinned-streaming-inline-4`,
`h1-carrier-group-pinned-streaming-upgrade`,
`h1-carrier-group-queued-buffered-1`, `h1-carrier-group-queued-buffered-2`,
`h1-carrier-group-queued-buffered-4`, `h1-carrier-group-queued-buffered-8`,
`h1-carrier-group-pinned-buffered-1`, `h1-single-queued-buffered-1`,
`h1-single-pinned-streaming-1`, and `h2-carrier-group-pinned-streaming-inline-1` are the
canonical names across the drivers.

Disambiguation of the two old `h1-shared` labels: the matrix arm `h1-shared` maps to `h1-single-pinned-buffered` (route `serveH1SinglePinnedBuffered`, single pinned buffered).
The focused-scaling arm `h1-shared-n` maps to `h1-carrier-group-queued-buffered` (route `serveH1CarrierGroupQueuedBuffered`, carrier-group queued buffered).

### Focused drivers and tools

| Driver | Canonical tokens / policy |
| --- | --- |
| `run-h1-old-shape.sh` | arms `h1-single-pinned-buffered`, `h1-compat` (the H1 compatibility-driver arm built from `bench-h1-compat`/`H1.serveConn`, not a matrix route cell), `node-h1`; legacy `h1-shared` accepted as input alias |
| `run-h1-callgrind.sh` | arms `h1-single-pinned-buffered` and `h1-compat`; legacy `h1-shared` accepted as input alias |
| `run-h2-callgrind.sh` | arms `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline`; legacy aliases accepted |
| `run-paired-h2-serving.sh` | modes `h2-carrier-group-pinned-streaming-inline` and `h2-carrier-group-pinned-streaming-dispatch-inline`; legacy aliases accepted |
| `run-paired-serving.sh` | default mode `h1-carrier-group-pinned-dispatch-mailbox`; legacy and canonical modes accepted |
| `run-paired-h2-serve-4.sh` | internal mode `h2-carrier-group-pinned-streaming`; legacy accepted |
| `run-serving-matrix.sh` | `--profile default` (20 arms) and `--profile matched` (26 matched-worker arms); validates `serve-server` runtime/worker attestation; emits `matrix-server`, `matrix` (including `max` latency), `matrix-carrier`, and `matrix-connection` rows |
| `bench/anchor-node/server.mjs` | `--proto` `h1` or `h2`, `--execution single` or `cluster`, `--workers N`; emits `serve-server` metadata for the `single` and `cluster` runtimes |
| `bench/anchor-hyper` server role | `--proto` `h1` or `h2`, `--runtime single` or `multi`, `--tokio-workers N`; emits `serve-server` metadata for the `single` and `multi` runtimes |
| `run-cpu-split.sh`, `run-stage-decomposition.sh`, `run-metered-diagnostics.sh`, `run-paired-dispatcher.sh` | canonical peer mode tokens; legacy accepted |
| `run-websocket-bench.sh` | mode `h1-carrier-group-pinned-streaming-upgrade`; legacy `ws-serve` accepted |
| `client-facade-bench.sh` | server modes `h2-carrier-group-pinned-streaming` and `h1-single-pinned-buffered`; legacy accepted |
| `run-client-perf.sh` and `client-perf-*.lean` | client arms (`lean-client-n1`, …, `std-standalone`, `node-h1`, `hyper-h2-multi`, …) unchanged; client-facade arms are out of scope of the server route matrix |

Legacy tokens are a deprecated input alias: legacy invocations run the same route and bench
shape with the same h2load parameters; canonical tokens are emitted in rows and metadata.
Script, contract and executable filenames stay unchanged.

## Compatibility and deprecation policy

- Every renamed public declaration keeps its old name in the same namespace as a deprecated
  alias: `@[deprecated "use HttpServerLeanin.<Canonical>"] abbrev <Old> := <Canonical>` for
  handler/type aliases, and the canonical route function keeps the exact original public
  telescope, parameter names, defaults and return type with the old name forwarding every
  argument unchanged. No route logic is duplicated.
- Aliases are supported for this release; removal is deferred to a later major-version cleanup.
- Old names in `tests/suite` and `bench/H1Decompose.lean` compile and run unchanged through the
  aliases; `@[deprecated]` warnings are acceptable and are not promoted to errors.
- `StdHandler.serve` and `Compat.serve` keep their old module-qualified names as deprecated
  aliases of the canonical module-qualified routes.
- Legacy mode/arm tokens are accepted as a deprecated input alias while canonical tokens are
  emitted; script, contract and executable filenames stay unchanged.

## LeanIn upstream mapping and semantics

The package routes wrap LeanIn runtime primitives at the pinned `v0.37.0` release; the earlier
adapted `LeanIn/Http` `v0.10.1` blobs remain documented in `docs/THIRD_PARTY.md`. Upstream
`LeanIn.Http` is removed at pinned `v0.37.0`, so no module in the package imports
`LeanIn.Http`; the runtime names used are stable primitives and `runtime names unchanged`.
Decision: no LeanIn upstream rename issue is warranted by this mapping; the package names
describe the route matrix while runtime primitives keep their upstream names.

The package helper `HttpServerLeanin.servePinned` (old name) is not `Runtime.servePinned`; the old helper wrapped `Runtime.serveGroupCarriers` and is now `serveGroupCarriersPinned`, which wraps `Runtime.serveGroupCarriers` with the package blocking pool and read controls.
The single-route wrappers use `Runtime.servePinned` and `Runtime.serveSingleOwner`.

| Package route | LeanIn upstream primitive / semantics |
| --- | --- |
| `serveH1SinglePinnedBuffered` | `Runtime.serveSingleOwner` single-owner direct route; 1 acceptor on the caller loop, worker 0 pinned lane |
| `serveH1SinglePinnedStreaming` | `Runtime.servePinned` caller-owned single pinned route |
| `serveH1SinglePinnedStreamingSinkUnix` | `LeanIn.Net.Unix.listener.bind`/`sockName`, `LeanIn.Net.Unix.servePinnedListener`, `LeanIn.Net.Unix.pinnedPeerCredentials`: caller-owned filesystem Unix-domain path listener, exact bound path bytes, per-connection peer-credential snapshot and fail-closed pre-parse admission |
| `serveH2SinglePinnedStreaming` | `Runtime.servePinned` caller-owned single pinned h2c route |
| `serveH1CarrierGroupPinnedStreaming` | `Runtime.serveGroupCarriers` pinned group-carrier route |
| `serveH1CarrierGroupPinnedStreamingUpgrade` | `Runtime.serveGroupCarriers` pinned group-carrier route with handover |
| `serveH1CarrierGroupPinnedBuffered` | `Runtime.serveGroupCarriers` pinned group-carrier buffered route |
| `serveH1CarrierGroupPinnedDispatch` | `Runtime.serveGroupCarriersWithReport` group-carrier dispatch route |
| `serveH1CarrierGroupPinnedDispatchWithReport` | `serveGroupCarriersWithReport` group-carrier dispatch route returning `DispatchReport` |
| `serveH2CarrierGroupPinnedStreaming` | `Runtime.serveGroupCarriers` group-carrier h2c route |
| `serveH2CarrierGroupPinnedStreamingInline` | `Runtime.serveGroupCarriers` group-carrier h2c route with fixed inline dispatch |
| `serveH1CarrierGroupQueuedBuffered` | `startCarriersFromOnExit`, `Spawn.spawnOn`, `Conn.rehome`, `Conn.setDelivery`: group-carrier acceptors, round-robin rehome to a target carrier's owner lane, buffered body/handler inline there (`Io.directViewPlan` returns `none` for pinned group-listener connections) |
| `StdHandler` | `Runtime.serveUntilStopped` caller-bound listener route |
| `Compat` | `Runtime.serveUntilStopped` caller-bound listener route |
| `serveH1SingleQueuedBuffered` | `Listener.bind`, `startCarriersFrom`, `Conn.rehome`, `Spawn.spawnOn`: binds its listener on the caller-owned loop, starts n pool carriers at worker indices 0..n-1, assigns accepted connections round-robin, rehomes them to the target carrier loop before I/O, and places the body task on that worker's owner lane |

## Historical benchmark naming

`docs/PERFORMANCE.md` and `bench/scripts/H1-VERIFICATION.md` are historical records: do not rewrite measured values, row labels, host metadata, section headings, or command lines inside
historical sections. Those records are preserved verbatim with annotations; legacy tokens shown
in historical commands are an accepted legacy input. In current/prospective prose, use
canonical tokens and canonical route names, referencing the route-matrix glossary above.

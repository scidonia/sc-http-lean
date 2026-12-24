# v0.27.0 next wave: server performance, LeanIn v0.29.x adoption, and matched-thread reference verification

v0.25/v0.26 shipped the H2 fast paths, client performance package, route rename, and LeanIn v0.28.1
pin. The per-arm server investigation left two classes of work: route/HTTP-local optimizations
that can start immediately, and runtime/API work that waits on the next LeanIn release. The next
release clears both, with reference-instance numbers measured against matched server worker
counts.

## Decisions

- **Not all work waits for LeanIn.** Local items `H1C`, `H2C`, and `B1` start immediately; `E1`
  follows `H1C` and `B1`, and `H2R` follows `E1`. The upstream wait item `L29` is dispatched only
  after LeanIn publishes **v0.29.0** (the active `release/0.29.0` PR #289 line, expected to carry
  #290 owner-origin commits/targeted wake/TLS lane identity, #285, #278, and the filed netuv
  wake/owner-submit, Pinned owner-lane, chosen-worker/rehome/direct-slot, and async/executor asks;
  no fixed publish date). `H1P`, `H1Q`, and `H2A` stay undispatched until `L29` lands. If v0.29.0
  scope splits, `L29` pins the published subset and a follow-up wait item is added before any
  dependent item uses an unreleased API.
- **Pinned streaming fast path is explicitly lock-free by owner-lane ownership.** On the
  owner-lane fixed/eager streaming path there must be no per-request route or runtime mutex,
  condvar, global registry/stop-table lock, or wake-all; the connection and its cursor/handler
  state are single-writer owner-local. Off-owner or potentially blocking sources (gated, large,
  unknown, cross-worker) keep a correct streaming fallback through a bounded, owner-targeted
  handoff. Evidence must record per-request lock/wake/stop counts and the gated/fallback
  contracts; removing locks only from the benchmark path is not acceptance.
- **Strict lock-free scope ruling approved (2026-12-23).** The user approved LeanIn #319's
  recommendation: the pinned owner-lane fast path is lock-free on the **eager/ready path** -
  attested eager/fixed sources, already-buffered/bodyless requests, and ready owner-lane
  send/receive carry no per-request route/runtime mutex, condvar, global registry/stop-table
  lock, or wake-all. **Sequential empty-buffer fallback is the documented residual:** where an
  operation must park because no bytes are buffered, LeanIn stop-registration/commit
  (`basemutex` ~5/req), global `Leaf.watchCancel` observer locks (3/req, 8 wrapper-inclusive),
  `pinnedTaken` (2/req), H1 inline `Task.Cancel.new` (2 `Std.Mutex` allocs/req, downstream),
  and H2 non-eager `pthread_mutex`/`notePoll` costs remain; they must be measured, reported,
  and tracked (#319; related #302/#298/#316), never hidden behind a blanket lock-free claim.
  H1P/H2A acceptance uses this wording and discloses adverse rows (H1P pipelined streaming
  +6.3/+6.4% Ir; H2A allocator-call increase etc.); mailbox speedups remain deferred.
  LeanIn v0.32.1 only trims #319 allocations; a larger native lock-free wait primitive remains
  a future follow-up.
- **LeanIn v0.34.0 release and pre-release bump (2026-12-23).** Maren asked to bump LeanIn before
  releasing. LeanIn v0.34.0 is tagged (`v0.34.0` on merge `49e73fd50da0d53ab2f9dbf07b659b24ef84397d`,
  PR #324 merged, release `cdde2d77`, commit date 2026-12-23T17:22:21+01:00), carrying the
  v0.31-v0.34 line (#316/#317/#298/#302/#311/#315/#322/#323). `L315` is now the required
  pre-release pin/adoption gate (V depends on L315): pin v0.34.0 across all LeanIn surfaces,
  adopt the #315 `Pinned.finally` teardown fix and remove P2's inline `awaitLeaf` workaround, and
  audit the landed API/docs impacts. Reference results collected on v0.30.0 stay comparison data;
  V's final reference rows must be on the final bumped bytes. L315 ownership also covers the
  seventh LeanIn-bearing workspace `tests/proxy/lakefile.lean`/`tests/proxy/lake-manifest.json`
  (added by P4) and the C3 current-pin evidence line in
  `packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md`.
- **No stale benchmark comparisons; matched worker/thread count is a release requirement.** `B1`
  fixes the serving matrix to record server worker/thread counts, maximum latency, and queued
  connection distribution; adds Node cluster/worker-thread server anchors and hyper server
  runtime/worker controls; and fixes `runH1Serve` silently forcing `p = 1` (`--workers` ignored).
  Historical rows and annotations stay preserved; new reference rows compare Node, hyper, and
  Lean at matched worker counts (1/2/4/8) on one machine and construction (#218). An
  unmatched-thread comparison is diagnostic only and is not acceptance evidence or a headline
  claim; `V` rejects any unmatched-thread Node/hyper claim from the final performance record.
- **The route fast path uses one shared attested-body capability.** `H1C` adds the attested
  eager/fixed `BodySource` capability; `E1` adopts it on H1 routes with a lazy bodyless request
  cursor, coalesced head+body send, and fused dispatch/mailbox bookkeeping; `H2R` consumes the
  same capability for H2 inline/mailbox responses and the bodyless mailbox shortcut. `H1P`/`H2A`
  then adopt the LeanIn v0.29 owner-lane APIs on those paths; `H1Q` addresses true queued
  placement and single-acceptor rehome/direct-slot limits.
- **Issue mapping.** `H1C` closes #141 and contributes to #143; `H1P`/`H1Q` address #142/#143;
  `B1` closes #218; `V` closes the performance trackers once their acceptance holds on final
  bytes. Existing #211/#213 remain separate follow-ups unless their paths are touched.
- **Client harness manifest fix (#220, B2).** The native client harnesses add LeanIn's inherited
  `«leanin-core»` entry for v0.29.x package-layout pins and a bounded contract build check; `V`
  depends on it before final client reference rows.
- **H1C documentation amendment (revision 2).** H1C adds `README.md` and `docs/PERFORMANCE.md`
  to its ownership for minimal doc-only reconciliation of the new public `BodySource` API
  (README module overview row and a historical-scope/current-limitation note at the recorded
  section), under planner approval and delta-scoped verification; no E1 route-adoption claim is
  included.
- **H2C documentation amendment (revision 3).** H2C adds `docs/THIRD_PARTY.md` to its ownership for
  minimal literal doc-only correction of the three upstream-change descriptions contradicted by
  its static-table, Huffman-table, and `pushBytes` changes, preserving attribution/history under
  planner approval and delta-scoped verification; historical `docs/PERFORMANCE.md` rows stay
  unchanged and H2C measurements stay external for V's final record.
- **E1 documentation amendment (revision 4).** E1 adds `README.md`,
  `packages/http-server-leanin/README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`,
  `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` to its
  ownership for route-fast-path doc/comment/contract reconciliation (including the new
  `http-server-leanin-h1-route-fastpath-contract` target) and recording of the known C9b
  RST/FIN flake, under planner approval and delta-scoped verification; historical rows stay
  preserved and final measurements remain V's.
- **H2R documentation amendment (revision 5).** H2R adds `README.md`, `AGENTS.md`,
  `packages/http-server-leanin/README.md`, `docs/PERFORMANCE.md`, `bench/ServeBench.lean`,
  `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` to its
  ownership for stale H2 prose/comment/shape-contract reconciliation under planner approval and
  delta-scoped checks; historical rows stay preserved and H2R measurements stay external for V.
- **L29 release reached (revision 6).** LeanIn v0.29.0 published (tag `v0.29.0` on merge
  `494592a7937e45527a676d200f78b5e298e671c5`, PR #289 merged, release commit `5e53bdb`) with
  #285/#291/#290/#292/#293/#294 plus v0.28.1 and #278 deferred; L29 now pins/adopts that exact
  tag/API set, including any `leanin-core` package-layout require, and is ready to dispatch.
- **L29 shared-surface amendment (revision 7).** L29 adds `bench/contracts/h1-verification-shape.sh`
  to its ownership for the current-pin assertion update matching the v0.29.0 replacement of
  `bench/scripts/H1-VERIFICATION.md`; historical rows remain preserved.
- **L295 patch wait reached.** LeanIn v0.29.1 published (tag `v0.29.1` on merge
  `1141cf43eb44188f6f35176e4cd71dced090b129`, PR #296 merged, release commit `8487eea`) as a
  patch-class release carrying #295 owner-lane eager pinned send fast path on existing
  `PinnedConn` send APIs with no public API/signature/typed-outcome/awaitability change. Add
  wait item `L295` to pin/adopt v0.29.1 and verify the #295 lock-free send path; `H1P`, `H2A`,
  and `V` depend on it. H1P/H2A remain partial until both the pin and their strict lock-free
  acceptance are complete.
- **L297 patch wait reached.** LeanIn v0.29.2 published (tag `v0.29.2` on merge
  `f9f2456d9c563628c08cf2b2bd275c703e232d55`, PR #299 merged, release commit `af4672c`) as a
  patch-class release carrying #297 owner-lane eager pinned receive fast path on existing
  `PinnedConn` receive APIs; no public API/signature/awaitability/semantic change. Add wait item
  `L297` to pin/adopt v0.29.2 and verify #297 plus retained #298 residual classification;
  `H1P`, `H2A`, and `V` depend on it. Strict lock-free acceptance remains partial until #298 or
  an explicit scope ruling resolves the retained stop/watchCancel/ProcessWaits/pinnedTaken and
  mailbox locks.
- **Mailbox speedups deferred (revision 8).** `H1P` and `H2A` exclude mailbox route adoption and
  mailbox speedups from scope, claims, and strict lock-free acceptance: the mailbox arms
  (`h1-carrier-group-pinned-dispatch-mailbox` and `h2-carrier-group-pinned-streaming` mailbox)
  remain at the already-merged E1/H2R behavior with bounded targeted handoff and documented
  #298 residuals. The native stream-job/mailbox fast path (#298 option 2+1) or an explicit
  option-4 scope ruling is deferred to a follow-up after this release. Strict lock-free
  acceptance applies to H1 streaming/pinned-buffered/dispatch-inline and H2 inline/dispatch-inline
  only.
- **Client-gap fixes and matched-client matrix.** The client-gap spike confirmed
  two client bugs: the H2 stream-handle table grew monotonically and copied quadratically
  (#222, `C1`, fixed by C1) and H1 response heads were parsed three times with List/Char
  rescans (#223, `C2`, fixed by C2's single-pass byte-oriented parser); the client-scaling
  driver also has O(n^2) latency-sample storage/profile-concurrency
  and window-definition artifacts (#224, `B3`) alongside the matched-client matrix (#221).
  `C3` covers the remaining client owner-lane/runtime overhead and LeanIn client-I/O asks.
  `L300` waits for LeanIn v0.29.3 #300 (no-controls owner-lane receive/settlement) and
  `H1P`/`H2A`/`V` depend on it; `C3` depends on `C1`/`C2`; `B3` depends on `B2`.
- **B2 documentation amendment (revision 9).** B2 adds `docs/PERFORMANCE.md` for minimal
  reader-facing updates of the native LeanIn scratch-cache manifest description (conditional
  inherited `«leanin-core»` entry and derived leanin-core package-file check), updating the
  pinned `performance-doc-shape.sh` fact in lockstep and preserving historical rows; final
  client numbers remain with `V`/`B3`.
- **C1 documentation amendment.** C1 adds `AGENTS.md`, `README.md`, `packages/transport-leanin/README.md`, `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` for minimal current-contract reconciliation of the expanded 36-row ClientFacadeContract (CF26-CF29) and `/proc/self` CPU/RSS observations; historical `docs/PERFORMANCE.md` rows remain preserved and final C1 measurements stay with V.
- **B3 shared-surface amendment.** B3 adds `bench/scripts/run-client-fastpath-ab.sh` to its owned paths so the A/B wrapper's canonical `cperf` and timing `cinv-timing` parsers accept the new standardized tail fields added by A1/A2, with `client-fastpath-shape.sh` covering real row schemas instead of only synthetic stubs; existing canonical/timing modes and controls are preserved. Option B (reverting A1/A2 row schema) is rejected.
- **W1 documentation amendment.** W1 adds `AGENTS.md`, `README.md`, `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` for minimal current-contract reconciliation of the 14 `websocket-leanin` standalone contract files (10 existing plus `ConcurrentWritersContract`, `CloseAdmissionContract`, `CloseWhileReadContract`, `CloseTimeoutContract`; `ConcurrentWritersContract` takes the compiled `check/fixtures/concurrent-peer.c` path), root README client behavior (serialized write admission, close admission `.busy`/stop-then-close, deferred-pong flush, additive `Config.closeTimeout` over the captured carrier clock), and owned `Error.lean` doc comments/`Error.toString` busy wording for close/send refusals. Historical `docs/PERFORMANCE.md` rows stay preserved and final W1 measurements remain with V.
- **LeanIn v0.30.0 release (L306).** Tag `v0.30.0` on merge `6d07ef3f43296b257f7798846d05a051069c976c` (PR #306 merged, release `7f0d949`) includes v0.29.3 #300 plus #303 owner-lane readiness/select (`PinnedConn.readEvent`/`state`, `PinnedConnState.writeShutdown`), #304 public Pinned owner-lane client streaming exchange (`Pinned.liftIO`/`Pinned.awaitTask`, PinnedClient stream/session/body sources), #305 per-carrier client actor/session ownership + chosen-worker stream jobs, and #298 bounded native `LeanIn.Runtime.StreamJob` queue. No timing/weak-memory claims; mailbox targeted-wake/StreamMailbox residual deferred; #302 general client gap remains next; FUSE #308 is separate 0.31.0 work. `L306` is the pin/audit/adoption item after `L300`; `P2`/`P3`/`C3`/`V` depend on it so proxy/client primitives use the v0.30.0 owner-lane readiness, client streaming exchange, per-carrier ownership, and StreamJob surface.
- **P4 documentation amendment.** P4 adds `README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`, `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` for minimal current-contract reconciliation of the test-only proxy streaming fixture/check/benchmark shape contract, fixture/bench inventory and reproducing command, alongside owned source-comment remediation (PX5-PX8 rows); historical PERFORMANCE rows and final reference rows remain with V, and no proxy library API/route/policy is added.
- **H1P documentation amendment.** H1P adds `README.md`, `AGENTS.md`, `packages/http-server-leanin/README.md`, `docs/PERFORMANCE.md`, `bench/contracts/agents-inventory.sh`, `bench/contracts/performance-doc-shape.sh`, `bench/contracts/route-matrix-shape.sh`, and `bench/contracts/h1-verification-shape.sh` for minimal current-contract reconciliation of the v0.30 owner-lane H1 scope/fallback, H1PC lock-free eager/ready claims and sequential residual documentation (#319), adverse rows disclosure, and owned route-contract/docs updates; historical PERFORMANCE rows stay preserved and final H1P measurements remain with V.
- **C3 documentation amendment.** C3 adds `packages/transport-leanin/README.md`, `AGENTS.md`, `docs/PERFORMANCE.md`, `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` for minimal current-contract reconciliation of the client runtime fast-path source adaptation, `ClientRuntimeOverheadEvidence.md` and #302 remeasurement links, stale "no production source adaptation"/`recvWith?` claims, and coupled shape facts; historical PERFORMANCE rows/anchors stay preserved, final reference rows remain with V, and no machine-local paths/process vocabulary are added.
- **H2A documentation amendment.** H2A adds `README.md`, `AGENTS.md`, `packages/http-server-leanin/README.md`, `docs/PERFORMANCE.md`, `bench/contracts/agents-inventory.sh`, `bench/contracts/performance-doc-shape.sh`, `bench/contracts/route-matrix-shape.sh`, and `bench/contracts/h2-inline-overhead.sh` for minimal current-contract reconciliation of the v0.30 inline owner-lane scope/fallback, H2FP21-H2FP23 and 23-field h2-stage keys (#300/#303/#298/#319 residuals, mailbox deferred), owned H2.lean trailer-route comments, and stale historical annotations; historical PERFORMANCE rows stay preserved, final H2A measurements remain with V, and no machine-local measurement path is added.
- **P3 documentation amendment.** P3 adds `README.md`, `AGENTS.md`, `packages/transport-leanin/README.md`, `docs/PERFORMANCE.md`, `bench/contracts/agents-inventory.sh`, `bench/contracts/performance-doc-shape.sh`, and `Http/H2/Exchange.lean` (comment-only) for minimal current-contract reconciliation of StreamKind.streaming/StreamEvent head/data/trailers/end and pool admission, the 18-row ClientStreamPolicyContract (new csp-unified-streaming-policy), new ClientStreamingContract/StreamContract checks, and stale "Http.Response has no trailer field" comments; owned Standalone.lean/H2 Outbound/Pool source comments also to be corrected. Historical docs/PERFORMANCE.md rows stay preserved and final P3 measurements remain with V.
- **W3 documentation amendment.** W3 adds `README.md`, `AGENTS.md`, `packages/websocket-leanin/README.md`, `docs/PERFORMANCE.md`, `bench/contracts/agents-inventory.sh`, and `bench/contracts/performance-doc-shape.sh` for minimal current-contract reconciliation of W3's additive WebSocket surface (Config.writeQueue/outboundFragmentBytes/maxOutboundMessageBytes/socketWriteChunkBytes; sendBatch, openMailbox/SendMailbox, sendPing, receiveBatch?/With?, receiveView?/With?, Socket.readView?/readViewWith?, startPump/Pump*, pure SendQueue/ByteView/Frame.encodeBatch; 18 standalone contracts and websocket-client-shape/run-websocket-client-bench/websocket-client-fixture), correcting stale Socket.writeFrameBytes/fourteen-contract prose and documenting committed signatures/fields (OutboundKind .text/.binary; SendQueueConfig maxQueuedMessages/maxQueuedBytes/maxBatchMessages/maxBatchBytes/coalesce; PumpConfig capacity/pingInterval/pingPayload/maxBatch; startPump {cap}->Client->Executor cap->worker->PumpConfig->EA Pump; Frame.encodeBatch takes caller key/frame pairs; receiveView? copies binary to ByteView? while ofMessage borrows array) plus pinned shape-contract literals; historical rows/annotations preserved and final W3 measurements remain with V.
- **P2 documentation amendment.** P2 adds `README.md`, `AGENTS.md`, `packages/http-server-leanin/README.md`, `docs/PERFORMANCE.md`, and the shape contracts `bench/contracts/agents-inventory.sh`, `bench/contracts/performance-doc-shape.sh`, `bench/contracts/route-matrix-shape.sh`, and `bench/contracts/h1-verification-shape.sh` for minimal current-contract reconciliation of the H1/H2 owner-lane streaming response-sink API/routes/contracts (StreamingResponseHead, ResponseSinkStatus, ResponseSink, PinnedResponsePlan/ResponsePlan, PinnedStreamingRequest/PinnedBodyRead/PinnedStreamingBodyReader, H2ResponseSink/H2ResponsePlan/H2ResponsePlanResult, five sink routes, http-server-leanin-proxy-streaming-sink-contract, and updated contract counts), plus owned `Server.lean` comment remediation from PinnedConn.readEvent to recvWithPinned/per-read stop; historical rows/annotations stay preserved and final P2 measurements remain with V.
- **P1 documentation amendment.** P1 adds `README.md`, `AGENTS.md`, `packages/http-server-leanin/README.md`, `docs/PERFORMANCE.md`, and the H2 shape contracts (`bench/contracts/agents-inventory.sh`, `performance-doc-shape.sh`, `route-matrix-shape.sh`) for minimal current-contract reconciliation of the new H2 inline compiled-reader behavior, width-16 shared response-source pool, trailer API (`H2Response`, `H2TrailerStreamingHandler`, `*Trailers` routes, `responseTrailers`, `encodeResponseTrailers`) and bounded response-writer contract (`maxResponsePendingBytes` 65536, `responsePendingBytes`/`responseCredit`); historical rows/annotations stay preserved and final P1 measurements remain with V.
- **W2 documentation amendment.** W2 adds root `README.md` and `AGENTS.md` for minimal current-contract reconciliation of the new pure `Http.WebSocket.Session` module/item table and shared canonical session core description, plus the two new websocket-std pure-core contracts (`SessionCoreContract.lean`, `SessionPolicyParityContract.lean`) and their repository-root run form; package READMEs remain W2-owned; historical `docs/PERFORMANCE.md` rows stay preserved and final W2 records stay with V.
- **Non-gating LeanIn #315 follow-up (L315).** P2 reproduced `Pinned.finally` teardown under owner-executor stop losing cleanup and replacing `pinnedClosedMessage` with `pinnedFinallyRefusedMessage`; LeanIn filed #315/ItemP315 on the held 0.31.0 collector. P2 proceeds on the verified inline `PinnedConn.awaitLeaf` teardown workaround and v0.27.0 does **not** wait for LeanIn 0.31.0. `L315` is tracked as a post-V follow-up (depends `P2` and `V`, not a dependency of `V`) to pin the LeanIn release containing #315, adopt the upstream fix, remove the workaround, re-run stop-drain/closed-cause contracts, and update current-pin docs/shapes; if 0.31.0 with a patch-shaped #315 fix ships before V, conductor may amend V to include L315 opportunistically.
- **WebSocket client items (#230-#232).** The WebSocket client spike found `websocket-leanin` concurrent writers fatal (4x50 -> ok=1/errors=199/peer EOF) and close-while-read `.busy`/missing `closeTimeout`, plus duplicated `websocket-leanin`/`websocket-std` client implementations. `W1` fixes the current-interface defects (#230/#231) after `L300`; `W2` extracts a canonical neutral `Http.WebSocket.Session` + carrier seam with both adapters behind it (#232 core); `W3` adds the additive long-lived/multiplexed primitives and nats-lean-shape fixture/bench (#232 additive). `WebSocketLeanin` public API stays stable for nats-lean; no NATS protocol/policy or server route is in scope. `W1 -> W2 -> W3` serialize shared WebSocket paths; `V` depends on all three.
- **Streaming proxy primitives (#226-#229).** The proxy spike found measured blockers for
  long-lived streaming pass-through (H1/H2 width-4 blocking-pool starvation of a 5th gated SSE
  stream, H2 one-piece lookahead, H2 inline serialization/prefetch delay, missing H2 response
  trailers/credit-bounded writer, H1/H2 client early-head/trailer/incremental gaps). Per Maren,
  sc-http-lean does not ship a proxy route/product; it provides general primitives. `P1` starts
  now (H2 streaming correctness/no-lookahead/non-serializing inline/bounded writer/trailers);
  `P2` adds the owner-lane server streaming response sink after `P1` (using landed v0.29
  lane/await/stream-job primitives; #302/#298 owner-lane client bridge and native stream-job
  remaining asks stay separate); `P3` adds client head/trailer events and H1 incremental facade
  response after `C1`/`C2`, before `C3`; `P4` adds only a test/bench consumer fixture and
  matched benchmark rows after `B3`/`P2`/`P3`, composing the public primitives directly in
  application-shaped fixture code (no library bridge helper/contract, no serveProxy route, no
  routing/hop-by-hop/SSE policy). `V` depends on all four. The fixture under tests/bench is a
  test-only application example, not a library API or route.
- **Item ordering on shared files.** `E1 -> H1P -> H1Q` serialize `HttpServerLeanin/Server.lean`
  (and `HttpServerLeanin/Dispatch.lean` where used); `H2R -> H2A` serialize
  `HttpServerLeanin/H2.lean`; route-fast-path docs/contracts are reconciled by `E1` under
  revision 4, then at `L29`/`V` acceptance for pin/final records with historical rows preserved.
  H2 dispatch-inline is the same server path as H2 inline (no separate item); H1 dispatch arms
  are covered by `E1`/`H1P`.

## Work items

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "H1C wiki found the new public BodySource capability contradicted a present-tense PERFORMANCE limitation and was missing from the README API overview; grant minimal doc-only edits under planner approval and delta verification.",
      "changes": [
        {
          "item": "H1C",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/H1.lean",
            "Http/Value.lean",
            "tests/wire",
            "tests/server",
            "tests/engine"
          ],
          "to": [
            "Http/H1.lean",
            "Http/Value.lean",
            "tests/wire",
            "tests/server",
            "tests/engine",
            "README.md",
            "docs/PERFORMANCE.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "H2C wiki found docs/THIRD_PARTY.md upstream-change claims contradicted by H2C's static-table, Huffman-table, and pushBytes changes; grant minimal literal doc-only correction under planner approval and delta verification.",
      "changes": [
        {
          "item": "H2C",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/H2.lean",
            "Http/H2",
            "tests/h2",
            "packages/http-server-leanin/check/H2ServerCoreContract.lean"
          ],
          "to": [
            "Http/H2.lean",
            "Http/H2",
            "tests/h2",
            "packages/http-server-leanin/check/H2ServerCoreContract.lean",
            "docs/THIRD_PARTY.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "E1 wiki found stale Server.lean comments and reader docs missing the new H1 route-fast-path behavior/target and false route-adoption wording; grant minimal docs+shape-contract reconciliation and C9b flake recording under planner approval/delta verification.",
      "changes": [
        {
          "item": "E1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/check/H1RouteFastPathContract.lean",
            "bench/ServeBench.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/check/H1RouteFastPathContract.lean",
            "bench/ServeBench.lean",
            "README.md",
            "packages/http-server-leanin/README.md",
            "AGENTS.md",
            "docs/PERFORMANCE.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#proposal",
      "reason": "H2R wiki found high-severity stale H2 reader docs/bench comments and coupled shape-contract literals; grant minimal doc/comment/shape-contract reconciliation under planner approval/delta checks, historical rows preserved and final measurements deferred to V.",
      "changes": [
        {
          "item": "H2R",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/check/H2BodyOrderContract.lean",
            "packages/http-server-leanin/check/H2CallerOwnedServeContract.lean",
            "packages/http-server-leanin/check/H2CreditContract.lean",
            "packages/http-server-leanin/check/H2DispatchContract.lean",
            "packages/http-server-leanin/check/H2FailureContract.lean",
            "packages/http-server-leanin/check/H2InlineFastPathContract.lean",
            "packages/http-server-leanin/check/H2OutboundSeamContract.lean",
            "packages/http-server-leanin/check/H2Peer.lean",
            "packages/http-server-leanin/check/H2PrefaceContract.lean",
            "packages/http-server-leanin/check/H2ResetDrainContract.lean",
            "packages/http-server-leanin/check/H2SeamContract.lean",
            "packages/http-server-leanin/check/H2SharedServeContract.lean",
            "packages/http-server-leanin/check/contracts/H2PinnedRecvContract.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/check/H2BodyOrderContract.lean",
            "packages/http-server-leanin/check/H2CallerOwnedServeContract.lean",
            "packages/http-server-leanin/check/H2CreditContract.lean",
            "packages/http-server-leanin/check/H2DispatchContract.lean",
            "packages/http-server-leanin/check/H2FailureContract.lean",
            "packages/http-server-leanin/check/H2InlineFastPathContract.lean",
            "packages/http-server-leanin/check/H2OutboundSeamContract.lean",
            "packages/http-server-leanin/check/H2Peer.lean",
            "packages/http-server-leanin/check/H2PrefaceContract.lean",
            "packages/http-server-leanin/check/H2ResetDrainContract.lean",
            "packages/http-server-leanin/check/H2SeamContract.lean",
            "packages/http-server-leanin/check/H2SharedServeContract.lean",
            "packages/http-server-leanin/check/contracts/H2PinnedRecvContract.lean",
            "README.md",
            "AGENTS.md",
            "packages/http-server-leanin/README.md",
            "docs/PERFORMANCE.md",
            "bench/ServeBench.lean",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 6,
      "source": "#steering",
      "reason": "LeanIn v0.29.0 published at tag/merge 494592a7937e45527a676d200f78b5e298e671c5; update L29 wait prerequisite to the exact landed issue/API set and grant bench/lakefile.lean for any leanin-core package-layout require.",
      "changes": [
        {
          "item": "L29",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "bench/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "docs/THIRD_PARTY.md",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh",
            "bench/contracts/route-matrix-shape.sh",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "packages/websocket-leanin/README.md"
          ],
          "to": [
            "bench/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "docs/THIRD_PARTY.md",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh",
            "bench/contracts/route-matrix-shape.sh",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "packages/websocket-leanin/README.md",
            "bench/lakefile.lean"
          ],
          "basis": "shared-surface"
        },
        {
          "item": "L29",
          "field": "outcome",
          "kind": "criterion",
          "from": "External wait item: dispatch only after LeanIn publishes v0.29.0 (release/0.29.0 PR #289 line; expected #290 all-11 owner-origin commit/TLS lane identity/targeted wake, #285, #278, plus the filed netuv wake/owner-submit, Pinned owner-lane, chosen-worker/rehome/direct-slot, and async/executor asks; if scope slips, pin the published subset and add a follow-up wait item for missing APIs). Pins all LeanIn manifests/lakefiles and current-pin docs to v0.29.0 tag with rev read-back and sc_tls unchanged; audits/adapts downstream code and records which asks landed; runs full gate, #217 stress/idle-peer EOF, and focused wake/owner-origin/Pinned/lane regressions and contracts; preserves historical rows/annotations.",
          "to": "Prerequisite satisfied: LeanIn v0.29.0 published (tag v0.29.0 on merge commit 494592a7937e45527a676d200f78b5e298e671c5; PR #289 merged; release commit 5e53bdb; GitHub Release created). Landed issues/APIs: #285 leanin-core/leanin-core-proofs package split + sync_core migration with one-entry libleanin_LeanIn.so loader preserved; #291 netuv event-ready return, parked wake handshake, owner-loop wheel wake elision, wake-registry unlock, no write-request allocation on full/partial uv_try_write; #290 owner-origin commit fast paths (11 sites incl commitCallerItem), TLS lane provenance/fast owner predicates, targeted per-lane wakes, owner raw delivery wake skip; #292 PinnedConn.liftIO, recvWithPinned, direct sendOnDeliverRoute/sendAllOnDeliverRoute, no-controls receive fast path, OwnerLaneCell mark-on-publish, pinned_cell additions; #293 chosen-worker placement/Spawn.spawnOn, Carriers.loopFor?/loop handles, serveRehomed + rehome owner-lane body direct raw-slot admission, home-lane targeted wake; #294 AwaitSlot, InlineStart, blocking direct continuation/deque, StreamMailbox, drain-ticket map, pool/loop trims, targeted condition waits + stopping poll cap; includes v0.28.1 #286/#287; #278 deferred. Pins all LeanIn manifests/lakefiles and current-pin docs to v0.29.0 tag commit with rev read-back and sc_tls unchanged; handles #285 package layout (leanin-core require/manifest entry or path shape per included examples/handler-package); audits/adapts downstream code and records landed APIs; runs full standard gate, #217 stress/idle-peer EOF, and focused wake/owner-origin/Pinned/lane/async regressions and contracts; preserves historical rows/annotations."
        }
      ]
    },
    {
      "revision": 7,
      "source": "#proposal",
      "reason": "L29 pin update to v0.29.0 changes the current-pin sentence in bench/scripts/H1-VERIFICATION.md, which bench/contracts/h1-verification-shape.sh asserts; grant minimal edit of that contract for the new current pin while preserving historical rows.",
      "changes": [
        {
          "item": "L29",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "bench/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "docs/THIRD_PARTY.md",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh",
            "bench/contracts/route-matrix-shape.sh",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "packages/websocket-leanin/README.md",
            "bench/lakefile.lean"
          ],
          "to": [
            "bench/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "docs/THIRD_PARTY.md",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh",
            "bench/contracts/route-matrix-shape.sh",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "packages/websocket-leanin/README.md",
            "bench/lakefile.lean",
            "bench/contracts/h1-verification-shape.sh"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 8,
      "source": "#steering",
      "reason": "Defer mailbox speedups: exclude mailbox arms from H1P/H2A route adoption and strict lock-free acceptance; preserve merged E1/H2R mailbox behavior and defer #298 mailbox/stream-job fast path",
      "changes": [
        {
          "item": "H1P",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "owner-lane fixed/eager streaming fast-path contract/measurement shows no per-request mutex/condvar/global-registry/stop-table lock or wake-all; gated/off-owner fallback contracts green",
            "H1 streaming/pinned-buffered/dispatch inline/mailbox contracts, lock/wake/stop counts and paired Ir/throughput rows recorded; full gate green"
          ],
          "to": [
            "owner-lane fixed/eager streaming fast-path contract/measurement shows no per-request mutex/condvar/global-registry/stop-table lock or wake-all; gated/off-owner fallback contracts green",
            "H1 streaming/pinned-buffered/dispatch-inline contracts, lock/wake/stop counts and paired Ir/throughput rows recorded; full gate green",
            "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged mailbox behavior preserved and not claimed lock-free"
          ]
        },
        {
          "item": "H1P",
          "field": "outcome",
          "kind": "criterion",
          "from": "H1 pinned buffered/streaming and dispatch inline/mailbox routes use released LeanIn v0.29 owner-lane primitives (liftIO, direct recvWithPinned/no-controls receive, raw owner-lane send/recv with settlement, owner-origin commit/targeted wake, owner-lane non-MT cells, Pinned representation/inlining, blocking-pool continuation/coalescing where gated); the owner-lane fixed/eager streaming fast path is single-writer bind-free of per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, with bounded targeted handoff only for gated/off-owner sources; dispatch/mailbox bookkeeping leaves are fused and streaming/backpressure/error/reset/stop/close/fallback contracts remain green; per-request lock/wake/stop counts and Ir/throughput rows recorded.",
          "to": "H1 pinned buffered/streaming and dispatch-inline routes (mailbox route adoption and speedups deferred; mailbox behavior remains at merged E1/H2R levels) use released LeanIn v0.29 owner-lane primitives (liftIO, direct recvWithPinned/no-controls receive, raw owner-lane send/recv with settlement, owner-origin commit/targeted wake, owner-lane non-MT cells, Pinned representation/inlining, blocking-pool continuation/coalescing where gated); the owner-lane fixed/eager streaming fast path is single-writer bind-free of per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, with bounded targeted handoff only for gated/off-owner sources; dispatch-inline bookkeeping leaves are fused and streaming/backpressure/error/reset/stop/close/fallback contracts remain green; per-request lock/wake/stop counts and Ir/throughput rows recorded."
        },
        {
          "item": "H2A",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "H2 inline/mailbox bodyless and bodyful contracts, flow-control/credit/reset/GOAWAY/failure parity green; gated/off-owner fallback covered",
            "owner-lane fast-path contract/measurement shows no per-request mutex/condvar/global-registry/stop-table lock or wake-all; lock/wake/Ir/throughput and p-scaling rows recorded; full gate green"
          ],
          "to": [
            "H2 inline/dispatch-inline bodyless and bodyful contracts, flow-control/credit/reset/GOAWAY/failure parity green; gated/off-owner fallback covered",
            "owner-lane fast-path contract/measurement shows no per-request mutex/condvar/global-registry/stop-table lock or wake-all; lock/wake/Ir/throughput and p-scaling rows recorded; full gate green",
            "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged H2R mailbox behavior preserved and not claimed lock-free"
          ]
        },
        {
          "item": "H2A",
          "field": "outcome",
          "kind": "criterion",
          "from": "H2 inline/mailbox routes adopt released LeanIn v0.29 owner-lane/async primitives (owner-lane await/op slot, no-controls receive, direct owner send/recv, native-ring stream job/mailbox, owner-lane non-MT cells, blocking-pool continuation, owner-targeted wake, O(1) drain/ticket, Pinned/combinator representation where applicable) while preserving mailbox semantics, flow control, backpressure, reset/GOAWAY and failure contracts; the inline owner-lane fast path is single-writer lock-free with no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, using bounded targeted handoff only for gated/off-owner work; per-stream Task/Channel/spawn/await allocations are removed; lock/wake/Ir/throughput and p-scaling evidence recorded.",
          "to": "H2 inline and dispatch-inline routes adopt released LeanIn v0.29 owner-lane/async primitives (owner-lane await/op slot, no-controls receive, direct owner send/recv, owner-lane non-MT cells, blocking-pool continuation, owner-targeted wake, O(1) drain/ticket, Pinned/combinator representation where applicable) while preserving inline/dispatch-inline semantics, flow control, backpressure, reset/GOAWAY and failure contracts (mailbox route adoption and speedups deferred; existing merged mailbox behavior preserved); the inline owner-lane fast path is single-writer lock-free with no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, using bounded targeted handoff only for gated/off-owner work; inline per-stream await/spawn overhead is reduced; mailbox stream-job/mailbox adoption is deferred; lock/wake/Ir/throughput and p-scaling evidence recorded."
        },
        {
          "item": "V",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "final standard full gate, relevant contracts/pin checks/import closure/doc-shape/inventory/treefmt green on exact final bytes with commands/host/construction recorded",
            "matched-thread reference rows (worker/thread counts, max latency, queued distribution, lock/wake counts) recorded and are the only accepted Node/hyper comparison; unmatched-thread rows labelled diagnostic-only; docs accurate/historical preserved; issue closures/dispositions recorded"
          ],
          "to": [
            "final standard full gate, relevant contracts/pin checks/import closure/doc-shape/inventory/treefmt green on exact final bytes with commands/host/construction recorded",
            "matched-thread reference rows (worker/thread counts, max latency, queued distribution, lock/wake counts) recorded and are the only accepted Node/hyper comparison; unmatched-thread rows labelled diagnostic-only; docs accurate/historical preserved; issue closures/dispositions recorded",
            "mailbox route adoption/speedups recorded as deferred (#298 option 2+1 / scope ruling) with existing merged mailbox rows preserved"
          ]
        },
        {
          "item": "V",
          "field": "outcome",
          "kind": "criterion",
          "from": "After all items land, runs the standard full gate (root build/checks/conformance suite), relevant package/route/H1/H2/LeanIn/pin contracts, import closure, docs/shape/inventory contracts, and treefmt on final bytes; runs the reference gcloud instance (c4-highcpu-8 spot in europe-west9-a or documented equivalent) with matched-thread serving rows, queued/lane distribution, lock/wake counts, and focused H1/H2/client rows; records exact code state, LeanIn pin, host/construction/commands, medians, max latency, and limitations; updates docs/PERFORMANCE.md, H1-VERIFICATION, AGENTS/README/package READMEs preserving historical rows/annotations; closes performance trackers when acceptance holds and records remaining open issues; leaves tag/PR-ready release decision to the conductor.",
          "to": "After all items land, runs the standard full gate (root build/checks/conformance suite), relevant package/route/H1/H2/LeanIn/pin contracts, import closure, docs/shape/inventory contracts, and treefmt on final bytes; runs the reference gcloud instance (c4-highcpu-8 spot in europe-west9-a or documented equivalent) with matched-thread serving rows, queued/lane distribution, lock/wake counts, and focused H1/H2/client rows; records exact code state, LeanIn pin, host/construction/commands, medians, max latency, and limitations; updates docs/PERFORMANCE.md, H1-VERIFICATION, AGENTS/README/package READMEs preserving historical rows/annotations; closes performance trackers when acceptance holds and records remaining open issues; leaves tag/PR-ready release decision to the conductor. Mailbox route adoption and speedups are recorded as deferred to the #298 follow-up; existing merged mailbox behavior is preserved."
        }
      ]
    },
    {
      "revision": 9,
      "source": "#steering",
      "reason": "Grant B2 minimal docs/PERFORMANCE.md update for LeanIn inherited leanin-core scratch-manifest behavior, with pinned shape fact updated in lockstep",
      "changes": [
        {
          "item": "B2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "bench/scripts/run-client-scaling.sh",
            "bench/scripts/run-client-investigation.sh",
            "bench/scripts/run-client-perf.sh",
            "bench/contracts/client-scaling-shape.sh",
            "bench/contracts/client-investigation-shape.sh",
            "bench/contracts/client-perf-shape.sh",
            "bench/contracts/client-fastpath-shape.sh",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh"
          ],
          "to": [
            "bench/scripts/run-client-scaling.sh",
            "bench/scripts/run-client-investigation.sh",
            "bench/scripts/run-client-perf.sh",
            "bench/contracts/client-scaling-shape.sh",
            "bench/contracts/client-investigation-shape.sh",
            "bench/contracts/client-perf-shape.sh",
            "bench/contracts/client-fastpath-shape.sh",
            "bench/contracts/agents-inventory.sh",
            "bench/contracts/performance-doc-shape.sh",
            "docs/PERFORMANCE.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 10,
      "source": "#steering",
      "reason": "record LeanIn v0.29.3 release and landed #300 contents",
      "changes": [
        {
          "item": "L300",
          "field": "outcome",
          "kind": "criterion",
          "from": "Prerequisite: LeanIn v0.29.3 publishes patch-class #300 adding the no-controls owner-lane eager receive/settlement fast path (removing per-request OwnerStop/Leaf.watchCancel/Task.Cancel.new/ProcessWaits.register/pinnedTaken with typed stop/deadline/cancel/close fallback; no public API/semantic change unless escalated). Pins v0.29.3 across all LeanIn surfaces with rev read-back and unchanged sc_tls; audits direct recvWithPinned and compiled route.awaitOp paths and records retained #298 residuals; updates current-pin docs/comments/shapes preserving historical rows; runs focused lock/stop/cancel contracts, standard full gate, and #217/idle-peer EOF checks. If the accepted shape requires a public API/semantic change, stops and updates the roadmap to target the next release.",
          "to": "LeanIn v0.29.3 is published (tag `v0.29.3` on merge `e83aa820b12af55dc103430cdbb37ba3b8d097ae`, release commit `8af4528`, PR #301) carrying patch-class #300: no-controls owner-lane eager receive/settlement fast path on direct PinnedConn recv/recvWith?/recvAsync and the narrow internal compiled pinned-body route.awaitOp receive shape; removes per-request OwnerStop/Leaf.watchCancel/Task.Cancel.new/ProcessWaits.register/pinnedTaken on the eager path with typed stop/deadline/cancel/close fallback and no public API/signature/awaitability/typed-outcome/stop-semantics change; carries upstream callgrind P300 slopes zero on eager modes. Pins v0.29.3 across all LeanIn surfaces with rev read-back and unchanged sc_tls; audits direct recvWithPinned and compiled route.awaitOp paths and records retained #298 residuals; updates current-pin docs/comments/shapes preserving historical rows; runs focused lock/stop/cancel contracts, standard full gate, and #217/idle-peer EOF checks."
        }
      ]
    }
    ,
    {
      "revision": 11,
      "source": "#steering",
      "reason": "User approved strict-lock-free scope ruling: eager/ready paths lock-free, sequential empty-buffer fallback documented residual (#319) with adverse rows disclosed",
      "changes": [
        {
          "item": "H1P",
          "field": "outcome",
          "kind": "criterion",
          "from": "H1 pinned buffered/streaming and dispatch-inline routes (mailbox route adoption and speedups deferred; mailbox behavior remains at merged E1/H2R levels) use released LeanIn v0.29 owner-lane primitives (liftIO, direct recvWithPinned/no-controls receive, raw owner-lane send/recv with settlement, owner-origin commit/targeted wake, owner-lane non-MT cells, Pinned representation/inlining, blocking-pool continuation/coalescing where gated); the owner-lane fixed/eager streaming fast path is single-writer bind-free of per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, with bounded targeted handoff only for gated/off-owner sources; dispatch-inline bookkeeping leaves are fused and streaming/backpressure/error/reset/stop/close/fallback contracts remain green; per-request lock/wake/stop counts and Ir/throughput rows recorded.",
          "to": "H1 pinned buffered/streaming and dispatch-inline routes (mailbox route adoption and speedups deferred; mailbox behavior remains at merged E1/H2R levels) use released LeanIn v0.29 owner-lane primitives (liftIO, direct recvWithPinned/no-controls receive, raw owner-lane send/recv with settlement, owner-origin commit/targeted wake, owner-lane non-MT cells, Pinned representation/inlining, blocking-pool continuation/coalescing where gated); the owner-lane fixed/eager/ready streaming fast path is single-writer lock-free (no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all) with bounded targeted handoff only for gated/off-owner sources, while sequential empty-buffer fallback retains documented LeanIn stop-registration/observer-watch/settlement residual (#319) with adverse rows disclosed; dispatch-inline bookkeeping leaves are fused and streaming/backpressure/error/reset/stop/close/fallback contracts remain green; per-request lock/wake/stop counts and Ir/throughput rows recorded."
        },
        {
          "item": "H1P",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "owner-lane fixed/eager streaming fast-path contract/measurement shows no per-request mutex/condvar/global-registry/stop-table lock or wake-all; gated/off-owner fallback contracts green",
            "H1 streaming/pinned-buffered/dispatch-inline contracts, lock/wake/stop counts and paired Ir/throughput rows recorded; full gate green",
            "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged mailbox behavior preserved and not claimed lock-free"
          ],
          "to": [
            "owner-lane fixed/eager/ready streaming fast-path contract/measurement shows no per-request route/runtime mutex/condvar/global-registry/stop-table lock or wake-all; sequential empty-buffer fallback residual (basemutex/Leaf.watchCancel/pinnedTaken) measured and documented (#319) with adverse rows disclosed; gated/off-owner fallback contracts green",
            "H1 streaming/pinned-buffered/dispatch-inline contracts, lock/wake/stop counts and paired Ir/throughput rows recorded; full gate green",
            "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged mailbox behavior preserved and not claimed lock-free"
          ]
        },
        {
          "item": "H2A",
          "field": "outcome",
          "kind": "criterion",
          "from": "H2 inline and dispatch-inline routes adopt released LeanIn v0.29 owner-lane/async primitives (owner-lane await/op slot, no-controls receive, direct owner send/recv, owner-lane non-MT cells, blocking-pool continuation, owner-targeted wake, O(1) drain/ticket, Pinned/combinator representation where applicable) while preserving inline/dispatch-inline semantics, flow control, backpressure, reset/GOAWAY and failure contracts (mailbox route adoption and speedups deferred; existing merged mailbox behavior preserved); the inline owner-lane fast path is single-writer lock-free with no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all, using bounded targeted handoff only for gated/off-owner work; inline per-stream await/spawn overhead is reduced; mailbox stream-job/mailbox adoption is deferred; lock/wake/Ir/throughput and p-scaling evidence recorded.",
          "to": "H2 inline and dispatch-inline routes adopt released LeanIn v0.29 owner-lane/async primitives (owner-lane await/op slot, no-controls receive, direct owner send/recv, owner-lane non-MT cells, blocking-pool continuation, owner-targeted wake, O(1) drain/ticket, Pinned/combinator representation where applicable) while preserving inline/dispatch-inline semantics, flow control, backpressure, reset/GOAWAY and failure contracts (mailbox route adoption and speedups deferred; existing merged mailbox behavior preserved); the inline owner-lane eager/ready fast path is single-writer lock-free (no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all), using bounded targeted handoff only for gated/off-owner work, while sequential empty-buffer fallback retains documented LeanIn stop-registration/observer-watch/settlement residual (#319) and non-eager pthread/notePoll residual with adverse rows disclosed; inline per-stream await/spawn overhead is reduced; mailbox stream-job/mailbox adoption is deferred; lock/wake/Ir/throughput and p-scaling evidence recorded."
        },
        {
          "item": "H2A",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "H2 inline/dispatch-inline bodyless and bodyful contracts, flow-control/credit/reset/GOAWAY/failure parity green; gated/off-owner fallback covered",
            "owner-lane fast-path contract/measurement shows no per-request mutex/condvar/global-registry/stop-table lock or wake-all; lock/wake/Ir/throughput and p-scaling rows recorded; full gate green",
            "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged H2R mailbox behavior preserved and not claimed lock-free"
          ],
          "to": [
            "H2 inline/dispatch-inline bodyless and bodyful contracts, flow-control/credit/reset/GOAWAY/failure parity green; gated/off-owner fallback covered",
            "owner-lane eager/ready fast-path contract/measurement shows no per-request route/runtime mutex/condvar/global-registry/stop-table lock or wake-all; sequential empty-buffer fallback residual measured and documented (#319) with adverse rows (allocator-call increase etc.) disclosed; lock/wake/Ir/throughput and p-scaling rows recorded; full gate green",
            "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged H2R mailbox behavior preserved and not claimed lock-free"
          ]
        }
      ]
    },
    {
      "revision": 12,
      "source": "#steering",
      "reason": "Maren asked to bump LeanIn before releasing; LeanIn v0.34.0 tagged (49e73fd5); L315 becomes the pre-release pin/#315 workaround-removal gate and V depends on L315",
      "changes": [
        {
          "item": "L315",
          "field": "outcome",
          "kind": "criterion",
          "from": "After v0.27.0/V, pin LeanIn v0.31.0 (tag v0.31.0 on merge 3eac1a15a77ece901ddb66cbfc07e9f195114cba, release b155f95; carries #315 Pinned.finally owner-stop teardown fix plus #308 generic pollable fd/IoSource) across all LeanIn surfaces with tag/rev read-back and unchanged sc_tls; adopt the upstream #315 fix in P2's streaming teardown and remove the inline PinnedConn.awaitLeaf workaround; re-run stop-drain/closed-cause and streaming sink/route contracts, standard full gate, #217/idle-EOF, and pin/shape/doc/treefmt checks; update current-pin docs/comments/shapes preserving historical rows. Non-gating follow-up: V does not depend on L315; if v0.31.0 adoption stays cheap after P2, conductor may pull L315 into V scope by amendment.",
          "to": "Before v0.27.0/V, pin LeanIn v0.34.0 (tag v0.34.0 on merge 49e73fd50da0d53ab2f9dbf07b659b24ef84397d, PR #324 merged, release cdde2d77, commit date 2026-12-23T17:22:21+01:00) across all LeanIn surfaces with tag/rev read-back and unchanged sc_tls; adopt the upstream #315 Pinned.finally owner-stop teardown fix in P2's streaming teardown and remove the inline PinnedConn.awaitLeaf workaround; audit the v0.31-v0.34 landed contents (#316/#317/#298/#302/#311/#322/#323) for compatibility and record docs/shape impacts; re-run stop-drain/closed-cause and streaming sink/route contracts, standard full gate, #217/idle-EOF, and pin/shape/doc/treefmt checks; update current-pin docs/comments/shapes preserving historical rows. Required release gate before V: V depends on L315."
        },
        {
          "item": "L315",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "LeanIn v0.31.0 pinned with tag/rev read-back and sc_tls unchanged; P2 inline awaitLeaf workaround removed and stop-drain/closed-cause contracts green against upstream Pinned.finally fix (#315, SC7 red-base/green-fix)",
            "standard full gate, #217/idle-EOF, pin/shape/doc/treefmt checks green on final bytes"
          ],
          "to": [
            "LeanIn v0.34.0 pinned with tag/rev read-back and sc_tls unchanged; P2 inline awaitLeaf workaround removed and stop-drain/closed-cause contracts green against upstream Pinned.finally fix (#315, SC7 red-base/green-fix); v0.31-v0.34 API/docs audit recorded",
            "standard full gate, #217/idle-EOF, pin/shape/doc/treefmt checks green on final bytes"
          ]
        }
      ]
    }
  ],
  "collector": "dag/v027-next",
  "base": "c0bc4a1693b22f3f020a51041179775111b5f444",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "items": [
    {
      "id": "H1C",
      "title": "HTTP core fast paths: H1 parse/encode and attested eager body source",
      "outcome": "Validated fused ASCII H1 request-head/field parsing using byte predicates and String.ofByteArray after validation; allocation-free header-name comparison and response-head encode fast paths; adds an attested eager/fixed-bytes BodySource capability for route response fast paths; preserves exact bounds, error precedence, transfer/connection/header validation, and the kernel-checked invariants; removes per-request List-Char/String and multi-pass scans; measured Ir/req and allocation counts drop on H1 arms.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/H1.lean",
        "Http/Value.lean",
        "tests/wire",
        "tests/server",
        "tests/engine",
        "README.md",
        "docs/PERFORMANCE.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Touches Http/H1.lean and Http/Value.lean; E1 follows on Value/route code, advisory; tests wire/server/engine are shared with no other active item.",
      "evidence": [
        "H1 request/response parse/encode parity, error-precedence/limits, and kernel-checked invariants green; allocation and Ir/req comparison recorded",
        "standard full gate and H1/route contracts green on final bytes"
      ],
      "commit": "http: add H1 allocation-free parse and encode fast paths"
    },
    {
      "id": "H2C",
      "title": "H2 pure HTTP fast paths, indexed stream state, and Huffman decode",
      "outcome": "Pure H2 core removes per-request string/List/Array and GMP churn: byte-range ASCII octet conversion and validators, byte-oriented HPACK integer masks and direct common static-table lookups, codec double-extract/copy removal, indexed stream map and drain of affected streams, and byte-oriented Huffman decode; preserves wire/error/ordering/flow-control semantics, declaration-level purity, and the H2 proof/axiom checks; measured Ir/req and allocations drop.",
      "dependsOn": [
        "H1C"
      ],
      "ownedPaths": [
        "Http/H2.lean",
        "Http/H2",
        "tests/h2",
        "packages/http-server-leanin/check/H2ServerCoreContract.lean",
        "docs/THIRD_PARTY.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Pure Http/H2 core and tests/h2; H2R/H2A edit the server route H2.lean and route check contracts, disjoint at source level.",
      "evidence": [
        "H2 codec/HPACK/Huffman/purity/kernel checks and pure-core contract green; parity/error/order/flow-control invariants preserved",
        "measured callgrind Ir/req and allocation reduction on H2 inline/mailbox profiles; standard full gate green"
      ],
      "commit": "http/h2: add pure HTTP fast paths and indexed stream state"
    },
    {
      "id": "B1",
      "title": "Matched-thread serving matrix and benchmark accuracy (#218)",
      "outcome": "Serving benchmark adds hyper server-role runtime controls (current_thread plus explicit multi-thread worker counts 1/2/4/8) and Node cluster/worker-thread server anchors; produces matched-worker rows for Node, hyper, and Lean at 1/2/4/8 workers under the same h2load construction; fixes runH1Serve to honor --workers and records server worker/thread counts, maximum latency, and queued connection distribution; updates serving-shape/doc contracts and reference documentation to require/record worker counts while preserving historical rows/annotations; marks unmatched-thread comparisons diagnostic-only, never headline/acceptance evidence; closes #218.",
      "dependsOn": [
        "H1C"
      ],
      "ownedPaths": [
        "bench/ServeBench.lean",
        "bench/anchor-hyper/",
        "bench/anchor-node/",
        "bench/scripts/",
        "bench/contracts/",
        "bench/lakefile.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Owns bench harness/contracts and reference docs; E1/H2R add eager/fast response cases to serving harness, and L29/V update pin/final docs; reconcile additively with historical rows preserved.",
      "evidence": [
        "matched-thread Node cluster, hyper server controls, and Lean rows at 1/2/4/8 workers recorded with worker/thread counts and max latency; runH1Serve honors --workers; any unmatched-thread comparison is explicitly labelled diagnostic-only",
        "serving-shape/doc-shape/inventory contracts and standard gate green; historical rows preserved"
      ],
      "commit": "bench: match server worker counts and record matrix latency"
    },
    {
      "id": "E1",
      "title": "Attested eager response body, lazy bodyless cursor, and H1 route fast paths",
      "outcome": "Uses the attested eager/fixed-bytes BodySource capability added by H1C on H1 streaming/pinned/dispatch/buffered routes with a lazy request-body cursor for bodyless requests, one coalesced head+body send for eligible responses, and fused dispatch/mailbox bookkeeping leaves; gated/blocking sources keep the blocking-pool/head-first path and exact failure/trailer/backpressure/stop/cancel semantics; removes eligible response-body blocking-pool round trips and measured bookkeeping awaits/allocations; contracts cover fast/generic parity, fallback controls, and bodyful/error paths.",
      "dependsOn": [
        "H1C",
        "B1"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H1RouteFastPathContract.lean",
        "bench/ServeBench.lean",
        "README.md",
        "packages/http-server-leanin/README.md",
        "AGENTS.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Depends H1C/B1; edits Server.lean and package check contracts before H1P/H1Q; bench/ServeBench.lean after B1; H2R consumes the BodySource capability.",
      "evidence": [
        "attested eager/lazy/coalesced fast path and gated/blocking fallback contracts green; byte/header/status/error/trailer/backpressure/stop parity preserved",
        "paired Ir/throughput and lock/wake counts recorded; standard full gate green"
      ],
      "commit": "http-server-leanin: add attested eager response and H1 route fast path"
    },
    {
      "id": "L29",
      "title": "Wait for and pin LeanIn v0.29.0 runtime performance primitives",
      "outcome": "Prerequisite satisfied: LeanIn v0.29.0 published (tag v0.29.0 on merge commit 494592a7937e45527a676d200f78b5e298e671c5; PR #289 merged; release commit 5e53bdb; GitHub Release created). Landed issues/APIs: #285 leanin-core/leanin-core-proofs package split + sync_core migration with one-entry libleanin_LeanIn.so loader preserved; #291 netuv event-ready return, parked wake handshake, owner-loop wheel wake elision, wake-registry unlock, no write-request allocation on full/partial uv_try_write; #290 owner-origin commit fast paths (11 sites incl commitCallerItem), TLS lane provenance/fast owner predicates, targeted per-lane wakes, owner raw delivery wake skip; #292 PinnedConn.liftIO, recvWithPinned, direct sendOnDeliverRoute/sendAllOnDeliverRoute, no-controls receive fast path, OwnerLaneCell mark-on-publish, pinned_cell additions; #293 chosen-worker placement/Spawn.spawnOn, Carriers.loopFor?/loop handles, serveRehomed + rehome owner-lane body direct raw-slot admission, home-lane targeted wake; #294 AwaitSlot, InlineStart, blocking direct continuation/deque, StreamMailbox, drain-ticket map, pool/loop trims, targeted condition waits + stopping poll cap; includes v0.28.1 #286/#287; #278 deferred. Pins all LeanIn manifests/lakefiles and current-pin docs to v0.29.0 tag commit with rev read-back and sc_tls unchanged; handles #285 package layout (leanin-core require/manifest entry or path shape per included examples/handler-package); audits/adapts downstream code and records landed APIs; runs full standard gate, #217 stress/idle-peer EOF, and focused wake/owner-origin/Pinned/lane/async regressions and contracts; preserves historical rows/annotations.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md",
        "bench/lakefile.lean",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Externally blocked on LeanIn v0.29.0 tag; pin manifests and current-pin docs overlap B1/V docs and prior pin surfaces; preserve historical rows/annotations and reconcile at replay.",
      "evidence": [
        "LeanIn v0.29.0 tag pinned with materialized rev read-back across all manifests; sc_tls unchanged; landed upstream issues/APIs audited and recorded",
        "full standard gate, #217 stress/idle-peer EOF, and focused wake/owner-origin/Pinned/lane contracts green on final bytes; current-pin docs accurate"
      ],
      "commit": "deps: pin LeanIn v0.29.0 and adopt performance runtime"
    },
    {
      "id": "L295",
      "title": "Wait for and pin LeanIn v0.29.1 lock-free owner-lane send patch",
      "outcome": "Prerequisite satisfied: LeanIn v0.29.1 published (tag v0.29.1 on merge commit 1141cf43eb44188f6f35176e4cd71dced090b129; PR #296 merged; release commit 8487eea; GitHub Release created). Patch-class #295: owner-lane eager pinned send fast path on existing PinnedConn.sendOnDeliverRoute/sendAllOnDeliverRoute/send/sendAll APIs with no public API/signature/typed-outcome/awaitability-row change: one synchronous owner-thread borrowed uv_try_write/uv_try_writev on the fixed/eager owner-lane path with no per-send Std.Mutex/Std.Condvar, stop/raw/direct registry, Leaf.watchCancel, sub_lock/wake/uv_async_send, or payload copy/malloc on full eager success; fixed per-connection atomic write-order guard; decline/EAGAIN/partial-prefix remainder/close/stop/cancel use existing engine fallback; OWN9/OWN10 contracts, callgrind and paired PERFORMANCE P295 records; no wall-time throughput claim. Pins LeanIn v0.29.1 across all LeanIn surfaces with rev read-back (sc_tls unchanged), updates current-pin docs/comments/shape contracts preserving historical rows, audits the #295 send path and existing contracts, and runs focused owner-lane send/lock-free contracts plus full/affected gates; no HTTP feature adoption.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md",
        "bench/lakefile.lean",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Patch pin after L29; overlaps pin manifests and current-pin docs with L29/H1P/H2A/V surfaces; preserve historical rows/annotations and reconcile at replay.",
      "evidence": [
        "LeanIn v0.29.1 tag pinned with materialized rev read-back across all manifests; sc_tls unchanged; #295 patch-class owner-lane send path audited and recorded",
        "focused owner-lane send/lock-free contracts, standard full gate, #217 stress/idle-peer EOF, and current-pin docs/shape contracts green on final bytes"
      ],
      "commit": "deps: pin LeanIn v0.29.1 and verify owner-lane send fast path"
    },
    {
      "id": "L297",
      "title": "Wait for and pin LeanIn v0.29.2 lock-free owner-lane receive patch",
      "outcome": "Prerequisite satisfied: LeanIn v0.29.2 published (tag v0.29.2 on merge commit f9f2456d9c563628c08cf2b2bd275c703e232d55; PR #299 merged; release commit af4672c; GitHub Release created). Patch-class #297: existing PinnedConn.recvOnDeliverRoute/recv?/recvWithPinned/recvWith?/recvAsync gain an internal eager owner-lane receive path with new owner-read slot and np_ticket_next removing carrierLoops/raw-direct-registry/Lean-ticket-lock/per-loop table-poll lock work from eager receive; native sub_lock handshake remains (+2 uv_mutex_lock per read), general fallback unchanged; no public API/signature/awaitability-row/semantic change. Retained stop/commitStopItemCore/Leaf.watchCancel/Task.Cancel.new/ProcessWaits.register/pinnedTaken and mailbox basemutex/pthread residuals remain documented/routed to #298. Pins/adopts v0.29.2 across all LeanIn surfaces, updates current-pin docs/comments/shape contracts preserving historical rows, runs focused OWN8-OWN12/eager-receive contracts, standard full gate, #217/idle-EOF checks, and records residual classification.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md",
        "bench/lakefile.lean",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Patch pin after L295; overlaps pin manifests and current-pin docs with L295/H1P/H2A/V surfaces; preserve historical rows/annotations and reconcile at replay.",
      "evidence": [
        "LeanIn v0.29.2 tag pinned with materialized rev read-back across all manifests; sc_tls unchanged; #297 eager receive path audited and retained #298 residuals recorded",
        "focused OWN8-OWN12/eager-receive contracts, standard full gate, #217/idle-peer EOF, and current-pin docs/shape contracts green on final bytes"
      ],
      "commit": "deps: pin LeanIn v0.29.2 and verify owner-lane receive fast path"
    },
    {
      "id": "H1P",
      "title": "Adopt LeanIn v0.29 owner-lane primitives in H1 pinned/streaming/dispatch routes (lock-free fast path)",
      "outcome": "H1 pinned buffered/streaming and dispatch-inline routes (mailbox route adoption and speedups deferred; mailbox behavior remains at merged E1/H2R levels) use released LeanIn v0.29 owner-lane primitives (liftIO, direct recvWithPinned/no-controls receive, raw owner-lane send/recv with settlement, owner-origin commit/targeted wake, owner-lane non-MT cells, Pinned representation/inlining, blocking-pool continuation/coalescing where gated); the owner-lane fixed/eager/ready streaming fast path is single-writer lock-free (no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all) with bounded targeted handoff only for gated/off-owner sources, while sequential empty-buffer fallback retains documented LeanIn stop-registration/observer-watch/settlement residual (#319) with adverse rows disclosed; dispatch-inline bookkeeping leaves are fused and streaming/backpressure/error/reset/stop/close/fallback contracts remain green; per-request lock/wake/stop counts and Ir/throughput rows recorded.",
      "dependsOn": [
        "L29",
        "L295",
        "L297",
        "L300",
        "L306",
        "P2",
        "E1"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H1FastPathAdoptionContract.lean",
        "packages/http-server-leanin/check/H1MachineContract.lean",
        "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
        "packages/http-server-leanin/check/H1SharedLoopContract.lean",
        "packages/http-server-leanin/check/H1SinglePinnedStreamingContract.lean",
        "packages/http-server-leanin/check/H1PinnedBufferedGroupContract.lean",
        "packages/http-server-leanin/check/contracts/C1MailboxContract.lean",
        "packages/http-server-leanin/check/contracts/C2DispatchInlineContract.lean",
        "packages/http-server-leanin/check/contracts/C3MailboxDispatchContract.lean",
        "packages/http-server-leanin/check/contracts/D1DispatchDrainContract.lean",
        "packages/http-server-leanin/check/contracts/MailboxLaneHandoffContract.lean",
        "packages/http-server-leanin/check/contracts/ServerPinnedRecvContract.lean",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Depends L29/E1; edits Server.lean and H1/dispatch contracts after E1 and before H1Q; contract files are H1-only, no H2/Http.H2 import.",
      "evidence": [
        "owner-lane fixed/eager/ready streaming fast-path contract/measurement shows no per-request route/runtime mutex/condvar/global-registry/stop-table lock or wake-all; sequential empty-buffer fallback residual (basemutex/Leaf.watchCancel/pinnedTaken) measured and documented (#319) with adverse rows disclosed; gated/off-owner fallback contracts green",
        "H1 streaming/pinned-buffered/dispatch-inline contracts, lock/wake/stop counts and paired Ir/throughput rows recorded; full gate green",
        "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged mailbox behavior preserved and not claimed lock-free"
      ],
      "commit": "http-server-leanin: adopt LeanIn owner-lane primitives in H1 pinned routes"
    },
    {
      "id": "H1Q",
      "title": "True lane placement and direct-slot rehome for H1 queued/single-queued routes",
      "outcome": "Uses released LeanIn v0.29 chosen-worker/lane primitives, home-lane targeted delivery/wake, rehome plus body-on-owner-lane direct raw slots so carrier-group queued-buffered distributes accepted connections across idle carriers instead of staying acceptor-local, and single-queued-buffered removes double cross-thread hops and hidden 100ms poll stalls via event-ready/owner-submit wake; preserves admission/connection identity/keep-alive/backpressure/close/refusal semantics and existing contracts; records distribution, thread/max-latency, Ir, and throughput evidence.",
      "dependsOn": [
        "L29",
        "H1P"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H1SharedGroupContract.lean",
        "packages/http-server-leanin/check/H1SingleQueuedContract.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Depends L29/H1P; edits Server.lean after H1P and H1 queued contracts only.",
      "evidence": [
        "carrier-group queued connection distribution across carriers and fixed-work n2/n4/n8 scaling recorded; single-queued max latency no longer 100ms and double-hop CPU/request reduced",
        "H1 queued/shared group contracts and standard full gate green; no regression to other H1 routes; paired/local/reference evidence recorded"
      ],
      "commit": "http-server-leanin: place H1 queued routes across chosen lanes"
    },
    {
      "id": "H2R",
      "title": "H2 inline/mailbox attested response fast path and bodyless mailbox shortcut",
      "outcome": "Uses the shared attested eager/fixed BodySource capability for an H2 inline response prefetch/coalesced HEADERS+DATA batch on safe sources and an H2 mailbox response fast batch plus bodyless-request fast path; preserves gated-source fallback, flow control, trailers, reset/GOAWAY/stop/cancel/typed failures, window withholding, and body-cursor contracts; removes eligible blocking-pool/channel/spawn hops and unbounded buffering; contracts cover fast/generic parity, bodyful/credit/reset/fallback paths.",
      "dependsOn": [
        "H1C",
        "H2C",
        "E1"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H2BodyOrderContract.lean",
        "packages/http-server-leanin/check/H2CallerOwnedServeContract.lean",
        "packages/http-server-leanin/check/H2CreditContract.lean",
        "packages/http-server-leanin/check/H2DispatchContract.lean",
        "packages/http-server-leanin/check/H2FailureContract.lean",
        "packages/http-server-leanin/check/H2InlineFastPathContract.lean",
        "packages/http-server-leanin/check/H2OutboundSeamContract.lean",
        "packages/http-server-leanin/check/H2Peer.lean",
        "packages/http-server-leanin/check/H2PrefaceContract.lean",
        "packages/http-server-leanin/check/H2ResetDrainContract.lean",
        "packages/http-server-leanin/check/H2SeamContract.lean",
        "packages/http-server-leanin/check/H2SharedServeContract.lean",
        "packages/http-server-leanin/check/contracts/H2PinnedRecvContract.lean",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/ServeBench.lean",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Depends H1C/H2C/E1; edits H2.lean and H2 route contracts before H2A; overlaps H2A on H2.lean and route contracts by dependency order.",
      "evidence": [
        "H2 inline/mailbox parity, gated fallback, bodyful/credit/reset/GOAWAY/failure contracts green; no unbounded buffering",
        "paired Ir/throughput rows recorded on inline and mailbox; standard full gate green"
      ],
      "commit": "http-server-leanin: add H2 inline/mailbox response fast paths"
    },
    {
      "id": "H2A",
      "title": "Adopt LeanIn v0.29 owner-lane/async primitives in H2 inline and mailbox routes",
      "outcome": "H2 inline and dispatch-inline routes adopt released LeanIn v0.29 owner-lane/async primitives (owner-lane await/op slot, no-controls receive, direct owner send/recv, owner-lane non-MT cells, blocking-pool continuation, owner-targeted wake, O(1) drain/ticket, Pinned/combinator representation where applicable) while preserving inline/dispatch-inline semantics, flow control, backpressure, reset/GOAWAY and failure contracts (mailbox route adoption and speedups deferred; existing merged mailbox behavior preserved); the inline owner-lane eager/ready fast path is single-writer lock-free (no per-request route/runtime mutex, condvar, global registry/stop-table lock, or wake-all), using bounded targeted handoff only for gated/off-owner work, while sequential empty-buffer fallback retains documented LeanIn stop-registration/observer-watch/settlement residual (#319) and non-eager pthread/notePoll residual with adverse rows disclosed; inline per-stream await/spawn overhead is reduced; mailbox stream-job/mailbox adoption is deferred; lock/wake/Ir/throughput and p-scaling evidence recorded.",
      "dependsOn": [
        "L29",
        "L295",
        "L297",
        "L300",
        "L306",
        "P2",
        "H2R",
        "H2C"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H2BodyOrderContract.lean",
        "packages/http-server-leanin/check/H2CallerOwnedServeContract.lean",
        "packages/http-server-leanin/check/H2CreditContract.lean",
        "packages/http-server-leanin/check/H2DispatchContract.lean",
        "packages/http-server-leanin/check/H2FailureContract.lean",
        "packages/http-server-leanin/check/H2InlineFastPathContract.lean",
        "packages/http-server-leanin/check/H2OutboundSeamContract.lean",
        "packages/http-server-leanin/check/H2Peer.lean",
        "packages/http-server-leanin/check/H2PrefaceContract.lean",
        "packages/http-server-leanin/check/H2ResetDrainContract.lean",
        "packages/http-server-leanin/check/H2SeamContract.lean",
        "packages/http-server-leanin/check/H2SharedServeContract.lean",
        "packages/http-server-leanin/check/contracts/H2PinnedRecvContract.lean",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "bench/contracts/h2-inline-overhead.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Depends L29/H2R/H2C; edits H2.lean and H2 route contracts after H2R; overlaps H2R on these paths by dependency order.",
      "evidence": [
        "H2 inline/dispatch-inline bodyless and bodyful contracts, flow-control/credit/reset/GOAWAY/failure parity green; gated/off-owner fallback covered",
        "owner-lane eager/ready fast-path contract/measurement shows no per-request route/runtime mutex/condvar/global-registry/stop-table lock or wake-all; sequential empty-buffer fallback residual measured and documented (#319) with adverse rows (allocator-call increase etc.) disclosed; lock/wake/Ir/throughput and p-scaling rows recorded; full gate green",
        "mailbox route adoption/speedups deferred (#298 option 2+1 / scope ruling); existing merged H2R mailbox behavior preserved and not claimed lock-free"
      ],
      "commit": "http-server-leanin: adopt LeanIn async/owner-lane primitives in H2 routes"
    },
    {
      "id": "B2",
      "title": "Fix native client harness manifests for LeanIn leanin-core (#220)",
      "outcome": "Native client harness manifests include LeanIn's inherited `«leanin-core»` entry for v0.29.x package-layout pins (run-client-scaling.sh, run-client-investigation.sh, and the checked run-client-perf.sh path when native scratch manifests apply), preserving generated manifest/toolchain/provenance checks; bounded shape contracts cover native-driver manifest generation/build on the pinned manifests; affected client harness smoke/contracts green; closes #220.",
      "dependsOn": [
        "B1"
      ],
      "ownedPaths": [
        "bench/scripts/run-client-scaling.sh",
        "bench/scripts/run-client-investigation.sh",
        "bench/scripts/run-client-perf.sh",
        "bench/contracts/client-scaling-shape.sh",
        "bench/contracts/client-investigation-shape.sh",
        "bench/contracts/client-perf-shape.sh",
        "bench/contracts/client-fastpath-shape.sh",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "docs/PERFORMANCE.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Owns client harness scripts and their shape contracts; V runs final client reference and docs; reconcile shape-contract wording if needed.",
      "evidence": [
        "native client scaling driver builds on blocked LeanIn v0.29.2 pin with generated manifest containing inherited «leanin-core»; run-client-investigation native driver checked; bounded contract covers manifest field/build",
        "client-scaling/investigation/perf/fastpath shape contracts and affected client harness smoke green"
      ],
      "commit": "bench: include leanin-core in native client harness manifests"
    },
    {
      "id": "L300",
      "title": "Wait for and pin LeanIn v0.29.3 no-controls owner-lane receive/settlement patch",
      "outcome": "LeanIn v0.29.3 is published (tag `v0.29.3` on merge `e83aa820b12af55dc103430cdbb37ba3b8d097ae`, release commit `8af4528`, PR #301) carrying patch-class #300: no-controls owner-lane eager receive/settlement fast path on direct PinnedConn recv/recvWith?/recvAsync and the narrow internal compiled pinned-body route.awaitOp receive shape; removes per-request OwnerStop/Leaf.watchCancel/Task.Cancel.new/ProcessWaits.register/pinnedTaken on the eager path with typed stop/deadline/cancel/close fallback and no public API/signature/awaitability/typed-outcome/stop-semantics change; carries upstream callgrind P300 slopes zero on eager modes. Pins v0.29.3 across all LeanIn surfaces with rev read-back and unchanged sc_tls; audits direct recvWithPinned and compiled route.awaitOp paths and records retained #298 residuals; updates current-pin docs/comments/shapes preserving historical rows; runs focused lock/stop/cancel contracts, standard full gate, and #217/idle-peer EOF checks.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md",
        "bench/lakefile.lean",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Patch pin after L297; overlaps pin manifests and current-pin docs with L297/H1P/H2A/V; preserve historical rows/annotations and reconcile at replay.",
      "evidence": [
        "LeanIn v0.29.3 tag pinned with materialized rev read-back across all manifests; sc_tls unchanged; #300 no-controls receive/settlement path audited and retained #298 residuals recorded",
        "focused lock/stop/cancel/receive contracts, standard full gate, #217/idle-peer EOF, and current-pin docs/shape contracts green on final bytes"
      ],
      "commit": "deps: pin LeanIn v0.29.3 and verify no-controls owner-lane fast path"
    },
    {
      "id": "C1",
      "title": "H2 client bounded stream-handle lifecycle and long-run regression (#222)",
      "outcome": "H2 client uses a bounded active-stream table and generation-safe handle-id allocator with entries cleared/reclaimed on normal completion, error, cancel, GOAWAY/connection loss, close, and handle release across runBufferedRequest, openRequest, streaming/upload/duplex/subscription paths; no monotonic streams-array growth/copy; long-run steady-state Ir/req and RSS stay flat; handle-reuse/cancel/GOAWAY/close contracts and a long-run regression are green; closes #222.",
      "dependsOn": [
        "H2C"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Client/",
        "packages/transport-leanin/check/",
        "AGENTS.md",
        "README.md",
        "packages/transport-leanin/README.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Edits H2 client state and check contracts; C3 follows on shared client paths by dependency order; preserve stream/cancel/close/GOAWAY semantics and existing contracts.",
      "evidence": [
        "long-run steady-state H2 client throughput/Ir/RSS regression shows bounded handle table and no quadratic array copy across buffered and openStream paths",
        "handle-reuse/cancel/GOAWAY/close/stream-handle-release contracts and existing client suites green; reference/client paired evidence recorded"
      ],
      "commit": "transport-leanin: bound H2 client stream handle table"
    },
    {
      "id": "C2",
      "title": "H1 client single-pass byte-oriented response-head parsing (#223)",
      "outcome": "H1 client response-head processing parses the head once (or uses a conservative equivalent with full error parity), replaces repeated findHeadEnd/splitCrlf/hasBareLf/isCrlfAt rescans and ByteArray.toList/String.ofList conversions with a single-pass byte-oriented parser using byte validators/String.ofByteArray, preserves 1xx/101/malformed/incomplete/split-read error precedence, and records Ir/req/allocation/throughput evidence; closes #223.",
      "dependsOn": [
        "H1C"
      ],
      "ownedPaths": [
        "Http/Engine.lean",
        "Http/Wire/Body.lean",
        "Http/H1.lean",
        "Http/Value.lean",
        "tests/engine/",
        "tests/client/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Reuses H1C byte/ASCII helpers; touches Http client response parsing and engine/client tests; C3 follows on client runtime by dependency order.",
      "evidence": [
        "one authoritative response-head parse per response or contract-equivalent gate; existing engine/client/H1 response-head error parity and split-read/1xx/101/malformed contracts green",
        "Ir/req, allocation, and paired throughput rows recorded; no protocol/error precedence regression"
      ],
      "commit": "http: parse H1 client response heads once with byte-oriented scans"
    },
    {
      "id": "C3",
      "title": "Client owner-lane/runtime overhead reduction and client I/O fast paths",
      "outcome": "H1Pool/H2Connection/Facade/Backend/Runtime client paths remove avoidable per-request fresh Stop/Join/Cancel/runPinnedOn wrappers, cache origin/backend/checkUsable work, and adopt available LeanIn v0.29 owner-lane/no-controls/direct receive-send primitives where applicable; long-run/paired client Ir/throughput rows are recorded; remaining LeanIn asks (general zero-allocation Pinned.liftIO, direct owner-lane client I/O, OwnerToken/mark_mt) are documented and reported; client contracts and full gate stay green.",
      "dependsOn": [
        "H2C",
        "C1",
        "C2",
        "P3",
        "L306"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Client/",
        "packages/transport-leanin/check/",
        "packages/transport-leanin/README.md",
        "AGENTS.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "C1 -> P3 -> C3 serialize shared client state/runtime paths; C2 precedes for H1 response cost; C3 may adopt v0.29.2/v0.29.3 receive/send primitives and records remaining LeanIn asks.",
      "evidence": [
        "per-request Stop/Join/Cancel/Pinned/owner-check counts and Ir reduced with client contracts/paired measurements recorded; no correctness/backpressure/cancel regression",
        "remaining runtime overhead classified with exact LeanIn API asks reported to LeanIn; client full gate green"
      ],
      "commit": "transport-leanin: reduce client per-request owner-lane runtime overhead"
    },
    {
      "id": "B3",
      "title": "Matched-client apples-to-apples matrix and client-scaling driver measurement fixes (#221/#224)",
      "outcome": "Fixes the Lean client-scaling driver's O(n^2) latency-sample storage with an O(1) bounded sampler/histogram, honors --concurrency in profile mode, standardizes measure-window and total CPU/wall definitions across Lean/Node/hyper, and records worker/thread/connection/server construction on every client row; adds matched-worker client rows for Lean/Node/hyper against the same anchor server plus the load-generator ceiling, keeps client-vs-anchor separate from server-side h2load rows, labels unmatched rows diagnostic-only, updates docs/contracts preserving historical rows; closes #224 and #221.",
      "dependsOn": [
        "B1",
        "B2"
      ],
      "ownedPaths": [
        "bench/scripts/run-client-scaling.sh",
        "bench/scripts/client-scaling-leanin-driver.lean",
        "bench/scripts/run-client-perf.sh",
        "bench/scripts/client-perf-leanin-driver.lean",
        "bench/scripts/run-client-investigation.sh",
        "bench/scripts/client-investigation-leanin-driver.lean",
        "bench/contracts/client-scaling-shape.sh",
        "bench/contracts/client-perf-shape.sh",
        "bench/contracts/client-investigation-shape.sh",
        "bench/contracts/client-fastpath-shape.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/agents-inventory.sh",
        "bench/scripts/run-client-fastpath-ab.sh",
        "bench/anchor-node/",
        "bench/anchor-hyper/",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After B2 (client harness manifests); overlaps B2/B1 scripts, anchors, and docs; V owns final verification/performance record; historical rows preserved.",
      "evidence": [
        "driver latency sampler O(1) bounded and profile concurrency matches timing; client CPU/wall windows standardized and constructed from matched workers/connections with ceiling/disclosure recorded",
        "matched-client reference rows (Lean/Node/hyper at matched workers/threads/connections + load-generator ceiling) recorded and enforced by shape contracts; docs accurate/historical preserved"
      ],
      "commit": "bench: fix client-scaling driver measurement and record matched-client matrix"
    },
    {
      "id": "P1",
      "title": "H2 streaming response correctness: no lookahead, non-serializing inline streaming, bounded response writer, and trailers (#226)",
      "outcome": "H2 mailbox and inline response pumps emit each source piece immediately as non-final DATA and finish with an empty/END_STREAM chunk (no one-piece lookahead); inline dispatch does not serialize independent long-lived streaming streams and can observe downstream reset during a live response (or long-lived streaming explicitly uses a non-serializing dispatch while preserving the single-stream eager fast path); Http.H2.Server response writing is credit/queue-bounded so a slow or zero-window downstream cannot grow unsent response pending without bound and backpressure reaches the route; H2 response trailers are representable, encoded, validated after body, and delivered through route events; existing eager/attested, flow-control, reset/GOAWAY/stop/cancel/typed-failure, body-order/credit/failure contracts extended and green; no proxy route/product added; closes #226.",
      "dependsOn": [
        "H2R"
      ],
      "ownedPaths": [
        "Http/H2/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H2BodyOrderContract.lean",
        "packages/http-server-leanin/check/H2CallerOwnedServeContract.lean",
        "packages/http-server-leanin/check/H2CreditContract.lean",
        "packages/http-server-leanin/check/H2DispatchContract.lean",
        "packages/http-server-leanin/check/H2FailureContract.lean",
        "packages/http-server-leanin/check/H2InlineFastPathContract.lean",
        "packages/http-server-leanin/check/H2OutboundSeamContract.lean",
        "packages/http-server-leanin/check/H2Peer.lean",
        "packages/http-server-leanin/check/H2PinnedRawOpContract.lean",
        "packages/http-server-leanin/check/H2PrefaceContract.lean",
        "packages/http-server-leanin/check/H2ResetDrainContract.lean",
        "packages/http-server-leanin/check/H2SeamContract.lean",
        "packages/http-server-leanin/check/H2ServerCoreContract.lean",
        "packages/http-server-leanin/check/H2SharedServeContract.lean",
        "packages/http-server-leanin/check/contracts/H2PinnedRecvContract.lean",
        "tests/h2",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After H2R; edits H2.lean and H2 contracts before P2/H2A; H2A is preserved/unmerged and rebases after P1/P2; no proxy route/product.",
      "evidence": [
        "no-lookahead immediate DATA + final END_STREAM, concurrent inline streaming non-serialization/reset observation, zero-window bounded pending/backpressure, and response trailers wire/contract parity green",
        "existing H2 contracts and standard full gate green on final bytes; measured TTFB/inter-token/pending-bound evidence recorded"
      ],
      "commit": "http-server-leanin: fix H2 streaming response ordering, flow control, and trailers"
    },
    {
      "id": "P2",
      "title": "Server owner-lane streaming response sink primitive (#227)",
      "outcome": "Adds a general owner-lane streaming response sink/plan alongside the existing eager finite BodySource path, with committed/flushed head, backpressured ready/write pieces, end/trailers, and waitClosed/cancel observation; no blocking-pool thread pinned per idle/gated stream; H1/H2 routes use landed v0.29 owner-lane/stream-job primitives and propagate downstream cancel/reset/close to stop source/upstream work (H1 peer-close observation where available; remaining #302 public owner-lane readiness/peer-close asks reported separately); H1 chunked response trailers and request-trailer exposure (or explicit refusal) plus route contracts for >4 concurrent idle/gated streams, bounded memory/backpressure, eager vs gated behavior, cancellation, and no pool-thread pinning; preserves existing framing/status/header policy and routes; no proxy route/product added; closes #227.",
      "dependsOn": [
        "P1",
        "L306"
      ],
      "ownedPaths": [
        "Http/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/C6StreamingContract.lean",
        "packages/http-server-leanin/check/C12SseContract.lean",
        "packages/http-server-leanin/check/H1MachineContract.lean",
        "packages/http-server-leanin/check/H1PinnedBufferedGroupContract.lean",
        "packages/http-server-leanin/check/H1RouteFastPathContract.lean",
        "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
        "packages/http-server-leanin/check/H1SharedLoopContract.lean",
        "packages/http-server-leanin/check/H1SinglePinnedStreamingContract.lean",
        "packages/http-server-leanin/check/H1SingleQueuedContract.lean",
        "packages/http-server-leanin/check/H2BodyOrderContract.lean",
        "packages/http-server-leanin/check/H2CreditContract.lean",
        "packages/http-server-leanin/check/H2DispatchContract.lean",
        "packages/http-server-leanin/check/H2InlineFastPathContract.lean",
        "packages/http-server-leanin/check/H2ResetDrainContract.lean",
        "packages/http-server-leanin/check/ProxyStreamingSinkContract.lean",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After P1; edits Server.lean/H2.lean before H1P/H2A; H1P/H2A preserved branches rebase after P1/P2; no proxy route/product; #302/#298 remaining LeanIn asks stay tracked separately.",
      "evidence": [
        "N>4 concurrent idle/gated streams on H1/H2 routes receive first data without blocking-pool starvation; eager/attested and finite paths unchanged; downstream cancel/reset/stop propagates and bounded backpressure/memory contracts green",
        "H1/H2 route contracts, new streaming sink contract, and standard full gate green on final bytes; measured callgrind/lock/wake and concurrency evidence recorded"
      ],
      "commit": "http-server-leanin: add owner-lane streaming response sink primitive"
    },
    {
      "id": "P3",
      "title": "Client streaming head/trailer events and H1 incremental response (#228)",
      "outcome": "Client streaming event surface exposes response head before DATA, incremental DATA pieces, trailers, and end while preserving typed errors/deadlines/cancel/reuse/drain; H2 publishes early response head from Http.H2.Multiplexer and preserves trailers through H2Connection, pooled facade, and terminal response; H1 facade/pool exposes incremental response head+pieces (reusing Exchange.openStream/Stream.read? or pool carrier stream) with keep-alive reuse/close-on-abandon preservation and documents or implements request-body write-first/duplex limits; existing C1/C2 fixes and client profiles/pools preserved; loopback delayed-token SSE client tests cover head/pieces/trailers/cancel/reuse; public LeanIn #302 owner-lane client bridge remains separate; closes #228.",
      "dependsOn": [
        "C1",
        "C2",
        "P1",
        "P2",
        "B3",
        "L306"
      ],
      "ownedPaths": [
        "Http/Value.lean",
        "Http/Session.lean",
        "Http/Session/",
        "Http/H2/Multiplexer.lean",
        "packages/transport-leanin/TransportLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Client/",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/H2/",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check/",
        "tests/client/",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "Http/H2/Exchange.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After C1/C2 and before C3; overlaps shared client state/HTTP session paths by dependency order; public owner-lane Pinned client ops/bridge are #302 and not in scope.",
      "evidence": [
        "H2 streaming tests observe response head before first DATA and trailers at end; H1 facade/pool streaming tests observe head+pieces before end and preserve reuse/close-on-abandon; delayed-token SSE/cancel/deadline tests green",
        "existing client/HTTP contracts and full gate green on final bytes; paired/Ir evidence recorded without changing connection reuse or error semantics"
      ],
      "commit": "transport-leanin: expose client streaming head, trailers, and H1 incremental responses"
    },
    {
      "id": "P4",
      "title": "Streaming proxy primitives consumer fixture and benchmark rows (test-only) (#229)",
      "outcome": "Adds only a test/bench consumer fixture and benchmark rows under fixtures/proxy, tests/proxy, and bench/proxy that compose the public server streaming sink (P2) and client streaming exchange/events (P3) directly in application-shaped fixture code to pass through delayed-token SSE responses with little/no buffering; sc-http-lean adds no library bridge helper/contract, serveProxy route, routing/upstream-selection/hop-by-hop/SSE policy, or proxy config. Fixture assertions cover TTFB/inter-token/no lookahead, >4 concurrent long-lived streams, bounded memory/backpressure both ways, downstream cancel/upstream cancel, upstream reset/timeout/GOAWAY terminal mapping, headers/status/trailers, H1 request streaming/limits and H2 bodyful deterministic finite 502 refusal with bodyless control (no H2 downstream request-body streaming/duplex claim), connection reuse/drain; matched benchmark rows record per-token p50/p99, TTFB, streams/sec, concurrent streams, RSS, source pulls, client/server CPU across H1/H2 downstream/upstream cells with production Node/hyper comparisons separate; shape contract added; no proxy product route/policy shipped; closes #229.",
      "dependsOn": [
        "B3",
        "P2",
        "P3"
      ],
      "ownedPaths": [
        "fixtures/proxy/",
        "tests/proxy/",
        "bench/proxy/",
        "bench/scripts/run-proxy-streaming.sh",
        "bench/scripts/proxy-streaming-fixture.lean",
        "bench/scripts/proxy-upstream.mjs",
        "bench/contracts/proxy-streaming-shape.sh",
        "bench/lakefile.lean",
        "README.md",
        "AGENTS.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After B3/P2/P3; new fixture/bench paths only; fixture is a test-only application example consuming public primitives, not a library bridge API/contract, proxy route, or policy; V records final reference rows and docs.",
      "evidence": [
        "consumer fixture passes delayed-token SSE/no-lookahead/TTFB, >4 concurrent streams, bounded backpressure/memory, bidirectional cancel, upstream reset/timeout/GOAWAY, headers/status/trailers, H1 request streaming/limits and H2 bodyful 502/bodyless control, reuse/drain assertions on all four protocol cells",
        "matched fixture benchmark rows and shape contract green; full gate green on final bytes; no proxy route/policy/config added to the library"
      ],
      "commit": "tests/bench: add streaming proxy primitives consumer fixture and benchmark rows"
    },
    {
      "id": "W1",
      "title": "WebSocket client write admission and close-while-read fixes (#230/#231)",
      "outcome": "Fixes current WebSocketLeanin defects while preserving its public API: concurrent sendText/sendBinary writers no longer fail fatally (single-writer bounded/ordered admission or typed non-fatal busy without failed-state/peer close); close while a read is active has deterministic close-while-read/closeTimeout behavior or a documented stop-then-close contract preserving stop/deadline no-byte-consumption, deferred pong, close echo once and peerCloseInfo; concurrent-writer and close/read contract coverage green.",
      "dependsOn": [
        "L300"
      ],
      "ownedPaths": [
        "packages/websocket-leanin/WebSocketLeanin.lean",
        "packages/websocket-leanin/WebSocketLeanin/",
        "packages/websocket-leanin/check/",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/README.md",
        "AGENTS.md",
        "README.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After L300 pin (L300 owns Socket.lean/package README pin paths); before W2/W3; preserve WebSocketLeanin public interface for nats-lean; no server route or NATS policy.",
      "evidence": [
        "4 concurrent writers x50 sends and parked-read close/closeTimeout contracts green with typed outcomes; existing websocket-leanin contracts and standard gate green on final bytes"
      ],
      "commit": "websocket-leanin: fix concurrent write admission and close-while-read"
    },
    {
      "id": "W2",
      "title": "Canonical neutral WebSocket session core and client consolidation (#232)",
      "outcome": "Extracts the pure Http.WebSocket.Session state machine and carrier seam (no LeanIn dependency in Http) and backs both websocket-leanin and websocket-std with one canonical client implementation behind their existing public APIs; removes duplicated client/control/close/socket-view logic; preserves codec/handshake/frame/message/stream/close/ping/deferred-pong/no-byte stop/deadline contracts and wss config; parity/contracts and standard gate green.",
      "dependsOn": [
        "W1"
      ],
      "ownedPaths": [
        "Http/WebSocket/",
        "packages/websocket-leanin/WebSocketLeanin.lean",
        "packages/websocket-leanin/WebSocketLeanin/",
        "packages/websocket-leanin/check/",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/README.md",
        "packages/websocket-std/WebSocketStd.lean",
        "packages/websocket-std/WebSocketStd/",
        "packages/websocket-std/check/",
        "packages/websocket-std/lakefile.lean",
        "packages/websocket-std/README.md",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After W1; before W3; overlaps WebSocket package/core paths by dependency order; Http stays free of LeanIn/TransportLeanin dependencies; preserve public APIs and existing contracts; no NATS policy.",
      "evidence": [
        "one canonical session implementation drives both client adapters; existing codec/handshake/socket-close/pong/stream contracts and websocket-std cases green; no duplicated client logic; standard gate green on final bytes"
      ],
      "commit": "http: extract canonical WebSocket session core and consolidate clients"
    },
    {
      "id": "W3",
      "title": "Long-lived multiplexed WebSocket primitives and nats-lean-shape fixture (#232)",
      "outcome": "Adds additive long-lived/multiplexed WebSocket client primitives on the canonical core: bounded single-writer send queue/batching/coalescing with control-frame priority and close fence, optional background pump/keepalive, zero-copy/slice + batch receive and retained-offset Socket view, fragmentation/bounds/config knobs, owner-lane/optional mailbox contract; existing ByteArray/WebSocketLeanin API retained; nats-lean-shape consumer fixture/bench (one owner loop, many subscriptions/messages, concurrent writers, delayed/coalesced/ping/close) and shape contract green; additive API proposals reviewed with nats-lean; no NATS protocol/reconnect/heartbeat policy.",
      "dependsOn": [
        "W2"
      ],
      "ownedPaths": [
        "Http/WebSocket/",
        "packages/websocket-leanin/WebSocketLeanin.lean",
        "packages/websocket-leanin/WebSocketLeanin/",
        "packages/websocket-leanin/check/",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-std/WebSocketStd/",
        "packages/websocket-std/check/",
        "packages/websocket-std/lakefile.lean",
        "tests/websocket/",
        "bench/scripts/run-websocket-client-bench.sh",
        "bench/scripts/websocket-client-fixture.lean",
        "bench/contracts/websocket-client-shape.sh",
        "README.md",
        "AGENTS.md",
        "packages/websocket-leanin/README.md",
        "docs/PERFORMANCE.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After W2; overlaps shared WebSocket package/core paths by dependency order; additive only, preserve current APIs and nats-lean compatibility; no server route or NATS policy.",
      "evidence": [
        "nats-lean-shape fixture/bench green: concurrent writers queued/ordered/coalesced, long-lived multiplexed messages/streams, ping/close/timeout, slice/batch receive, bounded memory/backpressure; existing contracts, shape contract and standard gate green on final bytes"
      ],
      "commit": "websocket: add long-lived multiplexed client primitives and fixture"
    },
    {
      "id": "L306",
      "title": "Pin and adopt LeanIn v0.30.0 owner-lane readiness, client streaming, per-carrier ownership, and StreamJob (#303/#304/#305/#298; PR #306)",
      "outcome": "LeanIn v0.30.0 is published (tag `v0.30.0` on merge `6d07ef3f43296b257f7798846d05a051069c976c`, PR #306 merged, release `7f0d949`): v0.29.3 #300 plus #303 owner-lane readiness/select (`PinnedConn.readEvent`/`state`, `PinnedConnState.writeShutdown`), #304 public Pinned owner-lane client streaming exchange (`Pinned.liftIO`/`Pinned.awaitTask`, PinnedClient stream/session/body sources), #305 per-carrier client actor/session ownership and chosen-worker stream jobs, and #298 bounded native `LeanIn.Runtime.StreamJob` queue. Pins v0.30.0 across all LeanIn surfaces with rev/tag read-back and unchanged sc_tls; audits the new public APIs and StreamJob/readEvent/writeShutdown/client-streaming/per-carrier seams, records limits (no timing/weak-memory claims; mailbox targeted-wake/StreamMailbox residual deferred; #302 general client gap next; FUSE #308 separate 0.31.0); updates current-pin docs/comments/shapes preserving historical rows; runs focused readiness/StreamJob/client-streaming contracts, standard full gate, and #217/idle-peer EOF checks; no HTTP route feature adoption beyond auditable seams.",
      "dependsOn": [
        "L300"
      ],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md",
        "bench/lakefile.lean",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "After L300 pin; overlaps pin manifests/current-pin docs with L300/P1/B3/W1/V; preserve historical rows and reconcile at replay; P2/P3/C3 depend on L306 for v0.30.0 APIs; no HTTP route feature adoption beyond audit.",
      "evidence": [
        "LeanIn v0.30.0 tag pinned with materialized rev/tag read-back across all manifests; sc_tls unchanged; #303/#304/#305/#298 APIs and limits audited and recorded; current-pin docs/comments/shapes reconciled preserving history",
        "focused readiness/StreamJob/client-streaming/per-carrier contracts, standard full gate, #217 stress and idle-peer EOF checks, and pin/shape/treefmt checks green on final bytes"
      ],
      "commit": "deps: pin LeanIn v0.30.0 and audit owner-lane readiness, client streaming, per-carrier ownership, and StreamJob"
    },
    {
      "id": "V",
      "title": "v0.27.0 final verification and matched-thread reference performance record",
      "outcome": "After all items land, runs the standard full gate (root build/checks/conformance suite), relevant package/route/H1/H2/LeanIn/pin contracts, import closure, docs/shape/inventory contracts, and treefmt on final bytes; runs the reference gcloud instance (c4-highcpu-8 spot in europe-west9-a or documented equivalent) with matched-thread serving rows, queued/lane distribution, lock/wake counts, and focused H1/H2/client rows; records exact code state, LeanIn pin, host/construction/commands, medians, max latency, and limitations; updates docs/PERFORMANCE.md, H1-VERIFICATION, AGENTS/README/package READMEs preserving historical rows/annotations; closes performance trackers when acceptance holds and records remaining open issues; leaves tag/PR-ready release decision to the conductor. Mailbox route adoption and speedups are recorded as deferred to the #298 follow-up; existing merged mailbox behavior is preserved.",
      "dependsOn": [
        "H1C",
        "H2C",
        "B1",
        "B2",
        "B3",
        "C1",
        "C2",
        "C3",
        "E1",
        "L29",
        "L295",
        "L297",
        "L300",
        "L306",
        "H1P",
        "H1Q",
        "H2R",
        "H2A",
        "P1",
        "P2",
        "P3",
        "P4",
        "W1",
        "W2",
        "W3",
        "L315"
      ],
      "ownedPaths": [
        "docs/PERFORMANCE.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/route-matrix-shape.sh",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Final verification after all items; owns final PERFORMANCE/AGENTS/README and doc-shape contracts, advisory with earlier B1/L29 doc edits; historical rows preserved.",
      "evidence": [
        "final standard full gate, relevant contracts/pin checks/import closure/doc-shape/inventory/treefmt green on exact final bytes with commands/host/construction recorded",
        "matched-thread reference rows (worker/thread counts, max latency, queued distribution, lock/wake counts) recorded and are the only accepted Node/hyper comparison; unmatched-thread rows labelled diagnostic-only; docs accurate/historical preserved; issue closures/dispositions recorded",
        "mailbox route adoption/speedups recorded as deferred (#298 option 2+1 / scope ruling) with existing merged mailbox rows preserved"
      ],
      "commit": "docs: record v0.27.0 final verification and reference rows"
    },
    {
      "id": "L315",
      "title": "Pre-release pin and audit of LeanIn v0.34.0 and removal of P2 Pinned.finally teardown workaround",
      "outcome": "Before v0.27.0/V, pin LeanIn v0.34.0 (tag v0.34.0 on merge 49e73fd50da0d53ab2f9dbf07b659b24ef84397d, PR #324 merged, release cdde2d77, commit date 2026-12-23T17:22:21+01:00) across all LeanIn surfaces with tag/rev read-back and unchanged sc_tls; adopt the upstream #315 Pinned.finally owner-stop teardown fix in P2's streaming teardown and remove the inline PinnedConn.awaitLeaf workaround; audit the v0.31-v0.34 landed contents (#316/#317/#298/#302/#311/#322/#323) for compatibility and record docs/shape impacts; re-run stop-drain/closed-cause and streaming sink/route contracts, standard full gate, #217/idle-EOF, and pin/shape/doc/treefmt checks; update current-pin docs/comments/shapes preserving historical rows. Required release gate before V: V depends on L315.",
      "dependsOn": [
        "P2",
        "H1Q",
        "L306"
      ],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "bench/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "tests/proxy/lakefile.lean",
        "tests/proxy/lake-manifest.json",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/check/ProxyStreamingSinkContract.lean",
        "packages/http-server-leanin/check/H1FastPathAdoptionContract.lean",
        "packages/transport-leanin/check/ClientRuntimeOverheadEvidence.md",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "AGENTS.md",
        "README.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/agents-inventory.sh",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/route-matrix-shape.sh",
        "bench/contracts/h1-verification-shape.sh",
        "docs/PERFORMANCE.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "packages/websocket-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "overlap": "advisory",
      "overlapNote": "Pre-release gate before V (V depends on L315): after P2/H1Q/L306; v0.34.0 is published at 49e73fd5; preserve historical docs/shapes and remove only the P2 workaround once upstream #315 is verified; V must re-verify/reference on the bumped collector.",
      "evidence": [
        "LeanIn v0.34.0 pinned with tag/rev read-back and sc_tls unchanged; P2 inline awaitLeaf workaround removed and stop-drain/closed-cause contracts green against upstream Pinned.finally fix (#315, SC7 red-base/green-fix); v0.31-v0.34 API/docs audit recorded",
        "standard full gate, #217/idle-EOF, pin/shape/doc/treefmt checks green on final bytes"
      ],
      "commit": "deps: pin LeanIn v0.34.0, adopt #315 teardown fix, and audit v0.31-v0.34"
    }
  ]
}
```

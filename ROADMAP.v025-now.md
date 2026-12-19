# v0.25.0 now wave: H1 performance, outbound LaneHandoff, client facade

This wave takes the `now`-labelled work left after v0.24.0: the H1 performance
investigation and its fix slices, the remaining outbound LaneHandoff crossing, the H2
serving variants/benchmark arms, and the client facade split into stream policy,
negotiation, pure client policy, LeanIn per-worker Client/OriginPool/standalone, TransportStd
standalone support, request signing, and client verification. It also adds a reusable
Gavin-shape/callgrind verification fixture, upgrades to LeanIn v0.25.0 (a blocking item), and
runs the final measurement pass on the merged collector. The full client design is recorded
in the run-state scratch doc `design-per-worker-client.md` (decisions S1-S29); this roadmap
implements those decisions.

## Decisions

- The H1 A/B showed the old-codec H1-compat route on the current runtime still costs
  ~238.6k Ir/req versus 48.4k for the old LeanIn `554e3b0` server; the runtime/delivery
  path dominates, while the H1 parser/encoder/header layer is a secondary independent
  improvement. Both land here; the single-owner raw/VM fast-path and P252 adoptions are
  folded into U25 (LeanIn v0.25.0 upgrade), which is blocked on the upstream tag/release.
- H1 codec slices stay on the existing String `RequestHead`/`Header` types; a slice-backed
  representation change is not part of this wave. `Header.nameEq` (C1, `Http/Value.lean`)
  lands first because `Http/H1.lean` and the shared server depend on that module; C2/C3
  then edit disjoint regions of `Http/H1.lean` concurrently. S1/S2 depend on C2/C3 because
  `Server.lean` imports `Http.H1`; S1 precedes S2 because both own `Server.lean`.
- The compatibility H1 driver (S3) owns its own file and runs in parallel. The shared
  `Http/Session` modules depend on `Http/Value.lean`, so F1 follows C1; F1 and F2 produce
  inputs for F3A/F4. U25 (LeanIn v0.25.0 upgrade) depends on C2/C3/S1/S2/S3 and is the
  blocking item for the LeanIn client implementation F3B/F3V; the DAG grinds to a halt at
  U25 if the upstream v0.25.0 tag is not available yet.
- #121 is brought in for the remaining outbound `CommandMailbox` wake design; the dispatch
  mailbox pool already landed in W13 on `Mpsc + SharedWake`, and the earlier outbound Mpsc
  swap was measured and reverted. #153 shares `TransportLeanin/H2/Outbound.lean` with #121;
  their overlap is advisory and re-gated at acceptance.
- #128 is split into #153 (stream/session policy), #154 (negotiation seam, done), and the
  design-driven slices now tracked as #165 F3A (pure Client config/request/defaults-profile/
  header policy, depends F1/F2), #156 F4 (signer per attempt/hop, depends F1/F3A), #166 F3B
  (LeanIn per-worker Client/OriginPool/standalone/lifecycle, depends F1/F2/F3A/F4/U25), #167
  F3T (TransportStd standalone-shaped client, depends F2/F3A/F4), #168 F3V (loopback
  verification contracts and post-implementation benchmark, depends F3A/F3B/F3T/F4), and
  #169 U25 (pin LeanIn v0.25.0 and adopt P252/F246 fast paths, depends C2/C3/S1/S2/S3 and
  externally blocked on the v0.25.0 tag). Public Subclient is dropped; Client is program-
  level/closeable with per-worker internal connections, standalone constructor is a
  worker-bound pinned connection, TransportStd remains standalone-shaped. WebSocket facade,
  cookies/compression, actual h3 transport and the GraphQL/OpenAPI clients remain non-goals.
- F2 owns the reader-facing documentation for its public protocol/negotiation surface
  (  `README.md`, the transport-std and transport-leanin READMEs, and `AGENTS.md`); those
  surfaces are shared with the later docs of F3A/F3B/F3T/F4/F3V/U25/V1, which land on top
  after F2. The
  amendment adding them to F2's owned paths records the wiki-stage decision that an item
  introducing a public module/field/check must be able to repair every page asserting the
  old contract.
- #103 is pulled into this wave as H2S (an h2-shared/non-dispatched serving variant:
  p-carrier accept, each accepted connection handled by one owner worker inline, plus the
  caller-owned/shared entry the runtime supports), and its benchmarking half is split to
  H2B (#159, the multi-worker h2-inline / h2-shared bench arm and serving-matrix contracts).
  H2S follows S2 for the shared Server interface it imports; H2B follows H2S for the route
  it benchmarks. Shared README/AGENTS/bench-script surfaces are advisory overlaps, not
  consumption edges; F2/F4 client work and B1's H1 fixture are not dependencies of H2S/H2B.
- S3 owns `packages/http-server-leanin/lakefile.lean` for its new check-target registration
 (the same additive target surface S1/S2/H2S use), and the reader-facing check inventory in
 `packages/http-server-leanin/README.md` and `AGENTS.md`; those docs are shared with the
 later F3/F4/H2S/H2B/V1 entries, which land on top after S3. The user-approved option A
 narrows S3's RawCell claim to no increase at 1.00/request while retaining the measured
 232.8k -> 160.2k Ir/req, `Std_Mutex_new` 28.55 -> 11.24 and `lean_st_mk_ref` 30.55 ->
 12.24 drops; the revision log records this as `#user`.
- L1 owns the outbound mailbox wake code and contract plus the reader-facing and inventory
 surfaces its wiki stage needed to keep the change truthful: `AGENTS.md`,
 `packages/transport-leanin/README.md`, `README.md`, `docs/PERFORMANCE.md`,
 `bench/contracts/agents-inventory.sh`, the three standalone contract header commands
 (`ConnectPlacementContract`, `ConnectWakeKeyContract`, `OutboundPinnedRecvContract`), and
 `tests/suite/TracePair.lean` comments; later docs/AGENTS/PERFORMANCE entries (F3/F4/V1)
 land after L1, and V1 owns further performance-doc section assertions.
- S1 owns the package README and AGENTS check-inventory updates for its new
 `H1SharedFastPathContract` target alongside the shared lakefile target registration; those
 docs are shared additively with later S2/H2S/client/V1 entries and were granted at the S1
 wiki stage. S1's boundary ownership amendment adds those two paths.
- S2 owns the package README and AGENTS check-inventory updates for its new
 `H1SharedLoopContract` target alongside the shared lakefile target registration; both doc
 paths were granted before dispatch from the S1 wiki-stage lesson, and later S2/H2S/client/V1
 doc entries land additively.
- F1 owns the reader-facing README/AGENTS and transport-leanin README updates for the
 unified stream policy, owner-lane pool lifecycle and ClientStreamPolicyContract inventory
 alongside its code paths; those docs are shared additively with L1 and later client/V1
 entries. F1 also owns the H2/Pool docstring correction; its boundary amendment adds the
 three doc paths.
- F3A owns `tests/client/` for its pure client-core contract
 `tests/client/ClientCoreContract.lean` in addition to the core client modules and shared
 README/AGENTS docs; the test path was granted during the item before completion.
- F4 owns `tests/client/` for its signer contract alongside `Http/Client/Signer.lean`,
  `Http/Session.lean` and the shared README/AGENTS docs; at implementation the conductor
  also granted `Http/Client.lean` (one-line re-export), `tests/session/Check.lean` and
  `tests/suite/EngineCases.lean` (minimal `.signer` exhaustive-match arms); `Transport.lean`
  stays unchanged with stream signer failures mapped to `StreamPolicyFailure`.
- F3T owns the TransportStd package README and root README/AGENTS updates for the new
 public `TransportStd.Client` standalone shape and `ClientStandaloneContract` inventory;
 those root docs are shared additively with later client/V1 entries and were granted at
 the F3T wiki stage.
- H2B owns the minimal current-arm/carrier description correction in `docs/PERFORMANCE.md`
 after the 20-arm matrix (granted during review, historical measurements preserved) plus
 the bench mode/matrix/contract and AGENTS inventory changes; V1 remains owner of final
 post-merge measured rows and new-section assertions.
- LeanIn v0.26.0 is tagged on `8e75510` (release `df967f3`): includes P259 public
  `Runtime.servePinned` (caller-owned pinned serve entry) and D254 `serveSingleOwner` docs
  clarification plus A255/L256/R248. U26 (#183) pins v0.26.0 and refreshes stale
  current-pin docs (#181); its wiki stage also repaired the pre-existing
  `ClientStreamPolicyContract` LaneHandoff command across the contract header comment
  (granted) and `bench/contracts/agents-inventory.sh` (granted), preserving contract rows.
  H2C (#179) implements the caller-owned/shared HTTP/2 route on `Runtime.servePinned` and
  depends H2S/U26. V1 joins both items.
- F3V owns the two independent loopback verification contracts, the client-facade benchmark
 contract, `docs/PERFORMANCE.md` and `AGENTS.md`; its terminal wiki stage also updated
 `bench/contracts/agents-inventory.sh` (LaneHandoff count 6->7 and the new command guard) and
 the three READMEs (`README.md`, `packages/transport-leanin/README.md`,
 `packages/transport-std/README.md`) for verification suite/benchmark inventory, all granted
 and recorded in this revision.
- V1 owns `docs/PERFORMANCE.md`, `AGENTS.md`, `bench/contracts/performance-doc-shape.sh`,
 and (granted before dispatch) `bench/scripts/H1-VERIFICATION.md` plus
 `bench/contracts/h1-verification-shape.sh` so it can record the final measured H1 rows
 deferred by S2/U25/B1 and the client/client-facade verification rows after all items land.
- B2 (#190) is added before the v0.25.0 release: the previous 20-arm canonical rows used
  `-n 10000 -c 4` in 3 rounds, giving 30-170 ms runs for the fastest arms and 5-15% repeat
  drift. B2 builds the focused `h1-shared-n` / `h2-shared-n` long-duration warmup harness
  (n in {1,2,4,8}; record actual CPU topology instead of hardcoding the observed
  `nproc=7`), and the corrected reference baseline will be recorded in
  `docs/PERFORMANCE.md` before v0.25.0 is tagged. Scope clarification during execution:
  `h1-shared-n` must be a real N-worker shared-port route, so B2 also adds the adapter
  multi-carrier shared H1 route over LeanIn `Runtime.serveGroupCarriersShared` (group
  bind/fanout across p carrier loops, SharedHandler bodies on the shared inject, no
  per-connection pinned delivery, preserving existing single-loop `serveShared` and its
  containment behavior) and a loopback route/contract, and the focused bench arm exercises
  it. `h2-shared-n` route naming/coverage (`serveH2Inline` group shape vs `serveH2Shared`
  caller loop) is resolved honestly. B2 does not optimize serving hot paths; those wait
  for the next release after the baseline.
- B3 (#192) follows B2: adds the second carrier-group H1 shape, **owner-pinned buffered**
  (group bind/fanout across p carriers; each accepted connection's body, request parsing,
  handler and response stay on the accepting carrier's owner lane; no shared inject/migration;
  buffered fast path; existing caller-loop `serveShared` and pinned streaming `serve`/
  `serveUpgrade` preserved), a loopback route/contract proving shared port/owner affinity/
  no-migration/p=1/p>1/failure containment, and the shape-1 focused bench arm for n in
  {1,2,4,8}. Reader-facing docs get the route vocabulary and two-shape comparison table.
- Serving-route vocabulary for B2/B3 and reader-facing docs: **topology** = single |
  carrier-group; **placement** = pinned (connection stays on the accepting worker) |
  queued (accepted connection body goes to the shared work pool; "queued" replaces
  "shared-inject"/"shared queue" as a placement term); **handler contract** = streaming |
  buffered; **protocol** = h1 | h2; plus worker/accept count n. For **carrier-group**
  shapes, `n` means both workers and acceptors: there is one acceptor on each worker/carrier
  (`n` workers = `n` accept loops/carriers). For **single** shapes, there is one acceptor
  and the worker count is stated explicitly, including whether the acceptor is itself one
  of the pool workers. Existing identifiers (`serveShared`, `serveSharedGroup`,
  `serveH2Shared`, `SharedHandler`) keep their names where needed but are defined through
  this model; reader-facing prose and new route/arm names should prefer the queued/buffered
  terms and must not use bare "shared" for placement.
- B4 (#193) follows B3: closes the remaining sensible H1 shape, single-acceptor **queued
  buffered** (one caller-owned accept loop queues accepted connection bodies to a shared
  work pool of n workers; acceptor participation/inclusion vs dedicated acceptor stated
  explicitly and safely; existing `serveShared`/B2/B3 routes preserved), with loopback
  contract, focused arm, and route-matrix docs. H2 queued connection-level and H2 buffered
  remain intentionally out of the target matrix; dispatch/mailbox stays deprioritized.
- B5 (#194) follows B4: closes the last core H1 matrix cell, single-acceptor **pinned
  streaming** (one caller-owned accept loop/owner lane; connection body, request parsing,
  streaming `PinnedHandler`-equivalent handler and streamed response stay on the owner lane;
  no queued/carrier-group handoff; compatibility `StdHandler`/`Compat` routes preserved),
  with loopback contract, focused arm, and route-matrix docs.
- Gate and verification use the repository's full gate plus the old-shape/callgrind fixture
  (#150); the final verification item (#151) records the measured rows and updates the
  performance record after all code items land.

## Not in this wave

- **U25 / #152 / #160 are not deferred:** LeanIn **v0.25.0 is now tagged** on merge
  commit `b79cb0d` (release commit `ddc9463`, including #243/#244/#249/#246/#251/#252).
  U25 remains dependency-blocked on S2 (#148) landing and dispatches once S2 merges; F3B
  (#166) and F3V (#168) depend on U25 and wait. U25 adopts `leanin#252`/P252,
  `leanin#246`/#152 and `leanin#251`/#160 together.
- **#58** (awaiting a use case) and **#70** (provisioning decision) remain `later`.
- No HTTP/3 transport implementation; the protocol preference reserves the seam.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "F2 added public Http.Protocol, adapter Negotiation/Config.protocol and ProtocolNegotiationContract; the wiki stage identified README.md, both package READMEs and AGENTS.md as reader-facing surfaces for this item, and later items F3/F4/V1 land their docs after F2.",
      "changes": [
        {
          "item": "F2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/Protocol.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Negotiation.lean",
            "packages/transport-std/TransportStd/Config.lean",
            "packages/transport-std/TransportStd/Negotiation.lean",
            "packages/transport-std/check/ProtocolNegotiationContract.lean"
          ],
          "to": [
            "Http/Protocol.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Negotiation.lean",
            "packages/transport-std/TransportStd/Config.lean",
            "packages/transport-std/TransportStd/Negotiation.lean",
            "packages/transport-std/check/ProtocolNegotiationContract.lean",
            "README.md",
            "packages/transport-std/README.md",
            "packages/transport-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "S3 needed packages/http-server-leanin/lakefile.lean to register the H1CompatFastPathContract check target and packages/http-server-leanin/README.md + AGENTS.md to document it; S1/S2 need the same lakefile path for their new check contracts.",
      "changes": [
        {
          "item": "S3",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/check/H1CompatFastPathContract.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/check/H1CompatFastPathContract.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "S1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedFastPathContract.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
            "packages/http-server-leanin/lakefile.lean"
          ],
          "basis": "boundary"
        },
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedLoopContract.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedLoopContract.lean",
            "packages/http-server-leanin/lakefile.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#user",
      "reason": "User approved S3 option A: narrow the RawCell sub-claim to no increase at 1.00/request (base 1.00, final 1.00) while retaining the measured 232.8k->160.2k Ir/req, Std_Mutex_new 28.55->11.24 and lean_st_mk_ref 30.55->12.24 drops.",
      "changes": [
        {
          "item": "S3",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "H1-compat 200-request callgrind total and small-object/mutex counts drop from 238.6k Ir/req",
            "C10/C11/H1Machine/StdHandler/Compat checks, conformance suite and full gate green"
          ],
          "to": [
            "H1-compat 200-request callgrind total and small-object/mutex counts drop from 238.6k Ir/req; RawCell stays 1.00/request (user-approved Option A narrowing)",
            "C10/C11/H1Machine/StdHandler/Compat checks, conformance suite and full gate green"
          ]
        },
        {
          "item": "S3",
          "field": "outcome",
          "kind": "criterion",
          "from": "HttpServerLeanin.H1.serveConnFrom runs as a compiled async def/machine loop and per-request VM writer/body-reader IO.Ref/Std.Mutex/RawCell allocations drop, preserving the pinned v0.9.2 compatibility policy; C10/C11/H1Machine/StdHandler/Compat checks, conformance suite and full gate green; callgrind H1-compat cost/alloc/mutex counts drop; #149 closes.",
          "to": "HttpServerLeanin.H1.serveConnFrom runs as a compiled async def/machine loop and per-request VM writer/body-reader IO.Ref/Std.Mutex allocations drop, with the per-request VM.runAsync RawCell allocation held at no increase (1.00/request; user-approved Option A narrowing), preserving the pinned v0.9.2 compatibility policy; C10/C11/H1Machine/StdHandler/Compat checks, conformance suite and full gate green; callgrind H1-compat cost/alloc/mutex counts drop; #149 closes."
        }
      ]
    },
    {
      "revision": 5,
      "source": "#proposal",
      "reason": "L1's wiki stage required reader-facing documentation, inventory and contract-header updates for the outbound CommandMailbox LaneHandoff wake change; conductor granted those paths during the item.",
      "changes": [
        {
          "item": "L1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/check/H2OutboundLaneHandoffContract.lean",
            "docs/PERFORMANCE.md"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/check/H2OutboundLaneHandoffContract.lean",
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "packages/transport-leanin/README.md",
            "bench/contracts/agents-inventory.sh",
            "packages/transport-leanin/check/contracts/ConnectPlacementContract.lean",
            "packages/transport-leanin/check/contracts/ConnectWakeKeyContract.lean",
            "packages/transport-leanin/check/contracts/OutboundPinnedRecvContract.lean",
            "README.md",
            "tests/suite/TracePair.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 6,
      "source": "#proposal",
      "reason": "S1's wiki stage required the new H1SharedFastPathContract check target in the package README and AGENTS check inventories/build blocks; conductor granted both doc paths.",
      "changes": [
        {
          "item": "S1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
            "packages/http-server-leanin/lakefile.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 7,
      "source": "#proposal",
      "reason": "S2 registers a new H1SharedLoopContract check target and needs the package README and AGENTS check-inventory/build-block entries; grant both proactively before dispatch per the S1 wiki-stage lesson.",
      "changes": [
        {
          "item": "S2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedLoopContract.lean",
            "packages/http-server-leanin/lakefile.lean"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check/H1SharedLoopContract.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 8,
      "source": "#proposal",
      "reason": "F1's wiki stage required README.md, packages/transport-leanin/README.md and AGENTS.md for the unified stream policy/owner-lane pool/ClientStreamPolicyContract inventory; conductor granted these doc paths.",
      "changes": [
        {
          "item": "F1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/Session.lean",
            "Http/Session/Transport.lean",
            "Http/Session/Pool.lean",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
            "packages/transport-leanin/check/ClientStreamPolicyContract.lean"
          ],
          "to": [
            "Http/Session.lean",
            "Http/Session/Transport.lean",
            "Http/Session/Pool.lean",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
            "packages/transport-leanin/check/ClientStreamPolicyContract.lean",
            "README.md",
            "packages/transport-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 9,
      "source": "#proposal",
      "reason": "F3A's pure core contract needs tests/client/ for tests/client/ClientCoreContract.lean; conductor granted the new test path before completion.",
      "changes": [
        {
          "item": "F3A",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Http/Client.lean",
            "Http/Client/Config.lean",
            "Http/Client/Profile.lean",
            "Http/Client/HeaderPolicy.lean",
            "Http/Client/Request.lean",
            "README.md",
            "AGENTS.md"
          ],
          "to": [
            "Http/Client.lean",
            "Http/Client/Config.lean",
            "Http/Client/Profile.lean",
            "Http/Client/HeaderPolicy.lean",
            "Http/Client/Request.lean",
            "README.md",
            "AGENTS.md",
            "tests/client"
          ]
        }
      ]
    },
    {
      "revision": 10,
      "source": "#proposal",
      "reason": "F4 needs a pure signer contract path under the existing tests/client/ area; grant tests/client/ proactively before dispatch (F3A landed first and owns the area).",
      "changes": [
        {
          "item": "F4",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/Client/Signer.lean",
            "Http/Session.lean",
            "README.md",
            "AGENTS.md"
          ],
          "to": [
            "Http/Client/Signer.lean",
            "Http/Session.lean",
            "README.md",
            "AGENTS.md",
            "tests/client"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 11,
      "source": "#user",
      "reason": "LeanIn v0.25.0 is tagged on b79cb0d (release ddc9463, PR #245 merged) and S2 has landed; U25's external prerequisite is satisfied and dispatchable.",
      "changes": [
        {
          "item": "U25",
          "field": "outcome",
          "kind": "criterion",
          "from": "Prerequisite: LeanIn v0.25.0 tag/release exists (currently release/0.25.0 PR #245 draft; if absent item is blocked and DAG waits). Pin all LeanIn surfaces to v0.25.0 with rev read-back; adopt public P252 pinned entry (leanin#252) for client streaming, F246 single-owner raw fast path (#152/leanin#246) and VM no-scope/single-owner fast path (#160/leanin#251) in H1 paths with re-measurement using #150 fixture, and Async.currentOwnerLane?/leanin#249 where needed; update docs/PERFORMANCE.md, READMEs and AGENTS check inventory; full gate green; closes #152, #160, #169.",
          "to": "Prerequisite satisfied: LeanIn v0.25.0 is tagged on merge commit b79cb0d (release commit ddc9463, PR #245 merged, including #243/#244/#249/#246/#251/#252). Pin all LeanIn surfaces to v0.25.0 with rev read-back; adopt public P252 pinned entry (leanin#252) for client streaming, F246 single-owner raw fast path (#152/leanin#246) and VM no-scope/single-owner fast path (#160/leanin#251) in H1 paths with re-measurement using #150 fixture, and Async.currentOwnerLane?/leanin#249 where needed; update docs/PERFORMANCE.md, READMEs and AGENTS check inventory; full gate green; closes #152, #160, #169."
        }
      ]
    },
    {
      "revision": 12,
      "source": "#proposal",
      "reason": "F4 required minimal exhaustive-match arms for the new Session.Failure.signer in two test files and a one-line Http.Client.Signer import in Http/Client.lean; conductor granted those paths during the item.",
      "changes": [
        {
          "item": "F4",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "Http/Client/Signer.lean",
            "Http/Session.lean",
            "README.md",
            "AGENTS.md",
            "tests/client"
          ],
          "to": [
            "Http/Client/Signer.lean",
            "Http/Client.lean",
            "Http/Session.lean",
            "tests/session/Check.lean",
            "tests/suite/EngineCases.lean",
            "tests/client",
            "README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 13,
      "source": "#proposal",
      "reason": "F3T's wiki stage required root README.md (TransportStd.Client overview bullet) and AGENTS.md (ClientStandaloneContract inventory and run command); conductor granted both.",
      "changes": [
        {
          "item": "F3T",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-std/TransportStd/Client.lean",
            "packages/transport-std/TransportStd/Pool.lean",
            "packages/transport-std/check/ClientStandaloneContract.lean",
            "packages/transport-std/README.md"
          ],
          "to": [
            "packages/transport-std/TransportStd/Client.lean",
            "packages/transport-std/TransportStd/Pool.lean",
            "packages/transport-std/check/ClientStandaloneContract.lean",
            "packages/transport-std/README.md",
            "README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 14,
      "source": "#proposal",
      "reason": "H2B's wiki/review required correcting stale current-arm/carrier descriptions in docs/PERFORMANCE.md after the 20-arm matrix; conductor granted the minimal correction preserving historical measurements.",
      "changes": [
        {
          "item": "H2B",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "bench/ServeBench.lean",
            "bench/scripts",
            "bench/contracts/h2-serving-shape.sh",
            "bench/contracts/serving-modes.sh",
            "bench/contracts/serving-matrix-shape.sh",
            "AGENTS.md"
          ],
          "to": [
            "bench/ServeBench.lean",
            "bench/scripts",
            "bench/contracts/h2-serving-shape.sh",
            "bench/contracts/serving-modes.sh",
            "bench/contracts/serving-matrix-shape.sh",
            "AGENTS.md",
            "docs/PERFORMANCE.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 15,
      "source": "#proposal",
      "reason": "U26's wiki/review stage required the coordinated ClientStreamPolicyContract LaneHandoff command repair across the contract header comment and agents-inventory assertions; conductor granted both paths.",
      "changes": [
        {
          "item": "U26",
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
            "docs/PERFORMANCE.md",
            "README.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/websocket-leanin/README.md",
            "AGENTS.md",
            "THIRD_PARTY.md",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "bench/scripts/H1-VERIFICATION.md"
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
            "docs/PERFORMANCE.md",
            "README.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/websocket-leanin/README.md",
            "AGENTS.md",
            "THIRD_PARTY.md",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "bench/scripts/H1-VERIFICATION.md",
            "packages/transport-leanin/check/ClientStreamPolicyContract.lean",
            "bench/contracts/agents-inventory.sh"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 16,
      "source": "#proposal",
      "reason": "F3V wiki stage needed two conductor-granted path sets: bench/contracts/agents-inventory.sh for the LaneHandoff occurrence/list guard update (6->7) and the three READMEs (README.md, packages/transport-leanin/README.md, packages/transport-std/README.md) for verification suite contract counts/inventory/benchmark links.",
      "changes": [
        {
          "item": "F3V",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/check/ClientVerificationContract.lean",
            "packages/transport-std/check/ClientStandaloneVerification.lean",
            "bench/contracts/client-facade-bench.sh",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/check/ClientVerificationContract.lean",
            "packages/transport-std/check/ClientStandaloneVerification.lean",
            "bench/contracts/client-facade-bench.sh",
            "bench/contracts/agents-inventory.sh",
            "docs/PERFORMANCE.md",
            "README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 17,
      "source": "#proposal",
      "reason": "V1 final verification item records the final measured H1/h1-shared/H1-compat/client rows deferred to it by S2/B1/U25/H2B/F3V, requiring ownership of bench/scripts/H1-VERIFICATION.md and its fixture doc-shape contract bench/contracts/h1-verification-shape.sh alongside docs/PERFORMANCE.md and AGENTS.md.",
      "changes": [
        {
          "item": "V1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "bench/contracts/performance-doc-shape.sh"
          ],
          "to": [
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "bench/contracts/performance-doc-shape.sh",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/contracts/h1-verification-shape.sh"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/v025-now",
  "base": "a6cb37c7632ac31d9278ff6fa378f139bd5b5f66",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "items": [
    {
      "id": "C1",
      "title": "Make Header.nameEq allocation-free",
      "outcome": "Http.Header.nameEq compares header names ASCII case-insensitively without allocating lowercased Strings; callgrind on the H1 A/B workload shows the nameEq/utf8_set cost dropped; header/wire/server contracts and the full gate are green on the final bytes; #144 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Value.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "callgrind nameEq/String.toLower/utf8_set counts drop on the 200-request H1 workload",
        "header/wire/server checks, conformance suite and full gate green"
      ],
      "commit": "http: make Header.nameEq allocation-free"
    },
    {
      "id": "C2",
      "overlap": "advisory",
      "overlapNote": "Http/H1.lean parse region is shared with C3; encode region is disjoint",
      "title": "Build encodeResponseHead directly",
      "outcome": "Http.H1.encodeResponseHead builds the head directly into one ByteArray with a single validation pass, preserving output bytes, status/reason/version handling, header order and errors; callgrind encodeResponseHead cost and response-encode allocations drop; tests/server and conformance checks green; full gate green; #145 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "Http/H1.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "encodeResponseHead output/error parity and reduced callgrind inclusive cost/allocations",
        "tests/server/Check.lean response-encode cases, conformance suite and full gate green"
      ],
      "commit": "http: encode response heads directly into one ByteArray"
    },
    {
      "id": "C3",
      "overlap": "advisory",
      "overlapNote": "Http/H1.lean encode region is shared with C2; parse region is disjoint",
      "title": "Make parseRequestHead allocation-light",
      "outcome": "Http.H1.parseRequestHead uses byte-index scans and single-pass validation while keeping RequestHead/Header types and the current strict limits/validation semantics; callgrind parseRequestHead cost and parser small-object allocations drop materially; malformed/limit/UTF-8/target tests, conformance suite and full gate green; #146 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "Http/H1.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "parseRequestHead inclusive/self cost and parser list/string allocation counts drop on the H1 A/B workload",
        "tests/wire, tests/server, conformance suite and full gate green"
      ],
      "commit": "http: make request-head parsing allocation-light"
    },
    {
      "id": "S1",
      "overlap": "advisory",
      "overlapNote": "packages/http-server-leanin/lakefile.lean is shared with S3/H2S for additive check-target registrations; advisory, reconcile at acceptance.",
      "title": "Shared H1 response/body and header-scan fast path",
      "outcome": "The shared-core H1 server sends response head+body in one Conn.sendAll/writev, makes the request body reader lazy (no IO.Ref/closure for bodyless GET), skips BodySource/drain/liftIO for exact-length in-memory responses, and computes framing/keep-alive/declared-length checks once instead of repeating header scans; contracts C4/C6/C7/C8/C9, conformance suite and full gate green; #147 closes.",
      "dependsOn": [
        "C2",
        "C3"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "callgrind: two Conn.send per response becomes one, liftIO/body-source/readerOver IO.Ref calls drop, duplicate header scans drop",
        "C4/C6/C7/C8/C9 checks, conformance suite and full gate green on final bytes"
      ],
      "commit": "http-server-leanin: add the shared H1 response/body fast path"
    },
    {
      "id": "S2",
      "overlap": "advisory",
      "overlapNote": "packages/http-server-leanin/lakefile.lean is shared with S3/H2S for additive check-target registrations; advisory, reconcile at acceptance.",
      "title": "Compile the shared H1 connection loop off CPS EAsync",
      "outcome": "handleConnectionBuffered runs as a compiled async def/machine loop instead of recursive partial def EAsync while preserving Shared.ofEAsync and the serveShared one-final-response/failure-containment/lane contract; contracts C4/C5/C6/C7/C8/C9, conformance suite and full gate green; callgrind delivery/wrapper costs drop; #148 closes.",
      "dependsOn": [
        "S1"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/H1SharedLoopContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the H1 connection loop is compiled machine form and the public serveShared contracts stay green",
        "callgrind shows the loop/wrapper allocation and await costs drop on the 200-request workload"
      ],
      "commit": "http-server-leanin: run the shared H1 connection loop as a compiled machine"
    },
    {
      "id": "S3",
      "overlap": "advisory",
      "overlapNote": "lakefile.lean target rows and reader-facing README/AGENTS inventory entries are shared with S1/S2/H2S/U25 and F2/L1/F3A/F3B/F4/F3V/H2B; additive rows, advisory reconcile at acceptance.",
      "title": "Compile compat H1 loop and cut VM overhead",
      "outcome": "HttpServerLeanin.H1.serveConnFrom runs as a compiled async def/machine loop and per-request VM writer/body-reader IO.Ref/Std.Mutex allocations drop, with the per-request VM.runAsync RawCell allocation held at no increase (1.00/request; user-approved Option A narrowing), preserving the pinned v0.9.2 compatibility policy; C10/C11/H1Machine/StdHandler/Compat checks, conformance suite and full gate green; callgrind H1-compat cost/alloc/mutex counts drop; #149 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H1.lean",
        "packages/http-server-leanin/check/H1CompatFastPathContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "H1-compat 200-request callgrind total and small-object/mutex counts drop from 238.6k Ir/req; RawCell stays 1.00/request (user-approved Option A narrowing)",
        "C10/C11/H1Machine/StdHandler/Compat checks, conformance suite and full gate green"
      ],
      "commit": "http-server-leanin: compile the compat H1 loop and cut VM overhead"
    },
    {
      "id": "B1",
      "overlap": "advisory",
      "overlapNote": "bench/scripts/ is shared with H2B (separate H2 arm scripts); advisory, reconcile at acceptance.",
      "title": "Reusable Gavin-shape and callgrind verification fixture",
      "outcome": "A repo-root reproducible fixture runs the old-shape harness (d1/p16/churn, C=1/8/32, pinned cores, Node anchor, h1-shared and H1-compat arms) and a gated callgrind 200-request workload with Ir/req and category/alloc summary; fixture contract/checks green; baseline and commands documented; #150 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/lakefile.lean",
        "bench/H1CompatBench.lean",
        "bench/scripts/",
        "bench/contracts/h1-verification-shape.sh",
        "THIRD_PARTY.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "one fixture command produces the old-shape table for each arm; one gated callgrind command produces Ir/req and summary",
        "fixture contract/checks green from the repository root; license/attribution recorded if scripts are adapted"
      ],
      "commit": "bench: add the Gavin-shape H1 verification fixture"
    },
    {
      "id": "L1",
      "overlap": "advisory",
      "overlapNote": "TransportLeanin/H2/Outbound.lean is shared with F1; conductor merges at acceptance",
      "title": "Outbound H2 CommandMailbox LaneHandoff wake path",
      "outcome": "The outbound H2 CommandMailbox uses a LaneHandoff-based wake design chosen and validated by paired measurement (dispatcher/h2-serve/outbound arms), with the dispatch mailbox pool remaining as landed in W13; before/after rows recorded in docs/PERFORMANCE.md; transport contracts and full gate green; #121 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/check/H2OutboundLaneHandoffContract.lean",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "bench/contracts/agents-inventory.sh",
        "packages/transport-leanin/check/contracts/ConnectPlacementContract.lean",
        "packages/transport-leanin/check/contracts/ConnectWakeKeyContract.lean",
        "packages/transport-leanin/check/contracts/OutboundPinnedRecvContract.lean",
        "README.md",
        "tests/suite/TracePair.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "paired bench before/after on the outbound arms, with the dispatch mailbox unchanged or separately measured",
        "existing transport-leanin contracts and full gate green; rows recorded in docs/PERFORMANCE.md"
      ],
      "commit": "transport-leanin: rework the outbound H2 CommandMailbox wake path"
    },
    {
      "id": "F1",
      "overlap": "advisory",
      "overlapNote": "TransportLeanin/H2/Outbound.lean is shared with L1; conductor merges at acceptance",
      "title": "Protocol-neutral stream/session policy for h2 duplex and subscriptions",
      "outcome": "One Http.Session/stream capability and policy path (retry, redirect, trace, body bounds) drives h1.1 exchanges, h2 await streams, duplex bodies and subscriptions; Outbound/Pool adapters align under the pure interface; existing and new contracts plus full gate green; #153 closes.",
      "dependsOn": [
        "C1",
        "F2"
      ],
      "ownedPaths": [
        "Http/Session.lean",
        "Http/Session/Transport.lean",
        "Http/Session/Pool.lean",
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
        "packages/transport-leanin/check/ClientStreamPolicyContract.lean",
        "README.md",
        "packages/transport-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "duplex and subscription requests traverse the unified session policy over loopback; typed refusals preserved",
        "existing engine/session/pool/outbound/transport contracts and full gate green"
      ],
      "commit": "http: unify h2 duplex and subscription streams behind session policy"
    },
    {
      "id": "F2",
      "overlap": "advisory",
      "overlapNote": "README.md, AGENTS.md, transport-leanin README and transport-std README are shared with later L1/F3T/U25/H2S/H2B doc entries; additive, advisory.",
      "title": "Transport protocol negotiation seam and explicit protocol preference",
      "outcome": "Client protocol preference .negotiate chooses the best supported protocol per destination (ALPN h2 over TLS, h2c upgrade/prior knowledge cleartext, h1.1 fallback, h3 reserved) and explicit .http1/.http2/.http3 forces one with a typed refusal before writing when unsupported; pure Http layer stays runtime-free; loopback checks cover negotiate/override/refusal without public network; full gate green; #154 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "Http/Protocol.lean",
        "packages/transport-leanin/TransportLeanin/Config.lean",
        "packages/transport-leanin/TransportLeanin/Negotiation.lean",
        "packages/transport-std/TransportStd/Config.lean",
        "packages/transport-std/TransportStd/Negotiation.lean",
        "packages/transport-std/check/ProtocolNegotiationContract.lean",
        "README.md",
        "packages/transport-std/README.md",
        "packages/transport-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback checks for negotiate, explicit override, unsupported-protocol typed refusal and h1.1 fallback",
        "pure Http layer remains runtime-free; full gate green"
      ],
      "commit": "http: add client protocol negotiation seam and preference"
    },
    {
      "id": "F3A",
      "overlap": "advisory",
      "overlapNote": "README.md and AGENTS.md are shared with later client/U25/H2S/H2B doc and inventory entries; additive, advisory; source paths are disjoint.",
      "title": "Client core: pure config, request, defaults profile and header policy",
      "outcome": "Pure core Http client surface: canonical-origin destination config (protocol strategy, connection-level TLS/mTLS/verification types, retry/redirect/body limits), request builder, lightweight defaults/profile view (default headers/auth/signer hook/overrides), deterministic header merge (request overrides defaults case-insensitively; deterministic final order) with existing cross-origin redirect credential stripping applied to the merged header set and non-credential defaults retained; no LeanIn/Std.Async/runtime imports; pure/contract checks and full gate green; #165 closes.",
      "dependsOn": [
        "F1",
        "F2"
      ],
      "ownedPaths": [
        "Http/Client.lean",
        "Http/Client/Config.lean",
        "Http/Client/Profile.lean",
        "Http/Client/HeaderPolicy.lean",
        "Http/Client/Request.lean",
        "README.md",
        "AGENTS.md",
        "tests/client"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "pure client config/profile/header-policy contracts including request-overrides-defaults, deterministic order and cross-origin credential stripping",
        "full gate green; root Http library import closure remains free of LeanIn/Std.Async"
      ],
      "commit": "http: add pure client config defaults profile and header policy"
    },
    {
      "id": "F3B",
      "overlap": "advisory",
      "overlapNote": "transport-leanin README/lakefile and root README/AGENTS are shared with U25/H2S/H2B/L1 doc and inventory entries; additive, advisory; reconcile at acceptance.",
      "title": "LeanIn per-worker Client, OriginPool, standalone pinned connection and lifecycle",
      "outcome": "LeanIn adapter client facade implementing the design: multi-worker Client resolving current owner lane per call; per-worker h2 single connection and h1.1 pool (maxConnections default 1, lazy growth, bounded FIFO queue/typed busy) with flow-control backpressure; internal owner-lane protocol loop and per-worker negotiation; lazy single-flight open, no idle eviction/background reconnect, GOAWAY no-overlap drain/lastStreamID replayable retry/drain deadline, typed transport loss; Client.close across workers; OriginPool refcount/compatibility key (origin+connection security/protocol config); worker-bound standalone pinned connection; owner-bound stream handles and P252 pinned entry; loopback contracts and full gate green; #166 closes.",
      "dependsOn": [
        "F1",
        "F2",
        "F3A",
        "F4",
        "U25"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Client/",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check/ClientFacadeContract.lean",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/README.md",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback contracts for per-worker connection counts/ownership/queue/backpressure/GOAWAY/loss/close/OriginPool/standalone/negotiation",
        "full gate green; P252 pinned entry exercised when U25 lands"
      ],
      "commit": "transport-leanin: add per-worker client origin pool and standalone connection"
    },
    {
      "id": "F3T",
      "overlap": "advisory",
      "overlapNote": "packages/transport-std/README.md is shared with F2 docs; dependency order, additive, advisory.",
      "title": "TransportStd standalone-shaped client support",
      "outcome": "TransportStd standalone client/connection shape using pure F3A request/defaults/profile/header policy and F2/F4 negotiation/signer hooks in a single-context non-worker connection; no per-worker Client or OriginPool; per-worker Client typed unsupported on TransportStd; loopback standalone contract and full gate green; #167 closes.",
      "dependsOn": [
        "F2",
        "F3A",
        "F4"
      ],
      "ownedPaths": [
        "packages/transport-std/TransportStd/Client.lean",
        "packages/transport-std/TransportStd/Pool.lean",
        "packages/transport-std/check/ClientStandaloneContract.lean",
        "packages/transport-std/README.md",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback standalone client contract over TransportStd with negotiation/defaults/redirect/signer policy",
        "per-worker Client typed unsupported; full gate green"
      ],
      "commit": "transport-std: add standalone client shape"
    },
    {
      "id": "F4",
      "overlap": "advisory",
      "overlapNote": "README.md and AGENTS.md are shared with other L1/F3A/F3B/U25/H2S/H2B doc and inventory entries; additive, advisory.",
      "title": "Request signer injection per attempt/hop with destination binding and streaming digest",
      "outcome": "A Client/profile request signer injects headers per attempt and per hop after redirect resolution and cross-origin credential stripping, bound to its destination unless explicitly allowed; streaming bodies expose a streaming or precomputed digest, unbufferable whole-body signers get a typed refusal, and signer failure is a typed request failure before writing; retries after GOAWAY/transport loss only when replayable/idempotent and signer permits; contracts and full gate green; #156 closes.",
      "dependsOn": [
        "F1",
        "F3A"
      ],
      "ownedPaths": [
        "Http/Client/Signer.lean",
        "Http/Client.lean",
        "Http/Session.lean",
        "tests/session/Check.lean",
        "tests/suite/EngineCases.lean",
        "tests/client",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "contracts for per-attempt/per-hop order, destination binding, redirect cross-origin stripping, streaming digest, unbufferable refusal and typed signer failure",
        "full gate green on final bytes"
      ],
      "commit": "http: add request signer injection for client attempts and hops"
    },
    {
      "id": "F3V",
      "overlap": "advisory",
      "overlapNote": "docs/PERFORMANCE.md and AGENTS.md are shared with L1/U25/H2S/H2B benchmark and check entries; additive, advisory; reconcile at acceptance.",
      "title": "Client facade verification contracts and post-implementation benchmark",
      "outcome": "Loopback verification suite and measurements for the client facade per design item 9: per-worker connection counts/h1.1 maxConnections queue/standalone/OriginPool refcount+compatibility; owner/wrong-worker refusals and owner-pinned stream handles; flow-control/backpressure, GOAWAY no-overlap drain/lastStreamID retry/drain deadline, transport loss vs clean close, Client.close/worker-stop; per-worker negotiation, defaults/redirect strip, signer per hop/destination; TransportStd standalone/per-worker unsupported; benchmark rows recorded with exact commands/host in docs/PERFORMANCE.md and AGENTS check inventory; full gate green; #168 closes.",
      "dependsOn": [
        "F3A",
        "F3B",
        "F3T",
        "F4"
      ],
      "ownedPaths": [
        "packages/transport-leanin/check/ClientVerificationContract.lean",
        "packages/transport-std/check/ClientStandaloneVerification.lean",
        "bench/contracts/client-facade-bench.sh",
        "bench/contracts/agents-inventory.sh",
        "docs/PERFORMANCE.md",
        "README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "all design-item-9 loopback contracts green from the repository root; benchmark rows recorded with exact commands/host",
        "full gate green on final bytes"
      ],
      "commit": "check: verify client facade contracts and record measurements"
    },
    {
      "id": "U25",
      "overlap": "advisory",
      "overlapNote": "lakefiles/manifests and reader-facing docs (README/AGENTS/package READMEs/PERFORMANCE) are shared with S3/F2/F3A/F3B/F4/F3V/L1/H2S/H2B; additive pin and doc updates, advisory reconcile at acceptance.",
      "title": "Upgrade to LeanIn v0.25.0 and adopt P252/F246 fast paths",
      "outcome": "Prerequisite satisfied: LeanIn v0.25.0 is tagged on merge commit b79cb0d (release commit ddc9463, PR #245 merged, including #243/#244/#249/#246/#251/#252). Pin all LeanIn surfaces to v0.25.0 with rev read-back; adopt public P252 pinned entry (leanin#252) for client streaming, F246 single-owner raw fast path (#152/leanin#246) and VM no-scope/single-owner fast path (#160/leanin#251) in H1 paths with re-measurement using #150 fixture, and Async.currentOwnerLane?/leanin#249 where needed; update docs/PERFORMANCE.md, READMEs and AGENTS check inventory; full gate green; closes #152, #160, #169.",
      "dependsOn": [
        "C2",
        "C3",
        "S1",
        "S2",
        "S3"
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
        "packages/http-server-leanin/HttpServerLeanin/H1.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/H1FastPathAdoptionContract.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "LeanIn pin at v0.25.0 with read-back; P252/F246/VM fast-path adoption contracts and before/after callgrind rows recorded",
        "full gate, conformance suite and docs contracts green on final bytes"
      ],
      "commit": "leanin: pin v0.25.0 and adopt P252/F246 fast paths"
    },
    {
      "id": "H2S",
      "overlap": "advisory",
      "overlapNote": "lakefile and reader-facing README/AGENTS entries are shared with S3/U25/F2/F3A/F3B/F4/F3V/L1/H2B; additive, advisory; H2S consumes only S2's shared Server interface, not client signer/protocol docs.",
      "title": "H2 serving variants and h2-shared route",
      "outcome": "Adds the missing non-dispatched HTTP/2 serving variants from #103 on the shared pure core: a first-class h2-shared route with p-carrier accept and per-connection owner-lane inline handling (no per-stream mailbox dispatch), plus the caller-owned/shared entry the runtime supports, with public contract checks; existing serveH2/serveDispatched behavior unchanged; full gate green; #103 closes.",
      "dependsOn": [
        "S2"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/H2SharedServeContract.lean",
        "packages/http-server-leanin/README.md",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "contracts pin multi-worker accept with one connection handled by one owner worker inline, and the caller-owned/shared route or its recorded runtime prerequisite",
        "existing H2/mixed contracts, conformance suite and full gate green on final bytes"
      ],
      "commit": "http-server-leanin: add the H2 shared serving variant"
    },
    {
      "id": "H2B",
      "overlap": "advisory",
      "overlapNote": "bench/scripts/ is shared with B1 (separate H2 arm scripts) and AGENTS.md with S3/L1/F2/F3A/F3B/F4/F3V/U25/H2S; additive, advisory; consumes the H2S route and imports F1 Http.Session.Pool.",
      "title": "Add H2 serving-shape benchmark arms",
      "outcome": "bench-serving and the serving-matrix contracts expose multi-worker h2-inline / h2-shared arms (including the route from #103) with --workers N, preserving h2-serve/h2-serve-4; loopback bench shape contract/check green from repo root; help/docs updated; #159 closes.",
      "dependsOn": [
        "F1",
        "H2S"
      ],
      "ownedPaths": [
        "bench/ServeBench.lean",
        "bench/scripts",
        "bench/contracts/h2-serving-shape.sh",
        "bench/contracts/serving-modes.sh",
        "bench/contracts/serving-matrix-shape.sh",
        "AGENTS.md",
        "docs/PERFORMANCE.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "bench-serving accepts the multi-worker inline / h2-shared arm with --workers N and produces the loopback row; existing h2-serve/h2-serve-4 behavior unchanged",
        "bench shape contract/check green from the repository root; help and docs reflect the arm"
      ],
      "commit": "bench: add the H2 serving-shape arms"
    },
    {
      "id": "U26",
      "overlap": "advisory",
      "overlapNote": "Pin surfaces and current-pin docs/AGENTS/PERFORMANCE are shared with U25/H2B/L1/F3V/V1 and package READMEs; additive/current-pin refresh, advisory; depends U25.",
      "title": "Pin LeanIn v0.26.0 and refresh current-pin docs",
      "outcome": "LeanIn v0.26.0 (tag 8e75510, release df967f3; includes P259 Runtime.servePinned, D254 serveSingleOwner docs, A255/L256/R248) pinned across all surfaces with materialized rev read-back; standard full gate and existing contracts green; current-pin docs and stale v0.23.0 mentions refreshed (THIRD_PARTY, websocket README, TransportLeanin Exchange/Pool comments, WebSocketLeanin Socket comments, README/package READMEs/AGENTS/PERFORMANCE current-pin statements) preserving historical rows; closes #181 and #183.",
      "dependsOn": [
        "F1",
        "U25"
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
        "docs/PERFORMANCE.md",
        "README.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/websocket-leanin/README.md",
        "AGENTS.md",
        "THIRD_PARTY.md",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "bench/scripts/H1-VERIFICATION.md",
        "packages/transport-leanin/check/ClientStreamPolicyContract.lean",
        "bench/contracts/agents-inventory.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "manifest/lakefile rev read-back equals 8e75510b78165c89c7d1f1207c4e1de42dc093f8 v0.26.0; standard gate and existing contracts green",
        "current-pin docs refreshed accurately with historical rows preserved; #181/#183 close"
      ],
      "commit": "leanin: pin v0.26.0 and refresh current-pin docs"
    },
    {
      "id": "H2C",
      "overlap": "advisory",
      "overlapNote": "H2.lean/lakefile/package README/AGENTS are shared with H2S/U26/H2B and client docs; additive caller-owned H2 route, advisory; consumes U26's v0.26.0 Runtime.servePinned and H2S's shared H2 core.",
      "title": "Caller-owned/shared HTTP/2 serve route using Runtime.servePinned",
      "outcome": "Adds the caller-owned/shared HTTP/2 serve route on LeanIn v0.26.0 public Runtime.servePinned: caller-owned CarrierLoop accept with count?/announce/close-once rollback and stop-safe drain; non-blocking per-accepted PinnedConn -> Pinned Unit body on the accepting worker owner lane with pinned delivery installed; typed PinnedServeRefusal/PinnedServeFailure mapping; existing serveH2/serveH2Inline/serveDispatched unchanged; loopback contracts for route/refusal-control/stop-drain/owner-lane and docs; full gate green; #179 closes.",
      "dependsOn": [
        "H2S",
        "U26"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/check/H2CallerOwnedServeContract.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/README.md",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback contracts pin caller-owned accept/owner-lane body/stop-drain/typed refusals with same-run control",
        "existing H2/mixed contracts, conformance suite and full gate green; docs updated"
      ],
      "commit": "http-server-leanin: add caller-owned H2 serve route using servePinned"
    },
    {
      "id": "V1",
      "overlap": "advisory",
      "overlapNote": "docs/PERFORMANCE.md and AGENTS.md are shared with L1/F3V/U25 final performance and check entries; V1 is last and additive, advisory.",
      "title": "Final H1 verification and performance record update",
      "outcome": "After all items land, the fixture and gated callgrind workload run on the merged collector; before/after rows and host/construction details are recorded in docs/PERFORMANCE.md with doc contracts updated; full gate and conformance suite green on final bytes; #151 closes.",
      "dependsOn": [
        "C1",
        "C2",
        "C3",
        "S1",
        "S2",
        "S3",
        "B1",
        "L1",
        "F1",
        "F2",
        "F3A",
        "F3B",
        "F3T",
        "F3V",
        "F4",
        "U25",
        "U26",
        "H2S",
        "H2B",
        "H2C"
      ],
      "ownedPaths": [
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "bench/contracts/performance-doc-shape.sh",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/h1-verification-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "old-shape and callgrind before/after results recorded with exact commands and host/construction",
        "full gate, conformance suite and performance doc contracts green on final bytes"
      ],
      "commit": "docs: record the H1 performance verification rows"
    },
    {
      "id": "B2",
      "overlap": "advisory",
      "overlapNote": "Changes the benchmark harness, contracts, docs, and any benchmark-enabling shared H1/H2 route support; shares bench, README, AGENTS, PERFORMANCE, and package check surfaces with completed items; additive after V1, advisory.",
      "title": "Focused h1-shared-n / h2-shared-n long-duration benchmark harness",
      "outcome": "Before the v0.25.0 release, a focused serving-scaling driver measures only h1-shared-n and h2-shared-n for n in {1,2,4,8} (n=1 included; actual CPU topology/affinity and thread env recorded at run time, no hardcoded 7): each arm/round runs a same-process discard warmup (at least 2 s) followed by a fixed 10 s measured window (h2load duration mode or equivalent), 5 alternating rounds, recording actual completed requests, zero errors/timeouts, wall time, server/client CPU, loadavg, nproc/nproc --all/lscpu/online/affinity, connection count, and worker/connection distribution; the arms exercise real N in-process shared workers/carriers (n=1 existing single-owner route; h2-shared-n explicitly names its shared H2 route shape, resolving serveH2Shared vs serveH2Inline), including any benchmark-enabling route support needed; focused matrix shape/mode/duration contracts and reader-facing inventories updated; old short-run 20-arm matrix/rows preserved; local dry-run and standard full gate green; no hot-path optimization and no reference-run claims yet; #190 closes.",
      "dependsOn": [
        "V1"
      ],
      "ownedPaths": [
        "bench/ServeBench.lean",
        "bench/lakefile.lean",
        "bench/scripts/",
        "bench/contracts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "focused driver command runs only h1-shared-n/h2-shared-n for n in {1,2,4,8}, with same-process warmup, fixed-duration measured window, 5 alternating rounds, metadata/topology/CPU/distribution output; local dry-run clean",
        "focused matrix/mode/duration contracts and doc inventories pass; standard full gate green; existing 20-arm historical matrix unchanged"
      ],
      "commit": "bench: add focused shared-serving scaling harness"
    },
    {
      "id": "B3",
      "overlap": "advisory",
      "overlapNote": "Follows B2 and shares Server.lean, lakefile, check, bench harness/contracts, and README/AGENTS/PERFORMANCE docs additively; depends on B2 so edits serialize.",
      "title": "Carrier-group owner-pinned buffered H1 serving route (shape 1)",
      "outcome": "Adds the carrier-group owner-pinned buffered H1 route in HttpServerLeanin over LeanIn's pinned group route: p carriers share the group bind/fanout listener/port and each accepted connection's body, request parsing, handler and response stay entirely on the accepting carrier's owner lane (no shared inject, no migration to another carrier), with buffered SharedHandler-equivalent semantics and the fast compiled buffered/direct connection path where the pinned group route permits; preserves existing caller-loop serveShared and pinned streaming serve/serveUpgrade routes/contracts, supports count?/announce/request limits/per-connection failure containment/p=1/p>1/shutdown; adds a loopback route contract for shared port/accepting-carrier affinity/no-migration/buffered behavior/failure containment, extends the focused driver with a shape-1 arm (e.g. h1-shared-pinned-n) for n in {1,2,4,8}, and updates reader-facing route vocabulary/two-shape docs; local dry run and standard full gate green; no generic H2 or unrelated hot-path optimization; #192 closes.",
      "dependsOn": [
        "B2"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "bench/ServeBench.lean",
        "bench/lakefile.lean",
        "bench/scripts/",
        "bench/contracts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback route contract proves p-carrier shared bind/port, owner-lane no-migration, buffered handler semantics, p=1/p>1 and failure containment with same-run controls",
        "focused shape-1 bench arm dry run clean; focused contracts and standard full gate green; existing serveShared/serve routes preserved"
      ],
      "commit": "http-server-leanin: add carrier-group owner-pinned buffered H1 route"
    },
    {
      "id": "B4",
      "overlap": "advisory",
      "overlapNote": "Follows B3 and shares Server.lean, lakefile, check, bench harness/contracts, and README/AGENTS/PERFORMANCE docs additively; depends on B3 so edits serialize.",
      "title": "Single-acceptor queued buffered H1 serving route",
      "outcome": "Adds the remaining sensible H1 shape: one caller-owned accept loop queues accepted connection bodies to a shared work pool of n workers (topology single, placement queued, handler contract buffered, protocol h1). Acceptor participation is explicit and safe: determine and document whether the acceptor can be one of the n pool workers or whether a dedicated acceptor plus n workers is required by the caller-owned-loop architecture; record any limitation rather than hiding it. Preserves existing single pinned serveShared and carrier-group queued B2 routes/contracts; supports buffered SharedHandler semantics, failure containment/required onBodyFailure, count?/announce/request limits, n=1 control vs n>=2, clean shutdown/stop; adds loopback contract proving one accept loop, queue distribution, chosen acceptor/worker participation, buffered semantics and failure containment with same-run controls; extends focused driver with single-acceptor queued buffered arm for sensible n; updates route vocabulary/matrix docs; local dry run and standard full gate green; no generic H2/dispatch/unrelated hot-path optimization; #193 closes.",
      "dependsOn": [
        "B3"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "bench/ServeBench.lean",
        "bench/lakefile.lean",
        "bench/scripts/",
        "bench/contracts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback route contract proves single accept loop, queued body distribution across pool, stated acceptor/worker participation, buffered semantics, n=1/n>=2 and failure containment with same-run controls",
        "focused single-acceptor queued arm dry run clean; focused contracts and standard full gate green; existing serveShared/B2/B3 routes preserved"
      ],
      "commit": "http-server-leanin: add single-acceptor queued buffered H1 route"
    },
    {
      "id": "B5",
      "overlap": "advisory",
      "overlapNote": "Follows B4 and shares Server.lean, lakefile, check, bench harness/contracts, and README/AGENTS/PERFORMANCE docs additively; depends on B4 so edits serialize.",
      "title": "Single-acceptor pinned streaming H1 serving route",
      "outcome": "Adds the remaining core H1 shape: first-class single-acceptor pinned streaming route in HttpServerLeanin over the caller-owned loop/owner lane (topology single, placement pinned, handler contract streaming, protocol h1, n=1): incremental request body cursor/PinnedHandler-equivalent handler, streamed response source, connection/body/handler/response stay on the owner lane, no queued/shared-inject migration and no carrier group. Preserves existing serveShared (single buffered), serve/serveUpgrade (group pinned streaming), StdHandler/Compat compatibility routes, and H2 routes/contracts; supports caller-owned loop/executor/context, count?/announce/request limits/read controls, documented failure containment/onBodyFailure, streaming request/response behavior, clean shutdown/stop; adds loopback contract proving single accept loop, owner-lane affinity, streaming body/response, n=1, limits/refusal/containment with same-run controls; extends focused driver with single-acceptor pinned streaming arm; updates route vocabulary/matrix docs; local dry run and standard full gate green; no generic H2/dispatch/unrelated optimization; #194 closes.",
      "dependsOn": [
        "B4"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "bench/ServeBench.lean",
        "bench/lakefile.lean",
        "bench/scripts/",
        "bench/contracts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "loopback route contract proves single accept loop, owner-lane pinned connection/handler/response affinity, streaming request body and streamed response, n=1, limits/refusal/containment with same-run controls",
        "focused single-acceptor pinned streaming arm dry run clean; focused contracts and standard full gate green; existing routes preserved"
      ],
      "commit": "http-server-leanin: add single-acceptor pinned streaming H1 route"
    }
  ]
}
```

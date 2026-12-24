# v0.26.0 next wave: H2 serving fast paths, client performance, remaining H1 shapes, and route rename

v0.25.0 shipped with the corrected focused reference baseline (`docs/PERFORMANCE.md` at `bb40540`, merge `efa698e`): carrier-group queued-buffered `h1-shared-n` scales 80,177.50 -> 134,531.70 req/s for n=1..8 while carrier-group pinned-streaming `h2-shared-n` declines 7,824.40 -> 4,619.70 req/s and server CPU rises. This wave acts on the H2 findings and the client performance follow-up package, while finishing the deferred H1 route shapes and the orthogonal-vocabulary rename.

## Decisions

- **H2 performance is the headline:** buffered inline response fast path (#200, highest measured leverage from the spike: one drain + coalesced HEADERS/DATA write gave +60-75% m8 and -27% Ir in scratch measurements), then inline connection/per-request overhead and multi-carrier scaling (#202) after the response path and upstream LeanIn #261 slice A adoption (#201).
- **LeanIn #261 slice A is an externally blocked item:** upstream dispatched it on a patch branch from v0.26.0 for a small v0.26.1 patch (and 0.27). U261 waits for that tag/release before pinning/adopting; no private patch. The item uses the `blocked` label until the tag ping. U261 is conductor-granted `docs/THIRD_PARTY.md`, `bench/scripts/H1-VERIFICATION.md`, and `bench/contracts/h1-verification-shape.sh` for current-pin v0.26.1 statements and minimal shape assertions, plus `packages/websocket-leanin/README.md`, `TransportLeanin/Exchange.lean`, `TransportLeanin/Pool.lean`, and `WebSocketLeanin/Socket.lean` for doc/comment-only v0.26.1 current-pin labels; historical rows/references preserved.
- **Client performance package:** #196 focused harness/Node-hyper anchors/pre-optimization baseline; #197 investigation; #198 fast paths; #199 multi-worker scaling/anchors. C2/C3/C4 depend on the earlier baseline/investigation; C3/C4 can proceed in parallel and reconcile shared bench/docs surfaces advisory at acceptance. C2 is conductor-granted `README.md` for the minimal additive client-investigation harness/contract/docs entry beside the focused client harness; historical rows and original text preserved.
- **Remaining H1 shapes:** #192 carrier-group pinned buffered (shape 1), #193 single-acceptor queued buffered, #194 single-acceptor pinned streaming, chained so shared `Server.lean`/bench/docs edits serialize.
- **Rename (#195)** runs after the route-shape and H2 fast-path items so it incorporates the final route/benchmark names; legacy `shared` identifiers remain readable until then and are defined through the topology/placement/handler-contract/protocol/count axes. R1 is conductor-granted `bench/H1Decompose.lean`, `bench/H2Decompose.lean`, `bench/WebSocketBench.lean`, `bench/lakefile.lean`, `packages/http-server-leanin/lakefile.lean`, `packages/http-server-leanin/HttpServerLeanin/Dispatch.lean`, `packages/http-server-leanin/HttpServerLeanin/Upgrade.lean`, and `tests/suite/lakefile.lean` for literal canonical mode/meta/route-name comments, docstrings, and descriptions only; no runtime, target-name, dependency, or option changes, and deprecated aliases remain marked.
- **sc-tls v0.8.0 bump (#205, D1)** is an additive, independent dependency bump: v0.8.0's `Tls.Handshake` is a new record-free TLS 1.3 handshake surface for future QUIC/h3, `Tls.Session` behavior is unchanged, and our dev shell OpenSSL (3.5.8) satisfies its 3.5.0 minimum. D1 pins v0.8.0 across all surfaces, updates pin docs/AGENTS, and runs the TLS/transport/websocket/interop contracts; it does not adopt or use `Tls.Handshake` yet. D1 also owns `packages/http-server-leanin/README.md` for the minimal current-pin sentence update (granted at review, shared advisory with H2R; reconcile at replay/acceptance).
- **Final verification (#203)** records final gate/benchmark/doc rows after all items land; historical rows remain preserved.
- **LeanIn v0.28.1 patch pin/adoption (P1)** is the release-hold follow-up after V2: LeanIn v0.28.1 carries #286 (raw callback `lean_mark_mt`) and #287 (carrier-loop raw/direct shutdown drain), plus #279 self-contained `libleanin_LeanIn.so` one-`--load-dynlib` loading, #280 inject-cell optimization/evidence, #283 owner-lane wait-any-of/retained UDP, and #284 directional finish. P1 pins v0.28.1, folds #214/#216 loader cleanup and reruns the #217 stress + idle-peer EOF repro and affected contracts; release/tag/PR-ready stays conductor-owned after acceptance.
- **Not in this wave / later:** LeanIn #261 slice B; node-cluster/hyper anchor follow-ups beyond the client scaling item; H2 queue/priority API, extra connections per worker, idle eviction/background reconnect, cookies/compression, WebSocket facade, actual H3 transport, proxy CONNECT; old open parent trackers #128/#141/#142/#143 were superseded by the merged v0.25 child items.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "D1 review granted packages/http-server-leanin/README.md for the minimal current sc_tls pin sentence update (v0.7.0 -> v0.8.0), shared advisory with H2R; reconcile at replay.",
      "changes": [
        {
          "item": "D1",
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
            "packages/transport-std/lakefile.lean",
            "packages/transport-std/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/websocket-std/lakefile.lean",
            "packages/websocket-std/lake-manifest.json",
            "tests/interop/h2/lakefile.lean",
            "tests/interop/h2/lake-manifest.json",
            "tests/interop/mtls/lakefile.lean",
            "tests/interop/mtls/lake-manifest.json",
            "tests/interop/ws/lakefile.lean",
            "tests/interop/ws/lake-manifest.json",
            "tests/sse/lakefile.lean",
            "tests/sse/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md"
          ],
          "to": [
            "bench/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/transport-std/lakefile.lean",
            "packages/transport-std/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/websocket-std/lakefile.lean",
            "packages/websocket-std/lake-manifest.json",
            "tests/interop/h2/lakefile.lean",
            "tests/interop/h2/lake-manifest.json",
            "tests/interop/mtls/lakefile.lean",
            "tests/interop/mtls/lake-manifest.json",
            "tests/interop/ws/lakefile.lean",
            "tests/interop/ws/lake-manifest.json",
            "tests/sse/lakefile.lean",
            "tests/sse/lake-manifest.json",
            "tests/suite/lakefile.lean",
            "tests/suite/lake-manifest.json",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "U261 conductor-granted paths: docs/THIRD_PARTY.md, bench/scripts/H1-VERIFICATION.md and bench/contracts/h1-verification-shape.sh for current-pin v0.26.1 statements/minimal shape assertions; and websocket README, TransportLeanin Exchange/Pool, WebSocketLeanin Socket comments for doc-only v0.26.1 current-pin labels.",
      "changes": [
        {
          "item": "U261",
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
            "packages/http-server-leanin/check/H2PinnedRawOpContract.lean",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md"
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
            "packages/http-server-leanin/check/H2PinnedRawOpContract.lean",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "docs/THIRD_PARTY.md",
            "bench/scripts/H1-VERIFICATION.md",
            "bench/contracts/h1-verification-shape.sh",
            "packages/websocket-leanin/README.md",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "C2 wiki-stage conductor grant: README.md minimal additive entry beside focused client harness covering run-client-investigation.sh, client-investigation-shape.sh, and the investigation docs section.",
      "changes": [
        {
          "item": "C2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "bench/scripts",
            "bench/contracts",
            "packages/transport-leanin/check",
            "packages/transport-std/check",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "to": [
            "bench/scripts",
            "bench/contracts",
            "packages/transport-leanin/check",
            "packages/transport-std/check",
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#proposal",
      "reason": "R1 conductor-granted paths for literal canonical mode/meta/route-name updates: bench/H1Decompose.lean, bench/H2Decompose.lean, bench/WebSocketBench.lean, bench/lakefile.lean, packages/http-server-leanin/lakefile.lean, packages/http-server-leanin/HttpServerLeanin/Dispatch.lean, packages/http-server-leanin/HttpServerLeanin/Upgrade.lean, tests/suite/lakefile.lean (comments/descriptions/literals only, no runtime/name/target changes).",
      "changes": [
        {
          "item": "R1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/check",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "bench/ServeBench.lean",
            "bench/scripts",
            "bench/contracts",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/Upgrade.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/check",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-std/README.md",
            "bench/ServeBench.lean",
            "bench/H1Decompose.lean",
            "bench/H2Decompose.lean",
            "bench/WebSocketBench.lean",
            "bench/lakefile.lean",
            "bench/scripts",
            "bench/contracts",
            "docs/PERFORMANCE.md",
            "README.md",
            "AGENTS.md",
            "tests/suite/lakefile.lean"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/v026-next",
  "base": "efa698e8a5fb8b757a9ee7c09100e88311d090e6",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "items": [
    {
      "id": "H2R",
      "overlap": "advisory",
      "overlapNote": "Touches H2.lean, Http/H2 core/driver, package checks, bench harness/contracts, and README/AGENTS/PERFORMANCE docs shared additively with H2C, B3-B5, R1, and C1-C4; advisory, reconcile at acceptance.",
      "title": "Buffered inline HTTP/2 response fast path",
      "outcome": "Adds a bounded buffered inline H2 response fast path in HttpServerLeanin over the common inline route path: for known-length bounded small response bodies whose source is safe to pre-read, drain the body source in one blocking-pool action (or safe direct in-memory path) and coalesce HEADERS+DATA into one write batch/send; preserves streaming machine/fallback for unknown-length, large, gated, trailer-bearing, backpressured or otherwise unsafe responses and never buffers unbounded bodies; preserves wire bytes/status/headers, flow control, ordering, RST_STREAM/GOAWAY/reset/stop/cancel and typed failures before/after response start; loopback contracts cover fast/generic parity and fallback controls; paired before/after callgrind/throughput rows recorded with commands/host/construction; existing H2/route contracts and full gate green; #200 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "bench/ServeBench.lean",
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
        "loopback contracts prove fast-path/generic-path wire parity and fallback controls for large/gated/trailer/backpressure cases plus reset/stop/flow-control/failure behavior; no unbounded buffering",
        "paired before/after callgrind/throughput rows recorded with exact commands/host/construction; existing H2/mixed contracts and full standard gate green"
      ],
      "commit": "http-server-leanin: add buffered inline HTTP/2 response fast path"
    },
    {
      "id": "U261",
      "overlap": "advisory",
      "overlapNote": "Pin surfaces and current-pin docs/AGENTS/READMEs/PERFORMANCE shared with all items; additive pin bump + focused contract; advisory. Externally blocked on LeanIn tag carrying #261 slice A.",
      "title": "Pin LeanIn patch carrying #261 slice A and adopt awaited raw-op fast-out",
      "outcome": "Prerequisite: LeanIn publishes the patch tag/release carrying upstream #261 slice A (expected v0.26.1; if absent the item is blocked and waits; no private patch). Pins all LeanIn surfaces to the patched release with rev read-back; adopts/verifies #261 slice A (np_ctx_raw_take_t overflow occupancy fast-out and safe avoidance of unconditional post-completion withdrawRawCtx) across PinnedConn awaited send/recv and Runtime.servePinned/P259 paths while preserving exact ticket/withdraw/race semantics and #217/#224/#233/#254 owner-lane/stop/close/abort/no-loss behavior; adds/extends focused raw-op contract coverage; reruns existing H1/H2/client/PinnedConn/servePinned contracts and standard full gate; records patched-pin baseline callgrind/throughput rows with commands/host/construction and updates current-pin docs/inventories without rewriting history; no H2 response fast path implementation; #201 closes.",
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
        "packages/http-server-leanin/check/H2PinnedRawOpContract.lean",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "docs/THIRD_PARTY.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/h1-verification-shape.sh",
        "packages/websocket-leanin/README.md",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "LeanIn patch tag pinned with materialized rev read-back confirming #261 slice A; focused raw-op/servePinned contract and existing PinnedConn/H1/H2/client contracts green",
        "patched-pin callgrind/throughput rows recorded; standard full gate and docs contracts green on final bytes"
      ],
      "commit": "leanin: pin patch for #261 slice A and adopt raw-op fast-out"
    },
    {
      "id": "H2C",
      "overlap": "advisory",
      "overlapNote": "Follows H2R and U261; shares H2/Server/check/bench/docs with H2R, B3-B5, R1; depends on H2R/U261 so code edits serialize.",
      "title": "Reduce inline HTTP/2 per-request overhead and multi-carrier scaling",
      "outcome": "After H2R and U261, re-profiles the inline H2 serving path (callgrind + stage/route profile + focused scaling) and implements the highest-impact connection/route fast path(s): reduces avoidable per-stream/per-request allocations, refs, awaits/machine crossings, event-channel crossings and stop-item/IO.Ref overhead; considers a compiled/buffered connection path for simple request/response exchanges while preserving the general streaming path; diagnoses and where measured fixes the h2-shared-n multi-carrier decline (7,824.40 n=1 -> 4,619.70 n=8 in the v0.25 baseline) relative to connection distribution, carrier polling/spin, pool/executor contention and per-request overhead; preserves all H2 flow-control/backpressure/ordering/multiplexing/trailers/RST_STREAM/GOAWAY/reset/stop/cancel/typed-failure/owner-lane behavior; adds focused contracts/fallback controls, re-runs the focused h2-shared-n driver for n in {1,2,4,8} with paired before/after rows recorded with commands/host/construction; full standard gate and H2/mixed/route contracts green; #202 closes.",
      "dependsOn": [
        "H2R",
        "U261"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check/",
        "bench/ServeBench.lean",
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
        "measured profile attribution and ranked changes before implementation; focused contracts/fallback controls and existing H2/mixed/route contracts green",
        "paired focused h2-shared-n n=1,2,4,8 rows recorded with exact commands/host/construction and documented analysis; full standard gate green"
      ],
      "commit": "http-server-leanin: reduce inline HTTP/2 request overhead and scaling contention"
    },
    {
      "id": "B3",
      "overlap": "advisory",
      "overlapNote": "Shares Server.lean, lakefile, check, bench harness/contracts and README/AGENTS/PERFORMANCE with B4/B5/R1/H2R/H2C; route-shape chain B3 -> B4 -> B5 serializes Server edits; advisory docs/bench.",
      "title": "Carrier-group pinned buffered H1 serving route (shape 1)",
      "outcome": "Adds the carrier-group pinned buffered H1 route in HttpServerLeanin over LeanIn's pinned group route: p carriers share the group bind/fanout listener/port and each accepted connection's body, request parsing, handler and response stay entirely on the accepting carrier's owner lane (no queued placement and no cross-carrier migration), with buffered SharedHandler-equivalent semantics and the fast compiled buffered/direct connection path where the pinned group route permits; preserves existing caller-loop serveShared and pinned streaming serve/serveUpgrade routes/contracts, supports count?/announce/request limits/per-connection failure containment/p=1/p>1/shutdown; adds loopback route contract for shared port/accepting-carrier affinity/no-migration/buffered behavior/failure containment; extends focused driver with a pinned carrier-group buffered arm for n in {1,2,4,8}; updates route vocabulary/recipe docs; local dry run and standard full gate green; #192 closes.",
      "dependsOn": [],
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
        "loopback route contract proves p-carrier group bind/port, accepting-carrier owner-lane no-migration, buffered handler semantics, p=1/p>1 and failure containment with same-run controls",
        "focused shape arm dry run clean; focused contracts and standard full gate green; existing serveShared/serve routes preserved"
      ],
      "commit": "http-server-leanin: add carrier-group pinned buffered H1 route"
    },
    {
      "id": "B4",
      "overlap": "advisory",
      "overlapNote": "Follows B3; shares Server.lean/check/bench/docs with B4/B5/R1/H2R/H2C additively; depends on B3 so Server edits serialize.",
      "title": "Single-acceptor queued buffered H1 serving route",
      "outcome": "Adds the single-acceptor queued buffered H1 route: one caller-owned accept loop queues accepted connection bodies to a work pool of n workers (topology single, placement queued, handler contract buffered, protocol h1), with explicit safe acceptor participation (included vs dedicated acceptor documented and implemented safely; any limitation recorded rather than hidden); preserves existing single pinned serveShared and carrier-group queued routes/contracts; supports buffered SharedHandler semantics, failure containment/required onBodyFailure, count?/announce/request limits, n=1 control vs n>=2, clean shutdown/stop; adds loopback contract proving one accept loop, queue distribution, chosen acceptor/worker participation, buffered semantics and failure containment with same-run controls; extends focused driver with single-acceptor queued buffered arm for sensible n; updates route vocabulary/matrix docs; local dry run and standard full gate green; no generic H2/dispatch/unrelated optimization; #193 closes.",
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
        "focused single-acceptor queued arm dry run clean; focused contracts and standard full gate green; existing routes preserved"
      ],
      "commit": "http-server-leanin: add single-acceptor queued buffered H1 route"
    },
    {
      "id": "B5",
      "overlap": "advisory",
      "overlapNote": "Follows B4; shares Server.lean/check/bench/docs with B4/B5/R1/H2R/H2C additively; depends on B4 so Server edits serialize.",
      "title": "Single-acceptor pinned streaming H1 serving route",
      "outcome": "Adds the first-class single-acceptor pinned streaming H1 route in HttpServerLeanin over the caller-owned loop/owner lane: incremental request-body cursor/PinnedHandler-equivalent handler, streamed response source, connection/body/request/handler/response stay on the owner lane, no queued placement work-pool handoff and no carrier group; preserves existing serveShared (single pinned buffered), serve/serveUpgrade (carrier-group pinned streaming), StdHandler/Compat compatibility routes and H2 routes/contracts; supports caller-owned loop/executor/context, count?/announce/request limits/read controls, documented failure containment/onBodyFailure, streaming request/response behavior, n=1, clean shutdown/stop; adds loopback contract proving single accept loop, owner-lane pinned affinity, streaming body/response, limits/refusal/containment with same-run controls; extends focused driver with single-acceptor pinned streaming arm; updates route vocabulary/matrix docs; local dry run and standard full gate green; no generic H2/dispatch/unrelated optimization; #194 closes.",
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
    },
    {
      "id": "R1",
      "overlap": "advisory",
      "overlapNote": "Follows route-shape and H2 fast-path items; touches Server/H2/compat/check/bench/docs additively but broadly; depends on B3-B5, H2R, H2C so renames apply to final route/benchmark shapes.",
      "title": "Align serving routes, handler contracts, and benchmark arms with orthogonal route matrix",
      "outcome": "Defines and applies one consistent naming scheme to public HttpServerLeanin route functions (legacy serveShared, serveSharedGroup, serve, serveUpgrade, serveDispatched, StdHandler/Compat, H2 serveH2/serveH2Inline/serveH2Shared), core handler/contract types (PinnedHandler/SharedHandler/read controls/dispatch selection), benchmark modes/arms and focused driver arms, contracts/checks/commands, README/AGENTS/package READMEs, and docs/PERFORMANCE, using the topology single|carrier-group, placement pinned|queued, handler contract streaming|buffered, protocol h1|h2 and count axes; preserves historical benchmark rows with annotations rather than rewriting past measurements; provides compatibility aliases/deprecation or coordinated migration as required by public API policy and documents exact old->new mapping; documents LeanIn upstream name mapping and files a separate upstream issue if a LeanIn rename is warranted; adds a reader-facing route-matrix glossary; no behavioral change; full gate, focused route/bench/doc contracts and command inventory checks green; #195 closes.",
      "dependsOn": [
        "B3",
        "B4",
        "B5",
        "H2R",
        "H2C"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
        "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
        "packages/http-server-leanin/HttpServerLeanin/Upgrade.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/check",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md",
        "bench/ServeBench.lean",
        "bench/H1Decompose.lean",
        "bench/H2Decompose.lean",
        "bench/WebSocketBench.lean",
        "bench/lakefile.lean",
        "bench/scripts",
        "bench/contracts",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "tests/suite/lakefile.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "old->new route/handler/benchmark mapping applied with compatibility/deprecation policy; historical rows annotated and preserved; reader-facing route matrix/glossary present",
        "full standard gate, focused route/bench/doc contracts and command inventory checks green; no behavioral change"
      ],
      "commit": "docs: align serving routes and benchmark names with orthogonal matrix"
    },
    {
      "id": "C1",
      "overlap": "advisory",
      "overlapNote": "Touches bench harness/anchors/contracts and docs shared with C2-C4/V2/R1/H2 items; advisory, reconcile at acceptance.",
      "title": "Focused client performance harness, Node/hyper anchors, and canonical baseline",
      "outcome": "Builds the focused client-performance harness before client optimization: fixed-duration measured windows (e.g. 5-10 s) and same-process warmup, multiple alternating rounds, topology/CPU/pinning/load metadata, both client and server CPU; common fast peer per protocol with headroom; anchors Node node:http/node:http2 single process, hyper client explicit single-thread vs multi-thread Tokio, TransportLeanin.Client (per-worker n=1,2,4,8, Standalone, OriginPool) and TransportStd.Client standalone; workloads H1 keep-alive maxConnections sweep, H2 multiplexed streams (m=8, concurrency 1/8/32/64), bodyless/small-body/upload/streaming/duplex/subscription, handshake vs reuse, backpressure; extends contracts/doc-shape checks and inventories, preserves historical cfbench rows as smoke/history; produces clean pre-optimization canonical baseline before any client fast-path work; no client optimization; #196 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/scripts/",
        "bench/contracts/",
        "bench/anchor-node/",
        "bench/anchor-hyper/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "focused client driver/anchors run with fixed-duration warmup rounds, peer headroom, topology/CPU/metadata and client+server CPU; local dry-run clean",
        "focused contracts/doc inventories green; canonical pre-optimization baseline recorded with exact commands/host/construction; historical cfbench rows preserved"
      ],
      "commit": "bench: add focused client performance harness and anchors"
    },
    {
      "id": "C2",
      "overlap": "advisory",
      "overlapNote": "Investigation uses bench/check/docs paths shared with C1/C3/C4/V2; advisory; follows C1 baseline.",
      "title": "Investigate client facade per-request latency and throughput gap vs Node/hyper",
      "outcome": "Profiles the client process against the same fast peer as C1 (callgrind + stage/timing + per-side CPU), compares H1/H2 and LeanIn/TransportStd clients vs Node/hyper; attributes per-request cost across awaited raw send/recv/PinnedEntry/P252 stop-item/IO.Ref/refcount/mark/alloc, blocking-pool/body-source openReader/next, per-request machine/cell allocations, stream dispatch/concurrency, H1 pool/queue behavior, driver scheduling/waits and connection setup vs warm reuse; explains the observed ~1.0-1.5 ms per-request floor and H1/H2 concurrency behavior; compares per-worker Client/Standalone/OriginPool/TransportStd; ranks concrete fix candidates with expected impact/risk and identifies LeanIn upstream asks coordinated with #261 A/B; records commands/host/raw counts/residual uncertainty; no delivery client implementation; #197 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "bench/scripts",
        "bench/contracts",
        "packages/transport-leanin/check",
        "packages/transport-std/check",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "measured client-process profile and Node/hyper comparison with raw counts, commands/host and residual uncertainty; ranked fix candidates and upstream asks",
        "no delivery code outside scratch/reproducible measurement scripts; report reviewed by planner"
      ],
      "commit": "docs: record client facade performance investigation"
    },
    {
      "id": "C3",
      "overlap": "advisory",
      "overlapNote": "Follows C1/C2 and shares Client/Pool/check/bench/docs paths with C4/V2/R1/H2 items; advisory; depends on baseline/investigation.",
      "title": "Implement client fast paths for buffered request/response and H2 stream concurrency",
      "outcome": "Implements the ranked client fast paths from C2, likely covering buffered/small request-response paths with fewer awaited/blocking-pool operations and coalesced writes/reads on the owner lane where safe, reduction of per-request machine/entry/allocation/completion-cell/IO.Ref/stop-item overhead (including adopting relevant LeanIn #261 A/B or pinned-entry improvements), H2 stream concurrency/wakeup/dispatch overhead and H1 pool/maxConnections/backpressure behavior for TransportLeanin.Client (per-worker, Standalone, OriginPool) and TransportStd.Client standalone if warranted; preserves all client behavior/contracts (wire parity, owner-lane/affinity refusals, streaming/duplex/subscription, cancellation/deadline/close/GOAWAY/loss, redirect/cross-origin stripping, defaults/profile merge, signer per attempt/hop/digest/refusal, retry gating, backpressure/queue, TLS/mTLS config); adds/extend loopback contracts with same-run controls and fallback paths; re-runs canonical client benchmark with paired before/after rows and docs; full standard gate green; #198 closes.",
      "dependsOn": [
        "C1",
        "C2"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Client/",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check/",
        "packages/transport-std/TransportStd/Client.lean",
        "packages/transport-std/check/",
        "bench/contracts/",
        "bench/scripts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "client fast paths measured against canonical benchmark with paired before/after rows and preserved contracts/fallback controls",
        "focused client verification/SV contracts and standard full gate green; docs/inventories updated"
      ],
      "commit": "transport-leanin: add client request/response and H2 concurrency fast paths"
    },
    {
      "id": "C4",
      "overlap": "advisory",
      "overlapNote": "Follows C1/C2 and shares bench/Client/docs paths with C3/V2; advisory; can run alongside C3 with reconciliation at acceptance.",
      "title": "Client multi-worker scaling, OriginPool/standalone comparison, and Node cluster anchors",
      "outcome": "Measures and if needed optimizes TransportLeanin.Client scaling across per-worker workers n in {1,2,4,8} (one H2 connection per worker; H1 pool/maxConnections per worker), compares per-worker Client vs Standalone vs OriginPool and TransportStd.Client standalone; establishes comparable Node multi-process/cluster (or worker-process) anchors and hyper runtime thread-count parity (single-thread vs multi-thread Tokio) on the same reference instance; records actual usable CPU topology (nproc, nproc --all, lscpu, affinity, thread env), client/server CPU and connection distribution; workloads cover H1 keep-alive/connection scaling, H2 multiplexed streams with per-worker connections, concurrency/connection sweeps, streaming/upload/duplex where relevant, cold handshake vs reuse and backpressure; fixes any client-side serialization/contention exposed while preserving existing contracts; adds scaling/contract checks and updates docs/PERFORMANCE with canonical rows and exact commands/host/construction; no unrelated serving optimization; #199 closes.",
      "dependsOn": [
        "C1",
        "C2"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Client/",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check/",
        "packages/transport-std/TransportStd/Client.lean",
        "packages/transport-std/check/",
        "bench/contracts/",
        "bench/scripts/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "scaling/anchors run with topology/thread metadata, client/server CPU and connection distribution; canonical rows recorded with exact commands/host/construction",
        "focused client/scale contracts and standard full gate green; existing contracts preserved"
      ],
      "commit": "bench: add client scaling and cluster anchors"
    },
    {
      "id": "D1",
      "overlap": "advisory",
      "overlapNote": "Pin surfaces (bench/package/test lakefiles/manifests) and pin documentation (README/AGENTS/PERFORMANCE/package READMEs) are shared additively with active H2R/B3/C1 and later C2-C4/V2; advisory, reconcile at acceptance; no source behavior changes.",
      "title": "Bump sc-tls-lean to v0.8.0 (record-free TLS 1.3 handshake surface; additive pin refresh)",
      "outcome": "Pins sc-tls-lean v0.8.0 (tag 766d720d0cc55416b634772b192f807265c2e6c2, release 2026-12-19T14:16:23Z) across all bench/package/test lakefiles/manifests with materialized rev read-back; confirms compile-time OpenSSL >=3.5.0 (current dev shell OpenSSL 3.5.8) and that Tls.Session behavior is unchanged; does not adopt/use Tls.Handshake (future QUIC/h3 item only); updates current-pin docs/AGENTS/README/PERFORMANCE statements without rewriting historical rows; runs standard full gate plus transport-leanin/transport-std/websocket-leanin/websocket-std/interop mTLS/H2/WS and TLS contracts green on final bytes; #205 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/transport-std/lakefile.lean",
        "packages/transport-std/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "packages/websocket-std/lakefile.lean",
        "packages/websocket-std/lake-manifest.json",
        "tests/interop/h2/lakefile.lean",
        "tests/interop/h2/lake-manifest.json",
        "tests/interop/mtls/lakefile.lean",
        "tests/interop/mtls/lake-manifest.json",
        "tests/interop/ws/lakefile.lean",
        "tests/interop/ws/lake-manifest.json",
        "tests/sse/lakefile.lean",
        "tests/sse/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "all sc_tls pins read back v0.8.0 tag commit; OpenSSL version and Tls.Session-change audit recorded; no Tls.Handshake adoption",
        "standard full gate and TLS/mTLS/transport/websocket/interop contracts green on final bytes; docs/AGENTS pin statements accurate"
      ],
      "commit": "deps: bump sc-tls-lean to v0.8.0"
    },
    {
      "id": "V2",
      "overlap": "advisory",
      "overlapNote": "Final verification/docs after all items; owns final PERFORMANCE/AGENTS/README and doc-shape contracts, advisory with all preceding doc edits.",
      "title": "v0.26.0 final verification and performance record update",
      "outcome": "After all other v0.26 items land, runs the standard full gate (root build/check/conformance suite), relevant package/route/client/H2 contracts, focused h1-shared-n/h2-shared-n driver and client performance harness at the final tree; captures final before/after rows, callgrind/stage attribution, host/topology/CPU/cgroup construction and exact commands; updates docs/PERFORMANCE.md and bench/scripts/H1-VERIFICATION.md where final rows changed preserving historical sections and ratio units/construction/cadence; updates AGENTS/README/package READMEs inventories for final routes/contracts/commands/rename vocabulary; verifies doc-shape/inventory contracts and formatting; records limitations/non-goals honestly; no new feature work beyond verification/docs corrections; #203 closes.",
      "dependsOn": [
        "H2R",
        "H2C",
        "U261",
        "B3",
        "B4",
        "B5",
        "R1",
        "C1",
        "C2",
        "C3",
        "C4",
        "D1"
      ],
      "ownedPaths": [
        "docs/PERFORMANCE.md",
        "bench/scripts/H1-VERIFICATION.md",
        "bench/contracts/performance-doc-shape.sh",
        "bench/contracts/agents-inventory.sh",
        "README.md",
        "AGENTS.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-std/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "final standard full gate, relevant contracts, focused H1/H2/client benchmark runs and doc-shape/inventory checks green on exact final bytes with commands/host/construction recorded",
        "final docs/PERFORMANCE and inventories accurate and historical rows preserved; limitations recorded"
      ],
      "commit": "docs: record v0.26.0 final verification and performance rows"
    },
    {
      "id": "P1",
      "overlap": "advisory",
      "overlapNote": "Release-hold follow-up after V2; touches all LeanIn pin manifests, loader/dynlib commands, doc-shape/inventory contracts, and current-pin docs; advisory with all merged items.",
      "title": "Pin LeanIn v0.28.1, adopt one-dynlib loader (#214/#216), and verify #217 fixes",
      "outcome": "Pin all LeanIn manifests/lakefiles to v0.28.1 (tag commit 4f6a2556b3f403a14d7bd8c5ce3f7f0a1b1021f3) with rev read-back and verify sc_tls v0.8.0 unchanged; adopt #279 self-contained libleanin_LeanIn.so so active documented/scripted LeanIn runner commands use one --load-dynlib entry, folding #214/#216 loader cleanup across scripts/docs/contracts and exact flag-list assertions while preserving historical rows/commands and R1 annotations; audit v0.28.0/v0.28.1 runtime changes (#283/#284/#286/#287) for downstream compatibility without adopting new HTTP features unless needed; rerun the #217 stress and idle-peer EOF hang repro plus affected PinnedConn/servePinned/group/H1/H2/client contracts and standard full gate on the patched pin; record results and update #217/#214/#216. No release/tag/PR-ready action in the item.",
      "dependsOn": [
        "V2"
      ],
      "ownedPaths": [
        "lake-manifest.json",
        "packages/transport-leanin/",
        "packages/http-server-leanin/",
        "packages/websocket-leanin/",
        "packages/transport-std/",
        "packages/websocket-std/",
        "tests/",
        "bench/",
        "docs/PERFORMANCE.md",
        "README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "LeanIn v0.28.1 pins read back across all manifests; #279 one-dynlib loader commands/contracts/docs green; historical rows/annotations preserved",
        "#217 stress and idle-peer EOF repro plus affected contracts and standard full gate green on patched final bytes; #214/#216/#217 updated"
      ],
      "commit": "deps: pin LeanIn v0.28.1 and adopt one-dynlib loader"
    }
  ]
}
```

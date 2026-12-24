# The machine-line wave

Adopting LeanIn v0.20.0 and migrating sc-http-lean onto the machine runtime line: the forced
dispatcher race-loop migration, the held defunctionalization pass over the CPS seams, the
connect-ownership revival on the migrated surfaces, and the drain adoption. The wave's bench
re-run is the designed before/after experiment for the substrate change.

The wave bases on `main` at `85d0e5e` (v0.22.0 plus the benchmark-attribution work). LeanIn
pins move `v0.18.0` (`1fabec3`) to `v0.20.0` (`b9ec88b`).

## Decisions and scope

- The bump is forced, not optional: LeanIn v0.20.0 retires `Pinned.race2` (the M5 cutover), and
  `packages/transport-leanin/TransportLeanin/H2/Outbound.lean` — the released outbound dispatcher —
  races its read arm against its wake arm through `Pinned.race2`. The migration target is the M4
  machine-await composition (machine-await in pinned bodies with owner-lane delivery) plus M3A's
  native-transport-abort preservation, replacing the hand-simulated loser-cell discipline where
  the machine substrate now provides it.
- The defunctionalization pass covers the 12 non-check source files carrying `Task.EAsync`
  (the `EA` monad and the `Fx` fixture driver), migrating them to the machine line under the M1
  shape oracle: `tracePair` verifies each migrated surface against its reference-CPS shape. The
  pure `Http/` core is untouched — it holds no effects and the purity gate stays as delivered.
- Connect ownership (#97) and owner affinity (#87) revive after the dispatcher migration so the
  placement work is written once, on the migrated surfaces: `Runtime.placeOn`
  (`Net.lean:1100`) and `connectPinnedChecked` (keyed by the registering step's owner) are the
  substrate; the shelved branch `wi/outbound-placement` (@ `f12dab3`) is the design record and its
  race2-based parts are rewritten, not ported.
- The drain adoption (#89) moves `serveDispatched` teardown onto the A197 episode `drain`
  combinator (`Async/Service.lean`), composed with A189 handler cancellation, keeping the typed
  per-task outcomes that distinguish clean close from failure — the recorded consumer requirement.
- The bench re-measure cadence fires with the bump: the substrate sits under every canonical row
  in `docs/PERFORMANCE.md`, so the 0.18-era figures are re-run at 0.20.0 on the same matrix and
  contract shape. The pair is the designed before/after experiment for the machine VM's effect on
  the surfaces sc-http-lean ships.
- The v0.21.0 bump and the flip of the two retained pinned-route awaits (W5): LeanIn v0.21.0
  ships the awaited-pinned-connection waiter-delivery fix (leanin#217) on the connection route's
  owner push, plus `PinnedConn.recvWith?` (#209), the documented heterogeneous select idiom
  (#211), the plain-executor carrier snapshot (#212), compiled `finally`/bracket finalization
  (#205), teardown ordering and `Runtime.Drain`/`Service.drainWith` (#208/#197), the listener
  abort-flake fix (#207), and the SPSC/MPSC handoff cores (#214/#215). W2's interim CPS retention
  at `recvEvent`/`sendEventPinned` names leanin#217 and the pin bump as its flip condition, so
  W5 pins all five manifests to `v0.21.0` (`65072940...`), flips those two awaits to the machine
  line, re-measures `h2-serve` at workers=4 with the >=10-consecutive-clean bar, records the
  0.20.0/0.21.0 bench pair, and posts the result and keep-list update on leanin#217. The other
  0.21.0 adoptions are items in the same wave, each unblocked now that v0.21.0 shipped: W6 the
  plain-executor carrier snapshot in the bench drivers (#114), W7 the documented heterogeneous
  select idiom in the websocket socket view (#113), W8 the machine-form cancelable receive over
  PinnedConn (#112), and W4 the drain adoption (#89).
- The LaneHandoff adoption (W13, issue #121): leanin v0.21.0 ships `LeanIn.Runtime.LaneHandoff`
  (SPSC #214, MPSC + control ring #215, wake adapters). W13 evaluates the hand-rolled
  `Std.Mutex`/`Std.Condvar` `CommandMailbox` in the outbound seam and the `Channel`-based
  `Dispatch.Mailbox` pool against MPSC and the wake adapters, keeping the observable offer/withheld/
  shutdown/counts semantics. It depends on W11 because it shares `Outbound.lean` and `check/`.
  Accepted partial disposition: Dispatch adopted; outbound measured and reverted (see W13
  disposition below).
  The handoff campaign's fixed-worker rows do not show MPSC beating the native-core Channel in
  leanin's driver, so the item decides the `Dispatch.Mailbox` swap on a paired measurement and
  treats the hand-rolled `CommandMailbox` as the primary candidate.
  Gated on the leanin `v0.22.1` tag and leanin#229 (both satisfied): the contract and prototype may be prepared on
  the current pin, but the production swaps land on the `v0.22.1` tag (no pinning the moving release
  branch) and #229 must be fixed or bounded with MPSC stress evidence before the `CommandMailbox`
  swap lands; the conductor holds dispatch until the gate clears.
- The h2-serve-4 machine-line regression fix (W14, issue #124, attribution on #123): W10's same-session
  paired run recorded arm A (v0.20.0 pin + interim retention) at 8693.72 req/s against arm B (v0.21.0
  pin + machine-line flip) at 4863.56 req/s, A higher in all three rounds. A scratch 2x2 factorial
  (pin x flip, arms A 397cca4 / B b09aa43 / C a90b7cb / D 028bf27) attributed the drop to the flip
  itself (C vs D: D slower in 9/9 rounds across three sessions, median drop ~35% / ~23% / ~26%; pin
  bump and ownerPush exonerated, leanin#231 closed as not-LeanIn).
  The fix is the larger machine, not a CPS revert: replace the per-event mini-machines in H2.lean's
  connection event loop with one long-lived compiled machine per connection that recurses over events
  and machine-calls the receive/send machines directly (#124), one route.run per connection. W14
  records the factorial and a same-session paired pre-fix vs fix h2-serve-4 measurement in
  docs/PERFORMANCE.md, matching or beating the CPS-retention baseline at workers=4 with at least 10
  consecutive clean runs. It follows W11 and W12 (shared H2/Server/bench/docs paths).
- The WebSocket bench arm (W15, issue #125): WebSocket server-side is structurally on the pinned
  fast path (`serveUpgrade` runs the handover continuation inside the pinned connection body on the
  accepted `PinnedConn`'s owner lane; no mailbox or shared push), and the client runs through
  `TransportLeanin.openStream` / `Stream.takeover?`. But no WebSocket throughput has ever been
  measured here (the matrix covers h1/h2 serving and the outbound dispatcher only). W15 adds the
  arm(s): upgrade + echo round-trip latency, small-message throughput at NATS-like sizes, the
  `WebSocketLeanin.Socket` / `BufReader` path consumers use, and pinned vs unpinned client
  transport; records the rows in docs/PERFORMANCE.md with construction, load, and re-measure
  cadence, behind a shape-only bench contract. Follows W12 and W14 (shared bench/docs/AGENTS
  paths).
- The LeanIn v0.22.1 pin bump (W16): v0.22.0 was tagged at `1970f969` and carried the
  direct-machine fast path, the compiled item guard (#223), plain machine-awaitable pinned receive
  (#224), bracket settlement (#225) and the #229 fix; its pin attempt was blocked by leanin#233
  (the serveShared handler-entry regression, C5 same-loop pool contract 4/20 intermittent).
  v0.22.1 is tagged at `cc6a4c3987580e1473dd51e3fe70974e92933d1b` and carries the #233 fix
  `fe81681`. W16 pins all six surfaces (four lakefiles, six manifests, README/AGENTS/THIRD_PARTY
  statements) to v0.22.1 with rev read-back and the full gate + bench contracts green, including a
  >=20-run C5 repeat with zero failures and the 40/40 multi-carrier h2 repro. W13 (LaneHandoff
  adoption) follows W16 on the bumped tree; its gate (the tag and leanin#229) is satisfied.
- What stays blocked, unchanged: #15 and #14 (their blocker is Lean core `Std.Async`, unfiled
  upstream — leanin 0.20.0 does not touch it) and #70 (provisioning decision, ours).

## Interfaces

Interfaces this wave consumes or moves are declared in the JSON block below: the dispatcher's
wake/await composition (rewritten by W1, consumed by W3), the `Fx` fixture driver and `EA`
composition (moved by W2), and the drain combinator's adoption surface (W4).

## Not in this wave

- `transport-std` cancellation and deterministic close (#15, #14) — blocked upstream on Lean core
  `Std.Async`, unchanged by leanin 0.20.0.
- Autobahn provisioning (#70) — our own decision, still unmade.
- New protocol work: no gRPC, no GraphQL, no new public routes. The wave is adoption,
  migration, and revival.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "W1's forced pin bump breaks W2-owned files at compile time: LeanIn v0.20.0 moved Runtime.race and Runtime.awaitPromiseE to Leaf.race/Leaf.awaitPromiseE with a new Hooks parameter (Leaf.lean:423/208), used at Exchange.lean:502/2459, plus the Spawn.spawnCallerLane rename. The full gate cannot go green at the new pin without mechanical compile fixes in W2-owned files, and W2 is serialized behind W1. Declaring Exchange.lean shared between W1 and W2: W1 applies minimal mechanical fixes (namespace moves + Hooks plumbing, no behavior change) with a claim, and W2 re-owns the file during its migration pass.",
      "changes": [
        {
          "item": "W1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "basis": "shared-surface"
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "W1 census found one more forced-bump compile breakage outside revision 2's class as recorded: packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean:876 uses LeanIn.Runtime.awaitPromiseE (moved to LeanIn.Runtime.Leaf.awaitPromiseE with Hooks at v0.20.0). The file is owned by nobody: W1 owns check/contracts/ only and W2's list has no http-server check files. Granting it to W1 with a claim, and to W2 for its migration pass on the same terms as Exchange.lean: W1 applies the mechanical namespace-move fix, W2 re-owns during migration. No other item owned the path, so no overlap-based shared-surface applies; the boundary basis is used because no in-flight item owned the file.",
      "changes": [
        {
          "item": "W1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ]
        },
        {
          "item": "W2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "tests"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#steering",
      "reason": "W1 census (notes/w1-s1b-census.md) found one more orphan file owned by nobody: packages/transport-leanin/check/Main.lean carries five LeanIn.Runtime.awaitPromiseE sites (3155, 3462, 3468, 4446, 4453) that the v0.20.0 pin retires; the file is in neither item's ownedPaths and W1's full gate cannot go green without the mechanical namespace-move fix. Granted to both items on the same terms as revision 3: W1 applies the mechanical fix with a claim, W2 re-owns during its migration pass. Boundary basis: no in-flight item owned the file, and a brand-new grant to two items is not expressible as shared-surface (amendmentKind classifies ownership only when the path overlaps an existing owned path).",
      "changes": [
        {
          "item": "W1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "packages/transport-leanin/check/Main.lean"
          ]
        },
        {
          "item": "W2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests",
            "packages/transport-leanin/check/Main.lean"
          ]
        }
      ]
    },
    {
      "revision": 5,
      "source": "#steering",
      "reason": "W1 census addendum (surfaced when the S2 coder built the outbound profile contracts): three more orphan files owned by nobody carry the retired LeanIn.Runtime.awaitPromiseE - packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean:282, H2OutboundProfileFanoutContract.lean:297, H2OutboundProfileCloseContract.lean:312. All are mechanical namespace moves to LeanIn.Runtime.Leaf.awaitPromiseE with hooks in scope; they block the profile contracts' build+run in the S2 slice-scoped verification. Granted to both items on the same terms as revisions 3 and 4: W1 applies the mechanical fixes with a claim list, W2 re-owns during its migration pass. Boundary basis: no in-flight item owned any of the three.",
      "changes": [
        {
          "item": "W1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "packages/transport-leanin/check/Main.lean"
          ],
          "to": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md",
            "packages/transport-leanin/check/Main.lean",
            "packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileFanoutContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileCloseContract.lean"
          ]
        },
        {
          "item": "W2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests",
            "packages/transport-leanin/check/Main.lean"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests",
            "packages/transport-leanin/check/Main.lean",
            "packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileFanoutContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileCloseContract.lean"
          ]
        }
      ]
    },
    {
      "revision": 6,
      "source": "#proposal",
      "reason": "W2 wiki stage found doc gaps: 11 new check targets absent from AGENTS.md check inventory and import-closure build order, READMEs missing the new seam/h1-machine contracts, and two CLI usage strings omitting parsed flags (bench/ServeBench.lean --metered, bench/scripts/run-cpu-split.sh --server-bin/--git-head). Grant W2 a doc slice on the wiki-identified paths so the item's record is complete at report; comment/doc wording only, no behavior change.",
      "changes": [
        {
          "item": "W2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests",
            "packages/transport-leanin/check/Main.lean",
            "packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileFanoutContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileCloseContract.lean"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/TransportLeanin/Refinement.lean",
            "packages/transport-leanin/TransportLeanin/Config.lean",
            "packages/transport-leanin/TransportLeanin/Error.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
            "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/http-server-leanin/HttpServerLeanin/H1.lean",
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
            "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
            "tests",
            "packages/transport-leanin/check/Main.lean",
            "packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileFanoutContract.lean",
            "packages/transport-leanin/check/H2OutboundProfileCloseContract.lean",
            "AGENTS.md",
            "README.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "bench/ServeBench.lean",
            "bench/scripts/run-cpu-split.sh"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 7,
      "source": "#user",
      "reason": "user directed: the fix for the h2-serve-4 machine-line regression is the long-lived compiled event-loop machine (#124), not a CPS-retention revert; outcome/evidence/ownership retargeted accordingly (W12's bench/docs and W11's H2/Server paths added)",
      "changes": [
        {
          "item": "W14",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/http-server-leanin/HttpServerLeanin/H2.lean",
            "packages/http-server-leanin/HttpServerLeanin/Server.lean",
            "packages/http-server-leanin/check",
            "tests/suite",
            "bench",
            "docs/PERFORMANCE.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "W14",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "2x2 factorial paired h2-serve-4 runs alternating in one session (four combo trees built outside the repo by git archive + patch, no repo source change), raw rounds and host load recorded",
            "docs/PERFORMANCE.md records the attribution and construction",
            "bench shape contracts and full gate green",
            "if the pin bump is implicated: measurement-only ownerPush-revert variant run and the result posted on scidonia/leanin#231"
          ],
          "to": [
            "the connection event loop is one compiled PinnedConn-carried machine (one route.run per connection, not one per event), with existing H2 contracts, W3/W4/W5 trace contracts and the 40/40 multi-carrier repro green on the final bytes",
            "same-session paired h2-serve-4 measurement of the fix against the CPS-retention baseline and the pre-fix flip arm (alternating arms, raw rounds, host load, p50/p99; >=10 consecutive clean runs at workers=4)",
            "docs/PERFORMANCE.md records the 2x2 factorial attribution and the paired fix measurement with construction and limits",
            "bench shape contracts and the full check gate green; #124 closes with the merge",
            "if profiling shows the residual is in LeanIn's route/await rather than our conversion: anchors/repro posted on #123 and sent to the leanin conductor"
          ]
        },
        {
          "item": "W14",
          "field": "outcome",
          "kind": "criterion",
          "from": "A 2x2 factorial paired measurement on h2-serve-4 (v0.20.0 pin vs v0.21.0 pin x retention vs machine-line flip) in one alternating session attributes the ~44% regression recorded at W10 to the pin bump, the two-await flip, or their interaction, recorded in docs/PERFORMANCE.md with raw rounds, host load and the p50/p99 rows; if the pin bump is implicated, a measurement-only variant (e.g. reverting only leanin#217's ownerPush routing in the pin checkout) narrows it and the paired numbers and owner-lane/shared delivery counts are posted on scidonia/leanin#231.",
          "to": "The W10 h2-serve-4 regression (~44%, attributed by the paired 2x2 factorial to the v0.20.0->v0.21.0 machine-line flip: 8693.72 vs 4863.56 req/s, pin bump and ownerPush exonerated) is fixed by replacing the per-event mini-machines in H2.lean's connection event loop with ONE long-lived compiled machine per connection that recurses over events and machine-calls the receive/send machines directly (scidonia/sc-http-leanin#124), one route.run per connection rather than one per event. The moved loop keeps the existing semantics (W3/W4/W5 contracts and 40/40 multi-carrier repro green). docs/PERFORMANCE.md records the factorial attribution and a same-session paired pre-fix vs fix h2-serve-4 measurement with raw rounds, host load and p50/p99 rows; the fix matches or beats the CPS-retention baseline (a90b7cb) at workers=4 with >=10 consecutive clean runs. If profiling shows the residual cost lives in LeanIn's compiled pinned route/machine-lowered await rather than our conversion, anchors and repro are posted on scidonia/sc-http-lean#123 (and the leanin conductor)."
        }
      ]
    },
    {
      "revision": 8,
      "source": "#steering",
      "reason": "user pre-authorized retargeting the W16 pin bump to the leanin#233 fix tag v0.22.1 (cc6a4c3987580e1473dd51e3fe70974e92933d1b): the v0.22.0 pin was blocked by the serveShared handler-entry regression (#233), fixed in v0.22.1",
      "changes": [
        {
          "item": "W16",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "all six manifests and materialized checkouts read back to the v0.22.0 tag commit 1970f969e747ee680efae4af3e7a5a50bb4c753b",
            "full check gate green at the bumped pin (root build/checks/suite plus the route/dispatch/h2 and adapter contracts)",
            "pin statements in the READMEs/AGENTS/THIRD_PARTY updated to v0.22.0",
            "bench contracts and the agents inventory green"
          ],
          "to": [
            "all six manifests and materialized checkouts read back to the v0.22.1 tag commit cc6a4c3987580e1473dd51e3fe70974e92933d1b",
            "full check gate green at the bumped pin (root build/checks/suite plus the route/dispatch/h2 and adapter contracts)",
            "C5 same-loop pool contract repeated >=20 runs with zero failures (the #233 regression fix) and the 40/40 multi-carrier h2 repro",
            "pin statements in the READMEs/AGENTS/THIRD_PARTY updated to v0.22.1",
            "bench contracts and the agents inventory green"
          ]
        },
        {
          "item": "W16",
          "field": "outcome",
          "kind": "criterion",
          "from": "All six LeanIn pin surfaces move to v0.22.0 (tag commit 1970f969e747ee680efae4af3e7a5a50bb4c753b, rev read back from each manifest and materialized checkout): the four adapter/contracts lakefiles, the six manifests (three adapters, nested contracts, tests/suite, bench), the pin statements in the READMEs/AGENTS/THIRD_PARTY, and the full check gate plus bench contracts are green at the new pin. W13 (LaneHandoff adoption) follows on the bumped tree, its gate (the tag and leanin#229) now satisfied.",
          "to": "All six LeanIn pin surfaces move to v0.22.1 (tag commit cc6a4c3987580e1473dd51e3fe70974e92933d1b, rev read back from each manifest and materialized checkout; carries the #233 fix fe81681): the four adapter/contracts lakefiles, the six manifests (three adapters, nested contracts, tests/suite, bench), the pin statements in the READMEs/AGENTS/THIRD_PARTY, and the full check gate plus bench contracts are green at the new pin, including a >=20-run C5 same-loop pool repeat with zero failures and the 40/40 multi-carrier h2 repro. W13 (LaneHandoff adoption) follows on the bumped tree, its gate (the tag and leanin#229) now satisfied."
        }
      ]
    },
    {
      "revision": 9,
      "source": "#steering",
      "reason": "W13's outcome requires a paired bench before/after recorded in docs/PERFORMANCE.md (and the bench harness may need a paired arm); add bench and docs/PERFORMANCE.md to its owned paths before dispatch",
      "changes": [
        {
          "item": "W13",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/transport-leanin/check",
            "packages/http-server-leanin/check",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
            "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
            "packages/transport-leanin/check",
            "packages/http-server-leanin/check",
            "AGENTS.md",
            "bench",
            "docs/PERFORMANCE.md"
          ],
          "basis": "boundary"
        }
      ]
    }
  ],
  "collector": "dag/v023-machine-line",
  "base": "85d0e5effed7c99a1b0bf4981fbd3e4066d8bac4",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "DISPATCH-LOOP",
      "name": "outbound dispatcher wake/await composition",
      "owner": "W1",
      "surface": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean"
      ]
    },
    {
      "id": "CPS-SEAMS",
      "name": "EA composition and Fx fixture driver",
      "owner": "W2",
      "surface": [
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean"
      ]
    },
    {
      "id": "DRAIN-ADOPTION",
      "name": "serveDispatched teardown via the episode drain combinator",
      "owner": "W4",
      "surface": [
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean"
      ]
    }
  ],
  "items": [
    {
      "id": "W1",
      "title": "Bump to LeanIn v0.20.0 and migrate the dispatcher off race2",
      "outcome": "All five LeanIn pins read back v0.20.0 (b9ec88b); the outbound dispatcher's race loop runs on the M4 machine-await composition with M3A abort preservation, the loser-cell hand simulation retired where the substrate provides it; the full check gate is green at the new pin; and docs/PERFORMANCE.md's canonical rows are re-run at 0.20.0 on the same matrix and contract shape, recording the 0.18-vs-0.20 pair.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
        "bench",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "packages/transport-leanin/check/Main.lean",
        "packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean",
        "packages/transport-leanin/check/H2OutboundProfileFanoutContract.lean",
        "packages/transport-leanin/check/H2OutboundProfileCloseContract.lean"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "manifest rev read-back against the tag commit at both pin steps",
        "the dispatcher's race-loop migration red-first: the retired race2 compile failure at base recorded as the base observation, green on final bytes",
        "the full check gate green at v0.20.0 including the h2 route blocks and the conformance suite",
        "the bench re-run: same matrix, same contract shape, 0.18/0.20 pair recorded in docs/PERFORMANCE.md with construction stated",
        "split final review with planner sign-off"
      ],
      "commit": "leanin: pin v0.20.0 and run the dispatcher race loop on the machine line"
    },
    {
      "id": "W2",
      "title": "Defunctionalization pass over the CPS seams",
      "outcome": "The 12 non-check source files carrying Task.EAsync run on the machine line under the M1 shape oracle: each migrated surface's tracePair record pairs against its reference-CPS shape, the EA composition and the Fx fixture driver move with them, the purity gate still reports an effect-free Http/ core, and the full check gate plus the complete contract suite stay green on the migrated bytes.",
      "dependsOn": [
        "W1"
      ],
      "consumes": [
        "DISPATCH-LOOP"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/TransportLeanin/Refinement.lean",
        "packages/transport-leanin/TransportLeanin/Config.lean",
        "packages/transport-leanin/TransportLeanin/Error.lean",
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "packages/http-server-leanin/HttpServerLeanin/Compat.lean",
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
        "packages/http-server-leanin/HttpServerLeanin/H1.lean",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/HttpServerLeanin/StdHandler.lean",
        "packages/http-server-leanin/check/SseWebSocketInterleavingContract.lean",
        "tests",
        "packages/transport-leanin/check/Main.lean",
        "packages/transport-leanin/check/H2OutboundProfileRoutingContract.lean",
        "packages/transport-leanin/check/H2OutboundProfileFanoutContract.lean",
        "packages/transport-leanin/check/H2OutboundProfileCloseContract.lean",
        "AGENTS.md",
        "README.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "bench/ServeBench.lean",
        "bench/scripts/run-cpu-split.sh"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "per-surface tracePair shape pairing: each migrated file's machine form pairs against its reference-CPS shape under the M1 oracle",
        "the purity gate still reports an effect-free Http/ core on the migrated bytes",
        "the full check gate plus the complete contract suite green on the migrated tree",
        "the Fx fixture driver migrated and its contracts green",
        "split final review with planner sign-off"
      ],
      "commit": "machine: migrate the CPS seams to the async-def machine line"
    },
    {
      "id": "W5",
      "title": "Bump to LeanIn v0.21.0 and flip the retained pinned-route awaits",
      "outcome": "All five LeanIn pins move to v0.21.0 with manifest revisions verified against the tag commit (65072940...); the two pinned-route awaits W2 retained in CPS (recvEvent, sendEventPinned in HttpServerLeanin/H2.lean) return to the machine line now that the awaited-pinned-connection waiter delivery fix (leanin#217) is in the release, with the flip-condition keep-list entries updated; the full check gate and the h2 contract blocks stay green at the new pin; h2-serve at --workers 4 is re-measured on the reference instance (>=10 consecutive clean runs) with the 0.20.0/0.21.0 bench pair recorded in docs/PERFORMANCE.md and the measured result and keep-list update posted on leanin#217.",
      "dependsOn": [
        "W2"
      ],
      "consumes": [
        "CPS-SEAMS"
      ],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "bench/",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "all five manifests resolve v0.21.0 with the rev read back to the tag commit 65072940b3526cebdc3ae7163676362059f760ce",
        "the two retained pinned-route awaits (recvEvent, sendEventPinned) on the machine line; the flip-condition keep-list entries updated",
        "the h2-serve multi-carrier repro green: >=10 consecutive clean runs at --workers 4 on the reference instance",
        "the 0.20.0/0.21.0 bench pair recorded in docs/PERFORMANCE.md with construction stated",
        "full check gate and h2 contract blocks green at the new pin",
        "the measured result and keep-list update posted on leanin#217"
      ],
      "commit": "leanin: pin v0.21.0 and flip the pinned-route awaits to the machine line"
    },
    {
      "id": "W3",
      "title": "Connect ownership and owner affinity on the migrated surfaces",
      "outcome": "A task running on any driven lane can open an outbound h2 connection placed on its own lane (the isOwner preflight relaxed to the keyed composition), the wake push keys to connectPinnedChecked's returned owner index, and the discriminating contract pins owner == k with siblings opening streams over it; #87's owner-affinity client follows on the same surface.",
      "dependsOn": [
        "W2"
      ],
      "consumes": [
        "DISPATCH-LOOP",
        "CPS-SEAMS"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "packages/transport-leanin/TransportLeanin/Config.lean",
        "packages/transport-leanin/check/contracts/",
        "packages/websocket-leanin/peer/peer.c",
        "packages/websocket-leanin/check/",
        "packages/transport-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the placement contract red-first: the isOwner preflight refusal at base recorded as the base observation against current bytes, green after the relax",
        "the wake-key contract: the push keys to the returned owner index, owner == k, siblings open streams over the connection",
        "#87's owner-affinity client green on the same surface",
        "the shelved wi/outbound-placement design record carried forward with its race2-based parts rewritten",
        "split final review with planner sign-off"
      ],
      "commit": "transport-leanin: connect ownership and owner affinity on the machine line"
    },
    {
      "id": "W4",
      "title": "Adopt the episode drain combinator in serveDispatched teardown",
      "outcome": "serveDispatched's teardown runs on the A197 drain combinator composed with A189 handler cancellation: stop accepting, drain or cancel in-flight handlers, close, with typed per-task outcomes distinguishing clean close from failure at every step, and the drain contract pinning the lossless property on the group route.",
      "dependsOn": [
        "W2",
        "W5"
      ],
      "consumes": [
        "CPS-SEAMS",
        "DRAIN-ADOPTION"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/contracts/",
        "packages/http-server-leanin/README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the drain contract red-first on current bytes: the hand-rolled teardown's observable behavior captured, then the combinator's lossless property pinned",
        "typed outcomes at every teardown step, verified against the A189 cancellation surface",
        "the package's dispatch contracts green on the adopted bytes",
        "review with planner sign-off"
      ],
      "commit": "http-server-leanin: serveDispatched teardown on the episode drain combinator"
    },
    {
      "id": "W6",
      "title": "Adopt the plain-executor carrier snapshot in the benchmark drivers",
      "outcome": "The benchmark drivers capture Executor.carrierSnapshot per pass alongside the headline figures (CPU burn vs parked waiting corroboration, per carrier), never asserted and never in a metered-only pass; docs/PERFORMANCE.md's construction section states the corroboration and its cadence; the bench shape contracts stay green.",
      "dependsOn": [
        "W5"
      ],
      "ownedPaths": [
        "bench/",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a bench pass emits a carrier snapshot beside its headline rows (construction stated, cadence recorded, values never asserted)",
        "docs/PERFORMANCE.md construction section documents the corroboration",
        "bench shape contracts green on the changed drivers"
      ],
      "commit": "bench: capture the plain-executor carrier snapshot beside the headline rows"
    },
    {
      "id": "W7",
      "title": "Adopt the documented heterogeneous select idiom in the websocket socket view",
      "outcome": "The websocket socket view's read path uses the leanin#211 documented heterogeneous-awaitable select idiom for its {read, timer, stop} composition instead of an invented wrapper shape; the view's observable behavior is unchanged and the socket contract suite stays green; the README/module doc points at the idiom.",
      "dependsOn": [
        "W5",
        "W3"
      ],
      "ownedPaths": [
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "packages/websocket-leanin/README.md",
        "packages/websocket-leanin/check/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the socket view's read composition uses the documented leanin#211 idiom (the idiom reference recorded in the module doc)",
        "the socket contract suite green unchanged on the adopted bytes",
        "review with planner sign-off"
      ],
      "commit": "websocket-leanin: adopt the documented heterogeneous select idiom in the socket view"
    },
    {
      "id": "W8",
      "title": "Adopt the machine-form cancelable receive over PinnedConn",
      "outcome": "The hand-composed select + Join-cell + outcome-await read races in the h2 carrier and websocket read paths adopt leanin#209's machine-form cancelable receive over PinnedConn (per-call deadline, caller-owned stop racing arm with settle-before-return, three-way data/EOF/stall result, typed Net.Error preserved); the contracts pin the typed outcomes surviving scope cancellation and per-call controls; the red-first contract records the pre-adoption hand-composed race.",
      "dependsOn": [
        "W5",
        "W3",
        "W7"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/TransportLeanin/H2/Carrier.lean",
        "packages/transport-leanin/TransportLeanin/H2/Pool.lean",
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean",
        "packages/transport-leanin/check/",
        "packages/websocket-leanin/check/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the adoption contract records the pre-adoption hand-composed race (red-first or a recorded base observation) and the typed outcomes after adoption",
        "per-call deadline and stop controls pinned through the read paths",
        "typed Net.Error constructors survive the receive path (not message-flattened)",
        "full check gate and the h2/websocket contract blocks green"
      ],
      "commit": "transport-leanin: adopt the machine-form cancelable receive in the read paths"
    },
    {
      "id": "W9",
      "title": "Flip the remaining compiled-bracket keep-list shells onto the machine line",
      "outcome": "The eleven CPS keep-list shells retained by W2 with flip condition leanin#205 (H2.lean producer/reader spawn and bracket shells, Server.lean serveShared finalizer and mailboxJob spawn shells, Exchange.lean guard/finalizer and spawn shells) run on the v0.21.0 compiled bracket/finalizer/spawn composition, with behavior preserved and pinned against their reference CPS shapes, the keep-list comments retired, and the full check gate plus the h2/transport/websocket contract blocks green (#117).",
      "dependsOn": [
        "W5",
        "W4",
        "W8"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/check/",
        "packages/http-server-leanin/check/",
        "tests/",
        "AGENTS.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "per-site trace-pair shape pairing against the reference CPS shape under the M1 oracle (or a recorded base observation where the boundary is genuinely absent)",
        "the keep-list comments retired and replaced with repository-sentence mapping notes",
        "the full check gate plus the h2, transport-leanin and websocket-leanin contract blocks green",
        "split final review with planner sign-off"
      ],
      "commit": "machine: flip the compiled-bracket keep-list shells onto the machine line"
    },
    {
      "id": "W10",
      "title": "Paired v0.20.0/v0.21.0 h2-serve-4 measurement",
      "outcome": "The v0.20.0 interim-retention and v0.21.0 flipped-machine-line h2-serve-4 arms are re-measured in one comparable setup (same session, alternating arms or the leased reference instance with both trees built and load conditions recorded), and docs/PERFORMANCE.md records the paired result in place of the cross-run numbers (#120).",
      "dependsOn": [],
      "ownedPaths": [
        "bench/",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "both trees built and measured in one setup with recorded load conditions and alternating arms",
        "docs/PERFORMANCE.md updated with the paired h2-serve-4 rows and construction",
        "bench shape contracts green"
      ],
      "commit": "bench: paired v0.20.0/v0.21.0 h2-serve-4 measurement"
    },
    {
      "id": "W11",
      "title": "Adopt PinnedConn.recvWith? at the remaining pinned-conn read sites",
      "outcome": "The remaining pinned-conn read sites outside the W8 owned paths (H2.lean, Server.lean, Outbound.lean) use the v0.21.0 cancelable PinnedConn.recvWith? (leanin#209) with per-call stop/deadline controls and typed outcome shapes preserved (#119).",
      "dependsOn": [
        "W9"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/check/",
        "packages/http-server-leanin/check/",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "per-call stop/deadline/typed-outcome contract for the adopted read sites, red-first at the pre-change bytes",
        "full check gate plus h2/transport-leanin contract blocks green"
      ],
      "commit": "transport/http-server: adopt PinnedConn.recvWith? at remaining pinned-conn read sites"
    },
    {
      "id": "W12",
      "title": "h1 cycle decomposition rider: response-encode, warm full-cycle, allocations",
      "outcome": "#96's decomposition rider is implemented: response-encode isolated from the socket, full-cycle on a warm connection, and allocation counts, with the resulting attribution recorded in docs/PERFORMANCE.md against the h1-shared 39.3us/request baseline (the pure-core parse is ~12%, the remainder named).",
      "dependsOn": [
        "W10"
      ],
      "ownedPaths": [
        "bench/",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "new decomposition arms behind the bench shape contracts (shape pinned, values not)",
        "docs/PERFORMANCE.md records the decomposition with construction and limits",
        "full check gate green"
      ],
      "commit": "bench: h1 cycle decomposition arms"
    },
    {
      "id": "W13",
      "title": "Adopt LaneHandoff Mpsc/SPSC for the dispatch and outbound crossings",
      "outcome": "The outbound CommandMailbox and the Dispatch mailbox pool run on LeanIn.Runtime.LaneHandoff (Mpsc with the wake adapters) instead of a hand-rolled Mutex/Condvar queue and Task.Sync.Channel, with the offer/full/closed/withheld/shutdown semantics and observable counts unchanged and a paired bench recorded.",
      "dependsOn": [
        "W11"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/http-server-leanin/HttpServerLeanin/Dispatch.lean",
        "packages/transport-leanin/check",
        "packages/http-server-leanin/check",
        "AGENTS.md",
        "bench",
        "docs/PERFORMANCE.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "red-first contracts pinning offer/full/closed/withheld ordering, wake cell, shutdown report and MailboxCounts at both crossings",
        "paired bench before/after (h2-serve, dispatcher, outbound arms) recorded in docs/PERFORMANCE.md",
        "full gate and the h2/transport/serve contracts"
      ],
      "commit": "transport/http-server: adopt LaneHandoff for the dispatch and outbound crossings"
    },
    {
      "id": "W14",
      "title": "Fold the h2 connection event loop into one long-lived compiled machine (fixes the h2-serve-4 machine-line regression)",
      "outcome": "The W10 h2-serve-4 regression (~44%, attributed by the paired 2x2 factorial to the v0.20.0->v0.21.0 machine-line flip: 8693.72 vs 4863.56 req/s, pin bump and ownerPush exonerated) is fixed by replacing the per-event mini-machines in H2.lean's connection event loop with ONE long-lived compiled machine per connection that recurses over events and machine-calls the receive/send machines directly (scidonia/sc-http-leanin#124), one route.run per connection rather than one per event. The moved loop keeps the existing semantics (W3/W4/W5 contracts and 40/40 multi-carrier repro green). docs/PERFORMANCE.md records the factorial attribution and a same-session paired pre-fix vs fix h2-serve-4 measurement with raw rounds, host load and p50/p99 rows; the fix matches or beats the CPS-retention baseline (a90b7cb) at workers=4 with >=10 consecutive clean runs. If profiling shows the residual cost lives in LeanIn's compiled pinned route/machine-lowered await rather than our conversion, anchors and repro are posted on scidonia/sc-http-lean#123 (and the leanin conductor).",
      "dependsOn": [
        "W11",
        "W12"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check",
        "tests/suite",
        "bench",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the connection event loop is one compiled PinnedConn-carried machine (one route.run per connection, not one per event), with existing H2 contracts, W3/W4/W5 trace contracts and the 40/40 multi-carrier repro green on the final bytes",
        "same-session paired h2-serve-4 measurement of the fix against the CPS-retention baseline and the pre-fix flip arm (alternating arms, raw rounds, host load, p50/p99; >=10 consecutive clean runs at workers=4)",
        "docs/PERFORMANCE.md records the 2x2 factorial attribution and the paired fix measurement with construction and limits",
        "bench shape contracts and the full check gate green; #124 closes with the merge",
        "if profiling shows the residual is in LeanIn's route/await rather than our conversion: anchors/repro posted on #123 and sent to the leanin conductor"
      ],
      "commit": "http-server-leanin: fold the h2 connection event loop into one compiled machine"
    },
    {
      "id": "W15",
      "title": "WebSocket bench arm: echo and small-message throughput over the pinned upgrade route",
      "outcome": "WebSocket throughput is measured and recorded (issue #125): the serving bench gains a WebSocket arm (or arms) over serveUpgrade with WebSocketLeanin.connect on a pinned transport, covering upgrade + echo round-trip latency (p50/p99), small-message throughput at NATS-like sizes, the Socket view/BufReader path consumers use, and pinned vs unpinned client transport; docs/PERFORMANCE.md records the rows with construction, host load, and re-measure cadence, and a bench shape contract pins the arm output shape (values never asserted).",
      "dependsOn": [
        "W12",
        "W14"
      ],
      "ownedPaths": [
        "bench",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "packages/websocket-leanin/README.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the WebSocket bench arm(s) and their shape contract run green in the bench gate",
        "docs/PERFORMANCE.md records the WebSocket rows with construction, load, and limits (load-generator ceiling control included)",
        "if the pinned upgrade route shows the same per-event cost pattern as #123 it is recorded as evidence for #124/#123 rather than worked around",
        "full check gate green; #125 closes with the merge"
      ],
      "commit": "bench: add the WebSocket echo and throughput arms"
    },
    {
      "id": "W16",
      "title": "Bump the LeanIn pins to v0.22.1 (tag-verified)",
      "outcome": "All six LeanIn pin surfaces move to v0.22.1 (tag commit cc6a4c3987580e1473dd51e3fe70974e92933d1b, rev read back from each manifest and materialized checkout; carries the #233 fix fe81681): the four adapter/contracts lakefiles, the six manifests (three adapters, nested contracts, tests/suite, bench), the pin statements in the READMEs/AGENTS/THIRD_PARTY, and the full check gate plus bench contracts are green at the new pin, including a >=20-run C5 same-loop pool repeat with zero failures and the 40/40 multi-carrier h2 repro. W13 (LaneHandoff adoption) follows on the bumped tree, its gate (the tag and leanin#229) now satisfied.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "tests/suite/lakefile.lean",
        "tests/suite/lake-manifest.json",
        "bench/lakefile.lean",
        "bench/lake-manifest.json",
        "README.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/websocket-leanin/README.md",
        "AGENTS.md",
        "docs/THIRD_PARTY.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "all six manifests and materialized checkouts read back to the v0.22.1 tag commit cc6a4c3987580e1473dd51e3fe70974e92933d1b",
        "full check gate green at the bumped pin (root build/checks/suite plus the route/dispatch/h2 and adapter contracts)",
        "C5 same-loop pool contract repeated >=20 runs with zero failures (the #233 regression fix) and the 40/40 multi-carrier h2 repro",
        "pin statements in the READMEs/AGENTS/THIRD_PARTY updated to v0.22.1",
        "bench contracts and the agents inventory green"
      ],
      "commit": "leanin: pin v0.22.1"
    }
  ]
}
```

## Item summaries

- **W1 — Bump + dispatcher migration (Assurance).** The forced item: five pins to `v0.20.0`, the
  dispatcher's race loop onto the M4/M3A composition, the bench pair recorded. Owns the dispatcher
  and the pins; declares `DISPATCH-LOOP`.
- **W2 — Defunctionalization (Assurance).** The held pass, now with the M1 oracle: 12 files plus
  the fixture driver, shape-paired per surface, purity gate re-verified. Declares `CPS-SEAMS`.
  Scope deviation (conductor-approved): interim CPS retention at `recvEvent`/`sendEventPinned`
  because the machine composition exposed leanin#217's pinned-connection waiter misdelivery;
  the flip condition is leanin#217 in a pin bump (W5). The bench pair caught that regression
  (`h2-serve` multi-carrier hang) and the instrument was folded in (stage analyzer, dormant by
  default).
- **W3 — Connect ownership (Assurance).** #97/#87 revived on migrated surfaces; the shelved
  branch is the design record. Consumes the dispatcher and the migrated seams.
- **W4 — Drain adoption (Standard).** #89's combinator move, typed outcomes preserved. Consumes
  the migrated seams and declares `DRAIN-ADOPTION`.
- **W5 — LeanIn 0.21.0 bump and locked flip (Standard).** Five pins to `v0.21.0`, the two
  retained pinned-route awaits back on the machine line (leanin#217), the h2-serve-4 re-measure
  with the >=10-clean bar, the 0.20.0/0.21.0 bench pair, and the result posted on leanin#217.
- **W6 — Carrier snapshot corroboration (Standard).** #114: the plain-executor snapshot beside
  the headline bench rows, documented in the construction section. Follows W5 (same bench paths).
- **W7 — Select idiom adoption (Standard).** #113: the socket view's read composition uses the
  documented leanin#211 idiom; behavior unchanged. Follows W3 (same socket files).
- **W8 — Cancelable receive adoption (Standard).** #112: the read paths adopt leanin#209's
  machine-form cancelable receive over PinnedConn (per-call deadline and stop, typed outcomes).
  Follows W3 and W7 (same files).
- **W9 — Remaining compiled-bracket keep-list flips (Assurance).** #117: the eleven CPS shells
  W2 retained with flip condition leanin#205 (H2/Server/Exchange) move onto the v0.21.0 compiled
  bracket/finalizer/spawn composition. Follows W5, W4 and W8 (same files).

**W9 disposition (accepted partial, 2026-12-17):** LeanIn v0.21.0's #205 ships compiled
`finally`/`finallyWith`/`Process.reapMachine` but no spawn-shell API, no item guard over raw
throws, and no machine-awaitable plain pinned receive. Eight of the eleven shells flipped (H2
`pumpBody`, `deliverResponse`, `streamWorker`; Server `serveShared`, `mailboxJobWithState`;
Exchange `wakeOn`, `startStopWatcher`, `spawnSendStep`); three stayed on the keep-list with
accurate notes and their blockers: H2 `readerLoop` + `serveConnection` (awaitable plain pinned
  receive, leanin#224, and #119) and Exchange `settleAsData` (item guard over raw throws,
  leanin#223). #117 stays open for those three sites. W11 adopts `PinnedConn.recvWith?` for H2
  `readerLoop` and the pinned server reads, with per-call `PinnedReadControls`, superseding the W9
  keep-list note for `readerLoop`; Exchange `settleAsData` remains blocked on leanin#223.
- **W10 — Paired h2-serve-4 measurement (Standard).** #120: the v0.20.0/v0.21.0 pair in one
  same-session, alternating, load-recorded setup; replaces the confounded cross-run rows. Landed
  `7d21fb4`.
- **W11 — PinnedConn cancelable receive adoption (Standard).** #119: adopt `recvWith?` at the
  remaining pinned-connection read sites.
- **W12 — h1 cycle decomposition rider (Standard).** #96: response-encode isolated, warm
  full-cycle, allocation counts, recorded in docs/PERFORMANCE.md.
- **W13 — LaneHandoff adoption (Standard).** #121: SPSC/MPSC crossings for the dispatch and
  outbound mailboxes, gated on the leanin v0.22.1 tag and #229.

**W13 disposition (accepted partial, 2026-12-18):** the Dispatch mailbox pool adopted
`LeanIn.Runtime.LaneHandoff.Mpsc` + `SharedWake` (opaque `Mailbox` wrapper;
`MailboxLaneHandoffContract`); the outbound `CommandMailbox` `Mpsc` + owner-wake adoption was
implemented, pinned, and measured, then rejected on the paired bench (dispatcher baseline -4.98%,
worker0-contention -9.30%, lower in 6/6 rows; reverted to the base hand-rolled bytes at
`599814a`) and re-measured after revert (baseline +2.14%, contention +2.28%, restored). Not both
crossings adopted; `#121` stays open for an outbound crossing with a different wake design.
- **W14 — Long-lived event-loop machine (Standard).** #124/#123: one compiled PinnedConn-carried
  machine per connection recursing over events (one route.run per connection), fixing the
  h2-serve-4 machine-line regression; records the 2x2 factorial attribution and paired measurement.
- **W15 — WebSocket bench arm (Standard).** #125: echo and small-message throughput over the
  pinned upgrade route and the Socket view, recorded in docs/PERFORMANCE.md.
- **W16 — LeanIn v0.22.1 pin bump (Standard).** Six pin surfaces to the v0.22.1 tag commit with
  rev read-back, full gate + bench contracts green (incl. C5 >=20-run repeat and 40/40 h2 repro);
  W13 follows on the bumped tree.

The width-one chain W1 → W2 → {W5} → {W3, W4, W6, W7, W8} → W9 is intentional: W1 is forced and
reshapes the surface W2 migrates; W5 moves the pins and flips the two retained awaits so the
followers build on the bumped, machine-line tree; the followers share migrated surfaces and
serialize after W2/W5 (and their own overlaps) to keep one writer per path. The bench re-run
rides W1's gate; W5 re-measures h2-serve-4.

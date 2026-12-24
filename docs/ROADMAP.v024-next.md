# v0.24.0 next wave: LeanIn 0.23.0 adoption, the remaining keep-list shell, and the follow-ups

This wave clears the `next`-labelled follow-ups from the v0.23.0 machine-line wave. It opens with the
LeanIn `v0.23.0` adoption (which ships `PinnedConn.sendAsync` / `sendAllAsync` and lets the h2 route's
persistent writer bridge collapse), flips the last retained compiled-bracket shell now that the
machine item guard is shipped, and settles the small bench, conformance-suite and transport-std
findings recorded during the previous wave.

## Items

- **N1 — LeanIn v0.23.0 adoption and writer-bridge collapse (issue #129).** Pins all six surfaces to
  the `v0.23.0` tag commit `60324d8bd10a4fc0bfa0fd84263dd098b84b6a16` with rev read-back, adopts
  `PinnedConn.sendAsync` / `sendAllAsync` to retire the W14 persistent owner-lane `Pinned` writer
  child in `H2.lean`, runs the full gate (including the C5 same-loop repeat and the 40/40 h2 repro),
  and records the same-session paired `h2-serve-4` measurement of the W14 tree against the
  sendAsync-collapsed tree (rows posted on #123 and leanin#232). Closes #129 (and #123's residual
  attribution when the numbers land); reviews what else v0.23.0 carries (#185 S0 scope pin).
- **N2 — Flip the remaining `Exchange.settleAsData` keep-list shell (issue #117).** LeanIn's
  compiled item guard (#223) shipped in v0.22.0 and is on the pin; moves the last retained shell
  onto the machine composition and retires its keep-list note. Closes #117.
- **N3 — Refresh the LeanIn version claims in `Exchange.lean` and `Socket.lean` (issue #126).**
  Documentation-only: the version-gated comments match the pin this tree actually carries
  (v0.23.0 after N1, not v0.21.0). Follows N1 and N2 because it edits the same files.
- **N4 — Fix the `transport-std-runtime-check` TLS write-stall intermittency (issue #127).** The
  pre-existing failure where the write-stall scenario observes the clean-close tuple instead of the
  expected unclean tuple; make the scenario deterministic and keep the full gate green. Closes #127.
- **N5 — Fix the `serving-matrix-shape.sh` 180s host-timing bound (issue #130).** The advisory
  contract times out on hosts where one `nix develop` startup is ~12 s per arm; keep the shape
  assertions and remove the host-timing dependency. Closes #130.
- **N6 — Add the concurrent/multi-connection WebSocket bench arm (issue #131).** The sequential
  echo shape shows pinned and ordinary transports as equivalent; add the concurrent shape and the
  canonical rows in `docs/PERFORMANCE.md`. Closes #131.
- **N7 — Settle the `GAP POOL5-leanin` conformance row (issue #132).** Either observe the behaviour
  through the public surface and turn the row into a PASS, or record the limit beside the suite's
  GAP convention. Closes #132.

## Not in this wave

- **#121 — outbound LaneHandoff crossing.** The outbound `CommandMailbox` Mpsc swap was measured and
  reverted in the previous wave (dispatcher baseline -4.98%, contention -9.30%); the issue stays
  `next` for a different wake design, not for an immediate retry.
- **#128 — client facade design.** A larger API/design item needing its own discussion; stays
  `next` and is not scheduled here.
- **#58, #103** (awaiting a use case), **#70** (provisioning decision), **#14/#15** (closed as not
  planned; Lean core `Std.Async`) — unchanged.

```json
{
  "version": 2,
  "collector": "dag/v024-next",
  "base": "84b2c855746914d58543e95ca89f1c6f6847e543",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done && cd tests/suite && lake build && lake exe http-suite'",
  "items": [
    {
      "id": "N1",
      "title": "Adopt LeanIn v0.23.0 and collapse the W14 writer bridge with sendAsync/sendAllAsync",
      "outcome": "All pin surfaces are at LeanIn v0.23.0 (tag commit 60324d8bd10a4fc0bfa0fd84263dd098b84b6a16) with rev read-back; H2.lean's persistent owner-lane Pinned writer child is retired in favour of PinnedConn.sendAsync/sendAllAsync awaited from the compiled event-loop machine (writer child and its handoff path removed); the full gate plus the C5 repeat and 40/40 h2 repro are green; a same-session paired h2-serve-4 measurement of the W14 tree vs the sendAsync-collapsed tree (alternating, load-recorded, >=10 consecutive clean runs at workers=4) is recorded in docs/PERFORMANCE.md and posted as rows on sc-http-lean #123 and leanin#232; #129 closes and #123's residual attribution closes with the measurement.",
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
        "packages/http-server-leanin/HttpServerLeanin/H2.lean",
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check",
        "bench",
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "README.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/websocket-leanin/README.md",
        "docs/THIRD_PARTY.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "six pin surfaces and the materialized checkouts read back to the v0.23.0 tag commit; full gate, C5 >=20-run repeat, and 40/40 h2 repro green on the final bytes",
        "the writer child and its handoff path are gone from H2.lean and the existing H2, trace, and h2 route contracts stay green",
        "a red-first contract or before/after observation showing the old writer-bridge path and the sendAsync path produce the same framing on the wire",
        "same-session paired h2-serve-4 measurement (W14 tree vs collapsed tree, alternating arms, raw rounds, host load, p50/p99, >=10 consecutive clean runs at workers=4) recorded in docs/PERFORMANCE.md and posted on #123 and leanin#232"
      ],
      "commit": "http-server-leanin: adopt LeanIn v0.23.0 and collapse the h2 writer bridge onto sendAsync"
    },
    {
      "id": "N2",
      "title": "Flip the remaining Exchange.settleAsData keep-list shell onto the machine line",
      "outcome": "Exchange.lean's settleAsData runs on the machine composition using the compiled item guard shipped in LeanIn v0.22.0 (#223); its keep-list comment is retired; the existing Exchange contracts and the full gate are green on the final bytes; #117 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/check",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the settleAsData keep-list comment is gone and the machine composition is pinned by the existing trace/contract suite plus a focused check where a red-at-base observation exists",
        "full gate and the transport-leanin contracts green on the final bytes"
      ],
      "commit": "transport-leanin: flip the Exchange.settleAsData keep-list shell onto the machine line"
    },
    {
      "id": "N3",
      "title": "Refresh the LeanIn version claims in Exchange.lean and Socket.lean",
      "outcome": "The LeanIn version claims in Exchange.lean and Socket.lean name the pinned v0.23.0 line and the actual API (no stale v0.21.0 statements); behaviour is unchanged.",
      "dependsOn": [
        "N1",
        "N2"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/websocket-leanin/WebSocketLeanin/Socket.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a stale-claim check or grep demonstration that the old version statements are absent and the new text matches the pinned release",
        "documentation-only diff; root build green"
      ],
      "commit": "docs: align the LeanIn version claims in Exchange.lean and Socket.lean with the pin"
    },
    {
      "id": "N4",
      "title": "Fix the transport-std-runtime TLS write-stall intermittency",
      "outcome": "The TLS write-stall scenario in transport-std-runtime-check deterministically produces its intended classification (no intermittent clean-close tuple on the pre-existing path) and repeated runs pass; the full gate is green; #127 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-std"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a deterministic scenario (or corrected expectation with a documented cause) covering the write-stall race, repeated runs green",
        "the transport-std checks and the full gate green on the final bytes"
      ],
      "commit": "transport-std: make the TLS write-stall scenario deterministic"
    },
    {
      "id": "N5",
      "title": "Fix the serving-matrix-shape.sh 180s host-timing bound",
      "outcome": "bench/contracts/serving-matrix-shape.sh no longer fails on hosts with ~12 s per-arm nix develop startup; shape assertions are unchanged; the contract passes within its bound and the full gate exits 0 on such a host; #130 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "bench/contracts/serving-matrix-shape.sh",
        "bench"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the contract's red-at-base host-timing failure vs green on the fixed bytes (or pre-warmed invocation) with the same shape assertions",
        "bench shape contracts green; gate green"
      ],
      "commit": "bench: remove the per-arm nix develop timing dependency from serving-matrix-shape"
    },
    {
      "id": "N6",
      "title": "Add the concurrent/multi-connection arm to the WebSocket bench",
      "outcome": "The WebSocket bench measures pinned vs ordinary transport under a concurrent or multi-connection shape in addition to the sequential echo; the shape contract and docs/PERFORMANCE.md rows are updated with construction and re-measure cadence; #131 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "bench",
        "docs/PERFORMANCE.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the concurrent arm implemented and pinned by the WebSocket shape contract; sequential arm unchanged",
        "docs/PERFORMANCE.md canonical rows recorded with host, load, and construction"
      ],
      "commit": "bench: add a concurrent WebSocket arm for pinned vs ordinary transport"
    },
    {
      "id": "N7",
      "title": "Settle the GAP POOL5-leanin conformance row",
      "outcome": "The POOL5-leanin row is either observed through a public surface and becomes PASS, or documented in AGENTS.md as an accepted limit beside the suite's GAP convention; the suite output is reproducible and #132 closes.",
      "dependsOn": [],
      "ownedPaths": [
        "tests/suite",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "either a new contract asserting POOL5-leanin through the public surface (red at base, green after) or the documented accepted-limit entry with its reproducing command",
        "conformance suite output on the final bytes"
      ],
      "commit": "suite: settle the POOL5-leanin gap row"
    }
  ]
}
```

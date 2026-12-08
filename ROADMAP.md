# LeanIn 0.8.1: loop-scoped client and executor upgrade

Move the LeanIn adapters from `v0.6.1` to `v0.8.1` and make the pooled client own a
carrier loop that outlives one operation. LeanIn 0.8.1 added `Runtime.withCarrierLoop`
and `Runtime.runOn`, mapped a dead carrier loop to `LeanIn.Net.Error.closed`, and moved
its own pin to `sc_tls v0.3.0`; this repository already pins `sc_tls v0.6.0`, whose
`ShutdownOutcome` has the same four constructors, so the root pin stays and L1 verifies
the umbrella still builds.

## Decisions

- **Base and collector.** Work branches from `origin/main` (`d58f3c4`); the collector is
  `dag/leanin-0.8.1`. Delivery is `branch`; no pull request is opened by this DAG.
- **One pin owner.** L1 owns every LeanIn manifest and the `sc_tls` pin stays at `v0.6.0`.
  No other item edits a lakefile or manifest.
- **Loop lifetime, not pinned clients.** L2 uses `withCarrierLoop`/`runOn`; it does not
  wait for the P4 route atomic or the P5 pinned client, and it does not change the shared
  `Tcp.Client` type. A pool belongs to the loop and thread that created it.
- **Behavior evidence.** L2's pooled cross-call exchange is a behavior contract with an
  assertion-level red reconstructed against the L1-only tree. L1 and L3 are build and
  documentation evidence.
- **Profiles.** L1 and L2 are Standard; L3 is Focused.

## Items

| Id | Title | Profile | Workflow | Depends on |
| --- | --- | --- | --- | --- |
| L1 | Pin LeanIn 0.8.1 and compile the adapters | Standard | build-first | - |
| L2 | Run pooled exchanges on a caller-owned carrier loop | Standard | build-first | L1 |
| L3 | Document the pin and loop-scoped use | Focused | build-first | L1, L2 |

## Sequencing

L1 lands first because every other item builds on the new pin. L2 ports the pool and every
LeanIn call site that opens a connection; its contract is red until the pool runs on a
loop that outlives the operation. L3 follows once the API and its commands are settled.
The chain is intentionally serial: nothing compiles before the pin lands, and the pool
signature must exist before its call sites and documentation change. No two items are
independent, so a wider frontier would only schedule the same files concurrently.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#steering",
      "reason": "LeanIn v0.9.1 supersedes v0.8.1: it pins sc_tls v0.6.0 and covers the four client-identity Tls.Error constructors, so the umbrella build is green and C4's original evidence is restored. L3 retargets to v0.9.1 and the loop-scoped documentation; the earlier adapters-only and v0.8.1/v0.9.0 states are superseded.",
      "changes": [
        {
          "item": "L1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "`lake build transport-leanin-check` and `lake build websocket-leanin-check` succeed with the v0.8.1 pin",
            "`lake build` in tests/suite resolves the inherited v0.8.1 and compiles",
            "`lake build LeanIn` under the root sc_tls v0.6.0 pin builds the umbrella, so LeanIn.Net.Tls tracks the same ShutdownOutcome shape",
            "the adapter's exhaustive LeanIn.Net.Error match includes cancelled"
          ],
          "to": [
            "`lake build transport-leanin-check` succeeds on LeanIn v0.9.1 (123 jobs)",
            "`lake build websocket-leanin-check` succeeds on LeanIn v0.9.1 (102 jobs)",
            "`lake build` in tests/suite resolves the inherited v0.9.1 and sc_tls v0.6.0 and compiles (192 jobs)",
            "`lake build LeanIn` under the root sc_tls v0.6.0 pin exits 0 (53 jobs), including LeanIn.Net.Tls",
            "Exchange.netMessage and netFailure carry an explicit .cancelled arm distinct from .deadline"
          ]
        },
        {
          "item": "L1",
          "field": "outcome",
          "kind": "criterion",
          "from": "transport-leanin, websocket-leanin and the suite build against LeanIn v0.8.1 with sc_tls v0.6.0, and the adapter's transport error mapping covers LeanIn.Net.Error.cancelled.",
          "to": "transport-leanin, websocket-leanin and the suite build against LeanIn v0.9.1 with sc_tls v0.6.0, the adapter's transport error mapping covers LeanIn.Net.Error.cancelled distinctly from deadline, and the LeanIn umbrella builds in the transport package graph."
        },
        {
          "item": "L2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "a pooled exchange completes across sequential runOn calls under one withCarrierLoop, with its assertion-level red observed against the L1-only tree",
            "the transport-leanin and websocket-leanin checks pass with the loop-scoped shape",
            "the full http-suite passes, including the pooled LeanIn lanes"
          ],
          "to": [
            "a pooled exchange completes across sequential runOn calls under one withCarrierLoop, with its assertion-level red observed against the L1-only tree",
            "the transport-leanin and websocket-leanin checks pass with the loop-scoped shape on v0.9.1",
            "the full http-suite passes, including the pooled LeanIn lanes"
          ]
        },
        {
          "item": "L2",
          "field": "outcome",
          "kind": "criterion",
          "from": "TransportLeanin.Pool drives every carrier operation with Runtime.runOn on a caller-supplied CarrierLoop, so one connected client serves sequential exchanges across calls under one Runtime.withCarrierLoop, and the LeanIn checks and suite cases pass on 0.8.1.",
          "to": "TransportLeanin.Pool drives every carrier operation with Runtime.runOn on a caller-supplied CarrierLoop, so one connected client serves sequential exchanges across calls under one Runtime.withCarrierLoop, and the LeanIn checks and suite cases pass on v0.9.1."
        },
        {
          "item": "L3",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "every dependency statement names v0.8.1 and sc_tls v0.6.0",
            "the pool and check instructions describe the carrier-loop lifetime",
            "no tracked page still claims the v0.6.1 pin or a per-operation Runtime.run"
          ],
          "to": [
            "every dependency statement names v0.9.1 (b365502) and sc_tls v0.6.0",
            "the obsolete v0.6.1 pin, LeanIn main, ENOBUFS and v0.8.1 claims are removed; recvSized? is documented as present in v0.9.1",
            "the pool and check instructions describe the carrier-loop lifetime",
            "the umbrella build command is recorded with the observed result cited from J009, not re-claimed"
          ]
        },
        {
          "item": "L3",
          "field": "outcome",
          "kind": "criterion",
          "from": "The README, AGENTS dependency notes and the transport-leanin README state the v0.8.1 pin, sc_tls v0.6.0, and the withCarrierLoop/runOn lifetime requirement with no stale v0.6.1 claims.",
          "to": "The README, AGENTS dependency notes and the transport-leanin README state the v0.9.1 pin (b365502), sc_tls v0.6.0, the green umbrella build, and the withCarrierLoop/runOn lifetime requirement, with no stale v0.6.1 or v0.8.1 claims and no obsolete LeanIn main/ENOBUFS instruction."
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "L2 moves the pool to a caller-owned CarrierLoop and runOn; the pooledCarrier executor-capture sentence in Http/Session.lean becomes stale and is documentation, so it belongs to L3's scope, not L2's implementation.",
      "changes": [
        {
          "item": "L3",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/README.md"
          ],
          "to": [
            "README.md",
            "AGENTS.md",
            "packages/transport-leanin/README.md",
            "Http/Session.lean"
          ]
        }
      ]
    },
    {
      "revision": 4,
      "source": "#steering",
      "reason": "User-directed cleanup: the shared RFC 4648 encoder removes the last LeanIn WebSocket dependency; L2 owns the granted PoolStreamCheck and Base64/Handshake/client paths for this wave, and L3 documents the dependency boundary.",
      "changes": [
        {
          "item": "L2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/check",
            "packages/websocket-leanin/check",
            "tests/suite/LeaninCases.lean",
            "tests/suite/Main.lean",
            "tests/suite/PoolCases.lean",
            "tests/suite/WebSocketCases.lean"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/Pool.lean",
            "packages/transport-leanin/check",
            "packages/websocket-leanin/check",
            "tests/suite/LeaninCases.lean",
            "tests/suite/Main.lean",
            "tests/suite/PoolCases.lean",
            "tests/suite/WebSocketCases.lean",
            "tests/suite/PoolStreamCheck.lean",
            "Http/WebSocket/Base64.lean",
            "Http/WebSocket/Handshake.lean",
            "packages/websocket-leanin/WebSocketLeanin/Client.lean",
            "packages/websocket-std/WebSocketStd/Client.lean"
          ]
        },
        {
          "item": "L2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "a pooled exchange completes across sequential runOn calls under one withCarrierLoop, with its assertion-level red observed against the L1-only tree",
            "the transport-leanin and websocket-leanin checks pass with the loop-scoped shape on v0.9.1",
            "the full http-suite passes, including the pooled LeanIn lanes"
          ],
          "to": [
            "a pooled exchange completes across sequential runOn calls under one withCarrierLoop, with its assertion-level red observed against the L1-only tree",
            "the transport-leanin and websocket-leanin checks pass with the loop-scoped shape on v0.9.1",
            "the full http-suite passes, including the pooled LeanIn lanes",
            "the shared RFC 4648 encoder extraction passes the root build, HandshakeCheck, the websocket-leanin check and the suite build, and git grep 'LeanIn.Net.WebSocket' over tracked code returns nothing"
          ]
        },
        {
          "item": "L3",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "every dependency statement names v0.9.1 (b365502) and sc_tls v0.6.0",
            "the obsolete v0.6.1 pin, LeanIn main, ENOBUFS and v0.8.1 claims are removed; recvSized? is documented as present in v0.9.1",
            "the pool and check instructions describe the carrier-loop lifetime",
            "the umbrella build command is recorded with the observed result cited from J009, not re-claimed"
          ],
          "to": [
            "every dependency statement names v0.9.1 (b365502) and sc_tls v0.6.0",
            "the obsolete v0.6.1 pin, LeanIn main, ENOBUFS and v0.8.1 claims are removed; recvSized? is documented as present in v0.9.1",
            "the pool and check instructions describe the carrier-loop lifetime",
            "the umbrella build command is recorded with the observed result cited from J009, not re-claimed",
            "the docs state that the repository depends on LeanIn for its runtime and TCP surface, not for any WebSocket module, after the shared base64 extraction"
          ]
        }
      ]
    },
    {
      "revision": 5,
      "source": "#steering",
      "reason": "L2 landed with the user-directed shared base64 and the caller-loop pool; L3 must document the precise no-tracked-LeanIn-WebSocket-import boundary and correct the pooledCarrier executor-capture sentence.",
      "changes": [
        {
          "item": "L3",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "every dependency statement names v0.9.1 (b365502) and sc_tls v0.6.0",
            "the obsolete v0.6.1 pin, LeanIn main, ENOBUFS and v0.8.1 claims are removed; recvSized? is documented as present in v0.9.1",
            "the pool and check instructions describe the carrier-loop lifetime",
            "the umbrella build command is recorded with the observed result cited from J009, not re-claimed",
            "the docs state that the repository depends on LeanIn for its runtime and TCP surface, not for any WebSocket module, after the shared base64 extraction"
          ],
          "to": [
            "every dependency statement names v0.9.1 (b365502) and sc_tls v0.6.0",
            "the obsolete v0.6.1 pin, LeanIn main, ENOBUFS and v0.8.1 claims are removed; recvSized? is documented as present in v0.9.1",
            "the pool and check instructions describe the carrier-loop lifetime",
            "the umbrella build command is recorded with the observed result cited from J009, not re-claimed",
            "the dependency notes state that no tracked source imports a `LeanIn.Net.WebSocket` module and that the WebSocket clients and handshake use `Http.WebSocket.Base64.encode`; the `leanin` package requirement remains for the TCP carrier/runtime",
            "`Http/Session.lean`'s pooledCarrier description states the caller-supplied CarrierLoop and runOn shape, not an executor capture"
          ]
        },
        {
          "item": "L3",
          "field": "outcome",
          "kind": "criterion",
          "from": "The README, AGENTS dependency notes and the transport-leanin README state the v0.9.1 pin (b365502), sc_tls v0.6.0, the green umbrella build, and the withCarrierLoop/runOn lifetime requirement, with no stale v0.6.1 or v0.8.1 claims and no obsolete LeanIn main/ENOBUFS instruction.",
          "to": "The README, AGENTS dependency notes and the transport-leanin README state the v0.9.1 pin (b365502), sc_tls v0.6.0, the green umbrella build, the withCarrierLoop/runOn lifetime requirement, and that no tracked source imports a `LeanIn.Net.WebSocket` module (the clients and handshake use `Http.WebSocket.Base64.encode`; LeanIn remains for TCP/runtime), with no stale v0.6.1 or v0.8.1 claims and no obsolete LeanIn main/ENOBUFS instruction."
        }
      ]
    }
  ],
  "collector": "dag/leanin-0.8.1",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [],
  "settlements": [],
  "items": [
    {
      "id": "L1",
      "title": "Pin LeanIn 0.8.1 and compile the adapters",
      "outcome": "transport-leanin, websocket-leanin and the suite build against LeanIn v0.9.1 with sc_tls v0.6.0, the adapter's transport error mapping covers LeanIn.Net.Error.cancelled distinctly from deadline, and the LeanIn umbrella builds in the transport package graph.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lake-manifest.json"
      ],
      "overlap": "advisory",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "`lake build transport-leanin-check` succeeds on LeanIn v0.9.1 (123 jobs)",
        "`lake build websocket-leanin-check` succeeds on LeanIn v0.9.1 (102 jobs)",
        "`lake build` in tests/suite resolves the inherited v0.9.1 and sc_tls v0.6.0 and compiles (192 jobs)",
        "`lake build LeanIn` under the root sc_tls v0.6.0 pin exits 0 (53 jobs), including LeanIn.Net.Tls",
        "Exchange.netMessage and netFailure carry an explicit .cancelled arm distinct from .deadline"
      ],
      "commit": "deps: pin LeanIn 0.8.1"
    },
    {
      "id": "L2",
      "title": "Run pooled exchanges on a caller-owned carrier loop",
      "outcome": "TransportLeanin.Pool drives every carrier operation with Runtime.runOn on a caller-supplied CarrierLoop, so one connected client serves sequential exchanges across calls under one Runtime.withCarrierLoop, and the LeanIn checks and suite cases pass on v0.9.1.",
      "dependsOn": [
        "L1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check",
        "packages/websocket-leanin/check",
        "tests/suite/LeaninCases.lean",
        "tests/suite/Main.lean",
        "tests/suite/PoolCases.lean",
        "tests/suite/WebSocketCases.lean",
        "tests/suite/PoolStreamCheck.lean",
        "Http/WebSocket/Base64.lean",
        "Http/WebSocket/Handshake.lean",
        "packages/websocket-leanin/WebSocketLeanin/Client.lean",
        "packages/websocket-std/WebSocketStd/Client.lean"
      ],
      "overlap": "advisory",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a pooled exchange completes across sequential runOn calls under one withCarrierLoop, with its assertion-level red observed against the L1-only tree",
        "the transport-leanin and websocket-leanin checks pass with the loop-scoped shape on v0.9.1",
        "the full http-suite passes, including the pooled LeanIn lanes",
        "the shared RFC 4648 encoder extraction passes the root build, HandshakeCheck, the websocket-leanin check and the suite build, and git grep 'LeanIn.Net.WebSocket' over tracked code returns nothing"
      ],
      "commit": "transport-leanin: run pooled exchanges on a caller-owned carrier loop"
    },
    {
      "id": "L3",
      "title": "Document the pin and loop-scoped use",
      "outcome": "The README, AGENTS dependency notes and the transport-leanin README state the v0.9.1 pin (b365502), sc_tls v0.6.0, the green umbrella build, the withCarrierLoop/runOn lifetime requirement, and that no tracked source imports a `LeanIn.Net.WebSocket` module (the clients and handshake use `Http.WebSocket.Base64.encode`; LeanIn remains for TCP/runtime), with no stale v0.6.1 or v0.8.1 claims and no obsolete LeanIn main/ENOBUFS instruction.",
      "dependsOn": [
        "L1",
        "L2"
      ],
      "ownedPaths": [
        "README.md",
        "AGENTS.md",
        "packages/transport-leanin/README.md",
        "Http/Session.lean"
      ],
      "overlap": "advisory",
      "order": 3,
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "every dependency statement names v0.9.1 (b365502) and sc_tls v0.6.0",
        "the obsolete v0.6.1 pin, LeanIn main, ENOBUFS and v0.8.1 claims are removed; recvSized? is documented as present in v0.9.1",
        "the pool and check instructions describe the carrier-loop lifetime",
        "the umbrella build command is recorded with the observed result cited from J009, not re-claimed",
        "the dependency notes state that no tracked source imports a `LeanIn.Net.WebSocket` module and that the WebSocket clients and handshake use `Http.WebSocket.Base64.encode`; the `leanin` package requirement remains for the TCP carrier/runtime",
        "`Http/Session.lean`'s pooledCarrier description states the caller-supplied CarrierLoop and runOn shape, not an executor capture"
      ],
      "commit": "docs: record the LeanIn 0.8.1 pin and loop-scoped client"
    }
  ]
}
```

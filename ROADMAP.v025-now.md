# v0.25.0 now wave: H1 performance, outbound LaneHandoff, client facade

This wave takes the `now`-labelled work left after v0.24.0: the H1 performance
investigation and its fix slices, the remaining outbound LaneHandoff crossing, and the
client facade split into stream policy, protocol negotiation, Client/Subclient lifecycle
and request signing. It also adds a reusable Gavin-shape/callgrind verification fixture and
runs the final measurement pass on the merged collector.

## Decisions

- The H1 A/B showed the old-codec H1-compat route on the current runtime still costs
  ~238.6k Ir/req versus 48.4k for the old LeanIn `554e3b0` server; the runtime/delivery
  path dominates, while the H1 parser/encoder/header layer is a secondary independent
  improvement. Both land here; #152 (adopt leanin#246 single-owner machine-direct raw fast
  path) stays blocked on upstream #246 and is not in this wave.
- H1 codec slices stay on the existing String `RequestHead`/`Header` types; a slice-backed
  representation change is not part of this wave. `Header.nameEq` (C1, `Http/Value.lean`)
  lands first because `Http/H1.lean` and the shared server depend on that module; C2/C3
  then edit disjoint regions of `Http/H1.lean` concurrently. S1/S2 depend on C2/C3 because
  `Server.lean` imports `Http.H1`; S1 precedes S2 because both own `Server.lean`.
- The compatibility H1 driver (S3) owns its own file and runs in parallel. The shared
  `Http/Session` modules depend on `Http/Value.lean`, so F1 follows C1; F1 and F2 both
  produce inputs for F3, and F4 follows F3. This gives dependency widths 4,4,2,2,1 without
  inventing edges for files that share no surface.
- #121 is brought in for the remaining outbound `CommandMailbox` wake design; the dispatch
  mailbox pool already landed in W13 on `Mpsc + SharedWake`, and the earlier outbound Mpsc
  swap was measured and reverted. #153 shares `TransportLeanin/H2/Outbound.lean` with #121;
  their overlap is advisory and re-gated at acceptance.
- #128 is split into #153 (unified stream/session policy), #154 (negotiation seam), #155
  (Client/Subclient lifecycle and defaults, depends on #153/#154) and #156 (signer
  injection, depends on #155). WebSocket facade, cookies/compression, actual h3 transport
  and the GraphQL/OpenAPI clients remain non-goals.
- F2 owns the reader-facing documentation for its public protocol/negotiation surface
  (`README.md`, the transport-std and transport-leanin READMEs, and `AGENTS.md`); those
  surfaces are shared with the later docs of F3/F4/V1, which land on top after F2. The
  amendment adding them to F2's owned paths records the wiki-stage decision that an item
  introducing a public module/field/check must be able to repair every page asserting the
  old contract.
- #103 is pulled into this wave as H2S (an h2-shared/non-dispatched serving variant:
  p-carrier accept, each accepted connection handled by one owner worker inline, plus the
  caller-owned/shared entry the runtime supports), and its benchmarking half is split to
  H2B (#159, the multi-worker h2-inline / h2-shared bench arm and serving-matrix contracts).
  H2S follows F2/F4/S2 because it owns the shared H2/Server imports and docs; H2B follows
  H2S/B1/F3 because it edits the bench driver and scripts.
- S3 owns `packages/http-server-leanin/lakefile.lean` for its new check-target registration
 (the same additive target surface S1/S2/H2S use), and the reader-facing check inventory in
 `packages/http-server-leanin/README.md` and `AGENTS.md`; those docs are shared with the
 later F3/F4/H2S/H2B/V1 entries, which land on top after S3. The user-approved option A
 narrows S3's RawCell claim to no increase at 1.00/request while retaining the measured
 232.8k -> 160.2k Ir/req, `Std_Mutex_new` 28.55 -> 11.24 and `lean_st_mk_ref` 30.55 ->
 12.24 drops; the revision log records this as `#user`.
- Gate and verification use the repository's full gate plus the old-shape/callgrind fixture
 (#150); the final verification item (#151) records the measured rows and updates the
 performance record after all code items land.

## Not in this wave

- **#152 — adopt leanin#246 single-owner machine-direct raw fast path.** Blocked on
  upstream `scidonia/leanin#246` (queued after LeanIn 0.25 #243/#244); stays `blocked,next`.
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
      "title": "Build encodeResponseHead directly",
      "outcome": "Http.H1.encodeResponseHead builds the head directly into one ByteArray with a single validation pass, preserving output bytes, status/reason/version handling, header order and errors; callgrind encodeResponseHead cost and response-encode allocations drop; tests/server and conformance checks green; full gate green; #145 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "Http/H1.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "Http/H1.lean parse region is shared with C3; encode region is disjoint",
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
      "title": "Make parseRequestHead allocation-light",
      "outcome": "Http.H1.parseRequestHead uses byte-index scans and single-pass validation while keeping RequestHead/Header types and the current strict limits/validation semantics; callgrind parseRequestHead cost and parser small-object allocations drop materially; malformed/limit/UTF-8/target tests, conformance suite and full gate green; #146 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "Http/H1.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "Http/H1.lean encode region is shared with C2; parse region is disjoint",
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
      "title": "Shared H1 response/body and header-scan fast path",
      "outcome": "The shared-core H1 server sends response head+body in one Conn.sendAll/writev, makes the request body reader lazy (no IO.Ref/closure for bodyless GET), skips BodySource/drain/liftIO for exact-length in-memory responses, and computes framing/keep-alive/declared-length checks once instead of repeating header scans; contracts C4/C6/C7/C8/C9, conformance suite and full gate green; #147 closes.",
      "dependsOn": [
        "C2",
        "C3"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/H1SharedFastPathContract.lean",
        "packages/http-server-leanin/lakefile.lean"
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
      "title": "Compile the shared H1 connection loop off CPS EAsync",
      "outcome": "handleConnectionBuffered runs as a compiled async def/machine loop instead of recursive partial def EAsync while preserving Shared.ofEAsync and the serveShared one-final-response/failure-containment/lane contract; contracts C4/C5/C6/C7/C8/C9, conformance suite and full gate green; callgrind delivery/wrapper costs drop; #148 closes.",
      "dependsOn": [
        "S1"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/Server.lean",
        "packages/http-server-leanin/check/H1SharedLoopContract.lean",
        "packages/http-server-leanin/lakefile.lean"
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
      "title": "Outbound H2 CommandMailbox LaneHandoff wake path",
      "outcome": "The outbound H2 CommandMailbox uses a LaneHandoff-based wake design chosen and validated by paired measurement (dispatcher/h2-serve/outbound arms), with the dispatch mailbox pool remaining as landed in W13; before/after rows recorded in docs/PERFORMANCE.md; transport contracts and full gate green; #121 closes.",
      "dependsOn": [
        "C1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/Outbound.lean",
        "packages/transport-leanin/check/H2OutboundLaneHandoffContract.lean",
        "docs/PERFORMANCE.md"
      ],
      "overlap": "advisory",
      "overlapNote": "TransportLeanin/H2/Outbound.lean is shared with F1; conductor merges at acceptance",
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
        "packages/transport-leanin/check/ClientStreamPolicyContract.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "TransportLeanin/H2/Outbound.lean is shared with L1; conductor merges at acceptance",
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
      "title": "Transport protocol negotiation seam and explicit protocol preference",
      "outcome": "Client protocol preference .negotiate chooses the best supported protocol per destination (ALPN h2 over TLS, h2c upgrade/prior knowledge cleartext, h1.1 fallback, h3 reserved) and explicit .http1/.http2/.http3 forces one with a typed refusal before writing when unsupported; pure Http layer stays runtime-free; loopback checks cover negotiate/override/refusal without public network; full gate green; #154 closes.",
      "dependsOn": [],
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
      "id": "F3",
      "title": "Destination Client and per-worker Subclient with lifecycle and default headers",
      "outcome": "Client.open and Client.subclient provide a destination client with protocol/connection/default-header/retry/redirect/body-limit config, cheap per-worker subclients with overrides, and client-owned connection lifecycle (refcounted close, idle sweep, GOAWAY handling); one destination serves buffered and streaming/duplex/subscription requests through the same client; loopback contracts and full gate green; #155 closes.",
      "dependsOn": [
        "F1",
        "F2"
      ],
      "ownedPaths": [
        "Http/Client.lean",
        "Http/Client/",
        "Http/Session.lean",
        "Http/Session/Pool.lean",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "Client/Subclient contracts over loopback: shared connection, subclient defaults/overrides, close/idle sweep/GOAWAY",
        "one destination carries buffered and streaming/duplex/subscription requests through the client; full gate green"
      ],
      "commit": "http: add destination client and per-worker subclients"
    },
    {
      "id": "F4",
      "title": "Request signer injection per attempt/hop with destination binding and streaming digest",
      "outcome": "A client/subclient signer injects headers per attempt and per hop after redirect resolution and cross-origin credential stripping, bound to its destination unless explicitly allowed; streaming bodies expose a streaming or precomputed digest, unbufferable whole-body signers get a typed refusal, and signer failure is a typed request failure before writing; contracts and full gate green; #156 closes.",
      "dependsOn": [
        "F3"
      ],
      "ownedPaths": [
        "Http/Client/Signer.lean",
        "Http/Client/",
        "Http/Session.lean",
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
      "id": "H2S",
      "title": "H2 serving variants and h2-shared route",
      "outcome": "Adds the missing non-dispatched HTTP/2 serving variants from #103 on the shared pure core: a first-class h2-shared route with p-carrier accept and per-connection owner-lane inline handling (no per-stream mailbox dispatch), plus the caller-owned/shared entry the runtime supports, with public contract checks; existing serveH2/serveDispatched behavior unchanged; full gate green; #103 closes.",
      "dependsOn": [
        "F2",
        "F4",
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
      "title": "Add H2 serving-shape benchmark arms",
      "outcome": "bench-serving and the serving-matrix contracts expose multi-worker h2-inline / h2-shared arms (including the route from #103) with --workers N, preserving h2-serve/h2-serve-4; loopback bench shape contract/check green from repo root; help/docs updated; #159 closes.",
      "dependsOn": [
        "B1",
        "F3",
        "H2S"
      ],
      "ownedPaths": [
        "bench/ServeBench.lean",
        "bench/scripts/",
        "bench/contracts/h2-serving-shape.sh",
        "bench/contracts/serving-modes.sh",
        "bench/contracts/serving-matrix-shape.sh",
        "AGENTS.md"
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
      "id": "V1",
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
        "F3",
        "F4",
        "H2S",
        "H2B"
      ],
      "ownedPaths": [
        "docs/PERFORMANCE.md",
        "AGENTS.md",
        "bench/contracts/performance-doc-shape.sh"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "old-shape and callgrind before/after results recorded with exact commands and host/construction",
        "full gate, conformance suite and performance doc contracts green on final bytes"
      ],
      "commit": "docs: record the H1 performance verification rows"
    }
  ]
}
```

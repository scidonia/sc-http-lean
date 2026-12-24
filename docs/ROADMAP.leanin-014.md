# LeanIn 0.14, a pure HTTP/2 core, and a service layer

This wave adopts the LeanIn 0.14 line across the three adapters, moves the HTTP/2 protocol layer
out of `IO`, and gives the LeanIn server a service layer: admission, one handler interface, and
dispatch of work to worker mailboxes. HTTP/1.1 keeps one request in flight per connection and is
served pinned by default; HTTP/2 multiplexes one connection over many streams, so its handlers are
dispatched.

## Where the tree stands

At the base this roadmap branches from, the three adapters pin LeanIn `v0.12.0` (`db79d5b3`) — the
state `L1` replaces with `v0.14.0`. The 0.13 line made the pinned lane a private native cell and
narrowed its ordering promise to owner-push order plus each foreign producer's submission order; it
also made `Join.lock` opaque, which no source in this repository references.
The 0.14 line adds `ConnectedStream`, `BufReader` and `BufferedWriter`, the `Listener` and
`Connector` capability records, `Conn.servePinned`, `Conn.rehome`, Unix-domain and pipe endpoints,
and a timer-wheel wake fix. One reshape sits behind that additive surface: `LeanIn.Task.Ctx.at`'s
`ownerWake` now returns the executor's `PinnedAdmission` rather than `Unit`, so a pinned producer
learns whether its wake was admitted (`LeanIn/Task/Basic.lean:1144`). The 0.14.0 release notes do
not record it, and `docs/interface.md:134` still shows the old signature.

Two upstream items shape what follows. [scidonia/leanin#156](https://github.com/scidonia/leanin/issues/156)
asks for a cancelable read on the stream contract and a dictionary for the accept-side pinned
connection; the 0.15.0 line carries both, and marks the error-channel unification as breaking with
this repository named to settle it. [scidonia/leanin#140](https://github.com/scidonia/leanin/issues/140)
widens what a compiled handler body may await, and states the continuation affinity and the
cancellation contract that an awaited mailbox operation currently lacks.

## Decisions

- **The protocol core performs no effects.** HTTP/2 connection and stream state, header-block
  assembly, flow control and framing are a pure step function from an event to a state and a list
  of actions. Reading, writing, locking and the task topology belong to a driver in a transport
  package. This mirrors `Http.Engine`, whose `step` emits actions an adapter executes.
- **One handle shape, typed in the driver's monad.** A stream handle's wait, cancel and deadline
  are typed in the monad its driver runs in — `IO` for the std driver, the runtime's computation
  for the LeanIn driver — rather than in `IO`, so awaiting one stream does not cost a blocked
  thread. The session's stream capability adopts the same shape while it is still exercised only
  by fixtures.
- **The connection owns the protocol; workers own the work.** For HTTP/2 the accepted connection is
  pinned to one worker and stays there: frame decode, HPACK, the windows, the stream table and
  every write never leave that lane. Each stream's request and response work moves through a
  mailbox. The connection posts one item to the shared executor queue when a stream opens;
  whichever worker takes it becomes that stream's home, and later messages for the stream wake
  that worker's recorded owner.
- **The connection never parks on a mailbox.** It offers with the non-blocking send. A full
  mailbox withholds that stream's receive credit until the worker drains it, so the peer throttles
  on that stream alone and the connection stays live. Workers, which are ordinary movable work, may
  park.
- **Ordered delivery is asserted, not assumed.** The mailbox API promises no FIFO order for
  buffered delivery, so each body message carries its stream offset and the consumer checks
  contiguity rather than relying on arrival order.
- **HTTP/1.1 is pinned and served inline by default.** One request is in flight per connection, so
  the socket is accepted onto a worker and stays pinned for the connection's life. The handler runs
  inline on that lane by default; mailbox dispatch is available as an option for handlers that are
  blocking or CPU-bound. Blocking work belongs on the blocking pool, never on the connection's
  lane.
- **Handlers start as runtime computations.** The handler surface stays in the runtime's own
  computation type, where mailbox affinity and cancellation are already stated. Compiled handler
  bodies are the 0.15 upgrade path, not a prerequisite, and the dispatch machinery does not depend
  on which surface a handler is written in.

## The next wave (recorded, not dispatched)

- **The 0.16.0 re-bump** joins the next wave rather than riding this release: the release's own
  diff leaves the `LeanIn/` core byte-identical from 0.15.1 (zero commits, `ConnectedStream` and
  `BufReader` untouched — verified against the `v0.16.0` tag), so nothing here gates on it, and a
  re-bump alone would be version-field churn. It carries the async-def handler migration tier,
  where `select!`, `withDeadline` and the registry arm become substance instead of overhead.
- **The async def defunctionalization pass.** The CPS monads the carriers, engine seams, socket
  view and exchange routes are written in (`EA`, the `Fx` fixture driver monad, the exchange's
  `Task.EAsync` composition) get an `async def` rewrite on LeanIn's awaitability surface (0.15/0.16
  landed it upstream; #140's classified-form await is the piece that makes a body await a channel
  or a timer directly). This is a big item on its own — a user decision 2026-12-15 that it is
  coming, placement deferred to the next wave's planning. The sequencing logic that would place it:
  it touches every seam the carriers and routes share, so it wants to land *after* the outbound-h2
  shape decision (the dispatched variant's new code would be written twice otherwise) and *with* a
  full-battery gate, not inside a feature wave. LeanIn's own migration guidance and the
  `AwaitControls` contracts are the upstream reference. **Sequencing constraint, user decision
  2026-12-15: hold it until the nats-lean unblock lands.** nats-lean waits on LeanIn 0.18.0
  (#179 landed; #180 the remaining checklist item, draft PR #181 open) — the dependency that
  unblocks their websocket switch — and the defunctionalization wave should not start ahead of
  it: the 0.18 bump (or a later one) belongs in the same train as the pass, so nats-lean's
  unblock and this repository's async-def migration land as one dependency line rather than two
  staggered churn waves. Plan the pass for the wave after the 0.18 adoption.
- **A LeanIn 0.17 bump** retires the `tryPushPinnedRaw` adaptation for real: upstream #175
  (0.17.0's "Executor wake hardening") runs the installed carrier wake on the accepted foreign
  push — the wake our swap worked around — while `pushPinnedRaw` survives as the try-form with the
  outcome discarded, so the bump is source-compatible (three `Pool.lean` call sites unchanged) and
  the deliverable is the stale forcing note's rewrite plus a c5 re-run.
- **Outbound h2 over the pinned service model — the 0.18.0 consumer.** The h2 engine is
  direction-agnostic: the landed client route (`wi/l6-h2-client-leanin`) drives it over one pinned
  connection; the outbound story reuses the same multiplexer over a connection produced by
  `Runtime.connectPinned` (leanin#179, landed on 0.18.0) — the born-pinned producer whose shape was
  decided in consultation with the downstream team, with #180's stop-raced receive and pinned select
  over {read completion, channel wake} as the primitive the dispatched client's lane needs. User
  decision 2026-12-15: outbound h2 is the real consumer of that surface, and the h2 work here is the
  basis for a future gRPC client — gRPC/2 is HTTP/2 framing plus a message protocol, and the pieces
  it needs from below (offset-contiguous body assembly, per-stream typed failure scoping,
  concurrent streams) are exactly what the landed contracts pin. Scope decision for the next wave's
  planning: whether the outbound client is the dispatched variant (connection lane runs protocol
  work, workers own streams — the `connectPinned` + #180 surface) or the pool-of-pinned-clients
  shape the current client route takes. **Two consumers now decide it, user decision
  2026-12-15: gRPC and GraphQL.** gRPC wants multiplexed per-RPC streams with handler work off the
  connection lane. GraphQL-over-WebSocket (the `graphql-transport-ws` profile) wants the same
  shape for subscriptions: the connection lane pumps protocol frames and routes by operation id
  while per-subscription application work dispatches to workers — server-push with per-message
  fan-out is exactly the hazard the pinned service model prevents. Both point at the dispatched
  variant; the pool-of-pinned-clients shape serves request/response exchange and stays the
  non-dispatched route.

## Not in this roadmap

- **The LeanIn 0.15 line.** Taken as `L9`'s bump — retargeted to `v0.15.1` after that patch
  release shipped — plus the `L10` socket view. What stays excluded from this roadmap: the server
  read path over LeanIn's `BufReader` and the pinned stream record (both available upstream now),
  and the `async def` handler migration the awaitable surface enables. An external prerequisite
  is never discovered at a dependent item's dispatch.
- **HTTP session pool purity.** `Http/Session.lean` and `Http/Session/Pool.lean` hold locks and
  references and force every pool operation to block its calling thread. That is the same defect
  this wave fixes in HTTP/2; it stays a follow-up rather than riding along here.
- **Upstream documentation.** LeanIn's `docs/design/10-using.md` records this repository's pooled
  route as requiring every operation to stay on the loop-owning caller thread. The unpinned route
  makes that paragraph wrong, and correcting it belongs to the upstream repository.

## Items

| id | outcome | depends on | profile |
| --- | --- | --- | --- |
| L1 | The three adapter packages pin LeanIn `v0.14.0`, every check-gate command green at the base revision is green against it, and each remaining failure is attributed by a base control | — | Standard |
| L2 | The exchange's carrier seam is built from the transport record, and a complete exchange runs over a transport that is not a pinned TCP client | L1 | Standard |
| L3 | An exchange runs over the ordinary outbound connection through the pool from a thread that owns no carrier loop, with the typed deadline, cancellation and close outcomes the pinned route reports | L2, L5 | Standard |
| L4 | The HTTP/2 protocol layer declares no effectful surface: connection and stream state, header-block assembly, flow control and framing are a pure step function emitting actions, and the HTTP/2 contracts hold through it | — | Assurance |
| L5 | The session's stream capability is typed in the driver's monad, so opening and awaiting a stream no longer blocks the awaiting thread | L4 | Standard |
| L6 | A session opens a response stream over a pinned LeanIn connection and receives its body, with two concurrent streams on one connection returning their own responses | L1, L4, L5 | Standard |
| L7 | An accepted HTTP/1.1 connection is admitted under a bound, pinned to one worker for its keep-alive life, and served through one handler interface with inline dispatch by default and mailbox dispatch available | L1, L5 | Assurance |
| L8 | A peer that speaks the HTTP/2 preface gets a server: preface and SETTINGS answered, request streams framed into requests under receive-side flow control, and each stream's handler dispatched to a worker while one pinned connection owns the protocol | L4, L5, L7 | Assurance |
| L9 | The seven checks that regress against `v0.14.0` — the same-loop pool contract and the six that panic in the pinned-cell teardown — are green with the adapters pinned to LeanIn `v0.15.0` | L5 | Standard |

L1 and L4 start independently; L2 follows L1, L5 follows L4, L3 follows L2 and L5, L6 follows L1, L4
and L5, L7 follows L1 and L5, and L8 follows L4, L5 and L7. L2, L3 and L6 edit the same transport
package and land in that order. L3, L7 and L8 construct session pool records against the module L5
retypes, so they wait for it rather than reconciling against an older shape.

L9 carries the seven regressions L1's pin exposed, each already controlled at the base revision.
The downstream consumer's socket contract spans tcp, ws and wss: tcp through LeanIn's own stream
records, ws and wss through `L10`'s socket view in `websocket-leanin`, with TLS carried inside the
wss route rather than exposed. Plain TLS is not this repository's responsibility, so there is no
plain-TLS socket record here.
`L6` landed as F6 in the h2 follow-up wave (`docs/ROADMAP.h2-followup.md`) after the release cut; its
original shelving was sequencing only (user decision, 2026-12-15: the bump needed the transport's
shared files first) — it is planned, not cancelled, and revival rebases onto the landed bump. The
leanin shape is the HTTP/2 client's home: a long-lived pinned connection multiplexing response
streams that different clients open through the session is the shape H2 rewards, and the
std.async multiplexed client is off the table by the same reasoning that took nats-lean off
std transports (2026-12-15: heavy carrier-vs-users split, long-lived connections wanting pinned
ownership and the service model). The std one-shot `Http.H2.exchange` over TLS stays: it gates
the pure engine over a non-leanin carrier seam and the H2 interop suite depends on it.
The attribution
correction of 2026-12-15 supersedes the exception framing below: the c5 hang was this repository's
own, the repaired context passes at both pins, and no upstream fix is awaited.
The exception `L9`
lands under turned out to be vacuous, and the correction is recorded rather than papered over: the
c5 hang we attributed upstream was this repository's own — the pre-L3 `Pool.context` omitted the
`ownerStop` capability that `PinnedClient.connect` has required since 0.14, refusing loudly at
preflight, and c5's count-bounded route waited forever on the connection that never opened. With
L3's repaired context, c5 passes at `v0.15.0` (verified twice at the tag revision) and at
`v0.14.0` on the collector tip. The criterion's conditional exception is therefore satisfied by a
full green; `L9` reports the observed result, and no known-issue note is written unless the final
bytes actually hang.
The upstream releases it needed exist (`v0.15.0` carries the fixes), so `L9` dispatches
immediately. L1's own criterion is the check gate green at the base
revision, because one command — the transport-std runtime check — is red at the base revision in
this environment and was never achievable by a pin bump.

`L4` additionally owns the drivers its change re-typed: `tests/h2/`, `Http/H2Driver.lean`,
`packages/transport-std/check/H2CarrierCheck.lean`, `tests/interop/h2/` and
`tests/session/Check.lean`, all previously unowned, because the effectful HTTP/2 surface they
drove left the `Http.H2` family. `tests/suite/EngineCases.lean` stays with `L5`: the split keeps
`Http/H2/Multiplexer.lean` importable as pure, so that consumer needs no edit.

`L1` additionally owns the suite manifest that carries the inherited leanin entry, the four
documents that state the pin, and the pool file the 0.14 owner-wake reshape forced it to adapt —
six paths the bump exposed and none of which had an owner before it.

`L2` additionally owns the package root header and the package README: the transport record it
introduces is new public surface, and public surface with no documented entry is a gap the next
reader meets rather than a detail.

## Interfaces

| id | name | owner | surface |
| --- | --- | --- | --- |
| H2-STREAM-HANDLE | the HTTP/2 stream handle shape | L4 | `Http/H2/` |
| SESSION-STREAM | how a session opens a response stream | L5 | `Http/Session/Transport.lean` |
| DISPATCH | how a connection hands work to a worker | L7 | `packages/http-server-leanin/HttpServerLeanin/` |

L5 consumes H2-STREAM-HANDLE; L6 consumes H2-STREAM-HANDLE and SESSION-STREAM; L8 consumes
H2-STREAM-HANDLE and DISPATCH.

## Gate

The root checks, every check file under `tests/`, and the conformance suite:

```bash
nix develop path:$PWD -c bash -c "set -e; lake build; for f in tests/*/Check.lean; do lake env lean --run \"$f\"; done; cd tests/suite && lake build && lake exe http-suite"
```

A build is not behavior evidence: each item's scenarios run against the paths it changes, and the
package checks recorded in `AGENTS.md` are that item's evidence rather than the gate's.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#proposal",
      "reason": "L4 changes the effectful HTTP/2 surface these paths drive; all five were unowned until the lead asked and the conductor granted them.",
      "changes": [
        {
          "item": "L4",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Http/H2",
            "Http/H2.lean",
            "Http/Session/Transport.lean",
            "packages/transport-std/TransportStd",
            "tests/suite/H2Cases.lean",
            "tests/suite/H2Check.lean",
            "AGENTS.md"
          ],
          "to": [
            "Http/H2",
            "Http/H2.lean",
            "Http/Session/Transport.lean",
            "packages/transport-std/TransportStd",
            "tests/suite/H2Cases.lean",
            "tests/suite/H2Check.lean",
            "AGENTS.md",
            "tests/h2",
            "Http/H2Driver.lean",
            "packages/transport-std/check/H2CarrierCheck.lean",
            "tests/interop/h2",
            "tests/session/Check.lean"
          ]
        }
      ]
    },
    {
      "revision": 3,
      "source": "#proposal",
      "reason": "The pin bump exposed a suite manifest carrying the inherited leanin entry, four documents that state the pin, and one pool file the 0.14 owner-wake reshape forced; all six were unowned until the item asked and the conductor granted them.",
      "changes": [
        {
          "item": "L1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lakefile.lean",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lakefile.lean",
            "packages/websocket-leanin/lake-manifest.json",
            "AGENTS.md",
            "tests/suite/lake-manifest.json",
            "README.md",
            "docs/THIRD_PARTY.md",
            "packages/http-server-leanin/README.md",
            "packages/transport-leanin/README.md",
            "packages/transport-leanin/TransportLeanin/Pool.lean"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 4,
      "source": "#proposal",
      "reason": "L2 introduced a new public transport record and an InternalTesting hook; the package root header and README document the package's public surface and neither mentions them.",
      "changes": [
        {
          "item": "L2",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/check"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin/Exchange.lean",
            "packages/transport-leanin/check",
            "packages/transport-leanin/TransportLeanin.lean",
            "packages/transport-leanin/README.md"
          ],
          "basis": "boundary"
        }
      ]
    },
    {
      "revision": 5,
      "source": "#user",
      "reason": "User decision: jump the pin straight to v0.15.0 rather than stepping through v0.14.1. v0.15.0 is additive over v0.14.1 and carries the #162 fixes, so the battery target and the pin destination are the same release.",
      "changes": [
        {
          "item": "L9",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "c5, c6, c7, c9, w2-upgrade-contract, sse-websocket-interleaving-contract and c12 green against the pinned LeanIn line, each already controlled at the base revision",
            "the c5 same-loop pool contract completing rather than hanging under its outer timeout",
            "no INTERNAL PANIC from PinnedCell in any of the six teardown checks"
          ],
          "to": [
            "c5, c6, c7, c9, w2-upgrade-contract, sse-websocket-interleaving-contract and c12 green against LeanIn v0.15.0, each already controlled at the base revision",
            "the c5 same-loop pool contract completing rather than hanging under its outer timeout",
            "no INTERNAL PANIC from PinnedCell in any of the six teardown checks"
          ]
        },
        {
          "item": "L9",
          "field": "outcome",
          "kind": "criterion",
          "from": "The seven checks that regress against v0.14.0, the same-loop pool contract and the six that panic in the pinned-cell teardown, are green against the pinned LeanIn line.",
          "to": "The seven checks that regress against v0.14.0, the same-loop pool contract and the six that panic in the pinned-cell teardown, are green with the adapters pinned to LeanIn v0.15.0."
        }
      ]
    },
    {
      "revision": 6,
      "source": "#user",
      "reason": "User decision: land the LeanIn 0.15 bump now for nats-lean's websocket switch, with the same-loop pool contract (c5) as a named exception while its hang is tracked upstream (leanin#162, reopened with a posted differential and a distilled repro in progress); it closes by a subsequent re-bump when the fix ships. L6 is shelved, so the bump's dependency files and the known-issue note are L9's to own.",
      "changes": [
        {
          "item": "L9",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin",
            "packages/transport-leanin/lakefile.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/websocket-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lake-manifest.json",
            "README.md",
            "docs/THIRD_PARTY.md",
            "packages/transport-leanin/README.md",
            "packages/http-server-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "L9",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "c5, c6, c7, c9, w2-upgrade-contract, sse-websocket-interleaving-contract and c12 green against LeanIn v0.15.0, each already controlled at the base revision",
            "the c5 same-loop pool contract completing rather than hanging under its outer timeout",
            "no INTERNAL PANIC from PinnedCell in any of the six teardown checks"
          ],
          "to": [
            "c6, c7, c9, c12, w2-upgrade-contract and sse-websocket-interleaving-contract green against LeanIn v0.15.0, each already controlled at the base revision",
            "the websocket-leanin client check green at v0.15.0 and the transport-leanin check green at v0.15.0 with its known intermittent noted",
            "c5 observed at the new pin and recorded as the named exception: the hang reproduces, the resolved manifest revision is verified against the v0.15.0 tag commit, and leanin#162 tracks the fix",
            "the known-issue note recorded in AGENTS.md at the serveShared outbound-call pattern the hang breaks, so a downstream reader meets it before a hang does",
            "each pinned manifest's resolved revision read back and matched to the v0.15.0 tag commit"
          ]
        },
        {
          "item": "L9",
          "field": "outcome",
          "kind": "criterion",
          "from": "The seven checks that regress against v0.14.0, the same-loop pool contract and the six that panic in the pinned-cell teardown, are green with the adapters pinned to LeanIn v0.15.0.",
          "to": "The battery is green with the adapters pinned to LeanIn v0.15.0, with one named exception: the same-loop pool contract (c5) may remain red while its hang is tracked upstream in leanin#162, closing by a subsequent re-bump when the upstream fix ships; the docs record the known issue at the pattern that hangs."
        }
      ]
    },
    {
      "revision": 7,
      "source": "#user",
      "reason": "User decision 2026-12-15: retarget the pin to v0.15.1 after that patch release shipped (additive over v0.15.0, carries the #163 stop fix and the #162 c5 disposition). The conductor's L9 contracts-package grant and the toolchain pin join the owned set at this boundary; both were authorized in flight and applied here.",
      "changes": [
        {
          "item": "L9",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/transport-leanin/TransportLeanin",
            "packages/transport-leanin/lakefile.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/websocket-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lake-manifest.json",
            "README.md",
            "docs/THIRD_PARTY.md",
            "packages/transport-leanin/README.md",
            "packages/http-server-leanin/README.md",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-leanin/TransportLeanin",
            "packages/transport-leanin/lakefile.lean",
            "packages/http-server-leanin/lakefile.lean",
            "packages/websocket-leanin/lakefile.lean",
            "packages/transport-leanin/lake-manifest.json",
            "packages/http-server-leanin/lake-manifest.json",
            "packages/websocket-leanin/lake-manifest.json",
            "tests/suite/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lakefile.lean",
            "packages/http-server-leanin/check/contracts/lake-manifest.json",
            "packages/http-server-leanin/check/contracts/lean-toolchain",
            "README.md",
            "docs/THIRD_PARTY.md",
            "packages/transport-leanin/README.md",
            "packages/http-server-leanin/README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "L9",
          "field": "outcome",
          "kind": "criterion",
          "from": "The battery is green with the adapters pinned to LeanIn v0.15.0, with one named exception: the same-loop pool contract (c5) may remain red while its hang is tracked upstream in leanin#162, closing by a subsequent re-bump when the upstream fix ships; the docs record the known issue at the pattern that hangs.",
          "to": "The check gate is green with the adapters pinned to LeanIn v0.15.1; the earlier same-loop pool contract exception was retracted after the attribution was corrected to this repository's own missing capability, repaired by L3, and c5 passes at the new pin."
        }
      ]
    }
  ],
  "collector": "dag/leanin-014",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop path:$PWD -c bash -c \"set -e; lake build; for f in tests/*/Check.lean; do lake env lean --run \\\"$f\\\"; done; cd tests/suite && lake build && lake exe http-suite\"",
  "interfaces": [
    {
      "id": "H2-STREAM-HANDLE",
      "name": "the HTTP/2 stream handle shape",
      "owner": "L4",
      "surface": [
        "Http/H2/"
      ]
    },
    {
      "id": "SESSION-STREAM",
      "name": "how a session opens a response stream",
      "owner": "L5",
      "surface": [
        "Http/Session/Transport.lean"
      ]
    },
    {
      "id": "DISPATCH",
      "name": "how a connection hands work to a worker",
      "owner": "L7",
      "surface": [
        "packages/http-server-leanin/HttpServerLeanin/"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "L1",
      "title": "Pin LeanIn 0.14",
      "outcome": "The three adapter packages pin LeanIn v0.14.0, every battery command that is green at the base revision is green against it, and each remaining failure is attributed by a base control.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/http-server-leanin/lakefile.lean",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/websocket-leanin/lakefile.lean",
        "packages/websocket-leanin/lake-manifest.json",
        "AGENTS.md",
        "tests/suite/lake-manifest.json",
        "README.md",
        "docs/THIRD_PARTY.md",
        "packages/http-server-leanin/README.md",
        "packages/transport-leanin/README.md",
        "packages/transport-leanin/TransportLeanin/Pool.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "AGENTS.md is also edited by L4, L7 and L8; each appends its own section",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l1-leanin-014",
      "evidence": [
        "the AGENTS.md check battery run against the v0.14.0 pin, one observed result per command, with a first-run and rerun column for every intermittent case",
        "a base control at the base revision for every failing command, separating v0.14.0 regressions from failures already red there",
        "a full build of the library, the three adapters and every check module against that pin, which fails on any reference to the now-opaque Join.lock"
      ],
      "commit": "leanin: pin v0.14.0"
    },
    {
      "id": "L2",
      "title": "Build the exchange seam from the transport record",
      "outcome": "The exchange's carrier seam is built from the transport record rather than a pinned TCP handle, and a complete exchange runs over a transport that is not a pinned TCP client.",
      "dependsOn": [
        "L1"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/check",
        "packages/transport-leanin/TransportLeanin.lean",
        "packages/transport-leanin/README.md"
      ],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "packages/transport-leanin/check/ is also edited by L3 and L6, which land after it",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l2-transport-seam",
      "evidence": [
        "an exchange completed over an in-memory transport that is not a pinned TCP client, asserting the engine inputs the pinned route produces for the same bytes",
        "the transport-leanin check battery green on the refactored seam"
      ],
      "commit": "transport-leanin: build the exchange seam from the transport record"
    },
    {
      "id": "L3",
      "title": "Add the unpinned client route",
      "outcome": "An exchange runs over the ordinary outbound connection through the pool from a thread that owns no carrier loop, with the typed deadline, cancellation and close outcomes the pinned route reports.",
      "dependsOn": [
        "L2",
        "L5"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/TransportLeanin/Config.lean",
        "packages/transport-leanin/check/"
      ],
      "overlap": "serialize",
      "order": 2,
      "overlapNote": "packages/transport-leanin/check/ is also edited by L2 and L6",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l3-unpinned-route",
      "evidence": [
        "an exchange over the ordinary outbound connection issued from a thread that owns no carrier loop",
        "deadline, cancellation and close reported as the same typed outcomes on both the pinned and the unpinned route",
        "the pinned route's existing contracts unchanged"
      ],
      "commit": "transport-leanin: add the unpinned client route"
    },
    {
      "id": "L4",
      "title": "Make the HTTP/2 protocol core pure",
      "outcome": "The HTTP/2 protocol layer declares no effectful surface: connection and stream state, header-block assembly, flow control and framing are a pure step function emitting actions, with reading, writing and the task topology in a driver, and the HTTP/2 contracts hold through it.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/H2",
        "Http/H2.lean",
        "Http/Session/Transport.lean",
        "packages/transport-std/TransportStd",
        "tests/suite/H2Cases.lean",
        "tests/suite/H2Check.lean",
        "AGENTS.md",
        "tests/h2",
        "Http/H2Driver.lean",
        "packages/transport-std/check/H2CarrierCheck.lean",
        "tests/interop/h2",
        "tests/session/Check.lean"
      ],
      "overlap": "advisory",
      "overlapNote": "AGENTS.md is also edited by L1, L7 and L8; Http/Session/Transport.lean is edited again by L5",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l4-h2-pure-core",
      "evidence": [
        "a check that fails when any Http/H2 module declares an IO, Mutex or IO.Ref surface",
        "the HTTP/2 suite cases green through the pure core and its driver",
        "the HTTP/2 interop suite green against nghttpd"
      ],
      "commit": "h2: make the protocol core pure"
    },
    {
      "id": "L5",
      "title": "Type the session stream capability in the driver monad",
      "outcome": "The session's stream handle and openStream are typed in the driver's monad and the pool's release-once wrapping no longer forces a blocked thread per outstanding stream.",
      "dependsOn": [
        "L4"
      ],
      "consumes": [
        "H2-STREAM-HANDLE"
      ],
      "ownedPaths": [
        "Http/Session/Transport.lean",
        "Http/Session/Pool.lean",
        "tests/suite/EngineCases.lean"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l5-session-stream",
      "evidence": [
        "a stream awaited from a carrier thread that completes another operation while that await is outstanding",
        "the suite's stream fixtures re-typed and green"
      ],
      "commit": "session: type the stream capability in the driver monad"
    },
    {
      "id": "L6",
      "title": "Drive HTTP/2 over a pinned LeanIn connection",
      "outcome": "A session opens a response stream over a pinned LeanIn connection and receives its body, with two concurrent streams on one connection returning their own responses.",
      "dependsOn": [
        "L1",
        "L4",
        "L5"
      ],
      "consumes": [
        "H2-STREAM-HANDLE",
        "SESSION-STREAM"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin/H2/",
        "packages/transport-leanin/TransportLeanin/Pool.lean",
        "packages/transport-leanin/check/",
        "packages/transport-leanin/lakefile.lean",
        "tests/suite/LeaninCases.lean"
      ],
      "overlap": "serialize",
      "order": 3,
      "overlapNote": "TransportLeanin/Pool.lean and check/ are also edited by L2 and L3, which land first; lakefile.lean is edited by L1",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l6-h2-client-leanin",
      "evidence": [
        "a session opening a response stream over a loopback peer and receiving the response body",
        "two concurrent streams on one connection returning their own responses, with the peer's stream identifiers asserted",
        "body octets delivered in stream order, asserted by offset contiguity"
      ],
      "commit": "transport-leanin: drive http/2 over a pinned connection"
    },
    {
      "id": "L7",
      "title": "Admit and dispatch connections through one handler interface",
      "outcome": "An accepted HTTP/1.1 connection is admitted under a bound, pinned to one worker for its keep-alive life, and served through one handler interface with inline dispatch by default and mailbox dispatch available.",
      "dependsOn": [
        "L1",
        "L5"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/HttpServerLeanin/",
        "packages/http-server-leanin/check/",
        "AGENTS.md"
      ],
      "overlap": "advisory",
      "overlapNote": "AGENTS.md is also edited by L1, L4 and L8; HttpServerLeanin/ and check/ are edited again by L8",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l7-service-layer",
      "evidence": [
        "an accepted connection served by one worker for its whole keep-alive session, with the worker's identity asserted across requests",
        "the admission bound observed at the accept boundary: a connection beyond the bound is refused",
        "inline dispatch by default and mailbox dispatch selected by the caller, both observed at the handler",
        "the existing C2, C3 to C12, W2 and interleaving contracts unchanged"
      ],
      "commit": "http-server-leanin: admit and dispatch connections through one handler interface"
    },
    {
      "id": "L8",
      "title": "Serve HTTP/2 over the service layer",
      "outcome": "A peer that speaks the HTTP/2 preface gets a server: preface and SETTINGS answered, request streams framed into requests under receive-side flow control, and each stream's handler dispatched to a worker while one pinned connection owns the protocol.",
      "dependsOn": [
        "L4",
        "L5",
        "L7"
      ],
      "consumes": [
        "H2-STREAM-HANDLE",
        "DISPATCH"
      ],
      "ownedPaths": [
        "Http/H2/",
        "packages/http-server-leanin/HttpServerLeanin/",
        "packages/http-server-leanin/check/",
        "tests/suite/H2Cases.lean",
        "AGENTS.md"
      ],
      "overlap": "advisory",
      "overlapNote": "AGENTS.md is also edited by L1, L4 and L7; Http/H2/ and H2Cases.lean are owned by L4, HttpServerLeanin/ and check/ by L7",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/l8-h2-server",
      "evidence": [
        "a loopback peer that speaks the preface gets its SETTINGS answered and two requests framed into requests on distinct streams",
        "a stalled stream worker withholds that stream's receive credit while a sibling stream completes",
        "a reset stream leaves no message unconsumed in its mailbox",
        "body octets delivered in stream order, asserted by offset contiguity"
      ],
      "commit": "h2: serve http/2 over the service layer"
    },
    {
      "id": "L9",
      "title": "Restore the pinned-route battery on LeanIn 0.15",
      "outcome": "The check gate is green with the adapters pinned to LeanIn v0.15.1; the earlier same-loop pool contract exception was retracted after the attribution was corrected to this repository's own missing capability, repaired by L3, and c5 passes at the new pin.",
      "dependsOn": [
        "L5"
      ],
      "ownedPaths": [
        "packages/transport-leanin/TransportLeanin",
        "packages/transport-leanin/lakefile.lean",
        "packages/http-server-leanin/lakefile.lean",
        "packages/websocket-leanin/lakefile.lean",
        "packages/transport-leanin/lake-manifest.json",
        "packages/http-server-leanin/lake-manifest.json",
        "packages/websocket-leanin/lake-manifest.json",
        "tests/suite/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lakefile.lean",
        "packages/http-server-leanin/check/contracts/lake-manifest.json",
        "packages/http-server-leanin/check/contracts/lean-toolchain",
        "README.md",
        "docs/THIRD_PARTY.md",
        "packages/transport-leanin/README.md",
        "packages/http-server-leanin/README.md",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "order": 4,
      "overlapNote": "TransportLeanin/ is edited by L1, L3 and L6; L9 lands after all of them",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l9-pinned-route-battery",
      "evidence": [
        "c6, c7, c9, c12, w2-upgrade-contract and sse-websocket-interleaving-contract green against LeanIn v0.15.0, each already controlled at the base revision",
        "the websocket-leanin client check green at v0.15.0 and the transport-leanin check green at v0.15.0 with its known intermittent noted",
        "c5 observed at the new pin and recorded as the named exception: the hang reproduces, the resolved manifest revision is verified against the v0.15.0 tag commit, and leanin#162 tracks the fix",
        "the known-issue note recorded in AGENTS.md at the serveShared outbound-call pattern the hang breaks, so a downstream reader meets it before a hang does",
        "each pinned manifest's resolved revision read back and matched to the v0.15.0 tag commit"
      ],
      "commit": "leanin: restore the pinned-route battery"
    },
    {
      "id": "L10",
      "title": "WebSocket connections speak the ordinary socket contract",
      "outcome": "A websocket connection, over plain TCP or TLS, exposes read, write, close and flush as a ConnectedStream-shaped record that LeanIn's BufReader and BufferedWriter wrap directly; control frames are handled inside the connection, fragmentation assembles on read, writes frame as data messages, and the close handshake surfaces as an ordinary close.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/websocket-leanin/WebSocketLeanin/",
        "packages/websocket-leanin/WebSocketLeanin.lean",
        "packages/websocket-leanin/check/"
      ],
      "overlap": "advisory",
      "overlapNote": "packages/websocket-leanin/lakefile.lean, lake-manifest.json and README.md belong to L9 while it is in flight; L10 touches none of them and lands after L9",
      "profile": "Standard",
      "workflow": "build-first",
      "branch": "wi/l10-ws-socket-view",
      "evidence": [
        "a BufReader wrapped around the socket view reads an assembled multi-frame message in order with no message boundary visible, against the loopback peer",
        "writes through the socket view surface as data frames the peer reassembles, and flush drains them",
        "ping and close control frames are handled inside the connection and leave the byte view intact",
        "close on the socket view performs the close handshake and both ends observe an ordinary close",
        "the same record passes the same cases over the wss route",
        "each contract carries an observed red at its base or a recorded new-surface base observation"
      ],
      "commit": "websocket: expose connections as ordinary sockets"
    }
  ]
}
```

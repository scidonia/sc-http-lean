# HTTP client: a session, connection reuse, and the last transport gap

## What this is

The library at `v0.1.0` speaks HTTP/1.1 through a pure exchange engine and three transports.
It decides what to do with a response — retry, follow or reuse — but nothing applies those
decisions, and every exchange opens and closes its own connection. This roadmap turns the
decisions into behaviour: a session that drives them, a pool that keeps connections alive,
and the one transport check that no fixture reaches today.

Deliberately out of scope: content codings, streaming request bodies, curl response
streaming, native HTTP/2, and any session-level facade beyond the exchange. Those stay as
the open issues they are.

## Decisions

- **The session driver belongs in the library.** Redirect and retry semantics are
  correctness- and security-sensitive — cross-origin credential stripping, `Host`
  re-derivation, hop caps, idempotence, `Retry-After` — and a consumer that reimplements
  them gets one wrong. The driver is also the natural place for the trace hook a proxy or
  client needs per attempt.
- **The driver is written against a seam.** `Http/Session/Transport.lean` defines how a
  session sends one exchange; the per-exchange APIs of the transports satisfy it, and a
  pooled implementation later satisfies the same seam without touching the driver.
- **Connection reuse is the pool's decision, not the transport's.** The renderer gains a
  keep-alive mode; the transports expose a connection they can run several exchanges over;
  the pool decides by origin, the reuse decision, the response framing and the peer's
  `Connection`. One exchange at a time per connection.
- **The suite is the acceptance surface.** Its `gap-session-decisions` row becomes real
  cases, and connection reuse gets the same treatment: an accept count at the peer is the
  observable, not an internal counter.
- **The LeanIn TLS write-EOF branch stays a coverage item.** The classification is reviewed
  and correct; no fixture mode reaches it. A peer mode that delivers input during a write is
  the whole deliverable.

## Interfaces

| id | name | owner | surface |
| --- | --- | --- | --- |
| SESSION-TRANSPORT | how a session sends one exchange | S1 | `Http/Session/Transport.lean` |

## Items

| id | outcome | depends on | profile |
| --- | --- | --- | --- |
| S1 | A session applies the retry and redirect decisions over a transport seam, with a trace hook | — | Assurance |
| S2 | Connections are pooled by origin and reused when the decision and the peer allow it | S1 | Assurance |
| S3 | A peer mode drives the LeanIn transport into its TLS write-EOF classification | — | Focused |

## Sequencing

S1 first. S2 follows it. S3 runs beside S1 and lands independently. The suite is edited by
S1 and again by S2, in that order.

Every item is a build-first workflow. The Assurance items are the session and the pool,
where a wrong redirect or a mixed-up connection is a security defect; the coverage item is
Focused.

```json
{
  "version": 2,
  "collector": "dag/session-pool",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop path:$PWD -c bash -c \"set -e; lake build; for f in tests/*/Check.lean; do lake env lean --run \\\"$f\\\"; done; cd tests/suite && lake build && lake exe http-suite\"",
  "interfaces": [
    {
      "id": "SESSION-TRANSPORT",
      "name": "how a session sends one exchange",
      "owner": "S1",
      "surface": ["Http/Session/Transport.lean"]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "S1",
      "title": "Session: apply the retry and redirect decisions",
      "outcome": "A session sends a request through a transport seam, follows a redirect chain and retries per Http.Policy, reports each attempt and redirect to a trace hook, and returns the final response or a typed failure.",
      "dependsOn": [],
      "ownedPaths": ["Http/Session.lean", "Http/Session/", "tests/suite/"],
      "overlap": "serialize",
      "order": 1,
      "overlapNote": "tests/suite/ is edited again by S2 after this item lands",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/s1-session",
      "evidence": [
        "contracts for a redirect chain, cross-origin credential stripping, the hop cap, idempotent retry and non-idempotent refusal, each with an observed red where a pre-fix outcome exists",
        "suite cases replacing gap-session-decisions, one line per case",
        "the trace hook observed with attempt and redirect events"
      ],
      "commit": "session: apply the retry and redirect decisions"
    },
    {
      "id": "S2",
      "title": "Pool: reuse connections across exchanges",
      "outcome": "A pool acquires and releases connections by origin, the request renderer can keep a connection alive, both native transports expose a connection seam, and a connection is reused only when the reuse decision, the framing and the peer agree.",
      "dependsOn": ["S1"],
      "consumes": ["SESSION-TRANSPORT"],
      "ownedPaths": [
        "Http/Session/Pool.lean",
        "Http/Wire/Head.lean",
        "packages/transport-std/TransportStd/",
        "packages/transport-leanin/TransportLeanin/",
        "tests/suite/",
        "fixtures/suite/"
      ],
      "overlap": "serialize",
      "order": 2,
      "overlapNote": "tests/suite/ was edited by S1; this item lands after it",
      "profile": "Assurance",
      "workflow": "build-first",
      "branch": "wi/s2-pool",
      "evidence": [
        "two sequential exchanges share one connection: one accept, two requests at the peer",
        "a peer that sends Connection: close yields two accepts",
        "cross-origin reuse is refused, and an idle connection expires",
        "contracts with an observed red where a pre-fix outcome exists"
      ],
      "commit": "transport: reuse connections across exchanges"
    },
    {
      "id": "S3",
      "title": "LeanIn: exercise the TLS write EOF classification",
      "outcome": "A peer mode delivers input during the client's TLS write, and a check drives the transport into the raw-EOF branch and asserts the typed classification, with every existing case unchanged.",
      "dependsOn": [],
      "ownedPaths": ["packages/transport-leanin/peer/", "packages/transport-leanin/check/"],
      "profile": "Focused",
      "workflow": "build-first",
      "branch": "wi/s3-tls-eof",
      "evidence": [
        "the check fails without the mode's trigger and passes with it",
        "the existing transport-leanin cases are unchanged"
      ],
      "commit": "transport-leanin: cover the TLS write EOF classification"
    }
  ]
}
```

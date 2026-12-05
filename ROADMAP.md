# Early response while a source-backed request body is written

Issue: [#53](https://github.com/scidonia/sc-http-lean/issues/53).

## What this is

Both native adapters can deliver a final response head before the request body source is first
pulled, but neither can observe a response that arrives while the source is being written. The
deferred source is written synchronously on the caller's next pull, so a peer that reads part of
the body, answers, and stops reading traps the client: it writes the whole body first or
deadlocks.

This roadmap closes that gap per adapter. The observable result is a public exchange step that
moves a source chunk and the response forward together, surfaces the final response as soon as it
arrives, stops pulling and writing the remaining source, and reports the abandoned source's later
pull as a typed refusal. The concrete use is an S3-style upload that a peer rejects mid-body
(auth, quota, policy) without consuming the rest.

## Decisions

- **One shared peer route, two item-level cases.** The conformance peer gains a route that reads a
  bounded prefix of the request body, sends a complete final response, and stops reading; the
  body-source helper counts pulls. The std item owns that route and helper; the LeanIn item
  consumes them.
- **Concurrency stays inside each carrier.** `transport-std` runs a response reader alongside the
  source writer and stops the writer through a flag checked between chunks; `transport-leanin`
  races a pull-and-write against a response read on its own runtime. No shared concurrency layer
  is introduced.
- **Abandonment means stop pulling.** A source whose `next` is never called again is dropped, not
  closed; a later pull is refused with the adapter's typed send failure, and the carrier's close
  path is unchanged. The final response is the exchange's result; the unwritten remainder is
  never sent.
- **The existing routes keep their behaviour.** `exchange`, `openStream`, `send`, and the
  head-before-first-pull handle continue to behave as they do; the new step is additive.

## Items

| Id | Title | Size | Profile | Workflow |
| --- | --- | --- | --- | --- |
| A1 | Std: race the source write against the final response | M | Standard | build-first |
| A2 | LeanIn: race the source write against the final response | M | Standard | build-first |

## Sequencing

A1 lands first: it owns the shared conformance peer route, the body-source helper, and the new std
case. A2 depends on it, reuses that route and helper, and adds the LeanIn case. Suite files and the
case registry are shared, so the two items serialize.

```json
{
  "version": 2,
  "collector": "dag/early-response-abort",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "PEER",
      "name": "early-abort peer route and pull-counting body source",
      "owner": "A1",
      "surface": [
        "fixtures/suite/peer.c",
        "tests/suite/Peer.lean"
      ]
    }
  ],
  "items": [
    {
      "id": "A1",
      "title": "Std: race the source write against the final response",
      "outcome": "`TransportStd` exposes an additive exchange step that moves a source-backed request body and the response forward together, surfaces a final response that arrives mid-body, stops writing the remaining source, and reports a later source pull as a typed refusal, while every existing route keeps its behaviour.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-std/",
        "fixtures/suite/peer.c",
        "tests/suite/Peer.lean",
        "tests/suite/StdCases.lean",
        "tests/suite/SuiteReport.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "the peer route, the body-source helper and the case registry are shared with A2",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a loopback peer reads a bounded prefix of the body, sends a complete final response and stops reading, and the step returns that response while the source is not exhausted",
        "the remaining source is never pulled or written after the response arrives, and a later pull reports the adapter's typed send failure",
        "the existing std cases, runtime checks and focused suite rows are unchanged"
      ],
      "commit": "transport-std: race a source write against the final response"
    },
    {
      "id": "A2",
      "title": "LeanIn: race the source write against the final response",
      "outcome": "`TransportLeanin` exposes the same additive exchange step over its runtime, surfaces a final response that arrives mid-body, stops writing the remaining source, and reports a later source pull as a typed refusal, while every existing route keeps its behaviour.",
      "dependsOn": ["A1"],
      "consumes": ["PEER"],
      "ownedPaths": [
        "packages/transport-leanin/",
        "tests/suite/LeaninCases.lean",
        "tests/suite/SuiteReport.lean"
      ],
      "overlap": "serialize",
      "overlapNote": "the case registry is shared with A1; the peer route and body-source helper are consumed, not edited",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the shared peer route's response is surfaced mid-body through the LeanIn step, with the source's remaining pulls counted",
        "the remaining source is never written after the response arrives, and a later pull reports the adapter's typed send failure",
        "the existing LeanIn cases, package check and focused suite rows are unchanged"
      ],
      "commit": "transport-leanin: race a source write against the final response"
    }
  ]
}
```

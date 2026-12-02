# Roadmap: an HTTP/1.1 client for Lean

## What this is

A runtime-free HTTP/1.1 client: values and wire codecs, a pure exchange engine, policy decisions,
and adapters for the runtimes the services use. The HTTP types live here; `scidonia-cloud-lean`
depends on this package for its client, and `sc-tls-lean` supplies TLS.

Much of the wire and engine already exists in `scidonia-cloud-lean` under `packages/transport/`
— the pure wire codecs, an HTTP/1.1 engine over `Std.Async.TCP`, a curl process engine, and a
loopback conformance suite. This roadmap extracts what is there into a repository of its own,
separates the protocol from the runtime, and replaces the curl TLS path with the shared TLS
session.

## Decisions

- **Types live here.** `Http.Method`, `Status`, `Header`, `Url`, `Request`, `Response` and the
  stream type are defined in this package. `scidonia-cloud-lean` will re-export or migrate to
  them; it does not define a second model.
- **Protocol over data, effects at the edge.** The wire codecs and the exchange engine are pure;
  an adapter owns the socket, the clock, cancellation and the TLS session, and pumps the engine.
- **TLS is `sc-tls-lean`.** The `https` path drives a `Tls.Session` over the adapter's own
  transport; `curl` remains a fallback for HTTP/2 and for peers the native path cannot serve.
- **One request per connection** in this milestone. Reuse is a policy decision the engine and
  the adapter both report; pooling itself is not built here.
- **No compression negotiation.** `Accept-Encoding` is not sent and no decoding is performed;
  a client that advertises an encoding must decode it, and that is a later package.
- **Out of scope for this milestone:** HTTP/2 framing and HPACK, gRPC, S3 signing, proxy CONNECT,
  and cookie jars.
- **HTTP/2 later, in this repository.** A separate package will add HTTP/2 framing, HPACK and the
  multiplexed session the cloud client needs for gRPC and streaming. It builds on the session
  seam and the TLS package's ALPN support, and no item here depends on it.
- **S3 and the service protocols** stay separate packages; this repository owns the HTTP core.
- **Extraction, not reimplementation.** The wire checks and the loopback peer from
  `packages/transport` are the starting conformance material; where an existing behaviour is
  kept, its check moves with it.
- **Dependency on `sc-tls-lean`.** The adapter packages consume it as a Lake path dependency
  during development, because the TLS package may still change while this work runs. Before
  the final pull request the requirement is pinned to a tag of that repository — `v0.1.0`
  today, or a later tag once any late TLS change has landed — so the delivered tree builds
  without a sibling checkout.

## Interfaces

| id | name | owner | surface |
| --- | --- | --- | --- |
| HTTP-VALUES | request, response and stream values | H1 | `Http/Value.lean` |
| HTTP-WIRE | head and framing codecs | H1 | `Http/Wire/` |
| HTTP-ENGINE | the pure exchange machine | H2 | `Http/Engine.lean` |
| HTTP-POLICY | retry, redirect and reuse decisions | H3 | `Http/Policy/` |

## Items

| id | outcome | depends on | profile |
| --- | --- | --- | --- |
| H0 | Buildable package: library, flake, license, test decisions, and the contract executable declared | — | Focused |
| H1 | Values and wire codecs: request target and header validation, head encoding and parsing, body framing, with the smuggling and injection cases refused | H0 | Assurance |
| H2 | The pure exchange machine: bytes in, actions out, with head, framing, streaming, trailers and completion states | H1 | Assurance |
| H3 | Pure policy: retry by failure class and idempotence, redirects with re-signing point and auth stripping, reuse decisions | H1 | Standard |
| H4 | `transport-std`: an adapter over `Std.Async` TCP and the shared TLS session, pumping the engine | H2 | Standard |
| H5 | `transport-leanin`: the same adapter over LeanIn's carrier and the shared TLS session | H2 | Standard |
| H6 | Conformance suite and repository test decisions, including the public client route | H4, H5 | Standard |
| H7 | `transport-curl`: the process engine as a fallback for HTTP/2 and peers the native path cannot serve | H1 | Focused |

## Sequencing

H0 first. Then H1. H2 and H3 run together. H4, H5 and H7 run together. H6 last.
Every item is a build-first workflow; the Assurance items are the wire and the engine, where a
parse or framing defect is a security defect.

## Evidence

The wire and engine items carry executable checks and kernel-checked invariants in their own
`tests/` subtrees: segmentation invariance for the parsers, framing totality, bounded retained
memory, and refusal of ambiguous framing. The adapters carry the same conformance suite run
against loopback peers, and the TLS path is exercised against the shared TLS package's peer
material. H6 collects the suite and records the commands in `AGENTS.md`, with the public
`Client` route pinned there before it is advertised.

```json
{
  "version": 2,
  "collector": "dag/http-client",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "pr",
  "ci": "advisory",
  "gate": "nix develop -c lake build",
  "interfaces": [
    { "id": "HTTP-VALUES", "name": "request, response and stream values", "owner": "H1", "surface": ["Http/Value.lean"] },
    { "id": "HTTP-WIRE", "name": "head and framing codecs", "owner": "H1", "surface": ["Http/Wire/"] },
    { "id": "HTTP-ENGINE", "name": "the pure exchange machine", "owner": "H2", "surface": ["Http/Engine.lean"] },
    { "id": "HTTP-POLICY", "name": "retry, redirect and reuse decisions", "owner": "H3", "surface": ["Http/Policy/"] }
  ],
  "settlements": [],
  "items": [
    {
      "id": "H0",
      "title": "Buildable package",
      "outcome": "A clean checkout builds with the pinned toolchain: Lake manifest, flake, license, test decisions, an empty Http library whose globs include its submodules, and a contract executable declared for later sources.",
      "dependsOn": [],
      "ownedPaths": [".gitignore", "AGENTS.md", "LICENSE", "NOTICE", "README.md", "flake.nix", "flake.lock", "lakefile.lean", "lake-manifest.json", "lean-toolchain", "Http.lean"],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": ["`nix develop -c lake build` from a clean checkout", "`nix flake check`", "the declared executable is listed and has no source yet"],
      "commit": "scaffold: Lake package, flake, and test decisions"
    },
    {
      "id": "H1",
      "title": "Values and wire codecs",
      "outcome": "The request, response and stream values exist, and the wire codecs encode an origin-form request and parse a response head and body framing: status line and fields, Content-Length, chunked with trailers, and close-delimited bodies. Ambiguous framing is refused rather than guessed, and header names and values that could inject are refused by construction.",
      "dependsOn": ["H0"],
      "consumes": [],
      "ownedPaths": ["Http/Value.lean", "Http/Wire/", "tests/wire/"],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "ported wire checks from the cloud transport's pure checks, extended with request-smuggling cases (duplicate Content-Length, Content-Length with Transfer-Encoding, obs-fold)",
        "segmentation invariance: the same bytes split at every boundary parse to the same head and framing",
        "header injection refused: CR, LF, NUL and bare non-token names produce typed errors",
        "kernel-checked invariants for framing totality and bounded head retention"
      ],
      "commit": "http: values and wire codecs"
    },
    {
      "id": "H2",
      "title": "Exchange engine",
      "outcome": "A pure exchange machine consumes the request, feeds received bytes, and emits actions: write the request head and body, deliver the response head, deliver body chunks and trailers, complete, or fail. It handles interim 1xx responses, no-body statuses, and truncation, and retains no more than the configured limits.",
      "dependsOn": ["H1"],
      "consumes": ["HTTP-VALUES", "HTTP-WIRE"],
      "ownedPaths": ["Http/Engine.lean", "tests/engine/"],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "scripted byte exchanges for every framing and completion path, including a response split at every byte",
        "interim 1xx before the final response, and no-body handling for HEAD, 204 and 304",
        "truncation and close-delimited end distinguished by typed outcomes",
        "kernel-checked invariants: no body bytes after completion, bounded retained state, request bytes emitted exactly once"
      ],
      "commit": "http: pure exchange engine"
    },
    {
      "id": "H3",
      "title": "Policy decisions",
      "outcome": "Pure decisions decide whether a failed exchange is retried (by failure class and the call's idempotence), whether and how a redirect is followed, and whether a connection may be reused. Each returns a decision value; none performs I/O or reads a clock.",
      "dependsOn": ["H1"],
      "consumes": ["HTTP-VALUES"],
      "ownedPaths": ["Http/Policy/", "tests/policy/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "ported retry decisions from the cloud core, with idempotence-refusal and jitter-free delay cases",
        "redirect decisions: 303 method change, 307/308 method preservation, cross-origin authorization stripping, hop cap",
        "reuse decisions: Connection header, HTTP/1.0 defaults, and no-body cases",
        "decision-table checks that print one line per case"
      ],
      "commit": "http: retry, redirect and reuse decisions"
    },
    {
      "id": "H4",
      "title": "Std adapter",
      "outcome": "`transport-std` carries an exchange over `Std.Async` TCP and, for `https`, over a `sc-tls-lean` session, pumping the pure engine with deadlines and cancellation, and reporting typed transport failures.",
      "dependsOn": ["H2"],
      "consumes": ["HTTP-VALUES", "HTTP-ENGINE"],
      "ownedPaths": ["packages/transport-std/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the conformance exchanges from the cloud transport's loops moved onto this adapter: head, chunked, close-delimited, streaming",
        "deadline and cancellation observed on reads and at phase boundaries, with the stated limit recorded",
        "an `https` exchange against the shared TLS package's loopback peer",
        "one line per case and a nonzero exit on mismatch"
      ],
      "commit": "transport-std: HTTP/1.1 over Std.Async and the shared TLS session"
    },
    {
      "id": "H5",
      "title": "LeanIn adapter",
      "outcome": "`transport-leanin` carries the same exchange over LeanIn's TCP carrier and a `sc-tls-lean` session, with the engine pumped from the carrier's async operations and deadlines and stop tokens mapped to the engine's inputs.",
      "dependsOn": ["H2"],
      "consumes": ["HTTP-VALUES", "HTTP-ENGINE"],
      "ownedPaths": ["packages/transport-leanin/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the same conformance cases under the LeanIn carrier, with the adapter's own loopback peer",
        "a parked read cancelled by the caller's stop token, and a deadline observed on the read",
        "an `https` exchange against the shared TLS package's peer",
        "the package's import closure contains no `Std.Async`"
      ],
      "commit": "transport-leanin: HTTP/1.1 over the LeanIn carrier"
    },
    {
      "id": "H6",
      "title": "Conformance suite",
      "outcome": "The repository has one conformance executable that drives the wire checks, the engine scripted exchanges, the policy decisions, and both adapters against loopback peers, plus a public client route exercised end to end. `AGENTS.md` records the run commands and the library's import rule.",
      "dependsOn": ["H4", "H5"],
      "consumes": ["HTTP-VALUES", "HTTP-WIRE", "HTTP-ENGINE"],
      "ownedPaths": ["tests/suite/", "fixtures/suite/", "AGENTS.md"],
      "overlap": "advisory",
      "overlapNote": "AGENTS.md is shared with H0",
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "`lake exe http-contract` runs every group and exits nonzero on any mismatch",
        "the public route: a request through the client surface reaches a loopback peer and returns its response; the retry and redirect policy decides on that response, while driving the decision through a session route is a named gap",
        "each refusal case paired with a passing exchange on the same peer configuration",
        "AGENTS.md records the commands and that the library target imports no concurrency runtime"
      ],
      "commit": "tests: HTTP conformance suite and public route"
    },
    {
      "id": "H7",
      "title": "Curl fallback",
      "outcome": "`transport-curl` carries an exchange through the `curl` process for HTTP/2 and for peers the native path cannot serve, using the shared values and reporting typed failures and deadlines.",
      "dependsOn": ["H1"],
      "consumes": ["HTTP-VALUES"],
      "ownedPaths": ["packages/transport-curl/"],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "the process argv rendering and exit classification checks moved from the cloud transport",
        "a whole-response exchange and a deadline case against a local peer",
        "the body is delivered whole and the limitation is documented"
      ],
      "commit": "transport-curl: process fallback for HTTP/2"
    }
  ]
}
```

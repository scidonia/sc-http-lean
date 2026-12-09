# HTTP/1.1 server in sc-http-lean

This roadmap moves the HTTP/1.1 server into sc-http-lean, so the repository is the home of both the client and the server while LeanIn keeps only the runtime, executor and network primitives.

The pure H1 request/response codec and the handler interface live in the runtime-free `Http` library and are shared with the client. The LeanIn-aware server driver lives in a new server package and uses LeanIn's `Listener`/`Conn`/`serve` primitives. All four items are sc-http-lean work. LeanIn's bundled `LeanIn.Http` and its removal are outside this roadmap; the leanin agent retires that separately once the server package exists, and the sc-http-lean documentation records the boundary.

## Handler-side outbound calls

A server handler runs on the serving carrier loop, so it can make outbound HTTP client calls on that same loop. The handler context carries the `CarrierLoop` and a client pool created once per loop; the handler uses it without opening a nested `Runtime.withCarrierLoop` and without sharing a pool across loops. The executor-local serve is the default route. The server adapter must make this the easy path from the start, not an afterthought: S2 requires a loopback microservice case in which a server handler calls an upstream through the same-loop client and returns the result.

S1 -> S2 -> S3 is serial by design: the server adapter consumes the shared core, and the documentation follows the adapter; H0 runs alongside S2 once the core and the hotfix exist.

## External wait

The LeanIn runtime hotfix release is the entry condition for **H0** and **S2**. It carries the wheel-retirement fix, the write-after-release `.closed` classification, the explicit listener-driver mode, and the WebSocket module removal. Neither item is dispatched before the release publishes; its tag is the evidence. **S1** has no wait and starts immediately. The LeanIn server removal is not an item here.

## Items

- **S1** - the runtime-neutral H1 server core and handler interface in `Http`, with an adapter-supplied handler context.
- **H0** - the client adapters adopt the LeanIn hotfix: no local timer workaround, `.closed` on write-after-release, explicit listener-driver mode.
- **S2** - the LeanIn HTTP server adapter over the shared core and the hotfix runtime, including same-loop handler-side client calls.
- **S3** - the sc-http-lean documentation of the server package, the common core, the handler-side client pattern and the LeanIn runtime-only boundary.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#user",
      "reason": "The user chose arbitrary extension methods and the raw origin-form server RequestHead; S1 expands to the client policy consumers and the arbitrary-method representation.",
      "changes": [
        {
          "item": "S1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "Http/H1.lean",
            "Http/Server.lean",
            "Http/Server",
            "Http/Value.lean",
            "Http/Wire.lean",
            "tests/server",
            "tests/wire"
          ],
          "to": [
            "Http/H1.lean",
            "Http/Server.lean",
            "Http/Server",
            "Http/Value.lean",
            "Http/Wire.lean",
            "Http/Policy",
            "tests/server",
            "tests/wire"
          ]
        },
        {
          "item": "S1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the client wire conformance still passes",
            "server H1 request/response vectors including limits and malformed input",
            "the handler interface contract, including an adapter-supplied context type",
            "the library import closure contains no LeanIn or Std.Async"
          ],
          "to": [
            "the client wire conformance still passes",
            "server H1 request/response vectors including limits and malformed input",
            "the handler interface contract, including an adapter-supplied context type",
            "arbitrary method tokens round-trip through the shared Method representation, and the client retry/idempotence policy handles them exhaustively",
            "the raw origin-form target is preserved by the server RequestHead and composed by the adapter",
            "the library import closure contains no LeanIn or Std.Async"
          ]
        },
        {
          "item": "S1",
          "field": "outcome",
          "kind": "criterion",
          "from": "The Http library carries the server-side H1 parse and encode, request/response streaming and the handler interface, sharing Http.Value and the H1 message syntax with the client, with no LeanIn or Std.Async import; the handler interface's context is supplied by the adapter, so a LeanIn handler can carry the serving carrier loop and a client bound to it.",
          "to": "The Http library carries the server-side H1 parse and encode, a raw origin-form server RequestHead, the handler interface with an adapter-supplied context, and an arbitrary extension-method representation shared with the client; the client policy handles extension methods, with no LeanIn or Std.Async import."
        }
      ]
    },
    {
      "revision": 3,
      "source": "#user",
      "reason": "The user chose core streaming and, for the serving loop, a caller-owned withCarrierLoop + runOn build with package-local serve wrappers, with the public serving-loop API filed as a LeanIn backfill issue.",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the LeanIn hotfix release tag and the server package's pin",
            "loopback client/server conformance including keep-alive, streaming bodies, malformed requests and limits",
            "the handler and Std.Async compatibility cases",
            "pinned and shared serving under the explicit listener-driver mode",
            "a loopback microservice case: a server handler calls an upstream through the same-loop client and returns the result",
            "the full http-suite and the server package check"
          ],
          "to": [
            "the LeanIn hotfix release tag and the server package's pin",
            "the Http core streaming handler contract (live request body reader, response body source, buffered compatibility)",
            "request CL/TE validation and body consumption tests",
            "the wire framing tests",
            "the server package loopback conformance including keep-alive, streaming, malformed requests and limits",
            "a loopback microservice case: a server handler calls an upstream through the same-loop client and returns the result",
            "the full http-suite and the server package check"
          ]
        },
        {
          "item": "S2",
          "field": "outcome",
          "kind": "criterion",
          "from": "After the LeanIn hotfix release publishes, sc-http-lean serves HTTP/1.1 over LeanIn's runtime: a new server package drives Listener and Conn with serve/serveShared under the explicit listener-driver mode, runs handlers from the shared core, preserves the Std.Async compatibility shim, and passes the server conformance tests; the handler context carries the serving carrier loop and a per-loop HTTP client pool, so a handler can call an upstream service on the same loop, with the executor-local serve as the default route.",
          "to": "After the LeanIn hotfix release publishes, sc-http-lean serves HTTP/1.1 over LeanIn's runtime: the Http core's handler receives a live request body reader and returns a live response body source, with request CL/TE validation and body consumption, while the buffered compatibility handler remains; the server package drives Listener/Conn on a caller-owned withCarrierLoop loop with package-local serve/serveShared wrappers and runOn, the handler context carries that serving loop and a per-loop HTTP client pool, and the server passes keep-alive, streaming, malformed/limits and loopback microservice conformance."
        }
      ]
    }
  ],
  "collector": "dag/leanin-http-server",
  "base": "c108a87e7beb913f2cb2da4ac68b949c2b25ebea",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "H1CORE",
      "name": "runtime-neutral HTTP/1.1 and handler core",
      "owner": "S1",
      "surface": [
        "Http/H1.lean",
        "Http/Server.lean",
        "Http/Server/",
        "Http/Value.lean",
        "Http/Wire.lean"
      ]
    },
    {
      "id": "SRVAPI",
      "name": "LeanIn HTTP server adapter public API",
      "owner": "S2",
      "surface": [
        "packages/http-server-leanin/"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "S1",
      "title": "Runtime-neutral HTTP/1.1 server core",
      "outcome": "The Http library carries the server-side H1 parse and encode, a raw origin-form server RequestHead, the handler interface with an adapter-supplied context, and an arbitrary extension-method representation shared with the client; the client policy handles extension methods, with no LeanIn or Std.Async import.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/H1.lean",
        "Http/Server.lean",
        "Http/Server",
        "Http/Value.lean",
        "Http/Wire.lean",
        "Http/Policy",
        "tests/server",
        "tests/wire"
      ],
      "overlap": "advisory",
      "order": 1,
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the client wire conformance still passes",
        "server H1 request/response vectors including limits and malformed input",
        "the handler interface contract, including an adapter-supplied context type",
        "arbitrary method tokens round-trip through the shared Method representation, and the client retry/idempotence policy handles them exhaustively",
        "the raw origin-form target is preserved by the server RequestHead and composed by the adapter",
        "the library import closure contains no LeanIn or Std.Async"
      ],
      "commit": "http: add the runtime-neutral server core"
    },
    {
      "id": "H0",
      "title": "Adopt the LeanIn runtime hotfix release in the client adapters",
      "outcome": "After the LeanIn hotfix release publishes, the adapters pin it, the local connect-timer retirement workaround is gone, a write after a released carrier loop reports .closed, the suite and checks use the explicit listener-driver mode, and the full suite passes.",
      "dependsOn": [
        "S1"
      ],
      "consumes": [
        "H1CORE"
      ],
      "ownedPaths": [
        "packages/transport-leanin/lakefile.lean",
        "packages/websocket-leanin/lakefile.lean",
        "packages/transport-leanin/TransportLeanin/Exchange.lean",
        "packages/transport-leanin/check/",
        "tests/suite/Main.lean"
      ],
      "overlap": "advisory",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the LeanIn hotfix release tag and its adoption pin",
        "a write-after-release test asserting .closed",
        "the explicit listener-driver mode in the suite and check setup",
        "the full http-suite green"
      ],
      "commit": "transport: adopt the LeanIn runtime hotfix"
    },
    {
      "id": "S2",
      "title": "LeanIn HTTP server adapter",
      "outcome": "After the LeanIn hotfix release publishes, sc-http-lean serves HTTP/1.1 over LeanIn's runtime: the Http core's handler receives a live request body reader and returns a live response body source, with request CL/TE validation and body consumption, while the buffered compatibility handler remains; the server package drives Listener/Conn on a caller-owned withCarrierLoop loop with package-local serve/serveShared wrappers and runOn, the handler context carries that serving loop and a per-loop HTTP client pool, and the server passes keep-alive, streaming, malformed/limits and loopback microservice conformance.",
      "dependsOn": [
        "S1"
      ],
      "consumes": [
        "H1CORE"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/"
      ],
      "overlap": "advisory",
      "order": 2,
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the LeanIn hotfix release tag and the server package's pin",
        "the Http core streaming handler contract (live request body reader, response body source, buffered compatibility)",
        "request CL/TE validation and body consumption tests",
        "the wire framing tests",
        "the server package loopback conformance including keep-alive, streaming, malformed requests and limits",
        "a loopback microservice case: a server handler calls an upstream through the same-loop client and returns the result",
        "the full http-suite and the server package check"
      ],
      "commit": "server: serve HTTP/1.1 over LeanIn"
    },
    {
      "id": "S3",
      "title": "Document the server home and the LeanIn runtime boundary",
      "outcome": "README and AGENTS describe the server package, the client/server common core, the hotfix's listener-driver and loop-lifetime rules, the handler-side outbound-call pattern (same loop, per-loop client, no nested loop), and the fact that LeanIn supplies only the runtime and network primitives; the sc-http-lean documents no longer point at LeanIn.Http.",
      "dependsOn": [
        "S2"
      ],
      "consumes": [
        "SRVAPI"
      ],
      "ownedPaths": [
        "README.md",
        "AGENTS.md"
      ],
      "overlap": "advisory",
      "order": 4,
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "the server package and its check are documented",
        "the sc-http-lean LeanIn.Http references are gone",
        "the client/server common core, the handler-side client pattern and the loop-lifetime rules are stated"
      ],
      "commit": "docs: record the server in sc-http-lean"
    }
  ]
}
```

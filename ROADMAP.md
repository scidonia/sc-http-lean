# Interop harness: HTTP/1.1, HTTP/2, WebSocket against real servers

Validate the client against real server implementations from nixpkgs, not only against our own
fixtures and proofs. The harness is loopback-only, starts and stops its own servers, and every case
names the peer, the request and the observed response.

The collector starts stacked on `dag/http2-multiplexing` (four commits ahead of `main`) because the
HTTP/2 interop item needs the multiplexed client. Land that branch before this one opens a pull
request.

## Decisions

- **Real servers, pinned by Nix.** `nghttpd` (from the `nghttp2` already locked for the peer),
  `nginx`, and a WebSocket echo/conformance server are dev-shell inputs. No public network, no
  root, ephemeral ports, temp dirs and certs, bounded start and stop, captured logs.
- **Validation is not a manufactured red.** New harness cases are expected to pass on first run;
  a case that finds an incompatibility produces a defect with its own fix and red. The absence of
  a pre-fix red for a new validation case is recorded, not papered over.
- **The h2 carrier is production work.** At the start of this DAG, the multiplexer had no
  long-lived socket/TLS `Carrier`; interop needs that seam, and it is its own item with its own
  focused checks.
- **One command per suite**, documented in `AGENTS.md`; the final gate runs them all plus the
  suite.

## Items

| Id | Title | Size | Profile | Workflow |
| --- | --- | --- | --- | --- |
| I1 | Loopback server harness and nixpkgs peers | L | Standard | build-first |
| I2 | HTTP/1.1 interop against nginx | L | Standard | build-first |
| I3 | Long-lived socket/TLS carrier for the multiplexer | L | Standard | build-first |
| I4 | HTTP/2 interop against nghttpd | L | Standard | build-first |
| I5 | WebSocket interop against a real server | L | Standard | build-first |

## Sequencing

I1 lands first: it owns the supervisor and the flake/AGENTS surface. I2, I3 and I5 then run in
parallel on separate directories; I4 consumes I3's carrier. All items edit `flake.nix`/`AGENTS.md`
or the harness runner, so those paths serialize in declared order; per-suite directories do not
overlap.

```json
{
  "version": 2,
  "collector": "dag/interop-harness",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "INTEROP-RUN",
      "name": "documented harness runner and per-suite commands",
      "owner": "I1",
      "surface": ["tests/interop/", "AGENTS.md", "flake.nix"]
    },
    {
      "id": "H2-CARRIER",
      "name": "long-lived socket/TLS carrier for the HTTP/2 multiplexer",
      "owner": "I3",
      "surface": ["packages/transport-std/"]
    }
  ],
  "items": [
    {
      "id": "I1",
      "title": "Loopback server harness and nixpkgs peers",
      "outcome": "One harness starts and stops local nghttpd and nginx instances on ephemeral loopback ports with temp certs and directories, waits for readiness deterministically, captures logs, kills on timeout, and exposes one documented command per suite; the flake provides the servers.",
      "dependsOn": [],
      "ownedPaths": [
        "tests/interop/",
        "flake.nix",
        "AGENTS.md"
      ],
      "overlap": "serialize",
      "overlapNote": "flake.nix and AGENTS.md are shared with I2-I5",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "harness starts nghttpd and nginx on loopback, serves a static file, and stops both on success and on a forced failure",
        "a readiness probe fails loudly if a server never accepts, and a bounded kill reaps it",
        "the documented command runs from a clean shell with no public network"
      ],
      "commit": "test: add the loopback interop harness and server peers"
    },
    {
      "id": "I2",
      "title": "HTTP/1.1 interop against nginx",
      "outcome": "The client is exercised against nginx over HTTP/1.1: methods, chunked and close-delimited responses, keep-alive reuse, redirects, HEAD, 204/304, malformed responses, and deadlines, with each case naming the server observations.",
      "dependsOn": ["I1"],
      "consumes": ["INTEROP-RUN"],
      "ownedPaths": [
        "tests/interop/http1/"
      ],
      "overlap": "serialize",
      "overlapNote": "the runner and AGENTS command entries are shared with I1/I4/I5",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "each HTTP/1.1 case completes against nginx with the expected body/status, or reports a named gap",
        "keep-alive reuse and redirect behaviour are observed on the wire, not inferred",
        "a deadline case against a stalling endpoint fails typed and bounded"
      ],
      "commit": "test: add HTTP/1.1 interop cases against nginx"
    },
    {
      "id": "I3",
      "title": "Long-lived socket/TLS carrier for the multiplexer",
      "outcome": "The std adapter exposes a long-lived TCP/TLS carrier with ALPN h2 that the multiplexer can drive for many streams on one connection, including a clean close and typed transport failures.",
      "dependsOn": ["I1"],
      "ownedPaths": [
        "packages/transport-std/"
      ],
      "overlap": "advisory",
      "order": 3,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "two streams share one TLS connection to a loopback h2 peer and complete independently",
        "peer close and a mid-stream transport failure surface typed and release both streams",
        "the existing one-shot exchange and its checks are unchanged"
      ],
      "commit": "transport-std: add a long-lived carrier for multiplexed h2"
    },
    {
      "id": "I4",
      "title": "HTTP/2 interop against nghttpd",
      "outcome": "The multiplexed client drives real nghttpd instances over h2c and TLS h2: interleaved streams, request bodies, flow control, and GOAWAY, with nghttp/h2load as independent controls that the server speaks h2.",
      "dependsOn": ["I1", "I3"],
      "consumes": ["INTEROP-RUN", "H2-CARRIER"],
      "ownedPaths": [
        "tests/interop/h2/"
      ],
      "overlap": "serialize",
      "overlapNote": "the runner and AGENTS command entries are shared with I1/I2/I5",
      "order": 4,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "two streams interleave over one connection to nghttpd and return their own bodies",
        "an upload with flow-controlled DATA completes and nghttpd acknowledges it",
        "an independent nghttp/h2load request to the same server proves the server is genuinely h2"
      ],
      "commit": "test: add HTTP/2 interop cases against nghttpd"
    },
    {
      "id": "I5",
      "title": "WebSocket interop against a real server",
      "outcome": "The RFC 6455 client is exercised against a real echo server and an independent conformance server: Upgrade, text/binary, fragmentation, ping/pong, and close codes, through the harness.",
      "dependsOn": ["I1"],
      "consumes": ["INTEROP-RUN"],
      "ownedPaths": [
        "tests/interop/websocket/"
      ],
      "overlap": "serialize",
      "overlapNote": "the runner and AGENTS command entries are shared with I1/I2/I4",
      "order": 5,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a text and a binary message echo through a real server",
        "fragmented frames and ping/pong complete, and a close code is observed",
        "the independent conformance server runs at least the basic cases, with named gaps for anything unsupported"
      ],
      "commit": "test: add WebSocket interop cases against real servers"
    }
  ]
}
```

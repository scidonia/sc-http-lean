# Server wave: SSE, WebSocket server, LeanIn.Http independence, curl cleanup

The HTTP/1.1 server (`Http.H1`, `Http.Server`, `packages/http-server-leanin`) is delivered. This roadmap carries the next wave of server and client work.

## Scope

- **LeanIn.Http independence**: the server package's `StdHandler`/`Compat` routes stop importing LeanIn's HTTP modules and carry their compatibility driver locally over LeanIn's runtime/transport APIs, with the shared `Http` core used only for the core routes (issue #78).
- **Server-Sent Events**: the `Http.Sse` codec and client (issue #82) and the server's SSE response on the streaming route.
- **WebSocket server**: the server frame codec and handshake (issue #79) and the handler 101 switch with the LeanIn adapter (issues #80/#81).
- **curl cleanup**: the `transport-curl` remnant, the interop curl control, the flake entry and the docs.

Excluded for this wave: all HTTP/2 (#57/#58/#83), the LeanIn 0.10 adoption (#74/#97/#76, which waits on the 0.10 release), and the strict clock (#75/#90).

## Server shape

One server hosts every route on one bind point: the ordinary REST routes, the SSE responses and the WebSocket upgrade. The handler dispatches by path; the SSE response is a streaming body on the same server; the WebSocket is a 101 switch on a WebSocket path of the same server. No separate listener or bind point is introduced for SSE or WebSocket, and the combined server is the evidence for the SSE and WebSocket items.

## Ordering

The `http-server-leanin` package is one serialized lane: the LeanIn.Http independence first, then the SSE server, then the WebSocket adapter. The SSE client, the WebSocket frames and the curl cleanup run in parallel.

```json
{
  "version": 2,
  "amendments": [
    {
      "revision": 2,
      "source": "#user",
      "reason": "One server must host REST, SSE and WebSocket on the same bind point, not separate listeners",
      "changes": [
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the server check writing the scripted stream",
            "the content type and cache headers",
            "the flush/streaming behavior",
            "the C3-C11 controls unchanged"
          ],
          "to": [
            "a combined loopback: an ordinary REST route and the SSE route on one server/listener",
            "the SSE stream flushed and the event headers present",
            "the REST route unaffected on the same server",
            "the C3-C11 controls unchanged"
          ]
        },
        {
          "item": "S2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The http-server-leanin serve route writes an SSE response whose BodySource is flushed piece by piece, with the event-stream headers, over the loopback.",
          "to": "The http-server-leanin serve route writes an SSE response whose BodySource is flushed piece by piece, with the event-stream headers, on the same server and bind point as the ordinary routes."
        },
        {
          "item": "W2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the 101 switch contract red/green",
            "the loopback WebSocket exchange",
            "the C3-C11 controls unchanged",
            "the limits and framing"
          ],
          "to": [
            "a combined loopback: REST + SSE + WebSocket on one server/listener",
            "the 101 upgrade and bidirectional stream",
            "the REST and SSE routes unaffected on the same server",
            "the C3-C11 controls unchanged",
            "the limits and framing"
          ]
        },
        {
          "item": "W2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The http-server-leanin handler can switch the connection to a WebSocket on a 101, and the LeanIn server adapter carries the bidirectional stream.",
          "to": "The same server's handler switches the connection to a WebSocket on a 101 for a WebSocket path, alongside the REST and SSE routes on the same bind point."
        }
      ]
    },
    {
      "revision": 3,
      "source": "#steering",
      "reason": "Fold the second opinion into the item briefs before dispatch",
      "changes": [
        {
          "item": "L1",
          "field": "ownedPaths",
          "kind": "ownership",
          "from": [
            "packages/http-server-leanin"
          ],
          "to": [
            "packages/http-server-leanin",
            "README.md",
            "AGENTS.md"
          ],
          "basis": "boundary"
        },
        {
          "item": "L1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the package build with no LeanIn.Http import in source",
            "the C3-C11 package checks unchanged",
            "the StdHandler/Compat route behavior",
            "the AGENTS/README boundary corrected"
          ],
          "to": [
            "the package build with no LeanIn.Http import in source or the package/check import closure",
            "the C3-C11 package checks unchanged in outcome, with C10/C11 migrated imports and the assertions intact",
            "the package-local compatibility behavior (100-continue, 1xx/205, raw reason, peer, failure) preserved",
            "the root README/AGENTS boundary corrected"
          ]
        },
        {
          "item": "L1",
          "field": "outcome",
          "kind": "criterion",
          "from": "The http-server-leanin StdHandler/Compat routes build and behave with no LeanIn.Http imports; the package is self-contained on the shared Http core and the LeanIn runtime/transport APIs; the docs and checks reflect it.",
          "to": "The http-server-leanin StdHandler/Compat routes build and behave with no LeanIn.Http imports, direct or transitive; the package carries its compatibility driver locally on the shared Http core and the LeanIn runtime/transport APIs, with the C10/C11 behavior and assertions preserved; the root README/AGENTS boundary reflects it."
        },
        {
          "item": "S1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the parser/serializer checks (one event, multiple data lines, comments, CRLF/LF/CR, BOM, split event, multi-byte UTF-8, id NUL, non-numeric retry, EOF)",
            "the serializer round-trip",
            "the client loopback SSE check",
            "no real clock in the scenarios"
          ],
          "to": [
            "the parser/serializer checks for the WHATWG edge cases (one event, multiple data lines, comments, CRLF/LF/CR and split CRLF, BOM, split event, multi-byte UTF-8, invalid UTF-8 replacement, id NUL and empty-id reset, non-numeric retry, id/retry state without dispatch, incomplete EOF not dispatched)",
            "the serializer round-trip including a payload with newlines",
            "the client delivering events over Carrier.exchangeStream on a loopback, with no timers or reconnect loop",
            "no real clock in the scenarios"
          ]
        },
        {
          "item": "S2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "a combined loopback: an ordinary REST route and the SSE route on one server/listener",
            "the SSE stream flushed and the event headers present",
            "the REST route unaffected on the same server",
            "the C3-C11 controls unchanged"
          ],
          "to": [
            "a combined same-server loopback: an ordinary REST route and the bodyless SSE GET on one listener",
            "the first event parsed and a REST request completed on another connection before the producer may finish, with bounded failure and no timing assertion",
            "the SSE head written before the source and each unknown-length piece sent as a complete chunk before the next",
            "the C3-C11 controls unchanged"
          ]
        },
        {
          "item": "W1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the server frame codec checks",
            "the server handshake cases",
            "the client checks unchanged"
          ],
          "to": [
            "the server frame codec checks and the server-direction header preflight (mask rejected, unmasked offsets, strict 16-octet keys, singleton checks, subprotocol selection)",
            "the server handshake cases",
            "the client checks unchanged",
            "the #57/#58 h2 paths are not prerequisites"
          ]
        },
        {
          "item": "W2",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/http-server-leanin"
          ],
          "to": [
            "packages/http-server-leanin",
            "Http/Server.lean",
            "tests/server"
          ]
        },
        {
          "item": "W2",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "a combined loopback: REST + SSE + WebSocket on one server/listener",
            "the 101 upgrade and bidirectional stream",
            "the REST and SSE routes unaffected on the same server",
            "the C3-C11 controls unchanged",
            "the limits and framing"
          ],
          "to": [
            "the 101 handover contract red/green on the executor-local serve path, with the ordinary API preserved and serveShared/StdHandler/Compat out of the upgrade path",
            "a distinct typed refusal for a handover that is not 101, and the C6 control that a bare 101 commits no bytes",
            "the combined live test: a REST response and an SSE event arrive while the WebSocket is open, and WebSocket traffic flows while the SSE is live, with no serial connect-and-close shortcut",
            "the C3-C11 controls unchanged"
          ]
        },
        {
          "item": "W2",
          "field": "outcome",
          "kind": "criterion",
          "from": "The same server's handler switches the connection to a WebSocket on a 101 for a WebSocket path, alongside the REST and SSE routes on the same bind point.",
          "to": "The http-server-leanin serve path supports an upgrade-capable handler result that writes the 101 head and passes the exact post-head bytes to a scoped continuation that never re-enters the HTTP loop, so one server/listener hosts ordinary REST routes, SSE responses and WebSocket connections."
        },
        {
          "item": "C1",
          "field": "ownedPaths",
          "kind": "scope",
          "from": [
            "packages/transport-curl",
            "tests/interop",
            "flake.nix",
            "AGENTS.md"
          ],
          "to": [
            "packages/transport-curl",
            "tests/interop",
            "flake.nix",
            "AGENTS.md",
            "README.md"
          ]
        },
        {
          "item": "C1",
          "field": "evidence",
          "kind": "criterion",
          "from": [
            "the empty package removed",
            "the interop smoke green without curl",
            "the no-curl scan",
            "the AGENTS updated"
          ],
          "to": [
            "the h2c smoke using nghttp for status and exact body bytes",
            "the nginx TLS smoke either h2-only for that listener with a verified CA check, or a verified HTTP/1.1 control without curl; the shared WS/mTLS listeners unchanged",
            "the no-curl scan",
            "the README/AGENTS updated"
          ]
        },
        {
          "item": "C1",
          "field": "outcome",
          "kind": "criterion",
          "from": "The transport-curl remnant, the interop curl control and the flake curl entry are gone; the interop smoke uses the nghttp control and the docs say so.",
          "to": "The interop curl control, the flake curl entry and the docs are gone, with a verified non-curl control on the same harness listeners; the tracked transport-curl package was already removed, so the work is the interop and docs, not a package deletion."
        }
      ]
    }
  ],
  "collector": "dag/sse-ws",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "SSE",
      "name": "the text/event-stream codec and client",
      "owner": "S1",
      "surface": [
        "Http/Sse.lean",
        "tests/sse/"
      ]
    },
    {
      "id": "WSSERVER",
      "name": "the WebSocket server frames and handshake",
      "owner": "W1",
      "surface": [
        "Http/WebSocket/",
        "tests/websocket/"
      ]
    }
  ],
  "settlements": [],
  "items": [
    {
      "id": "L1",
      "title": "LeanIn.Http independence",
      "outcome": "The http-server-leanin StdHandler/Compat routes build and behave with no LeanIn.Http imports, direct or transitive; the package carries its compatibility driver locally over the LeanIn runtime/transport APIs, with the shared Http used only for the core routes, and the C10/C11 behavior and assertions preserved; the root README/AGENTS boundary reflects it.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/http-server-leanin",
        "README.md",
        "AGENTS.md"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the package build with no LeanIn.Http import in source or the package/check import closure",
        "the C3-C11 package checks unchanged in outcome, with C10/C11 migrated imports and the assertions intact",
        "the package-local compatibility behavior (100-continue, 1xx/205, raw reason, peer, failure) preserved",
        "the root README/AGENTS boundary corrected"
      ],
      "commit": "server: make the StdHandler and Compat routes self-contained"
    },
    {
      "id": "S1",
      "title": "SSE codec and client",
      "outcome": "Http.Sse parses and serializes text/event-stream per WHATWG with the reconnection state (lastEventId, retry), and the client delivers events over an incremental loopback response.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/Sse.lean",
        "tests/sse/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "the parser/serializer checks for the WHATWG edge cases (one event, multiple data lines, comments, CRLF/LF/CR and split CRLF, BOM, split event, multi-byte UTF-8, invalid UTF-8 replacement, id NUL and empty-id reset, non-numeric retry, id/retry state without dispatch, incomplete EOF not dispatched)",
        "the serializer round-trip including a payload with newlines",
        "the client delivering events over Carrier.exchangeStream on a loopback, with no timers or reconnect loop",
        "no real clock in the scenarios"
      ],
      "commit": "http: add the SSE codec and client"
    },
    {
      "id": "S2",
      "title": "SSE server route",
      "outcome": "The http-server-leanin serve route writes an SSE response whose BodySource is flushed piece by piece, with the event-stream headers, on the same server and bind point as the ordinary routes.",
      "dependsOn": [
        "L1",
        "S1"
      ],
      "consumes": [
        "SSE"
      ],
      "ownedPaths": [
        "packages/http-server-leanin/"
      ],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a combined same-server loopback: an ordinary REST route and the bodyless SSE GET on one listener",
        "the first event parsed and a REST request completed on another connection before the producer may finish, with bounded failure and no timing assertion",
        "the SSE head written before the source and each unknown-length piece sent as a complete chunk before the next",
        "the C3-C11 controls unchanged"
      ],
      "commit": "server: write the SSE response"
    },
    {
      "id": "W1",
      "title": "WebSocket server frames and handshake",
      "outcome": "Http.WebSocket carries the server direction: the frame codec and the server handshake validation, transport-neutral and checked.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/WebSocket/",
        "tests/websocket/"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the server frame codec checks and the server-direction header preflight (mask rejected, unmasked offsets, strict 16-octet keys, singleton checks, subprotocol selection)",
        "the server handshake cases",
        "the client checks unchanged",
        "the #57/#58 h2 paths are not prerequisites"
      ],
      "commit": "websocket: add the server frame codec and handshake"
    },
    {
      "id": "W2",
      "title": "WebSocket server adapter",
      "outcome": "The http-server-leanin serve path supports an upgrade-capable handler result that writes the 101 head and passes the exact post-head bytes to a scoped continuation that never re-enters the HTTP loop, so one server/listener hosts ordinary REST routes, SSE responses and WebSocket connections.",
      "dependsOn": [
        "S2",
        "W1"
      ],
      "consumes": [
        "WSSERVER"
      ],
      "ownedPaths": [
        "packages/http-server-leanin",
        "Http/Server.lean",
        "tests/server"
      ],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": [
        "the 101 handover contract red/green on the executor-local serve path, with the ordinary API preserved and serveShared/StdHandler/Compat out of the upgrade path",
        "a distinct typed refusal for a handover that is not 101, and the C6 control that a bare 101 commits no bytes",
        "the combined live test: a REST response and an SSE event arrive while the WebSocket is open, and WebSocket traffic flows while the SSE is live, with no serial connect-and-close shortcut",
        "the C3-C11 controls unchanged"
      ],
      "commit": "server: switch connections to WebSocket on 101"
    },
    {
      "id": "C1",
      "title": "Remove the curl remnant",
      "outcome": "The interop curl control, the flake curl entry and the docs are gone, with a verified non-curl control on the same harness listeners; the tracked transport-curl package was already removed, so the work is the interop and docs, not a package deletion.",
      "dependsOn": [],
      "ownedPaths": [
        "packages/transport-curl",
        "tests/interop",
        "flake.nix",
        "AGENTS.md",
        "README.md"
      ],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": [
        "the h2c smoke using nghttp for status and exact body bytes",
        "the nginx TLS smoke either h2-only for that listener with a verified CA check, or a verified HTTP/1.1 control without curl; the shared WS/mTLS listeners unchanged",
        "the no-curl scan",
        "the README/AGENTS updated"
      ],
      "commit": "chore: remove the curl remnant and the interop curl"
    }
  ]
}
```

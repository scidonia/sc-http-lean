# Server wave: SSE, WebSocket server, LeanIn.Http independence, curl cleanup

The HTTP/1.1 server (`Http.H1`, `Http.Server`, `packages/http-server-leanin`) is delivered. This roadmap carries the next wave of server and client work.

## Scope

- **LeanIn.Http independence**: the server package's `StdHandler`/`Compat` routes stop importing LeanIn's HTTP modules and become self-contained on the shared `Http` core and LeanIn's runtime/transport APIs (issue #78).
- **Server-Sent Events**: the `Http.Sse` codec and client (issue #82) and the server's SSE response on the streaming route.
- **WebSocket server**: the server frame codec and handshake (issue #79) and the handler 101 switch with the LeanIn adapter (issues #80/#81).
- **curl cleanup**: the `transport-curl` remnant, the interop curl control, the flake entry and the docs.

Excluded for this wave: all HTTP/2 (#57/#58/#83), the LeanIn 0.10 adoption (#74/#97/#76, which waits on the 0.10 release), and the strict clock (#75/#90).

## Ordering

The `http-server-leanin` package is one serialized lane: the LeanIn.Http independence first, then the SSE server, then the WebSocket adapter. The SSE client, the WebSocket frames and the curl cleanup run in parallel.

```json
{
  "version": 2,
  "collector": "dag/sse-ws",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {"id": "SSE", "name": "the text/event-stream codec and client", "owner": "S1", "surface": ["Http/Sse.lean", "tests/sse/"]},
    {"id": "WSSERVER", "name": "the WebSocket server frames and handshake", "owner": "W1", "surface": ["Http/WebSocket/", "tests/websocket/"]}
  ],
  "settlements": [],
  "items": [
    {
      "id": "L1",
      "title": "LeanIn.Http independence",
      "outcome": "The http-server-leanin StdHandler/Compat routes build and behave with no LeanIn.Http imports; the package is self-contained on the shared Http core and the LeanIn runtime/transport APIs; the docs and checks reflect it.",
      "dependsOn": [],
      "ownedPaths": ["packages/http-server-leanin/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": ["the package build with no LeanIn.Http import in source", "the C3-C11 package checks unchanged", "the StdHandler/Compat route behavior", "the AGENTS/README boundary corrected"],
      "commit": "server: make the StdHandler and Compat routes self-contained"
    },
    {
      "id": "S1",
      "title": "SSE codec and client",
      "outcome": "Http.Sse parses and serializes text/event-stream per WHATWG with the reconnection state (lastEventId, retry), and the client delivers events over an incremental loopback response.",
      "dependsOn": [],
      "ownedPaths": ["Http/Sse.lean", "tests/sse/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": ["the parser/serializer checks (one event, multiple data lines, comments, CRLF/LF/CR, BOM, split event, multi-byte UTF-8, id NUL, non-numeric retry, EOF)", "the serializer round-trip", "the client loopback SSE check", "no real clock in the scenarios"],
      "commit": "http: add the SSE codec and client"
    },
    {
      "id": "S2",
      "title": "SSE server route",
      "outcome": "The http-server-leanin serve route writes an SSE response whose BodySource is flushed piece by piece, with the event-stream headers, over the loopback.",
      "dependsOn": ["L1", "S1"],
      "consumes": ["SSE"],
      "ownedPaths": ["packages/http-server-leanin/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": ["the server check writing the scripted stream", "the content type and cache headers", "the flush/streaming behavior", "the C3-C11 controls unchanged"],
      "commit": "server: write the SSE response"
    },
    {
      "id": "W1",
      "title": "WebSocket server frames and handshake",
      "outcome": "Http.WebSocket carries the server direction: the frame codec and the server handshake validation, transport-neutral and checked.",
      "dependsOn": [],
      "ownedPaths": ["Http/WebSocket/", "tests/websocket/"],
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": ["the server frame codec checks", "the server handshake cases", "the client checks unchanged"],
      "commit": "websocket: add the server frame codec and handshake"
    },
    {
      "id": "W2",
      "title": "WebSocket server adapter",
      "outcome": "The http-server-leanin handler can switch the connection to a WebSocket on a 101, and the LeanIn server adapter carries the bidirectional stream.",
      "dependsOn": ["S2", "W1"],
      "consumes": ["WSSERVER"],
      "ownedPaths": ["packages/http-server-leanin/"],
      "profile": "Assurance",
      "workflow": "build-first",
      "evidence": ["the 101 switch contract red/green", "the loopback WebSocket exchange", "the C3-C11 controls unchanged", "the limits and framing"],
      "commit": "server: switch connections to WebSocket on 101"
    },
    {
      "id": "C1",
      "title": "Remove the curl remnant",
      "outcome": "The transport-curl remnant, the interop curl control and the flake curl entry are gone; the interop smoke uses the nghttp control and the docs say so.",
      "dependsOn": [],
      "ownedPaths": ["packages/transport-curl/", "tests/interop/", "flake.nix", "AGENTS.md"],
      "profile": "Focused",
      "workflow": "build-first",
      "evidence": ["the empty package removed", "the interop smoke green without curl", "the no-curl scan", "the AGENTS updated"],
      "commit": "chore: remove the curl remnant and the interop curl"
    }
  ]
}
```

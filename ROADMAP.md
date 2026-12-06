# HTTP/2 multiplexing, flow control and the stream seam

Follow-up to [#19](https://github.com/scidonia/sc-http-lean/issues/19), tracked in
[#57](https://github.com/scidonia/sc-http-lean/issues/57). v0.8.0 shipped the pure codec, a
one-stream h2c exchange, and TLS `h2` on the std carrier; this roadmap makes one connection carry
many streams and gives callers a stream-scoped route.

## What this is

Four items, all carrier-independent (the LeanIn parity leg stays deferred until LeanIn's next
release): a multiplexed connection, connection/stream flow control, a session/pool stream seam
with the retry classification HTTP/2 requires, and independent multi-stream conformance.

## Decisions

- **One socket, many streams.** The multiplexed client owns the only reader and writer on a
  connection; streams never read the socket themselves. Per-stream cancellation resets that
  stream and never closes the connection.
- **Flow control is its own slice.** The writer obeys the peer's connection and stream windows,
  sends `WINDOW_UPDATE` for received DATA, and refuses/park writes when a window is closed. A
  zero-window stall is a bounded, deterministic case.
- **The pool seam is new, not stretched.** `Pool.Carrier`'s one-exchange invariant stays; a new
  stream-handle route carries per-stream deadlines, trace and cancellation. GOAWAY and
  `REFUSED_STREAM` streams are classified as unprocessed and are safe to retry even for
  non-idempotent requests.
- **LeanIn parity is out of this DAG.** It follows when LeanIn's next executor model lands.

## Items

| Id | Title | Size | Profile | Workflow |
| --- | --- | --- | --- | --- |
| M1 | Multiplexed connection and stream table | XL | Standard | build-first |
| M2 | Connection and stream flow control | L | Standard | build-first |
| M3 | Session/pool stream seam and retry classification | L | Standard | plan-first |
| M4 | Multi-stream conformance and independent peer | L | Standard | build-first |

## Sequencing

M1 lands first and alone: it changes who owns the socket reader and is the riskiest piece. M2
consumes the multiplexer; M3 consumes the flow-controlled streams; M4 consumes the flow-controlled
multiplexer and lands last because it shares the fixtures and suite case file with the earlier
items. All four edit the h2 suite/fixture surface, so they serialize in the declared order.

```json
{
  "version": 2,
  "collector": "dag/http2-multiplexing",
  "base": "origin/main",
  "merge": "merge",
  "delivery": "branch",
  "ci": "advisory",
  "gate": "nix develop \"path:$PWD\" -c bash -c 'lake build && cd tests/suite && lake build && lake exe http-suite'",
  "interfaces": [
    {
      "id": "H2MUX",
      "name": "multiplexed HTTP/2 connection with a stream table",
      "owner": "M1",
      "surface": ["Http/H2.lean", "Http/H2/Multiplexer.lean"]
    },
    {
      "id": "H2FLOW",
      "name": "flow-controlled stream writer",
      "owner": "M2",
      "surface": ["Http/H2/Flow.lean", "Http/H2/Multiplexer.lean"]
    },
    {
      "id": "H2STREAM",
      "name": "session stream-handle seam",
      "owner": "M3",
      "surface": ["Http/Session/Transport.lean", "Http/Session/Pool.lean"]
    }
  ],
  "items": [
    {
      "id": "M1",
      "title": "Multiplexed connection and stream table",
      "outcome": "One HTTP/2 connection carries concurrent streams: a single reader demuxes frames by stream id, a writer serializes HEADERS/DATA/CONTROL, stream ids are allocated in order, and each stream has its own cancellation and completion; two interleaved streams complete independently on a loopback peer.",
      "dependsOn": [],
      "ownedPaths": [
        "Http/H2/",
        "tests/h2/",
        "tests/suite/H2Cases.lean",
        "fixtures/h2/"
      ],
      "overlap": "serialize",
      "overlapNote": "the h2 suite case file and fixtures are shared with M2-M4",
      "order": 1,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "two streams are opened and interleaved on one loopback connection; both complete with their own status/body and neither waits for the other's response",
        "cancelling one stream sends RST_STREAM and completes it without closing the connection; the other stream still completes",
        "the existing one-stream exchange, codec contracts, import closure and all suite rows keep their behaviour"
      ],
      "commit": "h2: multiplex concurrent streams over one connection"
    },
    {
      "id": "M2",
      "title": "Connection and stream flow control",
      "outcome": "The multiplexed connection obeys the peer's connection and stream send windows: DATA is paced, WINDOW_UPDATE replenishes received credit, a zero-window stream parks instead of overrunning, and a large interleaved upload completes.",
      "dependsOn": ["M1"],
      "consumes": ["H2MUX"],
      "ownedPaths": [
        "Http/H2/",
        "tests/h2/",
        "tests/suite/H2Cases.lean",
        "fixtures/h2/"
      ],
      "overlap": "serialize",
      "overlapNote": "the h2 suite case file and fixtures are shared with M1/M3/M4",
      "order": 2,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "a peer advertises a zero stream window; the client parks the stream without sending DATA past it, then resumes after WINDOW_UPDATE",
        "a large body on one stream and a small body on another complete under connection-level windows without overrunning",
        "received DATA is acknowledged with WINDOW_UPDATE and the connection window is replenished"
      ],
      "commit": "h2: add connection and stream flow control"
    },
    {
      "id": "M3",
      "title": "Session/pool stream seam and retry classification",
      "outcome": "A caller reaches multiplexed HTTP/2 streams through a stream-handle seam with per-stream deadlines and trace events; the pool shares a connection by origin capacity; and streams above GOAWAY's last id or refused with REFUSED_STREAM are classified as unprocessed and retried even for non-idempotent requests, while processed streams follow the existing policy.",
      "dependsOn": ["M2"],
      "consumes": ["H2FLOW"],
      "ownedPaths": [
        "Http/Session.lean",
        "Http/Session/Transport.lean",
        "Http/Session/Pool.lean",
        "tests/session/Check.lean",
        "tests/suite/EngineCases.lean"
      ],
      "overlap": "advisory",
      "order": 3,
      "profile": "Standard",
      "workflow": "plan-first",
      "evidence": [
        "two streams through the session seam run concurrently on one pooled connection and each observes its own deadline/trace",
        "the trace carries a stream id additively and existing trace consumers still match",
        "a REFUSED_STREAM or a GOAWAY above the last id is retried on a non-idempotent request; a processed reset is not",
        "the existing session retry/redirect cases and pool checks are unchanged"
      ],
      "commit": "h2: add the session stream seam and retry classification"
    },
    {
      "id": "M4",
      "title": "Multi-stream conformance and independent peer",
      "outcome": "The multiplexed client is exercised against an independent multi-stream peer: interleaved streams, zero-window stall, GOAWAY and RST_STREAM cases pass, including an independent `libnghttp2`-linked peer for framing conformance, with each case reporting a pass, fail, or a named gap.",
      "dependsOn": ["M2"],
      "consumes": ["H2FLOW"],
      "ownedPaths": [
        "fixtures/h2/",
        "tests/suite/H2Cases.lean",
        "tests/h2/"
      ],
      "overlap": "serialize",
      "overlapNote": "the h2 fixtures and suite case file are shared with M1-M3",
      "order": 4,
      "profile": "Standard",
      "workflow": "build-first",
      "evidence": [
        "interleaved streams, a zero-window stall, GOAWAY and RST_STREAM against the tracked peer",
        "an independent peer linked against libnghttp2 frames at least one multi-stream response, with no public network",
        "the suite reports one row per case and the existing rows are unchanged"
      ],
      "commit": "h2: add multi-stream conformance cases"
    }
  ]
}
```

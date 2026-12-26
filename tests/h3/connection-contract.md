### H3N1

Pure HTTP/3 client connection engine: start, control and SETTINGS, stream roles, request and
response framing, and QPACK integration over in-memory `State`/`Event`/`Action` values.

- **Actor:** an HTTP/3 client application driving `Http.H3.Connection.step` and an HTTP/3 server
  peer feeding stream bytes and events back.

- **Boundary:** the public `Http.H3.Connection` entries (`LocalSettings`, `Config`,
  `validateConfig`, `advertisedSettings`, `UniRole`, `InboundRole`, `SectionKind`,
  `ResponsePhase`, `RequestStream`, `InboundStream`, `Action`, `Event`, `State`, `State.new`,
  `State.request?`, `State.activeStreamIds`, `initial`, `failAll`, `step`), plus
  `Http.H3.Request` (`Request`, `toFields`, `ValidatedRequest`, `validate`, `ResponseEvent`,
  `RequestOutcome`, `RequestOutcome.h3Code?`). All inputs and outputs are pure values and
  `ByteArray`; no socket, clock, external process, or public network is involved.

- **Outcome:**

  1. `step (initial config) .start` validates the configuration: an invalid
     `qpackMaxTableCapacity`, `qpackBlockedStreams` or `maxFieldSectionSize` above its protocol
     bound returns a local `.error` with `H3_SETTINGS_ERROR`, and `maxFrameSize = 0` returns a
     local `.error` with `H3_INTERNAL_ERROR`, leaving the unstarted state unchanged. On a valid
     configuration it emits exactly `openUniStream .control 2` with
     `writeStream 2 ([0x00] ++ SETTINGS frame) false`, `openUniStream .qpackEncoder 6` with
     `writeStream 6 [0x02] false`, and `openUniStream .qpackDecoder 10` with
     `writeStream 10 [0x03] false`. The SETTINGS payload carries
     `QPACK_MAX_TABLE_CAPACITY` and `QPACK_BLOCKED_STREAMS` (default 4096 and 16) and carries
     `MAX_FIELD_SECTION_SIZE` only when configured; the state marks the connection started with
     local identifiers 2/6/10, `nextUni = 14` and `nextBidi = 0`. A second `.start` is accepted
     as a no-op with no duplicate open or write actions. Events before `.start` return local
     `.error` `H3_INTERNAL_ERROR` leaving the unstarted state unchanged.
  1. Peer control stream (server unidirectional identifier 3, type `0x00`): the first frame
     must be SETTINGS; a first non-SETTINGS frame returns connection error
     `H3_MISSING_SETTINGS` with `closeConnection`, and a second SETTINGS frame on the control
     stream returns connection error `H3_FRAME_UNEXPECTED` (RFC 9114 §7.2.4). Peer SETTINGS
     carrying unknown or GREASE identifiers ignores those identifiers; a reserved HTTP/2
     setting, a duplicate identifier or an out-of-range defined value returns
     `H3_SETTINGS_ERROR` and a malformed SETTINGS payload returns `H3_FRAME_ERROR`, each closing
     the connection with `closeConnection`. A valid SETTINGS frame records
     `peerQpackMaxTableCapacity`, `peerQpackBlockedStreams`, `peerMaxFieldSectionSize`,
     `ENABLE_CONNECT_PROTOCOL` and `H3_DATAGRAM` and sets `peerSettingsReceived`.
  1. Server push refusal and unknown streams: a peer push stream type `0x01` returns connection
     error `H3_ID_ERROR`; `PUSH_PROMISE` on a request stream returns `H3_ID_ERROR`; `CANCEL_PUSH`
     and `MAX_PUSH_ID` on the peer control stream return `H3_FRAME_UNEXPECTED`; an unknown peer
     unidirectional stream type (for example `0x21` or `0x33`) is tracked as ignored and its
     later data, FIN, reset and STOP_SENDING are silently ignored with no actions; a peer stream
     type varint split across chunks resolves once complete; a peer unidirectional stream that
     ends before its type completes returns `H3_STREAM_CREATION_ERROR`.
  1. Critical stream role, duplicate and close errors: a second peer control, QPACK encoder or
     QPACK decoder stream returns `H3_STREAM_CREATION_ERROR`; closing, resetting or sending
     STOP_SENDING for any critical peer or local control/QPACK stream returns
     `H3_CLOSED_CRITICAL_STREAM`; peer data, reset, STOP_SENDING, FIN or close on a client
     critical local stream 2/6/10 returns `H3_CLOSED_CRITICAL_STREAM`; a server-initiated
     bidirectional stream (`id % 4 == 1`) opened or carrying data returns
     `H3_STREAM_CREATION_ERROR`; peer data on a noncritical client-initiated unidirectional
     stream (`id % 4 == 2`) returns `H3_STREAM_CREATION_ERROR`; unknown extension frame types on
     request and control streams are ignored; reserved HTTP/2 frame types and wrong-stream
     frame types return `H3_FRAME_UNEXPECTED`; a frame payload above `maxFrameSize` returns
     `H3_EXCESSIVE_LOAD`.
  1. Request submission and head validation: `Event.submit` allocates client bidirectional
     stream identifiers 0, 4, 8, and so on. An invalid request head (missing, duplicate, unknown
     or forbidden pseudo-header, uppercase or invalid field name, connection-specific field,
     `te` other than `trailers`, invalid method, scheme, authority or path, or a field section
     above the peer's `MAX_FIELD_SECTION_SIZE` when received) returns a local `.error` with
     `H3_MESSAGE_ERROR`, or `H3_EXCESSIVE_LOAD` for the field-section limit, leaving state and
     `nextBidi` unchanged. A bodyless request emits `openBidiStream id` and
     `writeStream id (HEADERS frame) true`. A whole-body request emits HEADERS with `fin = false`
     followed by DATA frames chunked by `Config.maxFrameSize` with the final DATA frame carrying
     `fin = true`. An `incrementalBody = true` request emits HEADERS with `fin = false` and any
     initial body bytes as non-final DATA, and `Event.sendBody` emits later DATA chunks and a
     final `fin = true`; `sendBody` after the final chunk or on an unknown request stream
     returns local `.error` `H3_MESSAGE_ERROR` leaving state unchanged. A CONNECT request omits
     empty `:scheme` and `:path` and refuses nonempty values of those forbidden pseudo-headers.
     The request field section uses static entries and literals only, with Required Insert Count
     0 and Delta Base 0.
  1. Response delivery and framing rules: peer response HEADERS decodes QPACK and emits
     `responseEvent responseHead`; nonempty DATA emits `responseEvent data` and empty DATA is
     ignored; trailing HEADERS validates trailers and emits `responseEvent trailers`; stream FIN
     emits `responseEvent completed` followed by `requestComplete completed` and removes the
     request. Informational 1xx response heads are validated and skipped, 101 is refused with
     `H3_MESSAGE_ERROR`, and a final response head after 1xx works normally. A stream ending
     without a final head, DATA before the final head, DATA after trailers, HEADERS after
     trailers, nonempty DATA on a HEAD, 204 or 304 response, an invalid response pseudo-header
     or field, invalid trailers, 101, and malformed frames or prefixes are connection errors with
     the matching RFC error code; empty DATA on HEAD, 204 and 304 is allowed. Every request
     receives exactly one `requestComplete`, and multiple requests on separate stream
     identifiers proceed independently and interleaved.
  1. Incremental framing and dynamic blocked-response integration: request, response and control
     frames and their QPACK prefixes split across arbitrary `streamData` chunks reassemble and
     process once complete; a request stream ending in the middle of a frame returns
     `H3_FRAME_ERROR`; peer control frames split across chunks reassemble. The peer QPACK
     encoder stream (server unidirectional type `0x02`) accepts Set Dynamic Table Capacity 220
     and inserts (`c0 0f www.example.com`, `c1 0c /sample/path`), and a response field section
     `03 81 10 11` arriving before those inserts is stored blocked with no response event while
     subsequent DATA on the stream is deferred; feeding the encoder inserts resolves the blocked
     head, emits the response head, processes deferred DATA in order, completes on FIN, and
     queues decoder-stream instructions (Section Acknowledgment for the stream and Insert Count
     Increment 2) as a `writeStream` on local decoder stream 10. A blocked field section above
     the local blocked-stream limit or field-section limit, and invalid dynamic or post-base
     references, yield the typed `QPACK_DECOMPRESSION_FAILED` or `H3_EXCESSIVE_LOAD` connection
     error. The peer QPACK decoder stream (server unidirectional type `0x03`) validates Section
     Acknowledgment, Stream Cancellation and Insert Count Increment instructions incrementally
     across chunks, buffering partial instructions and refusing zero increment or integer
     overflow as `QPACK_DECODER_STREAM_ERROR`. Every assertion prints `PASS <label>` or
     `FAIL <label>: detail`; the process exits nonzero when any assertion fails.

- **Limits:** pure connection state machine and in-memory byte interpretation only; no socket,
  clock, flow control, QUIC transport or external process is exercised, and no runtime driver is
  used. The executable check is `tests/h3/ConnectionContract.lean`.

- **Base observation:** the intended public boundary is absent at pre-slice-3 revision
  `d3bfe7e223b0a2f0e357e44378cd497a1ef8899e` under any name. At that revision
  `git ls-tree -r --name-only d3bfe7e223b0a2f0e357e44378cd497a1ef8899e -- Http/H3` lists only
  `Http/H3/{Error,Field,Frame,Settings,VarInt}.lean`, `Http/H3/Qpack.lean` and
  `Http/H3/Qpack/{Decoder,Encoder,Huffman,Static,Table}.lean` (no `Http/H3/Request.lean` and no
  `Http/H3/Connection.lean`), and
  `git grep -n -E 'Http\.H3\.Connection|Http\.H3\.Request|namespace Connection|namespace Request|inductive Event|inductive Action' d3bfe7e223b0a2f0e357e44378cd497a1ef8899e -- Http`
  finds no HTTP/3 connection or request module, `State`/`Event`/`Action`/`step` engine,
  request/response event vocabulary or request-outcome vocabulary. The same inspection finds
  the slice-1/2 files `Http/H3.lean`, `Http/H3/{VarInt,Error,Settings,Frame,Field,Qpack}.lean`,
  `Http/H3/Qpack/{Decoder,Encoder,Huffman,Static,Table}.lean` and the pinned `tests/h3/*`
  contract files at that revision, and `Http/H3.lean` at that revision imports only through
  `Http.H3.Qpack`. No other module under `Http/` exposes an HTTP/3 connection engine,
  request/response event or request/outcome state machine; `Http.Protocol` only reserves
  `.http3`. No cut is staged.

- **Focused command:**

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/ConnectionContract.lean
  ```

### H3N2

Pure HTTP/3 connection cancellation, deadline, GOAWAY scoping, peer stream terminals and
connection failure over in-memory `State`/`Event`/`Action` values.

- **Actor:** an HTTP/3 client application cancelling or timing out requests and a server peer
  sending GOAWAY, RESET_STREAM, STOP_SENDING, or connection and transport failures.

- **Boundary:** the public `Http.H3.Connection.step`, `Event.cancel`, `Event.deadline`,
  `Event.streamReset`, `Event.stopSending`, `Event.connectionError`, `Event.transportClosed`,
  `Event.close`, `Event.submit` after GOAWAY, `failAll`, `Request.RequestOutcome` and
  `RequestOutcome.h3Code?`, and the `Action.resetStream`, `Action.stopSending`,
  `Action.closeConnection` and `Action.requestComplete` results. All inputs and outputs are
  pure values over `ByteArray`; no socket, clock, external process, or public network is
  involved.

- **Outcome:**

  1. Per-request cancel and explicit deadline: `Event.cancel streamId` emits exactly
     `resetStream streamId H3_REQUEST_CANCELLED`, `stopSending streamId H3_REQUEST_CANCELLED`
     and `requestComplete streamId cancelled`, and removes only that request; `Event.deadline streamId` emits the same reset and STOP_SENDING pair with
     `requestComplete streamId deadline`. When the stream is known to the QPACK decoder a
     Stream Cancellation instruction is queued and emitted on local decoder stream 10, and when
     the stream is unknown no decoder write is emitted. A sibling request on the same
     connection remains active and completes normally. Cancelling or timing out an unknown or
     already-terminal stream is a no-op with no actions and unchanged state, and the connection
     stays open.
  1. Peer stream terminals: `Event.streamReset streamId code` ends only that request with
     `requestComplete streamId (streamReset (Code.ofNat code))` and cancels its QPACK stream
     state, while `Event.stopSending streamId code` ends it with
     `requestComplete streamId (stopSending (Code.ofNat code))`. Known codes map exactly
     (`0x10c` to `H3_REQUEST_CANCELLED`, `0x105` to `H3_FRAME_UNEXPECTED`) and unknown codes
     become `.unknown code`, with `RequestOutcome.h3Code?` matching. Sibling requests continue;
     reset or STOP_SENDING on a critical peer or local stream returns connection error
     `H3_CLOSED_CRITICAL_STREAM`; reset or STOP_SENDING on an unknown or unopened request stream
     is a no-op with no actions and unchanged state; reset or STOP_SENDING on an ignored peer
     unidirectional stream does not error.
  1. GOAWAY scoping and regression: after peer SETTINGS, GOAWAY with last identifier 0 ends
     active requests with stream identifier greater than 0 as
     `requestComplete id (goAwayUnprocessed 0)` and cancels their QPACK decoder streams, leaving
     requests at or below 0 active. A later GOAWAY with a lower last identifier ends the newly
     uncovered requests. A GOAWAY whose identifier increases above the previous GOAWAY is
     connection error `H3_ID_ERROR`; a GOAWAY identifier not a multiple of four is connection
     error `H3_ID_ERROR`. A new `Event.submit` whose allocated identifier exceeds the last
     GOAWAY identifier returns local `.error H3_REQUEST_REJECTED` leaving state unchanged,
     while lower or equal allocation continues normally.
     `RequestOutcome.goAwayUnprocessed.h3Code?` is `some H3_REQUEST_REJECTED`, and a GOAWAY
     before SETTINGS on the control stream returns `H3_MISSING_SETTINGS`.
  1. Connection and transport failure and close: `Event.connectionError code detail` returns a
     closed state with `connectionError = some { code, detail }`, a leading
     `closeConnection code detail` action followed by one
     `requestComplete id (connectionClosed { code, detail })` per active request in allocation
     order, and clears the active request and inbound stream tables. `Event.transportClosed code detail` performs `failAll` without a `closeConnection` action. `Event.close` emits
     `closeConnection H3_NO_ERROR` and one
     `requestComplete id (connectionClosed { code := H3_NO_ERROR, ... })` per active request.
     `failAll state error` matches the closed-state active-request completion behavior, and a
     later event on a closed state returns `ok (state, #[])` with no actions or duplicate
     terminals. A peer protocol error discovered on an active connection likewise produces
     `failAll` plus `closeConnection` with the typed code and exactly one terminal outcome per
     active request. `RequestOutcome.h3Code?` returns the intended code for every outcome
     constructor. Every assertion prints `PASS <label>` or `FAIL <label>: detail`; the process
     exits nonzero when any assertion fails.

- **Limits:** pure connection state machine over in-memory values only; no socket, clock, flow
  control, QUIC transport or external process is exercised, and no runtime driver is used. The
  executable check is `tests/h3/ConnectionContract.lean` (H3N2 section).

- **Base observation:** the intended public boundary is absent at pre-slice-3 revision
  `d3bfe7e223b0a2f0e357e44378cd497a1ef8899e` under any name. At that revision
  `git ls-tree -r --name-only d3bfe7e223b0a2f0e357e44378cd497a1ef8899e -- Http/H3` lists only
  `Http/H3/{Error,Field,Frame,Settings,VarInt}.lean`, `Http/H3/Qpack.lean` and
  `Http/H3/Qpack/{Decoder,Encoder,Huffman,Static,Table}.lean` (no `Http/H3/Request.lean` and no
  `Http/H3/Connection.lean`), and
  `git grep -n -E 'Http\.H3\.Connection|Http\.H3\.Request|namespace Connection|namespace Request|inductive Event|inductive Action' d3bfe7e223b0a2f0e357e44378cd497a1ef8899e -- Http`
  finds no HTTP/3 connection or request module, `State`/`Event`/`Action`/`step` engine,
  request/response event vocabulary or request-outcome vocabulary. The same inspection finds
  the slice-1/2 files `Http/H3.lean`, `Http/H3/{VarInt,Error,Settings,Frame,Field,Qpack}.lean`,
  `Http/H3/Qpack/{Decoder,Encoder,Huffman,Static,Table}.lean` and the pinned `tests/h3/*`
  contract files at that revision, and `Http/H3.lean` at that revision imports only through
  `Http.H3.Qpack`. No other module under `Http/` exposes an HTTP/3 connection engine,
  request/response event or request/outcome state machine; `Http.Protocol` only reserves
  `.http3`. No cut is staged.

- **Focused command:**

  ```bash
  nix develop "path:$PWD" -c lake env lean --run tests/h3/ConnectionContract.lean
  ```
